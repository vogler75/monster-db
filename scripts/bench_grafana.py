"""Time a Grafana panel query over many time ranges and compare databases.

    python scripts/bench_grafana.py --name MonsterDB --db postgresql://system@HOST:18081/scada
    python scripts/bench_grafana.py --name TimescaleDB --db postgresql://system@HOST:5432/scada

Every run saves NAME.json in the output folder and rebuilds report.html there from all
saved runs, with the paragraphs of an optional notes.txt as findings. The script only reads. If the server asks for a password, it is taken from the
environment variable PASSWORD, from a line PASSWORD=... in the file .env at the root of the
repository, or typed at a prompt. Git ignores .env, and the script never saves the password.
"""
import argparse
import datetime as dt
import getpass
import html
import json
import math
import os
import random
import re
import statistics
import sys
import time
from pathlib import Path

DAY = dt.timedelta(days=1)
QUERY = """SELECT
  time_bucket('$__interval', time) AS time,
  {column} AS metric,
  AVG(value)
FROM {table}
WHERE $__timeFilter(time)
AND {column} in ({tags})
GROUP BY {group}
ORDER by 1,2"""
VIEWS = {"median": "Repeated queries", "first": "First run of each query"}
FORMS = {"name": ("GROUP BY time, tag", "time, tag"), "position": ("GROUP BY 1, 2", "1, 2")}
# Upper bound in seconds and rounded interval, as Grafana picks them for a panel.
STEPS = [(1.5, "1s"), (3.5, "2s"), (7.5, "5s"), (12.5, "10s"), (17.5, "15s"), (25, "20s"), (45, "30s"),
         (90, "1m"), (210, "2m"), (450, "5m"), (750, "10m"), (1050, "15m"), (1500, "20m"), (2700, "30m"),
         (5400, "1h"), (9000, "2h"), (16200, "3h"), (32400, "6h"), (86400, "12h"), (604800, "1d")]


def interval(length, points):
    return next((name for limit, name in STEPS if length.total_seconds() / points < limit), "7d")


def windows(args):
    """One start on a random day in each equal part of the period, the same for every database."""
    for days in args.days:
        choices = (args.until - args.since).days - days + 1
        if choices < args.starts:
            sys.exit(f"The period is too short for {args.starts} different ranges of {days} days")
        pick = random.Random(days)
        for i in range(args.starts):
            start = args.since + DAY * pick.randrange(choices * i // args.starts, choices * (i + 1) // args.starts)
            yield days, start, start + DAY * days


def quoted(tags):
    return ", ".join("'" + tag.replace("'", "''") + "'" for tag in tags)


def plan(args):
    """Random ranges for --count. Created once and then read from plan.txt by every database."""
    file = args.out / "plan.txt"
    if not file.exists():
        chosen = set()
        while len(chosen) < args.count:
            days = args.days[len(chosen) % len(args.days)]
            spare = int((args.until - args.since - DAY * days).total_seconds()) // 60
            chosen.add((days, args.since + dt.timedelta(minutes=random.randint(0, spare))))
        lines = [f"{days} {start:%Y-%m-%dT%H:%M}" for days, start in sorted(chosen)]
        random.shuffle(lines)
        file.write_text("\n".join(lines) + "\n", encoding="utf-8")
    for line in file.read_text(encoding="utf-8").splitlines():
        days, start = line.split()
        start = dt.datetime.fromisoformat(start).replace(tzinfo=dt.timezone.utc)
        yield int(days), start, start + DAY * int(days)


def expand(args, group, start, end):
    stamp = lambda t: t.strftime("%Y-%m-%dT%H:%M:%SZ")
    text = QUERY.format(table=args.table, column=args.tag_column, tags=quoted(args.tags), group=group)
    text = text.replace("$__interval", interval(end - start, args.points))
    return text.replace("$__timeFilter(time)", f"time BETWEEN '{stamp(start)}' AND '{stamp(end)}'")


def password():
    """PASSWORD from the environment or .env, otherwise typed at a prompt."""
    if os.environ.get("PASSWORD"):
        return os.environ["PASSWORD"]
    file = Path(__file__).resolve().parent.parent / ".env"
    for line in file.read_text(encoding="utf-8-sig").splitlines() if file.exists() else []:
        key, _, value = line.partition("=")
        value = value.strip()
        if len(value) > 1 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        if key.strip() == "PASSWORD" and value:
            return value
    if not sys.stdin.isatty():
        sys.exit("The server asks for a password. Set PASSWORD in .env or run this in a terminal.")
    return getpass.getpass("Database password: ")


def connect(url):
    import psycopg

    options = dict(autocommit=True, prepare_threshold=None, connect_timeout=10)
    try:
        return psycopg.connect(url, **options)
    except psycopg.OperationalError as error:
        if "password" not in str(error).lower():
            raise
    return psycopg.connect(url, password=password(), **options)


def timed(db, text):
    start = time.perf_counter()
    rows = db.execute(text).fetchall()
    return (time.perf_counter() - start) * 1000, rows


def measure(args):
    import psycopg

    with connect(args.db) as db:
        db.execute(f"SET statement_timeout = {int(args.timeout)}")
        version = db.execute("SELECT version()").fetchone()[0]
        ping = statistics.median(timed(db, "SELECT 1")[0] for _ in range(20))
        print(f"{args.name}: {version}\nround trip {ping:.1f} ms", flush=True)
        jobs = [(form, *window) for window in (plan(args) if args.count else windows(args)) for form in args.forms]
        if not args.count:
            random.Random(1).shuffle(jobs)
        cases = []
        for form, days, start, end in jobs:
            case = dict(form=form, days=days, start=f"{start:%Y-%m-%d %H:%M}" if args.count else start.date().isoformat(), interval=interval(end - start, args.points))
            try:
                samples = [timed(db, expand(args, FORMS[form][1], start, end)) for _ in range(1 if args.count else args.runs + 1)]
                rows = samples[0][1]
                case.update(first=samples[0][0], median=statistics.median(ms for ms, _ in samples[1:] or samples), rows=len(rows),
                            total=math.fsum(float(row[2]) for row in rows if row[2] is not None))
            except psycopg.Error as error:
                if db.closed:
                    (args.out / "incomplete.txt").write_text(json.dumps(cases), encoding="utf-8")
                    sys.exit(f"The server closed the connection at {days} days from {case['start']}, "
                             f"{FORMS[form][0]}: {error}\nThe {len(cases)} finished queries are in incomplete.txt. Check the server log first.")
                case["error"] = str(error).splitlines()[0]
            cases.append(case)
            print(f"{days:3} days from {case['start']}  {FORMS[form][0]:18}  "
                  + (case.get("error") or f"{case['median']:9.1f} ms  {case['rows']:7} rows"), flush=True)
    if not args.count:
        cases.sort(key=lambda c: (c["form"], c["days"], c["start"]))
    setup = dict(since=args.since.date().isoformat(), until=args.until.date().isoformat(), days=args.days, starts=args.starts,
                 points=args.points, runs=args.runs, tags=args.tags, forms=args.forms, count=args.count,
                 plan=(args.out / "plan.txt").read_text(encoding="utf-8").split("\n") if args.count else None)
    return dict(name=args.name, table=args.table, column=args.tag_column, version=version, ping=ping, setup=setup,
                measured=dt.datetime.now().astimezone().isoformat(timespec="minutes"), cases=cases)


def number(ms):
    return f"{ms:,.0f}" if ms >= 100 else f"{ms:.1f}"


def summary(runs, run, form, days, key):
    """Median over the ranges that worked on every database, so all medians cover the same data."""
    find = lambda r: [c for c in r["cases"] if c["form"] == form and c["days"] == days]
    cases = find(run)
    good = [c for c in cases if "error" not in c]
    shared = set.intersection(*({c["start"] for c in find(r) if "error" not in c} for r in runs))
    good = [c for c in good if c["start"] in shared] or good
    return dict(cases=cases, good=good, failed=len(cases) - len(good),
                median=statistics.median(c[key] for c in good) if good else None,
                slow=sorted(c[key] for c in good)[math.ceil(len(good) * 0.95) - 1] if good else None)


def chart(runs, form, days, key, top):
    left, right, bar, gap, band = 74, 92, 18, 2, len(runs) * 20 + 16
    width, plot, height = 760, 760 - left - right, len(days) * band + 30
    unit = 10 ** math.floor(math.log10(top))
    step = next(s * unit for s in (0.2, 0.5, 1, 2, 5) if top / (s * unit) <= 6)
    limit = math.ceil(top / step) * step
    out = [f'<svg viewBox="0 0 {width} {height}" role="img" aria-label="Median query time by range length, {FORMS[form][0]}">']
    for i in range(round(limit / step) + 1):
        x = left + plot * i * step / limit
        out.append(f'<line class="grid" x1="{x:.1f}" x2="{x:.1f}" y1="0" y2="{height - 26}"/>'
                   f'<text class="tick" x="{x:.1f}" y="{height - 8}" text-anchor="middle">{i * step:,.0f}</text>')
    for row, length in enumerate(days):
        top_y = row * band + 8
        label = f"{length} day" + ("s" if length != 1 else "")
        out.append(f'<text class="label" x="{left - 10}" y="{top_y + (len(runs) * 20 - 2) / 2 + 4}" text-anchor="end">{label}</text>')
        for n, run in enumerate(runs):
            s, y = summary(runs, run, form, length, key), top_y + n * (bar + gap)
            if s["median"] is None:
                note = "all ranges failed" if s["cases"] else "not measured"
                out.append(f'<text class="tick" x="{left + 6}" y="{y + 13}">{note}</text>')
                continue
            w = max(plot * s["median"] / limit, 2)
            r = min(4, w / 2)
            spread = f"{number(min(c[key] for c in s['good']))} to {number(max(c[key] for c in s['good']))} ms"
            failed = f"\n{s['failed']} of {len(s['cases'])} ranges left out" if s["failed"] else ""
            tip = html.escape(f"{number(s['median'])} ms\n{run['name']}, {label}\nRanges: {spread}{failed}", quote=True)
            mark = "*" if s["failed"] else ""
            out.append(f'<g class="mark" tabindex="0" data-tip="{tip}"><rect class="hit" x="{left}" y="{y - 1}" width="{plot + right}" height="{bar + 2}"/>'
                       f'<path class="s{n + 1}" d="M{left},{y}h{w - r:.1f}q{r},0 {r},{r}v{bar - 2 * r}q0,{r} -{r},{r}h-{w - r:.1f}z"/>'
                       f'<text class="value" x="{left + w + 6:.1f}" y="{y + 13}">{number(s["median"])}{mark}</text></g>')
    return "".join(out) + "</svg>"


def table(head, rows):
    line = lambda cells, tag: "<tr>" + "".join(f"<{tag}>{html.escape(str(c))}</{tag}>" for c in cells) + "</tr>"
    return f'<div class="scroll"><table><thead>{line(head, "th")}</thead><tbody>{"".join(line(r, "td") for r in rows)}</tbody></table></div>'


def agreement(a, b):
    """Count the queries whose sum of all averages is the same within 0.1 %."""
    other = {(c["form"], c["days"], c["start"]): c for c in b["cases"] if "error" not in c}
    pairs = [(c, other[key]) for c in a["cases"] if "error" not in c and (key := (c["form"], c["days"], c["start"])) in other]
    same = [math.isclose(x["total"], y["total"], rel_tol=1e-3, abs_tol=1e-6) for x, y in pairs]
    return sum(same), len(pairs)


def report(folder):
    runs = [json.loads(p.read_text(encoding="utf-8")) for p in folder.glob("*.json")]
    if not runs:
        sys.exit(f"No results in {folder}")
    runs.sort(key=lambda r: r["name"].lower())
    if len(runs) > 3:
        sys.exit("The report compares at most three databases")
    setup = runs[0]["setup"]
    if any(r["setup"] != setup for r in runs):
        sys.exit("The saved runs used different options. Measure all databases with the same ones.")
    days, esc = setup["days"], html.escape
    parts = []
    if len(runs) == 1:
        parts.append(f"<p class='note'>Only {esc(runs[0]['name'])} has been measured so far. Run the script for the other database to complete the comparison.</p>")
    for other in runs[1:]:
        same, total = agreement(runs[0], other)
        parts.append(f"<p>The results of {esc(runs[0]['name'])} and {esc(other['name'])} agree to within 0.1 % in {same} of {total} queries, "
                     "measured by the sum of all averages.</p>")
    notes = folder / "notes.txt"
    if notes.exists():
        parts.append("<h2>Findings</h2>" + "".join(f"<p>{esc(p)}</p>" for p in notes.read_text(encoding="utf-8").strip().split("\n\n")))
    legend = "".join(f'<span><i class="s{n + 1}"></i>{esc(r["name"])}</span>' for n, r in enumerate(runs))
    once = setup["count"]
    views = {"first": "Each query once"} if once else VIEWS
    for form, key in [(form, key) for form in setup["forms"] for key in views]:
        title = f"{views[key]}, {FORMS[form][0]}"
        medians = [m for r in runs for d in days if (m := summary(runs, r, form, d, key)["median"]) is not None]
        head = ["Range", "Interval"] + [f"{r['name']} (ms)" for r in runs] + ["Rows"] + ([f"{r['name']}, 95 % within (ms)" for r in runs] if once else [])
        if len(runs) == 2:
            head.insert(head.index("Rows"), "Faster")
        rows = []
        for d in days:
            found = [summary(runs, r, form, d, key) for r in runs]
            cells = [number(s["median"]) + ("*" if s["failed"] else "") if s["good"] else "failed" for s in found]
            good = next((s["good"] for s in found if s["good"]), [])
            if len(runs) == 2:
                a, b = (s["median"] for s in found)
                faster = "–" if not a or not b else "about equal" if max(a, b) / min(a, b) < 1.05 else f"{runs[0 if a <= b else 1]['name']}, {max(a, b) / min(a, b):.1f}×"
                cells.append(faster)
            size = f"{min(c['rows'] for c in good):,} to {max(c['rows'] for c in good):,}" if good else "–"
            rows.append([f"{d} days" if d != 1 else "1 day", found[0]["cases"][0]["interval"], *cells, size,
                         *([number(s["slow"]) if s["good"] else "–" for s in found] if once else [])])
        errors = sorted({f"{r['name']}: {c['error']}" for r in runs for c in r["cases"] if c["form"] == form and "error" in c})
        what = ("One group per reading, because the name <code>time</code> means the original column." if form == "name"
                else "One group per interval, as a chart needs it.")
        what += (" The data was read just before, so it comes from memory." if key == "median"
                 else "" if once else " This is the first time each query ran in this test. Some of the data can already be in memory from earlier queries.")
        parts.append(f"<h2>{title}</h2><p>{what}</p>" + (f'<div class="legend">{legend}</div>' if len(runs) > 1 else "")
                     + (chart(runs, form, days, key, max(medians)) + '<p class="axis">Median query time in milliseconds. Shorter is better.</p>' if medians else "")
                     + table(head, rows)
                     + (f"<p>* Ranges that failed on one database are left out of the median for all. {esc('; '.join(errors))}</p>" if errors else ""))
    details = [[r["name"], FORMS[c["form"]][0], c["days"], c["start"], c["interval"],
                *([number(c["first"]), number(c["median"]), f"{c['rows']:,}"] if "error" not in c else ["–", "–", c["error"]])]
               for r in runs for c in r["cases"]]
    if once:
        about = f"{once:,} queries with random start times"
        method = ("The start times were drawn once at random, and every database got the same queries in the same order. Each query ran exactly once "
                  "over a single connection, including fetching all rows. The charts show the median of all queries of one length.")
    else:
        about = f"Each length was measured on {setup['starts']} different start dates"
        method = (f"Each query ran once to warm up and then {setup['runs']} times over a single connection, including fetching all rows. "
                  "Ranges ran in the same shuffled order on every database. The first run counts separately. The charts show the median over all start dates.")
    queries = {}
    for r in runs:
        text = QUERY.format(table=r["table"], column=r["column"], tags=quoted(setup["tags"]),
                            group="…" if len(setup["forms"]) > 1 else FORMS[setup["forms"][0]][1])
        queries.setdefault(text, []).append(r["name"])
    colors = "--s1:{};--s2:{};--s3:{};--bg:{};--ink:{};--soft:{};--line:{};color-scheme:{}"
    light = colors.format("#257de0", "#f47230", "#00b894", "#ffffff", "#191919", "#666666", "#e6e6e6", "light")
    dark = colors.format("#338ced", "#e76624", "#00a888", "#191919", "#efefef", "#9c9c9c", "#333333", "dark")
    servers = table(["Database", "Version", "Round trip (ms)", "Measured"], [[r["name"], r["version"], number(r["ping"]), r["measured"]] for r in runs])
    page = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Grafana query benchmark</title>
<style>:root{{{light}}}@media(prefers-color-scheme:dark){{:root{{{dark}}}}}
body{{background:var(--bg);color:var(--ink);font:15px/1.5 system-ui,sans-serif;max-width:820px;margin:0 auto;padding:32px 20px}}
h1{{font-size:26px;margin:0 0 8px}}h2{{font-size:19px;margin:36px 0 4px}}p{{margin:6px 0 12px}}.axis,.note,summary{{color:var(--soft)}}.axis{{font-size:13px}}
pre{{border:1px solid var(--line);border-radius:6px;padding:12px;overflow:auto;font-size:13px}}svg{{width:100%;display:block;margin-top:10px}}
.grid{{stroke:var(--line)}}.tick{{fill:var(--soft);font-size:12px}}.label,.value{{fill:var(--ink);font-size:13px}}.hit{{fill:transparent}}
path.s1{{fill:var(--s1)}}path.s2{{fill:var(--s2)}}path.s3{{fill:var(--s3)}}i.s1{{background:var(--s1)}}i.s2{{background:var(--s2)}}i.s3{{background:var(--s3)}}
.mark{{outline:none}}.mark:hover path,.mark:focus path{{opacity:.8}}.legend span{{margin-right:18px}}.legend i{{display:inline-block;width:12px;height:12px;border-radius:3px;margin-right:6px}}
.scroll{{overflow-x:auto}}table{{border-collapse:collapse;font-size:13px;margin:8px 0;font-variant-numeric:tabular-nums}}th,td{{white-space:nowrap;text-align:left;padding:5px 14px 5px 0;border-bottom:1px solid var(--line)}}th{{color:var(--soft);font-weight:500}}
#tip{{position:fixed;display:none;background:var(--bg);color:var(--ink);border:1px solid var(--line);border-radius:6px;padding:8px 10px;font-size:13px;white-space:pre-line;pointer-events:none;box-shadow:0 4px 14px #0003}}#tip::first-line{{font-weight:600}}</style></head>
<body><h1>Grafana query benchmark</h1>
<p>Average of {' and '.join(f'<code>{esc(tag)}</code>' for tag in setup['tags'])} per interval, for ranges from {min(days)} to {max(days)} days. {about}, spread over the data from {setup['since']} to {setup['until']}.</p>
{''.join(parts)}
<h2>How it was measured</h2>
{''.join(f"<p>{esc(' and '.join(names))}</p><pre>{esc(text)}</pre>" for text, names in queries.items())}
<p>The interval is the one Grafana chooses for a panel with {setup['points']:,} data points. {method}</p>
<p>The databases can run on different computers, so the times compare these installations and not only the database programs.</p>
{servers}
<details><summary>All {len(details)} measurements</summary>{table(["Database", "Form", "Days", "Start", "Interval", "First (ms)", "Median (ms)", "Rows"], details)}</details>
<div id="tip"></div><script>
const tip=document.getElementById("tip");for(const m of document.querySelectorAll(".mark")){{
const show=(x,y)=>{{tip.textContent=m.dataset.tip;tip.style.display="block";tip.style.left=Math.min(x+14,innerWidth-tip.offsetWidth-8)+"px";tip.style.top=Math.min(y+14,innerHeight-tip.offsetHeight-8)+"px"}};
m.addEventListener("pointermove",e=>show(e.clientX,e.clientY));m.addEventListener("focus",()=>{{const b=m.querySelector("path").getBoundingClientRect();show(b.right,b.top)}});
for(const e of["pointerleave","blur"])m.addEventListener(e,()=>tip.style.display="none")}}</script></body></html>"""
    path = folder / "report.html"
    path.write_text(page, encoding="utf-8")
    print(f"Report: {path.resolve()}")


def main():
    date = lambda text: dt.datetime.fromisoformat(text).replace(tzinfo=dt.timezone.utc)
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", help="postgresql://USER@HOST:PORT/DATABASE, without a password")
    parser.add_argument("--name", help="Name of the database in the report")
    parser.add_argument("--report", action="store_true", help="Only rebuild the report from saved runs")
    parser.add_argument("--days", type=int, nargs="+", default=[1, 7, 14, 30, 60, 90], help="Range lengths in days")
    parser.add_argument("--starts", type=int, default=8, help="Start dates per length")
    parser.add_argument("--count", type=int, default=0, help="Run this many random ranges once each, instead of --starts and --runs. "
                        "They are saved in plan.txt in the output folder. Delete the file to draw new ones")
    parser.add_argument("--since", type=date, default=date("2020-01-01"), help="First day of the period")
    parser.add_argument("--until", type=date, default=date("2026-12-28"), help="End of the period, exclusive")
    parser.add_argument("--points", type=int, default=1000, help="Data points of the Grafana panel")
    parser.add_argument("--runs", type=int, default=2, help="Measured runs per query, after one warm-up")
    parser.add_argument("--timeout", type=int, default=30000, help="Milliseconds per query")
    parser.add_argument("--table", default="events_view")
    parser.add_argument("--tag-column", default="tag", help="Column with the tag name")
    parser.add_argument("--tags", nargs="+", default=["Meter_Input.Watt", "Meter_Output.Watt"])
    parser.add_argument("--forms", nargs="+", choices=FORMS, default=["position"],
                        help="position: GROUP BY 1, 2. name: GROUP BY time, tag, which returns one row per reading")
    parser.add_argument("--out", type=Path, default=Path("target/grafana-bench"), help="Output folder")
    args = parser.parse_args()
    if not args.report:
        if not args.db or not args.name:
            parser.error("--db and --name are required to measure")
        if re.search(r"//[^/@]*:[^/@]*@", args.db):
            parser.error("leave the password out of --db, use PASSWORD in .env or the prompt")
        if min(args.runs, args.starts, args.points, *args.days) < 1:
            parser.error("--runs, --starts, --points and --days need at least 1")
        args.out.mkdir(parents=True, exist_ok=True)
        result = measure(args)
        file = args.out / (re.sub(r"[^\w.-]+", "-", args.name) + ".json")
        file.write_text(json.dumps(result, indent=1), encoding="utf-8")
    report(args.out)


if __name__ == "__main__":
    main()
