"""Read-only, bounded SCADA benchmarks on one PostgreSQL connection."""
import argparse
import json
import statistics
import time
import psycopg

QUERIES = {
    "latest": "SELECT * FROM readings r ORDER BY time DESC LIMIT 10",
    "latest_tag": "SELECT * FROM readings WHERE tag='Meter_Input.Watt' ORDER BY time DESC LIMIT 10",
    "earliest": "SELECT * FROM readings ORDER BY time ASC LIMIT 10",
    "latest_hour": """SELECT * FROM readings WHERE time >= TIMESTAMPTZ '2026-12-24 23:00:00+00'
                      ORDER BY time DESC LIMIT 10""",
    "meter_hour": """SELECT count(value), avg(value) FROM readings WHERE tag='Meter_Input.Watt'
                     AND time >= TIMESTAMPTZ '2026-12-24 23:00:00+00'""",
    "all_tags_day": """SELECT tag, avg(value) FROM readings
                       WHERE time >= TIMESTAMPTZ '2026-12-24 00:00:00+00'
                       GROUP BY tag ORDER BY tag""",
    "count": "SELECT count(*) FROM readings",
}

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port",type=int,default=18081)
    parser.add_argument("--timeout",type=int,default=5000)
    parser.add_argument("--runs",type=int,default=7)
    parser.add_argument("--case",choices=QUERIES,help="Run just one benchmark")
    args=parser.parse_args()
    with psycopg.connect(host="127.0.0.1",port=args.port,user="scada",dbname="scada",
                          sslmode="disable",autocommit=True,prepare_threshold=None) as conn:
        conn.execute(f"SET statement_timeout = {args.timeout}")
        for name,query in QUERIES.items():
            if args.case and args.case!=name:
                continue
            samples=[]
            for _ in range(args.runs+1):
                started=time.perf_counter()
                try:
                    rows=conn.execute(query).fetchall()
                except psycopg.Error as error:
                    if error.sqlstate!="57014":
                        raise
                    print(json.dumps(dict(name=name,timeout_ms=args.timeout)),flush=True)
                    break
                samples.append(round((time.perf_counter()-started)*1000,3))
            else:
                print(json.dumps(dict(name=name,first_ms=samples[0],median_ms=statistics.median(samples[1:]),
                                      samples_ms=samples[1:],rows=len(rows),example=str(rows[0][:3]))),flush=True)

if __name__=="__main__":
    main()
