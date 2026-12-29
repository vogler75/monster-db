# MonsterDB and TimescaleDB: Grafana queries

[Home](../README.md) · [Benchmarks](benchmarks.md) · [Test instructions](testing.md)

This benchmark compares a typical Grafana panel query on MonsterDB and TimescaleDB. It was measured on December 29, 2026, on a table with about **2.36 billion rows** of SCADA history since May 2013.

- For ranges of **7 to 90 days, MonsterDB was 2.1 to 2.5 times faster**. It won 824 of these 833 queries.
- For **1 day**, both needed about 13 ms.
- All 1,000 queries together took 71 seconds on MonsterDB and 155 seconds on TimescaleDB.

![Median query time by length of the time range](timescaledb-comparison.svg)

| Range | Interval | Queries | MonsterDB (ms) | TimescaleDB (ms) | MonsterDB faster by | MonsterDB, 95% within (ms) | TimescaleDB, 95% within (ms) |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 day | 1m | 167 | 13.4 | 12.8 | about equal | 15.9 | 21.1 |
| 7 days | 10m | 167 | 21.9 | 46.6 | 2.1× | 31.8 | 64.1 |
| 14 days | 20m | 167 | 33.8 | 85.3 | 2.5× | 48.8 | 119 |
| 30 days | 30m | 167 | 60.6 | 132 | 2.2× | 93.4 | 247 |
| 60 days | 1h | 166 | 107 | 242 | 2.3× | 170 | 328 |
| 90 days | 2h | 166 | 155 | 361 | 2.3× | 256 | 540 |

The times are medians and include fetching all rows.

## Data

The table `events` in MonsterDB held 2,355,576,504 rows on the day of the test. The queries read two electricity meters, `Meter_Input.Watt` and `Meter_Output.Watt`. Together they have 55,868,830 readings between January 2020 and June 2026, about 23,500 per day.

TimescaleDB holds the same history. It stores an ID per reading and needs the view `events_view` to get the tag names. MonsterDB keeps the names directly in `events`. Repeating them costs hardly any space, because Parquet stores data by column and compresses repeated values very well.

The results agree to within 0.1% in 931 of the 1,000 queries, measured by the sum of all averages. The others differ because the two databases do not hold exactly the same readings.

## Query

```sql
SELECT
  time_bucket('$__interval', time) AS time,
  measurement AS metric,
  AVG(value)
FROM events
WHERE $__timeFilter(time)
AND measurement in ('Meter_Input.Watt', 'Meter_Output.Watt')
GROUP BY 1, 2
ORDER BY 1, 2
```

On TimescaleDB, the query reads `events_view` with the column `tag` instead. The interval is the one Grafana should choose for a panel with 1,000 data points. The script fills in both Grafana variables itself, so Grafana was not involved.

## Method

- **Queries.** 1,000 start times were drawn once at random between January 2020 and June 2026. Both databases got the same queries in the same order, and each query ran exactly once.
- **Servers.** MonsterDB 0.5.1 as a release build, and TimescaleDB on PostgreSQL 18.4. Each runs in its own virtual machine on the same physical host. The databases were measured one after the other over a single connection.
- **Memory.** The times did not change between the first and the last queries, so most of the data was probably in memory on both servers. Reads from disk are not covered.
- **Period.** It ends in June 2026. In earlier tests, 90-day queries that started in mid-July 2026 ended the TimescaleDB server process with signal 9, probably for lack of memory. The settings of both virtual machines were not compared or tuned.

These numbers describe two specific installations and one type of query. Other data, queries or settings can give different results.

## Reproduce

The [benchmark script](../scripts/bench_grafana.py) only reads. It takes the password from a line `PASSWORD=...` in the file `.env` at the root of the repository or asks for it. Run it for one database after the other. It saves the random queries for the second run and writes a report with all measurements to `target/grafana-bench/report.html`.

```powershell
python scripts/bench_grafana.py --name MonsterDB --db postgresql://USER@HOST:18081/scada --table events --tag-column measurement --until 2026-07-01 --count 1000
python scripts/bench_grafana.py --name TimescaleDB --db postgresql://USER@HOST:5432/scada --until 2026-07-01 --count 1000
```
