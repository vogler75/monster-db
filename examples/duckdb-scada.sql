-- Run in a fresh DuckDB session on the standalone SCADA host.
INSTALL postgres;
LOAD postgres;
-- For older servers without binary COPY, enable the following before ATTACH.
-- SET pg_use_text_protocol = true;
ATTACH 'host=127.0.0.1 port=18081 dbname=scada user=scada sslmode=disable connect_timeout=4'
  AS mdb (TYPE postgres, READ_ONLY, SCHEMA 'public');

-- DuckDB aggregates the rows in this one-minute UTC window.
SELECT count(*) AS samples, count(DISTINCT "measurement") AS channels
FROM mdb.public."events"
WHERE "time" >= TIMESTAMPTZ '2026-12-24 00:00:00+00'
  AND "time" < TIMESTAMPTZ '2026-12-24 00:01:00+00';

-- Ask MonsterDB to return the exact nanosecond keys for the same window.
-- DuckDB computes the distribution of sample counts across channels.
WITH samples AS (
    SELECT * FROM postgres_query('mdb', $$
        SELECT CAST("time" AS BIGINT) AS time_ns, "measurement"
        FROM "events"
        WHERE "time" >= TIMESTAMPTZ '2026-12-24 00:00:00+00'
          AND "time" <  TIMESTAMPTZ '2026-12-24 00:01:00+00'
    $$)
), per_channel AS (
    SELECT measurement, count(*) AS n, min(time_ns) AS first_ns, max(time_ns) AS last_ns
    FROM samples
    GROUP BY measurement
)
SELECT count(*) AS channels, sum(n) AS samples, median(n) AS median_samples,
       max(n) AS peak_samples, min(first_ns) AS first_ns, max(last_ns) AS last_ns
FROM per_channel;

DETACH mdb;
