WITH reachable AS (
    SELECT * FROM GRAPH_TABLE (plant
        MATCH (t IS asset)-[e IS plant_link WHERE e.kind = 'SUPPLIES']->{1,8}(m IS asset)
        WHERE t.id = 'T1' AND m.kind = 'METER' AND m.id <> t.id
        COLUMNS (m.id AS node_id, max(e.valid_from) AS valid_from,
                 min(e.valid_to) AS valid_to)
    ) AS paths
)
SELECT time_bucket('1 minute', r.time) AS minute,
       r.tag, r."type", count(r.value) AS samples, avg(r.value) AS mean_w
FROM readings r
WHERE r.time >= TIMESTAMPTZ '2026-12-24 00:00:00+00'
  AND r.time <  TIMESTAMPTZ '2026-12-25 00:00:00+00'
  AND EXISTS (
      SELECT 1
      FROM reachable g
      JOIN meter_bindings b ON b.asset_id = g.node_id
      WHERE b.unit = 'W' AND b.tag = r.tag AND b.signal_type = r."type"
        AND r.time >= g.valid_from AND (g.valid_to IS NULL OR r.time < g.valid_to)
        AND r.time >= b.valid_from AND (b.valid_to IS NULL OR r.time < b.valid_to)
  )
GROUP BY time_bucket('1 minute', r.time), r.tag, r."type"
ORDER BY minute, r.tag, r."type";
