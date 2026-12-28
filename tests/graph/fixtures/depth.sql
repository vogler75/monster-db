SELECT meter_id, min(hops) AS depth
FROM GRAPH_TABLE (plant
    MATCH (t IS asset)-[e IS plant_link WHERE e.kind = 'SUPPLIES']->{1,8}(m IS asset)
    WHERE t.id = 'T1' AND m.kind = 'METER' AND m.id <> t.id
    COLUMNS (m.id AS meter_id, count(e.id) AS hops,
             max(e.valid_from) AS lo, min(e.valid_to) AS hi)
) AS paths
WHERE lo <= TIMESTAMPTZ '2026-12-24 12:00:00+00'
  AND (hi IS NULL OR TIMESTAMPTZ '2026-12-24 12:00:00+00' < hi)
GROUP BY meter_id
ORDER BY depth, meter_id;
