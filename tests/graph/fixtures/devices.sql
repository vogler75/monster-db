SELECT DISTINCT b.device_id
FROM GRAPH_TABLE ("functions"
    MATCH (g IS entity)-[e IS classification]->{1,8}(s IS entity)
    WHERE g.id = $1 AND s.kind = 'SIGNAL'
    COLUMNS (s.signal_id AS sid, max(e.valid_from) AS lo,
             min(e.valid_to) AS hi)
) AS paths
JOIN monsterdb.signal_bindings b ON b.signal_id = paths.sid
WHERE paths.lo <= $2 AND (paths.hi IS NULL OR $2 < paths.hi)
  AND b.valid_from <= $2 AND (b.valid_to IS NULL OR $2 < b.valid_to)
  AND b.device_id IS NOT NULL
ORDER BY b.device_id;
