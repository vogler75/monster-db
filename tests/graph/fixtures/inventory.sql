WITH selected AS (
    SELECT DISTINCT sid
    FROM GRAPH_TABLE ("home"
        MATCH (r IS entity)-[e IS placement]->{1,8}(s IS entity)
        WHERE r.id = $1 AND s.kind = 'SIGNAL'
        COLUMNS (s.signal_id AS sid, max(e.valid_from) AS lo,
                 min(e.valid_to) AS hi)
    ) AS paths
    WHERE lo <= $2 AND (hi IS NULL OR $2 < hi)
)
SELECT s.signal_id, b.device_id, s.name, s.unit
FROM selected x
JOIN monsterdb.signals s ON s.signal_id = x.sid
LEFT JOIN monsterdb.signal_bindings b
       ON b.signal_id = s.signal_id AND b.valid_from <= $2
      AND (b.valid_to IS NULL OR $2 < b.valid_to)
ORDER BY s.signal_id;
