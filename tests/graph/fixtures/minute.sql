WITH room_paths AS (
    SELECT * FROM GRAPH_TABLE ("home"
        MATCH (r IS entity)-[e IS placement]->{1,8}(s IS entity)
        WHERE r.id = $1 AND s.kind = 'SIGNAL'
        COLUMNS (s.signal_id AS sid,
                 max(e.valid_from) AS lo, min(e.valid_to) AS hi)
    ) AS rp
), temp_paths AS (
    SELECT * FROM GRAPH_TABLE ("functions"
        MATCH (g IS entity)-[e IS classification]->{1,8}(s IS entity)
        WHERE g.id = $2 AND s.kind = 'SIGNAL'
        COLUMNS (s.signal_id AS sid,
                 max(e.valid_from) AS lo, min(e.valid_to) AS hi)
    ) AS tp
)
SELECT time_bucket('1 minute', p.time) AS minute,
       p.signal_id, p.series_key, p.unit,
       count(p.value) AS samples, avg(p.value) AS mean_c
FROM monsterdb.signal_samples_f64 AS p
WHERE p.time >= $3 AND p.time < $4 AND p.unit = '°C'
  AND EXISTS (SELECT 1 FROM room_paths r
              WHERE r.sid = p.signal_id AND r.lo <= p.time
                AND (r.hi IS NULL OR p.time < r.hi))
  AND EXISTS (SELECT 1 FROM temp_paths t
              WHERE t.sid = p.signal_id AND t.lo <= p.time
                AND (t.hi IS NULL OR p.time < t.hi))
GROUP BY time_bucket('1 minute', p.time), p.signal_id, p.series_key, p.unit
ORDER BY minute, p.signal_id, p.series_key;
