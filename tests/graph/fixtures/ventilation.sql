WITH rooms AS (
    SELECT * FROM GRAPH_TABLE (equipment
        MATCH (a IS entity)-[l IS relation WHERE l.kind = 'SERVES']->(r IS entity)
              -[m IS relation WHERE m.kind = 'CO2']->(s IS entity)
        WHERE a.id = 'AHU-1'
        COLUMNS (r.name AS room, s.signal_id AS sid, l.valid_from AS fan_lo,
                 l.valid_to AS fan_hi, m.valid_from AS meter_lo, m.valid_to AS meter_hi)
    ) AS zone
), changes AS (
    SELECT time AS changed_at, value AS running,
           lead(time) OVER (ORDER BY time) AS next_change
    FROM monsterdb.signal_samples_bool
    WHERE signal_id = 'ventilation'
      AND time >= TIMESTAMPTZ '2026-01-01 22:00:00+00'
      AND time < TIMESTAMPTZ '2026-01-02 06:00:00+00'
)
SELECT r.room, p.time, p.value AS ppm
FROM rooms r
JOIN monsterdb.signal_samples_f64 p ON p.signal_id = r.sid
JOIN changes c ON c.changed_at <= p.time AND (c.next_change IS NULL OR p.time < c.next_change)
WHERE p.time >= TIMESTAMPTZ '2026-01-01 22:00:00+00'
  AND p.time < TIMESTAMPTZ '2026-01-02 06:00:00+00'
  AND r.fan_lo <= p.time AND (r.fan_hi IS NULL OR p.time < r.fan_hi)
  AND r.meter_lo <= p.time AND (r.meter_hi IS NULL OR p.time < r.meter_hi)
  AND c.running = false AND p.unit = 'ppm' AND p.value > 1000
ORDER BY r.room, p.time;
