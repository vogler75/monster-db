SELECT m.machine, m.site, COUNT(*) AS points, AVG(r.temperature) AS avg_c,
       COUNT(r.pressure) AS pressures
FROM machines AS m
JOIN readings AS r ON m.machine = r.machine
GROUP BY m.machine, m.site
ORDER BY m.machine
