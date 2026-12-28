CREATE TABLE sensor_log (
  recorded_at TIMESTAMPTZ NOT NULL, device_id TEXT NOT NULL, temp_c DOUBLE PRECISION, state TEXT,
  PRIMARY KEY (recorded_at,device_id)
);
INSERT INTO sensor_log VALUES
  ('2026-01-01T12:00:29Z','Room.1',19.5,'ON'),('2026-01-01T12:00:30Z','Room.1',21.5,'OFF');
CREATE MEASUREMENT log_ro ON sensor_log TIME recorded_at TAGS(device_id AS room) FIELDS(temp_c AS temperature, state AS status);
CREATE MEASUREMENT renamed ON sensor_log TIME recorded_at TAGS(device_id AS label) FIELDS(temp_c AS celsius);
CREATE TABLE machines (id TEXT PRIMARY KEY, site TEXT);
INSERT INTO machines VALUES ('D1','Workshop'),('D2','Outside');
CREATE MEASUREMENT lookup ON climate LEFT JOIN machines ON machines.id = climate.device TAGS (machines.site AS site) FIELDS (temperature, humidity);
CREATE INFLUX DATABASE native_ro ON DATABASE lab;
CREATE INFLUX DATABASE second_events ON TABLE events;
CREATE INFLUX DATABASE combined_ro AS SELECT recorded_at AS time, device_id AS measurement, temp_c AS value, state AS value_text FROM sensor_log;
INSERT INTO events(time,measurement,value_text) VALUES
  ('2026-01-01T12:00:29Z','Door','open'),
  ('2026-01-01T12:00:30Z','Door','closed');
INSERT INTO events VALUES
  ('2026-01-01T12:00:30Z','Valve','active',NULL,NULL,true);
