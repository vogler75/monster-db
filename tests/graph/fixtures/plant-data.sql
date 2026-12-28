INSERT INTO assets (id,kind,name) VALUES ('T1','TRANSFORMER','Transformer A'),('B','BUS','Bus'),('M','METER','Meter');
INSERT INTO links (id,src,dst,kind,valid_from,valid_to) VALUES
  ('wire1','T1','B','SUPPLIES','2026-12-24T12:00:00Z',NULL),
  ('wire2','B','M','SUPPLIES','2026-12-24T12:00:00Z','2026-12-24T12:00:30Z'),
  ('other','T1','M','MONITORS','2026-12-24T12:00:00Z',NULL);
CREATE TIMESERIES TABLE readings (time TIMESTAMPTZ NOT NULL, tag TEXT, "type" TEXT, occurrence TEXT, value DOUBLE PRECISION) TIME time TAGS(tag,"type",occurrence);
INSERT INTO readings VALUES
  ('2026-12-24T12:00:29Z','Meter_Input.Watt','live','1',10),
  ('2026-12-24T12:00:30Z','Meter_Input.Watt','live','1',90);
INSERT INTO meter_bindings VALUES ('source','M','Meter_Input.Watt','live','W','2026-12-24T00:00:00Z',NULL);
