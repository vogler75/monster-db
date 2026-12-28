CREATE TIMESERIES TABLE telemetry (
    time TIMESTAMPTZ NOT NULL, probe TEXT NOT NULL,
    reading DOUBLE PRECISION, running BOOLEAN
) TIME time TAGS (probe);

INSERT INTO telemetry VALUES
    ('2026-01-01T22:15:00Z', 'bearing-a', 70, NULL),
    ('2026-01-01T23:15:00Z', 'bearing-a', 84, NULL),
    ('2026-01-02T00:00:00Z', 'bearing-a', 120, NULL),
    ('2026-01-02T01:15:00Z', 'bearing-b', 65, NULL),
    ('2026-01-02T01:15:00Z', 'bearing-c', 97, NULL),
    ('2026-01-01T23:59:30Z', 'pipe-1', 42, NULL),
    ('2026-01-02T00:00:00Z', 'pipe-1', 33, NULL),
    ('2026-01-02T00:00:30Z', 'pipe-1', 27, NULL),
    ('2026-01-01T23:59:30Z', 'pipe-2', 18, NULL),
    ('2026-01-02T00:00:00Z', 'pipe-2', 18, NULL),
    ('2026-01-01T23:59:30Z', 'upstream', 80, NULL),
    ('2026-01-02T00:00:00Z', 'upstream', 30, NULL),
    ('2026-01-01T22:00:00Z', 'valve-position', NULL, true),
    ('2026-01-02T00:00:00Z', 'valve-position', NULL, false),
    ('2026-01-01T22:00:00Z', 'ventilation', NULL, true),
    ('2026-01-02T00:00:00Z', 'ventilation', NULL, false),
    ('2026-01-02T00:30:00Z', 'ventilation', NULL, true),
    ('2026-01-01T23:59:00Z', 'air-1', 1100, NULL),
    ('2026-01-02T00:00:00Z', 'air-1', 1050, NULL),
    ('2026-01-02T00:30:00Z', 'air-1', 1300, NULL),
    ('2026-01-02T00:00:00Z', 'air-2', 900, NULL),
    ('2026-01-02T00:00:00Z', 'air-3', 1400, NULL);
