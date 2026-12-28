CREATE TABLE assets (
    id TEXT PRIMARY KEY, kind TEXT, name TEXT, properties JSONB
);

CREATE TABLE links (
    id TEXT PRIMARY KEY, src TEXT, dst TEXT, kind TEXT,
    valid_from TIMESTAMPTZ, valid_to TIMESTAMPTZ, properties JSONB
);

CREATE TABLE meter_bindings (
    id TEXT PRIMARY KEY, asset_id TEXT, tag TEXT, signal_type TEXT,
    unit TEXT, valid_from TIMESTAMPTZ, valid_to TIMESTAMPTZ
);

CREATE PROPERTY GRAPH plant
    VERTEX TABLES (
        assets KEY (id) LABEL asset PROPERTIES (id, kind, name)
    )
    EDGE TABLES (
        links KEY (id)
            SOURCE KEY (src) REFERENCES assets (id)
            DESTINATION KEY (dst) REFERENCES assets (id)
            LABEL plant_link PROPERTIES (id, kind, valid_from, valid_to)
    );
