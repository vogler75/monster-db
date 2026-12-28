CREATE PROPERTY GRAPH "home"
    VERTEX TABLES (
        home_nodes KEY (id) LABEL entity PROPERTIES (id, name, kind, signal_id)
    )
    EDGE TABLES (
        home_links KEY (id)
            SOURCE KEY (src) REFERENCES home_nodes (id)
            DESTINATION KEY (dst) REFERENCES home_nodes (id)
            LABEL placement PROPERTIES (id, valid_from, valid_to)
    );

CREATE PROPERTY GRAPH "functions"
    VERTEX TABLES (
        function_nodes KEY (id) LABEL entity PROPERTIES (id, name, kind, signal_id)
    )
    EDGE TABLES (
        function_links KEY (id)
            SOURCE KEY (src) REFERENCES function_nodes (id)
            DESTINATION KEY (dst) REFERENCES function_nodes (id)
            LABEL classification PROPERTIES (id, valid_from, valid_to)
    );
