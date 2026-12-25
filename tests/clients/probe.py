"""Real psycopg text and binary parameters, rows, errors and rollback."""
import datetime
import sys
import psycopg
from psycopg.types.json import Jsonb

print("psycopg", psycopg.__version__)
with psycopg.connect(host="127.0.0.1", port=int(sys.argv[1]), user="lab", dbname="lab",
                     connect_timeout=8, sslmode="disable", prepare_threshold=0, autocommit=True) as db:
    for binary in (True, False):
        for machine in ("M7", "M8", "M7"):
            row = db.execute(
                "SELECT machine,value,recorded_at,description,payload,seq FROM client_samples WHERE machine=%s",
                (machine,), binary=binary).fetchone()
            assert row == (machine, 22.0 if machine=="M7" else 31.0,
                           datetime.datetime(2025,1,1,tzinfo=datetime.timezone.utc),
                           None if machine=="M7" else "two",
                           {"n":9007199254740993},9007199254740993), row
    with db.transaction(force_rollback=True):
        db.execute("UPDATE client_samples SET payload=%s WHERE machine=%s", (Jsonb({"n":[1,2,3]}),"M8"))
        assert db.execute("SELECT payload->'n'->>-1 FROM client_samples WHERE machine='M8'").fetchone()[0]=="3"
    assert db.execute("SELECT payload->>'n' FROM client_samples WHERE machine='M8'").fetchone()[0]=="9007199254740993"
    try:
        db.execute("SELECT * FROM missing_relation")
    except psycopg.errors.UndefinedTable as exc:
        assert exc.sqlstate=="42P01"
    else:
        raise AssertionError("missing relation succeeded")
print("PASS psycopg repeated prepared parameters, text and binary results, NULL, JSONB, rollback and error handling")
