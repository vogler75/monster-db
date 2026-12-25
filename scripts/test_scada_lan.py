"""Exercise passwordless reads via the configured private IPv4 address."""
import argparse
import ipaddress
import json
from urllib import error, parse, request

import psycopg


def run(host, port, user):
    if not ipaddress.IPv4Address(host).is_private or ipaddress.IPv4Address(host).is_loopback:
        raise ValueError("Supply the private LAN IPv4 address")

    def connect(database):
        return psycopg.connect(host=host, port=port+1, user=user, dbname=database,
                               sslmode="disable", connect_timeout=6, autocommit=True)

    def http(route, body=None):
        opener = request.build_opener(request.ProxyHandler({}))
        with opener.open(f"http://{host}:{port}/{route}", data=body, timeout=15) as result:
            return result.read()

    with connect("scada") as db:
        print("LAN archive rows", db.execute("SELECT COUNT(*) FROM readings").fetchone()[0])
        print("LAN native rows", db.execute("SELECT COUNT(*) FROM recent").fetchone()[0])
        try:
            db.execute("DELETE FROM recent WHERE false")
        except psycopg.Error as exc:
            if exc.sqlstate not in ("42501", "25006"):
                raise
            print("LAN write refused", exc.sqlstate)
        else:
            raise RuntimeError("Write unexpectedly permitted")
    try:
        connect("factory").close()
    except psycopg.Error as exc:
        print("Other database refused", type(exc).__name__)
    else:
        raise RuntimeError("Unexpected access to the factory database")
    query = parse.urlencode(dict(db="scada", q="SELECT count(value) FROM recent"))
    values = json.loads(http("query?" + query))["results"][0]["series"][0]["values"]
    print("LAN numeric measurements", values[0][-1])
    for route, data in [("write?db=scada", b""), ("query?db=factory&q=SHOW%20MEASUREMENTS", None)]:
        try:
            http(route, data)
        except error.HTTPError as exc:
            if exc.code != 403:
                raise
            print("LAN request refused", route, exc.code)
        else:
            raise RuntimeError(f"Unexpected access to {route}")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("address")
    cli.add_argument("--port", type=int, default=18080)
    cli.add_argument("--user", default="factory")
    args = cli.parse_args()
    run(args.address, args.port, args.user)
