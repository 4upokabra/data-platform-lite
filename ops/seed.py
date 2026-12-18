"""Fill the operational zones table from the TLC zone lookup and, with
--simulate N, change N random zones (as the operations team would)."""

import argparse
import csv
import io
import os
import random
from pathlib import Path

import psycopg2
import requests

ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--simulate", type=int, default=0, help="change this many zones")
    args = parser.parse_args()
    dsn = os.environ.get("OPS_DSN", "postgresql://ops:ops@localhost:5433/ops")
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(Path(__file__).with_name("schema.sql").read_text(encoding="utf-8"))
        if args.simulate:
            cur.execute("SELECT location_id FROM zones")
            ids = random.sample([r[0] for r in cur.fetchall()], args.simulate)
            cur.execute(
                "UPDATE zones SET service_zone = CASE WHEN service_zone = 'Boro Zone' "
                "THEN 'Yellow Zone' ELSE 'Boro Zone' END WHERE location_id = ANY(%s)",
                (ids,),
            )
            print(f"changed {cur.rowcount} zones: {sorted(ids)}")
            return
        rows = list(csv.DictReader(io.StringIO(requests.get(ZONES_URL, timeout=30).text)))
        cur.executemany(
            "INSERT INTO zones (location_id, borough, zone, service_zone) VALUES (%s, %s, %s, %s) "
            "ON CONFLICT (location_id) DO NOTHING",
            [(int(r["LocationID"]), r["Borough"], r["Zone"], r["service_zone"]) for r in rows],
        )
        print(f"seeded {len(rows)} zones")


if __name__ == "__main__":
    main()
