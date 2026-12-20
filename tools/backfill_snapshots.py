"""Replay only quotes and foreign trading for one Vietnamese trading day."""
import argparse
import os
from datetime import date

import psycopg
from dotenv import load_dotenv
from psycopg.rows import dict_row

from rdbms.gold_layer.snapshots import write_snapshots


def backfill(conn, day):
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        for topic in ("quote", "foreign_trading"):
            count = 0
            with conn.cursor(name="snapshots", row_factory=dict_row) as cursor:
                cursor.execute(f"""
                    SELECT symbol, time, data FROM silver.{topic}
                    WHERE trading_date = %s
                    ORDER BY time, received_time NULLS FIRST, kafka_partition, kafka_offset
                """, (day,))
                while batch := cursor.fetchmany(2000):
                    for row in batch:
                        row["topic"] = topic
                        row["time"] = row["time"].isoformat()
                    write_snapshots(conn, batch)
                    count += len(batch)
            print(topic, "Silver messages:", count)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    load_dotenv()
    if not os.getenv("DATABASE_URL"):
        parser.error("Thiếu DATABASE_URL")
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        backfill(conn, args.date)
    print("Committed", args.date)


if __name__ == "__main__":
    main()
