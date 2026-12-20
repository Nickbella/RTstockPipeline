from psycopg.types.json import Jsonb

from rdbms.silver_schema import schema, table, SILVER


def save(conn, rows, errors):
    by_topic = {}
    for row in rows:
        if "data" in row:
            row = {**row, "data": Jsonb(row["data"])}
        by_topic.setdefault(row["topic"], []).append(row)
    with conn.transaction(), conn.cursor() as cur:
        for topic, group in by_topic.items():
            cols = list(schema(topic))
            cur.executemany(f"INSERT INTO {table(topic)} ({','.join(cols)}) "
                            f"VALUES ({','.join(['%s'] * len(cols))}) ON CONFLICT DO NOTHING",
                            [[r.get(c) for c in cols] for r in group])
        cur.executemany(f"INSERT INTO {SILVER}.error_records "
                        "(kafka_topic, kafka_partition, kafka_offset, error, content) "
                        "VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING", errors)