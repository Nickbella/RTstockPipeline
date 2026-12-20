import json, logging, os
import psycopg
from dotenv import load_dotenv
from confluent_kafka import Consumer

load_dotenv()
from consumer.normalizer import normalize
from rdbms import RAW_TOPICS, connect, create_tables, save
from rdbms.gold_layer import CandleBuilder, create_gold, write_snapshots
from utils.kafka_writer import to_kafka_topic_name

log = logging.getLogger("dnse.archiver")
GROUP_ID = os.getenv("ARCHIVER_GROUP_ID", "dnse-db-writer")   # đổi tên (vd dnse-db-writer-v2) để replay từ đầu Kafka


def main():
    logging.basicConfig(level=logging.INFO)
    conn, total = connect(), 0
    create_tables(conn)                              # Silver
    create_gold(conn)                                # Gold: bảng, hypertable, cagg, view
    builder = CandleBuilder(conn)
    consumer = Consumer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
                         "group.id": GROUP_ID, "enable.auto.commit": False,
                         "auto.offset.reset": "earliest"})
    consumer.subscribe([to_kafka_topic_name(t) for t in RAW_TOPICS])
    reported_late = 0
    try:
        while True:
            rows, errors = [], []
            for msg in consumer.consume(500, 1.0):
                if msg.error():
                    log.error(msg.error())
                    continue
                try:
                    row = normalize(json.loads(msg.value()))
                    if row is None or row["topic"] not in RAW_TOPICS:
                        raise ValueError("bản ghi không dùng được")
                    row.update(kafka_topic=msg.topic(), kafka_partition=msg.partition(),
                               kafka_offset=msg.offset())
                    rows.append(row)
                except Exception as error:
                    errors.append((msg.topic(), msg.partition(), msg.offset(), str(error),
                                   (msg.value() or b"").decode("utf-8", "replace")))
            if not (rows or errors):
                continue

            for row in rows:                                 # cộng trade vào nến (ngoài vòng thử lại DB)
                if row["topic"] == "trade":
                    builder.add(row)

            while True:                                      # lỗi kết nối DB: thử lại, KHÔNG commit offset
                try:
                    with conn.transaction():                 # Silver + nến + snapshot cùng một transaction
                        save(conn, rows, errors)
                        builder.write(conn)
                        write_snapshots(conn, rows)
                    break
                except psycopg.OperationalError as error:
                    log.error("DB lỗi: %s", error)
                    conn = connect()
            builder.done()                                   # DB đã commit: xóa cờ, giải phóng RAM
            consumer.commit(asynchronous=False)              # chỉ commit offset sau khi DB đã commit
            total += len(rows)
            log.info("Ghi %d dòng sạch, %d lỗi (tổng sạch %d), nến trong RAM %d",
                     len(rows), len(errors), total, len(builder.candles))
            if builder.late_trade_count != reported_late:    # trade đến quá muộn bị bỏ -> Gold thiếu volume
                log.warning("Đã bỏ %d trade đến muộn (tăng thêm %d)", builder.late_trade_count,
                            builder.late_trade_count - reported_late)
                reported_late = builder.late_trade_count
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()