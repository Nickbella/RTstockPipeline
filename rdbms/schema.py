from consumer.normalizer import FIELDS

RAW_TOPICS = ("trade", "ohlc_1_minute", "quote", "foreign_trading", "expected_price")
COMMON = {"kafka_topic": "text", "kafka_partition": "int", "kafka_offset": "bigint",
          "symbol": "text NOT NULL", "time_vn": "timestamp NOT NULL", "trading_date": "date",
          "time_source": "text", "received_time_vn": "timestamp", "sdk_time_vn": "timestamp",
          "sequence_number": "bigint"}
PK = "PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)"


def schema(topic):
    extra = {n: t for n, (_, _, t) in FIELDS[topic].items()} if topic in FIELDS else {"data": "jsonb"}
    return {**COMMON, **extra}


def create_tables(conn):
    with conn.transaction():
        for topic in RAW_TOPICS:
            cols = ", ".join(f"{n} {t}" for n, t in schema(topic).items())
            conn.execute(f"CREATE TABLE IF NOT EXISTS {topic} ({cols}, {PK})")
            conn.execute(f"CREATE INDEX IF NOT EXISTS idx_{topic}_symbol_time ON {topic} (symbol, time_vn)")
        conn.execute(f"CREATE TABLE IF NOT EXISTS error_records (kafka_topic text, kafka_partition int, "
                     f"kafka_offset bigint, error text, content text, {PK})")
        create_candles_table(conn)


def create_candles_table(conn):
    # Tạo mới nếu chưa có (ON CONFLICT (symbol, bucket) cần khóa chính này)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS candles_1m (
            symbol         text      NOT NULL,
            bucket         timestamp NOT NULL,
            trading_date   date,
            open           numeric,
            high           numeric,
            low            numeric,
            close          numeric,
            volume         bigint    NOT NULL DEFAULT 0,
            trade_count    integer   NOT NULL DEFAULT 0,
            sum_pv         numeric   NOT NULL DEFAULT 0,
            vwap           numeric,
            buy_volume     bigint    NOT NULL DEFAULT 0,
            sell_volume    bigint    NOT NULL DEFAULT 0,
            unknown_volume bigint    NOT NULL DEFAULT 0,
            cvd            bigint    NOT NULL DEFAULT 0,
            PRIMARY KEY (symbol, bucket)
        )
    """)
    # Migrate bảng cũ: bổ sung cột còn thiếu (không làm gì nếu đã đủ)
    conn.execute("""
        ALTER TABLE candles_1m
            ADD COLUMN IF NOT EXISTS trading_date   date,
            ADD COLUMN IF NOT EXISTS trade_count    integer NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS sum_pv         numeric NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS vwap           numeric,
            ADD COLUMN IF NOT EXISTS buy_volume     bigint  NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS sell_volume    bigint  NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS unknown_volume bigint  NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS cvd            bigint  NOT NULL DEFAULT 0
    """)
    conn.execute("UPDATE candles_1m SET trading_date = bucket::date WHERE trading_date IS NULL")
    # Đảm bảo có ràng buộc duy nhất cho ON CONFLICT, kể cả khi bảng cũ không có PK
    conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS candles_1m_symbol_bucket_uq ON candles_1m (symbol, bucket)")