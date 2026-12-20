import re

SYMBOL_BASKET = "in_vn100"

# Quy ước thời gian: mọi thời điểm là timestamptz (UTC thực), trading_date là ngày theo giờ VN.
# Mốc nửa đêm giờ VN của một ngày giao dịch (dùng cho các view khung ngày):
DAY_TS = "(trading_date::timestamp AT TIME ZONE 'Asia/Ho_Chi_Minh')"

# fact_order_flow_1m chỉ giữ dữ kiện đã phân loại (buy/sell/unknown) vì tick rule cần trạng thái
# theo từng giao dịch. Delta và CVD là chỉ số suy ra, tính trong view gold.v_order_flow_*.
TABLES = [
    """CREATE TABLE IF NOT EXISTS gold.dim_symbol (
           symbol     text PRIMARY KEY,
           exchange   text,
           in_vn30    boolean NOT NULL DEFAULT false,
           in_vn100   boolean NOT NULL DEFAULT false,
           updated_at timestamptz NOT NULL DEFAULT now())""",
    """CREATE TABLE IF NOT EXISTS gold.dim_trading_calendar (
           trading_date   date PRIMARY KEY,
           is_trading_day boolean NOT NULL,
           note           text)""",
    """CREATE TABLE IF NOT EXISTS gold.fact_candle_1m (
           symbol       text        NOT NULL,
           bucket       timestamptz NOT NULL,
           trading_date date        NOT NULL,
           open         numeric,
           high         numeric,
           low          numeric,
           close        numeric,
           volume       bigint      NOT NULL DEFAULT 0,
           trade_count  integer     NOT NULL DEFAULT 0,
           sum_pv       numeric     NOT NULL DEFAULT 0,
           vwap         numeric,
           PRIMARY KEY (symbol, bucket))""",
    """CREATE TABLE IF NOT EXISTS gold.fact_order_flow_1m (
           symbol         text        NOT NULL,
           bucket         timestamptz NOT NULL,
           trading_date   date        NOT NULL,
           buy_volume     bigint      NOT NULL DEFAULT 0,
           sell_volume    bigint      NOT NULL DEFAULT 0,
           unknown_volume bigint      NOT NULL DEFAULT 0,
           PRIMARY KEY (symbol, bucket))""",
    """CREATE TABLE IF NOT EXISTS gold.fact_quote_1m (
           symbol          text        NOT NULL,
           bucket          timestamptz NOT NULL,
           trading_date    date        NOT NULL,
           last_time       timestamptz NOT NULL,
           bid_price       numeric,
           bid_qty         bigint,
           offer_price     numeric,
           offer_qty       bigint,
           mid_price       numeric,
           spread          numeric,
           spread_bps      numeric,
           bid_depth       bigint,
           offer_depth     bigint,
           depth_imbalance numeric,
           PRIMARY KEY (symbol, bucket))""",
    """CREATE TABLE IF NOT EXISTS gold.fact_foreign_flow_1m (
           symbol            text        NOT NULL,
           bucket            timestamptz NOT NULL,
           trading_date      date        NOT NULL,
           investor_type     text        NOT NULL DEFAULT '',
           last_time         timestamptz NOT NULL,
           total_buy_volume  bigint,
           total_buy_amount  bigint,
           total_sell_volume bigint,
           total_sell_amount bigint,
           cum_net_volume    bigint GENERATED ALWAYS AS (total_buy_volume - total_sell_volume) STORED,
           cum_net_amount    bigint GENERATED ALWAYS AS (total_buy_amount - total_sell_amount) STORED,
           order_limit_qty   bigint,
           buy_possible_qty  bigint,
           PRIMARY KEY (symbol, bucket, investor_type))""",
]

HYPERTABLES = ("gold.fact_candle_1m", "gold.fact_order_flow_1m",
               "gold.fact_quote_1m", "gold.fact_foreign_flow_1m")

CAGG_FRAMES = {"5m": "5 minutes", "15m": "15 minutes"}
FLOW_FRAMES = {"5m": "5 minutes", "15m": "15 minutes", "1h": "1 hour"}


def _cagg_ddl(name, interval):
    # Phải chạy NGOÀI transaction. materialized_only = false -> vẫn real-time.
    # Khung 5m/15m/1h căn theo UTC trùng khớp giờ VN vì VN lệch đúng 7 giờ nguyên (không DST).
    return f"""CREATE MATERIALIZED VIEW IF NOT EXISTS gold.cagg_candle_{name}
        WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
        SELECT symbol, time_bucket('{interval}', bucket) AS bucket,
               min(trading_date) AS trading_date,
               first(open, bucket) AS open, max(high) AS high, min(low) AS low,
               last(close, bucket) AS close, sum(volume) AS volume,
               sum(trade_count) AS trade_count,
               round(sum(sum_pv) / nullif(sum(volume), 0), 3) AS vwap
        FROM gold.fact_candle_1m
        GROUP BY symbol, time_bucket('{interval}', bucket)
        WITH NO DATA"""


def _cagg_policy(name):
    return f"""SELECT add_continuous_aggregate_policy('gold.cagg_candle_{name}',
        start_offset => INTERVAL '1 day', end_offset => INTERVAL '1 minute',
        schedule_interval => INTERVAL '1 minute', if_not_exists => TRUE)"""


def _candle_view(name, group_expr, bucket_expr):
    return f"""CREATE OR REPLACE VIEW gold.v_candle_{name} AS
        SELECT symbol, {bucket_expr} AS bucket, min(trading_date) AS trading_date,
               first(open, bucket) AS open, max(high) AS high, min(low) AS low,
               last(close, bucket) AS close, sum(volume) AS volume,
               sum(trade_count) AS trade_count,
               round(sum(sum_pv) / nullif(sum(volume), 0), 3) AS vwap
        FROM gold.fact_candle_1m
        GROUP BY symbol, {group_expr}"""


def _flow_view(name, group_expr, bucket_expr):
    """Order flow theo khung `name`: gộp buy/sell/unknown rồi tính
    delta = buy - sell và cvd = tổng lũy kế delta, reset theo ngày giao dịch.
    Cửa sổ tính trên cả ngày, nên lọc bucket (vd $__timeFilter) vẫn cho CVD đúng;
    hãy luôn lọc thêm symbol và trading_date để Postgres đẩy điều kiện xuống trước cửa sổ."""
    return f"""CREATE OR REPLACE VIEW gold.v_order_flow_{name} AS
        WITH b AS (
            SELECT symbol, {bucket_expr} AS bucket, min(trading_date) AS trading_date,
                   sum(buy_volume)::bigint AS buy_volume,
                   sum(sell_volume)::bigint AS sell_volume,
                   sum(unknown_volume)::bigint AS unknown_volume
            FROM gold.fact_order_flow_1m
            GROUP BY symbol, {group_expr})
        SELECT symbol, bucket, trading_date, buy_volume, sell_volume, unknown_volume,
               buy_volume - sell_volume AS delta,
               sum(buy_volume - sell_volume) OVER (
                   PARTITION BY symbol, trading_date ORDER BY bucket)::bigint AS cvd
        FROM b"""


def _symbol_view(name):
    # ma5 / ma15: trung bình trượt 5 và 15 nến của khung `name` (cần đủ số nến mới có giá trị).
    return f"""CREATE OR REPLACE VIEW gold.v_symbol_{name} AS
        SELECT symbol, bucket, trading_date, close, volume, vwap,
               CASE WHEN count(*) OVER w5  = 5  THEN round(avg(close) OVER w5, 3)  END AS ma5,
               CASE WHEN count(*) OVER w15 = 15 THEN round(avg(close) OVER w15, 3) END AS ma15
        FROM (SELECT c.symbol, c.bucket, c.trading_date, c.close, c.volume, c.vwap
              FROM gold.cagg_candle_{name} c
              JOIN gold.dim_symbol d ON d.symbol = c.symbol
              WHERE d.{SYMBOL_BASKET}) b
        WINDOW w5  AS (PARTITION BY symbol ORDER BY bucket ROWS 4 PRECEDING),
               w15 AS (PARTITION BY symbol ORDER BY bucket ROWS 14 PRECEDING)"""


def _views():
    views = [_flow_view("1m", "bucket", "bucket")]
    for name, interval in FLOW_FRAMES.items():
        expr = f"time_bucket('{interval}', bucket)"
        views.append(_flow_view(name, expr, expr))
    views += [_candle_view("1h", "time_bucket('1 hour', bucket)", "time_bucket('1 hour', bucket)"),
              _candle_view("1d", "trading_date", DAY_TS),
              _flow_view("1d", "trading_date", DAY_TS)]
    views += [_symbol_view(name) for name in CAGG_FRAMES]
    views += [
        """CREATE OR REPLACE VIEW gold.v_latest_candle AS
           SELECT DISTINCT ON (symbol) * FROM gold.fact_candle_1m
           ORDER BY symbol, bucket DESC""",
        """CREATE OR REPLACE VIEW gold.v_latest_quote AS
           SELECT DISTINCT ON (symbol) * FROM gold.fact_quote_1m
           ORDER BY symbol, bucket DESC""",
        """CREATE OR REPLACE VIEW gold.v_candle_1m_ta AS
           SELECT symbol, bucket, trading_date, close, volume, vwap,
                  sum(sum_pv) OVER s / nullif(sum(volume) OVER s, 0) AS session_vwap
           FROM gold.fact_candle_1m
           WINDOW s AS (PARTITION BY symbol, trading_date ORDER BY bucket)""",
        # Số liệu ngoại là LŨY KẾ trong phiên: lấy giá trị cuối của phút rồi LAG để ra lượng từng phút.
        """CREATE OR REPLACE VIEW gold.v_foreign_flow_1m AS
           SELECT symbol, bucket, trading_date, investor_type,
                  total_buy_volume  - coalesce(lag(total_buy_volume)  OVER w, 0) AS buy_volume,
                  total_sell_volume - coalesce(lag(total_sell_volume) OVER w, 0) AS sell_volume,
                  total_buy_amount  - coalesce(lag(total_buy_amount)  OVER w, 0) AS buy_amount,
                  total_sell_amount - coalesce(lag(total_sell_amount) OVER w, 0) AS sell_amount,
                  cum_net_volume - coalesce(lag(cum_net_volume) OVER w, 0) AS net_volume,
                  cum_net_amount - coalesce(lag(cum_net_amount) OVER w, 0) AS net_amount,
                  cum_net_volume, cum_net_amount, buy_possible_qty
           FROM gold.fact_foreign_flow_1m
           WINDOW w AS (PARTITION BY symbol, investor_type, trading_date ORDER BY bucket)""",
        """CREATE OR REPLACE VIEW gold.v_foreign_flow_1d AS
           SELECT symbol, trading_date, investor_type,
                  max(total_buy_volume) AS buy_volume, max(total_sell_volume) AS sell_volume,
                  max(total_buy_amount) AS buy_amount, max(total_sell_amount) AS sell_amount,
                  max(total_buy_volume) - max(total_sell_volume) AS net_volume,
                  max(total_buy_amount) - max(total_sell_amount) AS net_amount
           FROM gold.fact_foreign_flow_1m
           GROUP BY symbol, trading_date, investor_type""",
    ]
    return views


def create_gold(conn):
    conn.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
    with conn.transaction():
        conn.execute("CREATE SCHEMA IF NOT EXISTS gold")
        for ddl in TABLES:
            conn.execute(ddl)
    for table in HYPERTABLES:
        conn.execute("SELECT create_hypertable(%s::regclass, 'bucket', "
                     "if_not_exists => TRUE, migrate_data => TRUE)", (table,))
    for name, interval in CAGG_FRAMES.items():
        conn.execute(_cagg_ddl(name, interval))
        conn.execute(_cagg_policy(name))
    with conn.transaction():
        for ddl in _views():
            # View không chứa dữ liệu nên drop rồi tạo lại: CREATE OR REPLACE không cho đổi tập cột.
            view_name = re.search(r"VIEW (gold\.\w+)", ddl).group(1)
            conn.execute(f"DROP VIEW IF EXISTS {view_name}")
            conn.execute(ddl)