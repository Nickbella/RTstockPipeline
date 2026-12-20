"""Đối soát Silver và Gold theo ngày giao dịch Việt Nam."""
import argparse
import os
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation

import psycopg
from psycopg.rows import dict_row

from consumer.normalizer import VN

# Only internal table/column names are interpolated. User filters are bound.
DAY = "time >= %(start)s AND time < %(end)s AND (%(symbol)s::text IS NULL OR symbol = %(symbol)s)"
BUCKET = DAY.replace("time", "bucket")
OHLCV = ("open", "high", "low", "close", "volume")

CANDLES = f"""
WITH source AS (
    SELECT DISTINCT ON (symbol, date_trunc('minute', time))
           symbol, date_trunc('minute', time) AS bucket, open, high, low, close, volume
    FROM silver.ohlc_1_minute WHERE {DAY}
    ORDER BY symbol, date_trunc('minute', time), last_updated DESC NULLS LAST,
             received_time DESC NULLS LAST, kafka_partition DESC, kafka_offset DESC
), candles AS (
    SELECT * FROM gold.fact_candle_1m WHERE {BUCKET}
), flow AS (
    SELECT * FROM gold.fact_order_flow_1m WHERE {BUCKET}
), indicators AS (
    SELECT * FROM gold.v_order_flow_1m WHERE {BUCKET} AND trading_date = %(day)s
)
SELECT symbol, bucket, s.symbol IS NOT NULL AS has_source,
       c.symbol IS NOT NULL AS has_gold, s.open, s.high, s.low, s.close, s.volume,
       c.open AS g_open, c.high AS g_high, c.low AS g_low, c.close AS g_close,
       c.volume AS g_volume, f.buy_volume, f.sell_volume, f.unknown_volume, i.delta, i.cvd
FROM source s FULL JOIN candles c USING(symbol,bucket)
FULL JOIN flow f USING(symbol,bucket)
FULL JOIN indicators i USING(symbol,bucket)
ORDER BY symbol, bucket
"""

FOREIGN = f"""
WITH raw AS (
    SELECT symbol, date_trunc('minute', time) AS bucket, time, data,
           coalesce(data->>'foreignInvestorTypeCode', data->>'investorType', data->>'investor_type', '') AS investor_type,
           received_time, kafka_partition, kafka_offset
    FROM silver.foreign_trading WHERE {DAY}
), source AS (
    SELECT DISTINCT ON (symbol, investor_type, bucket) * FROM raw
    ORDER BY symbol, investor_type, bucket, time DESC, received_time DESC NULLS LAST,
             kafka_partition DESC, kafka_offset DESC
), snapshots AS (
    SELECT * FROM gold.fact_foreign_flow_1m WHERE {BUCKET}
), changes AS (
    SELECT * FROM gold.v_foreign_flow_1m WHERE {BUCKET} AND trading_date = %(day)s
)
SELECT symbol, bucket, investor_type, s.time, s.data, g.last_time,
       g.total_buy_volume, g.total_sell_volume, g.total_buy_amount, g.total_sell_amount,
       v.buy_volume, v.sell_volume, v.buy_amount, v.sell_amount, v.net_volume, v.net_amount
FROM source s FULL JOIN snapshots g USING(symbol, bucket, investor_type)
FULL JOIN changes v USING(symbol, bucket, investor_type)
ORDER BY symbol, investor_type, bucket
"""


class Report:
    def __init__(self):
        self.errors = Counter()
        self.samples = defaultdict(list)
        self.symbols = Counter()
        self.maximum = defaultdict(dict)

    def issue(self, reason, row, detail=""):
        self.errors[reason] += 1
        self.symbols[row["symbol"]] += 1
        if len(self.samples[reason]) < 3:
            self.samples[reason].append(f"{row['symbol']} {row['bucket'].astimezone(VN)} {detail}")

    def candles(self, rows):
        cvd = Counter()
        total = matched = 0
        for row in rows:
            total += 1
            symbol = row["symbol"]
            if not row["has_gold"]:
                self.issue("missing_gold", row)
            elif not row["has_source"]:
                self.issue("missing_dnse", row)
            else:
                exact = True
                for field in OHLCV:
                    source, gold = row[field], row["g_" + field]
                    if source is None or gold is None or source != gold:
                        exact = False
                        self.issue(field, row, f"DNSE={source} Gold={gold}")
                        if source is not None and gold is not None:
                            diff = abs(gold - source)
                            stats = self.maximum[field]
                            stats["abs"] = max(stats.get("abs", 0), diff)
                            if source:
                                pct = Decimal(diff) * 100 / abs(source)
                                stats["pct"] = max(stats.get("pct", 0), round(pct, 6))
                matched += exact
            buy, sell, unknown = row["buy_volume"], row["sell_volume"], row["unknown_volume"]
            if buy is None:
                if row["has_gold"]:
                    self.issue("missing_flow", row)
                continue
            if min(buy, sell, unknown) < 0 or buy + sell + unknown != row["g_volume"]:
                self.issue("volume_balance", row)
            delta = buy - sell
            cvd[symbol] += delta
            if delta != row["delta"]:
                self.issue("delta", row, f"expected={delta} actual={row['delta']}")
            if cvd[symbol] != row["cvd"]:
                self.issue("cvd", row, f"expected={cvd[symbol]} actual={row['cvd']}")
        if not total:
            self.errors["no_candles"] += 1
        print(f"OHLCV {matched}/{total} ({matched / total:.2%})" if total else "OHLCV 0/0")
        for field, values in self.maximum.items():
            print(field, "max_abs", values["abs"], "max_pct", values.get("pct", "N/A"))

    def foreign(self, rows):
        previous = {}
        count = 0
        for row in rows:
            count += 1
            key = row["symbol"], row["investor_type"]
            before = previous.get(key)
            previous[key] = row
            if row["time"] is None or row["last_time"] is None:
                self.issue("foreign_missing_gold" if row["time"] else "foreign_missing_silver",
                           row, key[1])
                continue
            if row["time"] != row["last_time"]:
                self.issue("foreign_last_time", row, key[1])
            if not before and row["bucket"].astimezone(VN).time() > time(9, 15):
                self.issue("foreign_late_start", row, key[1])
            if before and row["bucket"] - before["bucket"] > timedelta(minutes=1):
                self.issue("foreign_gap", row, f"previous={before['bucket'].astimezone(VN)}")
            data = row["data"] or {}
            for unit in ("volume", "amount"):
                for side in ("buy", "sell"):
                    field = f"{side}_{unit}"
                    name = "total_" + field
                    camel = "total" + side.title() + unit.title()
                    value = row[name]
                    try:
                        source = "total" + side.title() + "TradedAmount" if unit == "amount" else camel
                        expected = Decimal(str(data.get(source, data.get(camel, data.get(name)))))
                    except InvalidOperation:
                        self.issue("foreign_unmapped_" + name, row, key[1])
                    else:
                        if value != expected:
                            self.issue(name, row, f"Silver={expected} Gold={value}")
                    if value is None:
                        self.issue("foreign_null_" + name, row)
                        continue
                    base = before[name] if before else 0
                    if base is not None and value - base != row[field]:
                        self.issue("foreign_delta_" + field, row)
                buy, sell = row["buy_" + unit], row["sell_" + unit]
                if None not in (buy, sell) and buy - sell != row["net_" + unit]:
                    self.issue("foreign_net_" + unit, row)
        print("Foreign buckets", count)
        if not count:
            self.errors["no_foreign"] += 1


SILVER_FIELDS = "symbol time trading_date time_source received_time"
GOLD_FIELDS = "symbol bucket trading_date"
REQUIRED = {
    "silver.trade": SILVER_FIELDS,
    "silver.ohlc_1_minute": SILVER_FIELDS + " open high low close volume last_updated kafka_partition kafka_offset",
    "silver.foreign_trading": SILVER_FIELDS + " data kafka_partition kafka_offset",
    "gold.fact_candle_1m": GOLD_FIELDS + " open high low close volume",
    "gold.fact_order_flow_1m": GOLD_FIELDS + " buy_volume sell_volume unknown_volume",
    "gold.v_order_flow_1m": GOLD_FIELDS + " delta cvd",
    "gold.fact_foreign_flow_1m": GOLD_FIELDS + " investor_type last_time total_buy_volume total_sell_volume"
                                             " total_buy_amount total_sell_amount",
    "gold.v_foreign_flow_1m": GOLD_FIELDS + " investor_type buy_volume sell_volume buy_amount sell_amount"
                                          " net_volume net_amount",
}


def inspect_schema(conn, verbose):
    identity = conn.execute("""
        SELECT current_database() AS database, current_user AS role,
               inet_server_addr()::text AS server, inet_server_port() AS port
    """).fetchone()
    print("PostgreSQL", identity)
    columns = defaultdict(dict)
    for row in conn.execute("""
        SELECT table_schema, table_name, column_name, data_type
        FROM information_schema.columns WHERE table_schema IN ('silver','gold')
        ORDER BY table_schema, table_name, ordinal_position
    """):
        table = row["table_schema"] + "." + row["table_name"]
        columns[table][row["column_name"]] = row["data_type"]

    incompatible = False
    warnings = 0
    for table, fields in REQUIRED.items():
        actual = columns.get(table)
        if not actual:
            print("Không thấy bảng/view hoặc thiếu quyền:", table)
            incompatible = True
            continue
        missing = set(fields.split()) - actual.keys()
        if missing:
            print(table, "thiếu cột:", ", ".join(sorted(missing)))
            incompatible = True
        if verbose or missing:
            print(table, ", ".join(f"{key} ({kind})" for key, kind in actual.items()))
    for table, fields in columns.items():
        for field in ("time", "bucket", "received_time", "sdk_time", "last_time", "updated_at"):
            if field in fields and fields[field] != "timestamp with time zone":
                warnings += 1
                if table in REQUIRED and field in REQUIRED[table].split():
                    print(f"{table}.{field} cần timestamptz, hiện là {fields[field]}")
                    incompatible = True
    if warnings:
        print("Số cột thời gian khác timestamptz trong Silver/Gold:", warnings)
    if incompatible:
        print("Tạm dừng đối soát. Kiểm tra kết nối, quyền đọc và phiên bản schema.")
        return 2
    return int(bool(warnings))


def validate(conn, day, symbol):
    schema_status = inspect_schema(conn, verbose=day is None)
    if day is None or schema_status == 2:
        return schema_status
    start = datetime.combine(day, time.min, VN)
    params = dict(start=start, end=start + timedelta(days=1), day=day, symbol=symbol)
    report = Report()
    if schema_status:
        report.errors["timestamp_type"] += 1

    for table in ("silver.trade", "silver.ohlc_1_minute", "silver.foreign_trading",
                  "gold.fact_candle_1m", "gold.fact_order_flow_1m", "gold.fact_foreign_flow_1m"):
        silver = table.startswith("silver.")
        moment = "time" if silver else "bucket"
        checks = {"wrong_date": f"trading_date IS DISTINCT FROM ({moment} AT TIME ZONE 'Asia/Ho_Chi_Minh')::date"}
        if silver:
            checks["fallback"] = "time_source IS DISTINCT FROM 'exchange'"
            checks["offset_7h"] = "abs(extract(epoch FROM received_time - time)) BETWEEN 24900 AND 25500"
        else:
            checks["unaligned"] = "date_trunc('minute', bucket) <> bucket"
        if table == "silver.trade":
            checks["received_after_grace"] = "received_time > date_trunc('minute', time) + interval '70 seconds'"
        metrics = ", ".join(f"count(*) FILTER (WHERE {expr}) AS {key}" for key, expr in checks.items())
        result = conn.execute(f"SELECT count(*) AS n, {metrics} FROM {table} WHERE {DAY if silver else BUCKET}",
                              params).fetchone()
        print(table, result)
        for key, value in result.items():
            if key != "n" and value:
                report.errors[f"{table}.{key}"] += value
        if not result["n"]:
            report.errors[table + ".empty"] += 1
    for name, query, check in (("candles", CANDLES, report.candles), ("foreign", FOREIGN, report.foreign)):
        with conn.cursor(name) as cursor:
            cursor.execute(query, params)
            check(cursor)
    for reason, count in report.errors.most_common():
        print(f"{reason}={count}", *report.samples[reason], sep="\n  ")
    print("Top symbols (issues)", report.symbols.most_common(10))
    return int(bool(report.errors))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--date", type=date.fromisoformat)
    mode.add_argument("--schema-only", action="store_true", help="Chỉ in kết nối và cấu trúc bảng/view")
    parser.add_argument("--symbol", type=str.upper)
    args = parser.parse_args()
    if not os.getenv("DATABASE_URL"):
        parser.error("Thiếu DATABASE_URL")
    try:
        with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row, connect_timeout=10) as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            conn.execute("SET LOCAL TIME ZONE 'UTC'")
            return validate(conn, args.date, args.symbol)
    except psycopg.Error as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
