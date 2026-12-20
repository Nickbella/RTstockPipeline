import logging
from datetime import datetime
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

log = logging.getLogger(__name__)
BIGINT_MAX = 2**63 - 1

VN = ZoneInfo("Asia/Ho_Chi_Minh")

QUOTE_SQL = """
INSERT INTO gold.fact_quote_1m (symbol, bucket, trading_date, last_time, bid_price, bid_qty,
    offer_price, offer_qty, mid_price, spread, spread_bps, bid_depth, offer_depth, depth_imbalance)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (symbol, bucket) DO UPDATE SET
    last_time = EXCLUDED.last_time, bid_price = EXCLUDED.bid_price, bid_qty = EXCLUDED.bid_qty,
    offer_price = EXCLUDED.offer_price, offer_qty = EXCLUDED.offer_qty, mid_price = EXCLUDED.mid_price,
    spread = EXCLUDED.spread, spread_bps = EXCLUDED.spread_bps, bid_depth = EXCLUDED.bid_depth,
    offer_depth = EXCLUDED.offer_depth, depth_imbalance = EXCLUDED.depth_imbalance
WHERE gold.fact_quote_1m.last_time <= EXCLUDED.last_time
"""

FOREIGN_SQL = """
INSERT INTO gold.fact_foreign_flow_1m (symbol, bucket, trading_date, investor_type, last_time,
    total_buy_volume, total_buy_amount, total_sell_volume, total_sell_amount,
    order_limit_qty, buy_possible_qty)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (symbol, bucket, investor_type) DO UPDATE SET
    last_time = EXCLUDED.last_time,
    total_buy_volume = EXCLUDED.total_buy_volume, total_buy_amount = EXCLUDED.total_buy_amount,
    total_sell_volume = EXCLUDED.total_sell_volume, total_sell_amount = EXCLUDED.total_sell_amount,
    order_limit_qty = EXCLUDED.order_limit_qty, buy_possible_qty = EXCLUDED.buy_possible_qty
WHERE gold.fact_foreign_flow_1m.last_time <= EXCLUDED.last_time
"""


def _minute(moment):
    return moment.replace(second=0, microsecond=0)


def _to_vn(row):
    """row['time'] là chuỗi ISO UTC -> datetime giờ VN có múi giờ,
    để bucket.date() là ngày giao dịch theo giờ VN."""
    return datetime.fromisoformat(row["time"]).astimezone(VN)


def _latest_per_key(rows, key_of):
    latest = {}
    for row in rows:
        moment = _to_vn(row)
        key = key_of(row, _minute(moment))
        if key not in latest or moment >= latest[key][0]:
            latest[key] = (moment, row)
    return latest.values()


def _quote_values(moment, row):
    bid, offer = row.get("bid_price_1"), row.get("offer_price_1")
    bid_depth = sum(row.get(f"bid_qty_{i}") or 0 for i in (1, 2, 3))
    offer_depth = sum(row.get(f"offer_qty_{i}") or 0 for i in (1, 2, 3))
    both = bid is not None and offer is not None
    mid = (bid + offer) / 2 if both else None
    spread = offer - bid if both else None
    spread_bps = round(spread / mid * 10_000, 2) if both and mid else None
    total = bid_depth + offer_depth
    imbalance = round((bid_depth - offer_depth) / total, 4) if total else None
    bucket = _minute(moment)
    return (row["symbol"], bucket, bucket.date(), moment, bid, row.get("bid_qty_1"),
            offer, row.get("offer_qty_1"), mid, spread, spread_bps,
            bid_depth, offer_depth, imbalance)


def _foreign_number(row, field):
    """Keep the original in Silver and flag unusable integers in Gold."""
    raw = row.get(field)
    if raw is None:
        return None
    # Nonnegative cumulative totals also keep generated buy - sell within bigint.
    lower = 0 if field.startswith("total_") else -2**63
    try:
        value = Decimal(str(raw))
        if value.is_finite() and lower <= value <= BIGINT_MAX and value == value.to_integral_value():
            return int(value)
    except InvalidOperation:
        pass
    log.warning("Gold NULL: symbol=%s time=%s field=%s value=%r",
                row["symbol"], row["time"], field, raw)
    return None


def _foreign_values(moment, row):
    bucket = _minute(moment)
    fields = ("total_buy_volume", "total_buy_amount", "total_sell_volume",
              "total_sell_amount", "order_limit_qty", "buy_possible_qty")
    values = tuple(_foreign_number(row, field) for field in fields)
    return (row["symbol"], bucket, bucket.date(), row.get("investor_type", ""), moment, *values)


def snapshot_fields(row):
    """Map Silver JSONB to Gold, retaining legacy flattened rows and DNSE units."""
    data = row.get("data")
    if not isinstance(data, dict):
        return row
    fields = row.copy()
    if row["topic"] == "foreign_trading":
        investor = data.get("foreignInvestorTypeCode", data.get("investorType", data.get("investor_type")))
        if investor is not None:
            fields["investor_type"] = str(investor)
        for target, source in (
            ("total_buy_volume", "totalBuyVolume"),
            ("total_sell_volume", "totalSellVolume"),
            ("total_buy_amount", "totalBuyTradedAmount"),
            ("total_sell_amount", "totalSellTradedAmount"),
            ("order_limit_qty", "foreignerOrderLimitQuantity"),
            ("buy_possible_qty", "foreignerBuyPossibleQuantity"),
        ):
            value = data.get(source, data.get(target))
            if value is not None:
                fields[target] = value
    else:
        for side in ("bid", "offer"):
            for index, level in enumerate((data.get(side) or [])[:3], 1):
                if not isinstance(level, dict):
                    continue
                if level.get("price") is not None:
                    fields[f"{side}_price_{index}"] = Decimal(str(level["price"]))
                if level.get("quantity") is not None:
                    fields[f"{side}_qty_{index}"] = int(level["quantity"])
    return fields


def write_snapshots(connection, rows):
    quotes = [snapshot_fields(r) for r in rows if r["topic"] == "quote"]
    foreign = [snapshot_fields(r) for r in rows if r["topic"] == "foreign_trading"]
    if not (quotes or foreign):
        return
    with connection.cursor() as cursor:
        if quotes:
            latest = _latest_per_key(quotes, lambda r, minute: (r["symbol"], minute))
            cursor.executemany(QUOTE_SQL, [_quote_values(m, r) for m, r in latest])
        if foreign:
            latest = _latest_per_key(
                foreign, lambda r, minute: (r["symbol"], minute, r.get("investor_type", "")))
            cursor.executemany(FOREIGN_SQL, [_foreign_values(m, r) for m, r in latest])