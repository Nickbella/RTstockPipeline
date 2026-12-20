import json
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

VN = ZoneInfo("Asia/Ho_Chi_Minh")
CONFIG = json.loads((Path(__file__).resolve().parent.parent / "config" / "schema.json").read_text(encoding="utf-8"))
KEYS, REQUIRED = CONFIG["keys"], CONFIG["required"]
CASTS = {"float": float, "int": lambda x: int(round(float(x))), "str": str}
FIELDS = {topic: {name: (field, CASTS[cast], sql) for name, (field, cast, sql) in cols.items()}
          for topic, cols in CONFIG["fields"].items()}

TRADE_SHARE_FACTOR = 10
TRADE_VOLUME_COLUMNS = ("volume", "cumulative_volume")


def pick(record, name):
    return next((record[k] for k in KEYS[name] if record.get(k) is not None), None)


def clean(value):
    """Bỏ None, chuỗi rỗng, NaN; đệ quy qua dict/list."""
    if isinstance(value, dict):
        return {k: v for k, x in value.items() if (v := clean(x)) is not None}
    if isinstance(value, list):
        return [v for x in value if (v := clean(x)) is not None]
    if value is None or value == "" or value != value:
        return None
    return value.strip() if isinstance(value, str) else value


def parse_utc(text):
    """Chuỗi ISO -> datetime UTC có múi giờ. Chuỗi không ghi offset được coi là UTC
    (các trường thời gian của raw đều là UTC), không phụ thuộc múi giờ của máy chạy."""
    if not text:
        return None
    moment = datetime.fromisoformat(text)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def to_iso(moment):
    """datetime có múi giờ -> chuỗi ISO kèm offset (+00:00), để lưu vào cột timestamptz."""
    return moment.isoformat() if moment else None


def normalize(record):
    """Bản ghi thô -> dict sạch, hoặc None nếu không dùng được.

    Quy ước thời gian: mọi thời điểm lưu UTC thực (timestamptz);
    trading_date là ngày giao dịch tính theo giờ VN.
    """
    payload = clean(pick(record, "payload") or {})
    topic = pick(record, "topic")
    symbol = str(pick(record, "ma") or payload.get("symbol") or "").upper()
    event_time, receive_time, sdk_time = (parse_utc(pick(record, k)) for k in ("san", "nhan", "sdk"))
    time = event_time or receive_time
    if not symbol or not time:
        return None
    row = {"topic": topic, "symbol": symbol,
           "time": to_iso(time),
           "trading_date": time.astimezone(VN).date().isoformat(),
           "time_source": "exchange" if event_time else "collector",
           "received_time": to_iso(receive_time),
           "sdk_time": to_iso(sdk_time),
           "sequence_number": pick(record, "stt")}
    if topic not in FIELDS:                               # chưa có mẫu: giữ payload đã làm sạch
        row["data"] = payload
        return clean(row)
    for name, (field, cast, _) in FIELDS[topic].items():
        try:
            row[name] = cast(payload[field]) if field in payload else None
        except (TypeError, ValueError):
            row[name] = None
    if any(row.get(f) is None for f in REQUIRED[topic]):
        return None
    if topic == "trade":
        if row["price"] <= 0 or row["volume"] <= 0:
            return None
        for column in TRADE_VOLUME_COLUMNS:               # quy đổi đơn vị 10 cổ phiếu -> cổ phiếu
            if row.get(column) is not None:
                row[column] *= TRADE_SHARE_FACTOR
    return clean(row)