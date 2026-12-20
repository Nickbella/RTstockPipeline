from datetime import datetime, time, timedelta
from zoneinfo import ZoneInfo

VN = ZoneInfo("Asia/Ho_Chi_Minh")
GRACE = timedelta(seconds=10)
ONE_MINUTE = timedelta(minutes=1)

CANDLE_SQL = """
INSERT INTO gold.fact_candle_1m (symbol, bucket, trading_date, open, high, low, close,
                                 volume, trade_count, sum_pv, vwap)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (symbol, bucket) DO UPDATE SET
    open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close,
    volume = EXCLUDED.volume, trade_count = EXCLUDED.trade_count,
    sum_pv = EXCLUDED.sum_pv, vwap = EXCLUDED.vwap
"""

FLOW_SQL = """
INSERT INTO gold.fact_order_flow_1m (symbol, bucket, trading_date, buy_volume, sell_volume,
                                     unknown_volume)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (symbol, bucket) DO UPDATE SET
    buy_volume = EXCLUDED.buy_volume, sell_volume = EXCLUDED.sell_volume,
    unknown_volume = EXCLUDED.unknown_volume
"""

# Chỉ số trong list của mỗi nến
OPEN, HIGH, LOW, CLOSE, VOLUME, TRADE_COUNT, SUM_PV, BUY, SELL, UNKNOWN = range(10)


def is_continuous(moment):
    """Giờ khớp lệnh liên tục (không tính ATO, nghỉ trưa, ATC). Chưa xử lý ngày lễ.
    `moment` phải là datetime giờ VN."""
    t = moment.time()
    in_morning = time(9, 15) <= t < time(11, 30)
    in_afternoon = time(13, 0) <= t < time(14, 30)
    return moment.weekday() < 5 and (in_morning or in_afternoon)


class CandleBuilder:
    """Dựng nến 1 phút và phân loại khối lượng mua/bán chủ động/không xác định.

    Delta và CVD KHÔNG tính ở đây: chúng là chỉ số suy ra từ buy/sell nên nằm trong view
    gold.v_order_flow_* (xem gold_schema.py). Nhờ vậy khi một nến đổi, chỉ ghi lại đúng nến đó
    và CVD không phụ thuộc trạng thái trong RAM sau khi khởi động lại.

    Mọi datetime bên trong lớp là giờ VN có múi giờ (aware). DB lưu UTC (timestamptz)
    nên dữ liệu đọc về được đổi sang VN ngay để .date(), .weekday(), is_continuous() đúng.
    """

    def __init__(self, connection):
        # {(symbol, bucket): [open, high, low, close, volume, trade_count, sum_pv,
        #                     buy_volume, sell_volume, unknown_volume]}
        self.candles = {}
        self.last = {}   # {symbol: (giá khớp trước, chiều khớp trước)} cho tick rule
        self.changed_keys = set()
        self.watermark = None
        self.late_trade_count = 0

        max_bucket = connection.execute("SELECT max(bucket) FROM gold.fact_candle_1m").fetchone()[0]
        if max_bucket is None:
            return
        threshold = max_bucket.astimezone(VN) - timedelta(minutes=2)

        query = """
            SELECT c.symbol, c.bucket, c.open, c.high, c.low, c.close, c.volume, c.trade_count,
                   c.sum_pv, f.buy_volume, f.sell_volume, f.unknown_volume
            FROM gold.fact_candle_1m c
            JOIN gold.fact_order_flow_1m f USING (symbol, bucket)
            WHERE c.bucket >= %s
        """
        for symbol, bucket, *values in connection.execute(query, (threshold,)):
            bucket = bucket.astimezone(VN)
            self.candles[(symbol, bucket)] = [float(v) for v in values]
            if self.watermark is None or bucket > self.watermark:
                self.watermark = bucket

        # Khởi động lại: tick rule cần giá khớp trước, lấy từ giá đóng cửa nến gần nhất mỗi mã.
        # Chiều khớp trước không được lưu nên bắt đầu là None (giao dịch bằng giá sẽ vào unknown).
        for symbol, close in connection.execute(
                "SELECT DISTINCT ON (symbol) symbol, close FROM gold.fact_candle_1m "
                "ORDER BY symbol, bucket DESC"):
            if close is not None:
                self.last[symbol] = (float(close), None)

    def classify(self, symbol, trade_time, price, side_field):
        """'buy' | 'sell' | None. Ưu tiên chiều do sàn gửi, nếu không thì tick rule.
        ATO/ATC là khớp định kỳ, không có bên chủ động -> None (vào unknown_volume)."""
        last_price, last_side = self.last.get(symbol, (None, None))
        side = None
        if is_continuous(trade_time):
            if side_field in ("buy", "sell"):
                side = side_field
            elif last_price is not None:
                if price > last_price:
                    side = "buy"
                elif price < last_price:
                    side = "sell"
                else:
                    side = last_side            # bằng giá trước: giữ chiều cũ
        self.last[symbol] = (price, side or last_side)
        return side

    def add(self, row):
        """Cần gọi theo thứ tự thời gian của từng mã để tick rule đúng.
        row["time"] là chuỗi ISO có offset (UTC)."""
        symbol = row["symbol"]
        trade_time = datetime.fromisoformat(row["time"]).astimezone(VN)
        price = float(row["price"])
        volume = int(row["volume"])

        bucket = trade_time.replace(second=0, microsecond=0)
        key = (symbol, bucket)

        if self.watermark is None or trade_time > self.watermark:
            self.watermark = trade_time

        if key not in self.candles:
            candle_deadline = bucket + ONE_MINUTE + GRACE
            if candle_deadline < self.watermark:
                self.late_trade_count += 1
                return
            self.candles[key] = [price, price, price, price, 0, 0, 0.0, 0, 0, 0]

        side = self.classify(symbol, trade_time, price, row.get("side"))

        candle = self.candles[key]
        candle[HIGH] = max(candle[HIGH], price)
        candle[LOW] = min(candle[LOW], price)
        candle[CLOSE] = price
        candle[VOLUME] += volume
        candle[TRADE_COUNT] += 1
        candle[SUM_PV] += price * volume
        candle[BUY if side == "buy" else SELL if side == "sell" else UNKNOWN] += volume

        self.changed_keys.add(key)

    def write(self, connection):
        """Ghi đúng các nến đã đổi (bucket là datetime +07:00, psycopg gửi đúng thời điểm vào timestamptz)."""
        if not self.changed_keys:
            return

        candle_rows, flow_rows = [], []
        for symbol, bucket in self.changed_keys:
            (open_p, high_p, low_p, close_p, volume, trade_count, sum_pv,
             buy_volume, sell_volume, unknown_volume) = self.candles[(symbol, bucket)]
            vwap = round(sum_pv / volume, 3) if volume else None
            candle_rows.append((symbol, bucket, bucket.date(), open_p, high_p, low_p, close_p,
                                int(volume), int(trade_count), round(sum_pv, 3), vwap))
            flow_rows.append((symbol, bucket, bucket.date(), int(buy_volume), int(sell_volume),
                              int(unknown_volume)))

        with connection.cursor() as cursor:
            cursor.executemany(CANDLE_SQL, candle_rows)
            cursor.executemany(FLOW_SQL, flow_rows)

    def done(self):
        """Gọi sau khi DB đã commit: xóa cờ thay đổi và giải phóng các nến đã quá hạn ân hạn."""
        self.changed_keys.clear()
        if self.watermark is None:
            return
        expired_limit = self.watermark - GRACE - ONE_MINUTE
        for key in [k for k in self.candles if k[1] < expired_limit]:
            del self.candles[key]