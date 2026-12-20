"""Dựng lại gold.fact_candle_1m và gold.fact_order_flow_1m từ silver.trade.

Vì sao không replay Kafka: CandleBuilder dùng một watermark chung cho mọi mã và bỏ trade đến muộn
hơn ~70 giây. Khi replay nhanh, các partition chạy lệch nhau nên nhiều trade bị coi là muộn.
Ở đây trade được đọc theo thứ tự thời gian toàn cục nên không có trade muộn.

Cách dùng (từ thư mục gốc repo, archiver đã dừng):
    python tools/backfill_gold.py --from 2026-12-01 [--to 2026-12-18]

Lưu ý: xóa Gold từ ngày --from trở đi rồi dựng lại, nên các ngày sau --from cũng được dựng lại.
"""
import argparse
import logging
import sys
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dotenv import load_dotenv

load_dotenv()
from rdbms import connect
from rdbms.gold_layer import CandleBuilder

log = logging.getLogger("dnse.backfill")
VN = ZoneInfo("Asia/Ho_Chi_Minh")
BATCH = 20_000

DATES_SQL = "SELECT DISTINCT trading_date FROM silver.trade WHERE trading_date BETWEEN %s AND %s ORDER BY 1"
TRADES_SQL = """
    SELECT symbol, time, price, volume FROM silver.trade
    WHERE trading_date = %s
    ORDER BY time, sequence_number, kafka_partition, kafka_offset
"""


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    parser.add_argument("--to", dest="end", type=date.fromisoformat,
                        default=datetime.now(VN).date())
    args = parser.parse_args()

    conn = connect()
    # Xóa từ ngày bắt đầu trở đi: nếu không, watermark nạp từ các ngày sau sẽ làm mọi trade bị coi là muộn.
    conn.execute("DELETE FROM gold.fact_candle_1m WHERE trading_date >= %s", (args.start,))
    conn.execute("DELETE FROM gold.fact_order_flow_1m WHERE trading_date >= %s", (args.start,))
    builder = CandleBuilder(conn)

    days = [r[0] for r in conn.execute(DATES_SQL, (args.start, args.end))]
    log.info("Dựng lại %d ngày: %s", len(days), ", ".join(map(str, days)))
    for day in days:
        count = 0
        with conn.transaction():                       # một ngày một transaction (cursor có tên cần transaction)
            with conn.cursor(name="backfill_trades") as cursor:
                cursor.execute(TRADES_SQL, (day,))
                for symbol, moment, price, volume in cursor:
                    builder.add({"symbol": symbol, "time": moment.isoformat(),
                                 "price": price, "volume": volume})
                    count += 1
                    if count % BATCH == 0:
                        builder.write(conn)
                        builder.done()
            builder.write(conn)
            builder.done()
        log.info("%s: %d trade, trade muộn bị bỏ (cộng dồn): %d", day, count, builder.late_trade_count)
    conn.close()


if __name__ == "__main__":
    main()