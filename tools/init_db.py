import argparse
from datetime import date

from dotenv import load_dotenv

load_dotenv()
from rdbms.gold_layer import create_gold
from rdbms.gold_layer.dimensions import load_calendar, load_dim_symbol
from rdbms import connect, create_tables

LEGACY_TABLES = ("trade", "ohlc_1_minute", "quote", "foreign_trading", "expected_price",
                 "error_records", "candles_1m")

parser = argparse.ArgumentParser()
parser.add_argument("--drop-legacy", action="store_true", help="XÓA các bảng cũ ở schema public")
parser.add_argument("--calendar-until", type=int, default=date.today().year + 1,
                    help="Năm cuối của dim_trading_calendar")
args = parser.parse_args()

conn = connect()
if args.drop_legacy:
    for name in LEGACY_TABLES:
        conn.execute(f"DROP TABLE IF EXISTS public.{name} CASCADE")
create_tables(conn)
create_gold(conn)
print("dim_symbol:", load_dim_symbol(conn), "mã")
print("dim_trading_calendar:", load_calendar(conn, date(date.today().year, 1, 1),
                                             date(args.calendar_until, 12, 31)), "ngày")
conn.close()