from datetime import timedelta
from datetime import date
from pathlib import Path


def read_symbols(path):
    text = Path(path).read_text(encoding="utf-8-sig")
    return list(dict.fromkeys(s for line in text.splitlines()
                              for s in line.split("#")[0].replace(",", " ").upper().split()))


def load_dim_symbol(conn, config_dir="config"):
    folder = Path(config_dir)
    hose = read_symbols(folder / "hose_stocks.txt")
    vn30 = set(read_symbols(folder / "vn30.txt"))
    vn100 = set(read_symbols(folder / "vn100.txt"))
    hose_set = set(hose)
    all_symbols = list(dict.fromkeys(hose + sorted(vn30 | vn100)))
    rows = [(s, "HOSE" if s in hose_set else None, s in vn30, s in vn100) for s in all_symbols]
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO gold.dim_symbol (symbol, exchange, in_vn30, in_vn100) VALUES (%s, %s, %s, %s) "
            "ON CONFLICT (symbol) DO UPDATE SET exchange = EXCLUDED.exchange, "
            "in_vn30 = EXCLUDED.in_vn30, in_vn100 = EXCLUDED.in_vn100, updated_at = now()", rows)
    return len(rows)


def load_calendar(conn, start, end, holidays_file="config/holidays.txt"):
    path = Path(holidays_file)
    holidays = set()
    if path.exists():
        holidays = {date.fromisoformat(token) for line in path.read_text(encoding="utf-8-sig").splitlines()
                    if (token := line.split("#")[0].strip())}
    rows, day = [], start
    while day <= end:
        is_holiday = day in holidays
        rows.append((day, day.weekday() < 5 and not is_holiday, "holiday" if is_holiday else None))
        day += timedelta(days=1)
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO gold.dim_trading_calendar (trading_date, is_trading_day, note) VALUES (%s, %s, %s) "
            "ON CONFLICT (trading_date) DO UPDATE SET is_trading_day = EXCLUDED.is_trading_day, "
            "note = EXCLUDED.note", rows)
    return len(rows)