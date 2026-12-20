"""Đối chiếu tính đúng đắn của lớp Gold cho một ngày giao dịch.

    python tools/check_gold.py [--date 2026-12-18] [--no-refresh]

Loại kiểm tra:
  empty : đạt khi không có dòng vi phạm
  zero  : đạt khi mọi số đếm đều bằng 0
  info  : chỉ in ra để đọc (không có ngưỡng đúng/sai tuyệt đối)
"""
import argparse
import sys
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dotenv import load_dotenv

load_dotenv()
from rdbms import connect

VN = ZoneInfo("Asia/Ho_Chi_Minh")
H = "(bucket AT TIME ZONE 'Asia/Ho_Chi_Minh')::time"      # giờ VN của bucket

CHECKS = [
    ("Q1  Silver vs Gold theo phút (khối lượng, số lệnh)", "empty", """
        WITH s AS (SELECT symbol, date_trunc('minute', time) AS bucket,
                          sum(volume) AS vol, count(*) AS n
                   FROM silver.trade WHERE trading_date = %(d)s GROUP BY 1, 2)
        SELECT coalesce(s.symbol, g.symbol) AS symbol, coalesce(s.bucket, g.bucket) AS bucket,
               s.vol AS silver_vol, g.volume AS gold_vol, s.n AS silver_n, g.trade_count AS gold_n
        FROM s FULL JOIN (SELECT * FROM gold.fact_candle_1m WHERE trading_date = %(d)s) g
          ON g.symbol = s.symbol AND g.bucket = s.bucket
        WHERE s.vol IS DISTINCT FROM g.volume OR s.n IS DISTINCT FROM g.trade_count
        ORDER BY 2, 1 LIMIT 20"""),

    ("Q2  Tổng volume ngày so với cumulative_volume của sàn (lệch nhỏ có thể do thỏa thuận)", "info", """
        SELECT t.symbol, t.max_cum, g.vol, t.max_cum - g.vol AS lech
        FROM (SELECT symbol, max(cumulative_volume) AS max_cum
              FROM silver.trade WHERE trading_date = %(d)s GROUP BY 1) t
        JOIN (SELECT symbol, sum(volume) AS vol
              FROM gold.fact_candle_1m WHERE trading_date = %(d)s GROUP BY 1) g USING (symbol)
        WHERE t.max_cum <> g.vol
        ORDER BY abs(t.max_cum - g.vol) DESC LIMIT 15"""),

    ("Q3  Tính hợp lệ của nến (OHLC, VWAP, nến rỗng, ngoài 09:00-15:00 giờ VN)", "zero", f"""
        SELECT
          count(*) FILTER (WHERE low > high OR high < greatest(open, close)
                              OR low > least(open, close))                 AS ohlc_sai,
          count(*) FILTER (WHERE vwap < low OR vwap > high)                AS vwap_ngoai_khoang,
          count(*) FILTER (WHERE volume <= 0 OR trade_count <= 0)          AS nen_rong,
          count(*) FILTER (WHERE {H} < '09:00' OR {H} >= '15:00')          AS ngoai_gio
        FROM gold.fact_candle_1m WHERE trading_date = %(d)s"""),

    ("Q4  buy + sell + unknown = volume", "zero", """
        SELECT count(*) AS sai
        FROM gold.fact_candle_1m c FULL JOIN gold.fact_order_flow_1m f USING (symbol, bucket)
        WHERE coalesce(c.trading_date, f.trading_date) = %(d)s
          AND c.volume IS DISTINCT FROM f.buy_volume + f.sell_volume + f.unknown_volume"""),

    ("Q5  View CVD: CVD cuối ngày = tổng delta, khung 5m khớp khung 1m", "zero", """
        WITH m1 AS (SELECT symbol, sum(delta) AS tong,
                           (array_agg(cvd ORDER BY bucket DESC))[1] AS cvd_cuoi
                    FROM gold.v_order_flow_1m WHERE trading_date = %(d)s GROUP BY symbol),
             m5 AS (SELECT symbol, (array_agg(cvd ORDER BY bucket DESC))[1] AS cvd_cuoi
                    FROM gold.v_order_flow_5m WHERE trading_date = %(d)s GROUP BY symbol)
        SELECT count(*) FILTER (WHERE m1.cvd_cuoi <> m1.tong)       AS cvd_khac_tong_delta,
               count(*) FILTER (WHERE m1.cvd_cuoi <> m5.cvd_cuoi)   AS khung_5m_lech_1m
        FROM m1 JOIN m5 USING (symbol)"""),

    ("Q6  unknown_volume trong giờ khớp liên tục (nên chỉ là giao dịch đầu tiên mỗi mã)", "info", f"""
        SELECT symbol, sum(unknown_volume) AS unk,
               round(100.0 * sum(unknown_volume)
                     / nullif(sum(buy_volume + sell_volume + unknown_volume), 0), 3) AS pct
        FROM gold.fact_order_flow_1m
        WHERE trading_date = %(d)s
          AND (({H} >= '09:15' AND {H} < '11:30') OR ({H} >= '13:00' AND {H} < '14:30'))
        GROUP BY 1 ORDER BY 3 DESC NULLS LAST LIMIT 10"""),

    ("Q7a So với OHLC 1 phút do sàn gửi (cùng mốc phút) - kiểm giá và đơn vị volume", "info", """
        WITH o AS (SELECT DISTINCT ON (symbol, date_trunc('minute', time))
                          symbol, date_trunc('minute', time) AS bucket, open, high, low, close, volume
                   FROM silver.ohlc_1_minute WHERE trading_date = %(d)s
                   ORDER BY symbol, date_trunc('minute', time), time DESC)
        SELECT count(*) AS so_cap,
               count(*) FILTER (WHERE g.open = o.open AND g.high = o.high
                                  AND g.low = o.low AND g.close = o.close) AS khop_gia,
               count(*) FILTER (WHERE g.volume = o.volume)      AS khop_vol,
               count(*) FILTER (WHERE g.volume = o.volume * 10) AS khop_vol_x10
        FROM gold.fact_candle_1m g JOIN o USING (symbol, bucket)
        WHERE g.trading_date = %(d)s"""),

    ("Q7b Như Q7a nhưng mốc nến sàn lệch +1 phút (nếu sàn gắn thời gian ở cuối phút)", "info", """
        WITH o AS (SELECT DISTINCT ON (symbol, date_trunc('minute', time))
                          symbol, date_trunc('minute', time) + interval '1 minute' AS bucket,
                          open, high, low, close, volume
                   FROM silver.ohlc_1_minute WHERE trading_date = %(d)s
                   ORDER BY symbol, date_trunc('minute', time), time DESC)
        SELECT count(*) AS so_cap,
               count(*) FILTER (WHERE g.open = o.open AND g.high = o.high
                                  AND g.low = o.low AND g.close = o.close) AS khop_gia,
               count(*) FILTER (WHERE g.volume = o.volume)      AS khop_vol,
               count(*) FILTER (WHERE g.volume = o.volume * 10) AS khop_vol_x10
        FROM gold.fact_candle_1m g JOIN o USING (symbol, bucket)
        WHERE g.trading_date = %(d)s"""),

    ("Q8a Ngoại tệ và sổ lệnh có đi vào cột không (co_gia_tri = 0 nghĩa là thiếu mẫu trong schema.json)", "info", """
        SELECT 'foreign_flow' AS bang, count(*) AS dong, count(total_buy_volume) AS co_gia_tri
        FROM gold.fact_foreign_flow_1m WHERE trading_date = %(d)s
        UNION ALL
        SELECT 'quote', count(*), count(bid_price)
        FROM gold.fact_quote_1m WHERE trading_date = %(d)s"""),

    ("Q8b Ngoại tệ: lượng từng phút bị âm (số lũy kế bị lùi)", "zero", """
        SELECT count(*) AS delta_am FROM gold.v_foreign_flow_1m
        WHERE trading_date = %(d)s AND (buy_volume < 0 OR sell_volume < 0)"""),

    ("Q9  Cagg 5m khớp với gộp từ bảng 1 phút", "zero", """
        WITH r AS (SELECT (%(d)s::date::timestamp AT TIME ZONE 'Asia/Ho_Chi_Minh') AS lo),
        a AS (SELECT symbol, time_bucket('5 minutes', bucket) AS b, sum(volume) AS v,
                     first(open, bucket) AS o, max(high) AS h, min(low) AS l,
                     last(close, bucket) AS c
              FROM gold.fact_candle_1m WHERE trading_date = %(d)s GROUP BY 1, 2),
        k AS (SELECT cg.* FROM gold.cagg_candle_5m cg, r
              WHERE cg.bucket >= r.lo AND cg.bucket < r.lo + interval '1 day')
        SELECT count(*) AS lech
        FROM a FULL JOIN k ON k.symbol = a.symbol AND k.bucket = a.b
        WHERE a.v IS DISTINCT FROM k.volume OR a.o IS DISTINCT FROM k.open
           OR a.h IS DISTINCT FROM k.high OR a.l IS DISTINCT FROM k.low
           OR a.c IS DISTINCT FROM k.close"""),
]


def show(columns, rows):
    print("    " + " | ".join(columns))
    for row in rows:
        print("    " + " | ".join(str(v) for v in row))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=date.fromisoformat, default=datetime.now(VN).date())
    parser.add_argument("--no-refresh", action="store_true", help="Không làm mới cagg trước khi kiểm")
    args = parser.parse_args()
    day = args.date

    conn = connect()
    if not args.no_refresh:                                  # cagg không tự làm mới dữ liệu cũ
        for name in ("5m", "15m"):
            conn.execute(f"CALL refresh_continuous_aggregate('gold.cagg_candle_{name}', "
                         f"'{day}'::timestamptz - interval '1 day', "
                         f"'{day}'::timestamptz + interval '2 days')")

    print(f"Kiểm tra Gold cho ngày giao dịch {day}\n")
    failed = 0
    for title, kind, sql in CHECKS:
        cursor = conn.execute(sql, {"d": day})
        rows = cursor.fetchall()
        columns = [c.name for c in cursor.description]
        if kind == "empty":
            ok = not rows
        elif kind == "zero":
            ok = all(v == 0 for v in rows[0]) if rows else True
        else:
            ok = None
        status = "INFO" if ok is None else ("OK  " if ok else "LỖI ")
        failed += ok is False
        print(f"[{status}] {title}")
        if ok is not True and rows:
            show(columns, rows)
        print()
    conn.close()
    print(f"Tổng số kiểm tra không đạt: {failed}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()