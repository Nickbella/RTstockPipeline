import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO

from consumer.normalizer import normalize
from tools.validate_gold import Report
from utils.datetime_solving import to_utc_iso_string, time_of_day_to_utc_iso_string

START = datetime(2026, 10, 23, 2, 15, tzinfo=timezone.utc)


class ValidationTests(unittest.TestCase):
    def setUp(self):
        output = redirect_stdout(StringIO())
        output.__enter__()
        self.addCleanup(output.__exit__, None, None, None)
        self.report = Report()
        self.row = dict(symbol="FPT", bucket=START, has_source=True, has_gold=True,
                        open=10, high=12, low=9, close=11, volume=100,
                        g_open=10, g_high=12, g_low=9, g_close=11, g_volume=100,
                        buy_volume=60, sell_volume=30, unknown_volume=10, delta=30, cvd=30)

    def test_utc_formats(self):
        for value in ("2026-10-23T09:15:00", "2026-10-23T09:15:00+07:00",
                      START.isoformat(), START.timestamp() * 1000):
            self.assertEqual(to_utc_iso_string(value), START.isoformat())
        self.assertEqual(time_of_day_to_utc_iso_string("021500000", START), START.isoformat())

    def test_vietnam_date(self):
        row = normalize(dict(topic="trade", symbol="FPT", event_ts="2026-10-22T17:01:00Z",
                             payload=dict(price=10, quantity=10)))
        self.assertEqual(row["trading_date"], "2026-10-23")
        self.assertEqual(row["volume"], 100)

    def test_cvd_by_symbol(self):
        self.report.candles([self.row, dict(self.row, bucket=START + timedelta(minutes=1), cvd=60),
                             dict(self.row, symbol="AAA")])
        self.assertFalse(self.report.errors)

    def test_bad_values_and_missing(self):
        self.report.candles([dict(self.row, close=12, volume=None, unknown_volume=0, delta=1, cvd=1),
                             dict(self.row, has_gold=False), dict(self.row, has_source=False)])
        self.assertEqual(set(self.report.errors), {"close", "volume", "volume_balance", "delta",
                                                  "cvd", "missing_gold", "missing_dnse"})

    def test_foreign_snapshot_and_gap(self):
        data = dict(totalBuyVolume=100, totalSellVolume=20, totalBuyAmount=500, totalSellAmount=100)
        first = dict(symbol="FPT", investor_type="", time=START, bucket=START, last_time=START,
                     data=data, total_buy_volume=100, total_sell_volume=20, total_buy_amount=500,
                     total_sell_amount=100, buy_volume=100, sell_volume=20, buy_amount=500,
                     sell_amount=100, net_volume=80, net_amount=400)
        later = START + timedelta(minutes=3)
        second = dict(first, bucket=later, time=later, last_time=later, total_buy_volume=110,
                      data=dict(data, totalBuyVolume=110), buy_volume=10, sell_volume=0,
                      buy_amount=0, sell_amount=0, net_volume=10, net_amount=0)
        self.report.foreign([first, second])
        self.assertEqual(self.report.errors, {"foreign_gap": 1})

    def test_empty(self):
        self.report.candles([])
        self.report.foreign([])
        self.assertEqual(self.report.errors, {"no_candles": 1, "no_foreign": 1})
