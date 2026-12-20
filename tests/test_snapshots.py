import unittest
from decimal import Decimal

from rdbms.gold_layer.snapshots import snapshot_fields


class SnapshotTests(unittest.TestCase):
    def test_foreign_uses_cumulative_fields(self):
        data = dict(foreignInvestorTypeCode="10", buyVolume=3, totalBuyVolume=90,
                    buyTradedAmount=30, totalBuyTradedAmount=900,
                    totalSellVolume=0, totalSellTradedAmount=0)
        row = snapshot_fields(dict(topic="foreign_trading", data=data))
        self.assertEqual(row["investor_type"], "10")
        self.assertEqual(row["total_buy_volume"], 90)
        self.assertEqual(row["total_buy_amount"], 900)
        self.assertEqual(row["total_sell_amount"], 0)

    def test_one_sided_book(self):
        data = {"bid": [{"price": 9.92, "quantity": 2810.0}], "offer": []}
        row = snapshot_fields(dict(topic="quote", data=data))
        self.assertEqual(row["bid_price_1"], Decimal("9.92"))
        self.assertEqual(row["bid_qty_1"], 2810)
        self.assertNotIn("offer_price_1", row)
