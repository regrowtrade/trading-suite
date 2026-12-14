import unittest
from decimal import Decimal
from unittest.mock import patch

import binance_service


class HedgeBinanceTests(unittest.TestCase):
    def test_stop_uses_algo_endpoint_and_close_position(self):
        filters = {"tickSize": Decimal("0.1")}
        with patch.object(binance_service.binance_cache, "get_filters", return_value=filters), \
                patch.object(binance_service.binance_client, "futures_create_algo_order",
                             return_value={"algoId": 123}) as create:
            result = binance_service._sync_create_sl_market_order("BTCUSDT", "SELL", "LONG", 99.5)
        self.assertEqual(result["algoId"], 123)
        create.assert_called_once_with(
            symbol="BTCUSDT", side="SELL", positionSide="LONG", type="STOP_MARKET",
            algoType="CONDITIONAL", triggerPrice="99.5", closePosition="true",
        )


if __name__ == "__main__":
    unittest.main()
