import unittest

from strategy import calcular_ordenes, calcular_sl, calcular_sl_conservador


class HedgeStrategyTests(unittest.TestCase):
    def test_grid_sizes_for_all_percentages(self):
        expected = {
            5: [5, 5, 10, 20],
            10: [10, 10, 20, 40],
            25: [25, 25, 50],
            50: [50, 50],
            100: [100],
        }
        for pct, quantities in expected.items():
            with self.subTest(pct=pct):
                orders = calcular_ordenes(100, pct, 1, "down", 100)
                self.assertEqual([o["cantidad"] for o in orders], quantities)
                self.assertLessEqual(sum(o["cantidad"] for o in orders), 100)

    def test_grid_caps_last_order(self):
        orders = calcular_ordenes(100, 30, 1, "up", 100)
        self.assertEqual([o["cantidad"] for o in orders], [30, 30, 40])
        self.assertEqual([o["precio"] for o in orders], [100, 101, 102.01])

    def test_conservative_stop_covers_each_planned_prefix(self):
        for direction in ("down", "up"):
            with self.subTest(direction=direction):
                orders = calcular_ordenes(100, 25, 1, direction, 100)
                stop = calcular_sl_conservador(100, 100, orders, 100, direction)
                for count in range(1, len(orders) + 1):
                    prefix = orders[:count]
                    qty = sum(o["cantidad"] for o in prefix)
                    avg = sum(o["precio"] * o["cantidad"] for o in prefix) / qty
                    prefix_stop = calcular_sl(100, 100, qty, avg, 100, direction)
                    if direction == "down":
                        self.assertGreaterEqual(stop, prefix_stop)
                    else:
                        self.assertLessEqual(stop, prefix_stop)

    def test_full_close_stop_uses_the_initial_fill(self):
        orders = calcular_ordenes(100, 100, 1, "down", 100)
        self.assertEqual(calcular_sl_conservador(100, 100, orders, 100, "down"), 99)

    def test_invalid_exposure_returns_no_stop(self):
        orders = calcular_ordenes(100, 10, 1, "down", 100)
        self.assertIsNone(calcular_sl_conservador(50, 100, orders, 100, "down"))


if __name__ == "__main__":
    unittest.main()
