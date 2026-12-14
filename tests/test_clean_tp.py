import tempfile
import os
import sqlite3
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch
from types import SimpleNamespace

import database
import protection
import auto_tp
from binance.exceptions import BinanceAPIException


class CleanTpTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=os.environ.get("TEMP"))
        db_path = str(Path(self.tmp.name) / "state.db")

        class ClosingConnection(sqlite3.Connection):
            def __exit__(self, *args):
                try:
                    return super().__exit__(*args)
                finally:
                    self.close()

        def connection():
            conn = sqlite3.connect(db_path, factory=ClosingConnection)
            conn.row_factory = sqlite3.Row
            return conn

        self.db_patch = patch.object(database, "get_connection", side_effect=connection)
        self.db_patch.start()
        database.init_db()
        database.save_protection(
            "BTCUSDT", 1, "LONG", 5, 10, 3, 1, 100, 1, 2, 98.5, 98,
            [], [10], protection_order_id=20, clean_tp_enabled=True,
        )

    def tearDown(self):
        self.db_patch.stop()
        self.tmp.cleanup()

    async def test_long_and_short_target_from_coverage(self):
        for direction, trigger, expected in (("LONG", 98, 103), ("SHORT", 102, 97)):
            with self.subTest(direction=direction):
                p = {"symbol": "BTCUSDT", "direction": direction, "trigger_price": trigger, "chat_id": 1}
                position = {"precio_entrada": 100, "cantidad": 1}
                with patch.object(protection, "_sync_tp", AsyncMock()) as sync:
                    await protection._sync_clean_tp(p, position)
                tp = database.get_tp_monitor("BTCUSDT")
                self.assertEqual(tp["mode"], "clean")
                self.assertAlmostEqual(tp["take_profit"], 3)
                actual = 100 * (1 + tp["take_profit"] / 100 * (1 if direction == "LONG" else -1))
                self.assertAlmostEqual(actual, expected)
                sync.assert_awaited_once()
                database.mark_tp_status("BTCUSDT", "CLOSED")

    async def test_rebuy_partial_disables_and_cancels_only_clean_tp(self):
        database.save_tp_monitor("BTCUSDT", 1, 3, "LONG", mode="clean")
        database.update_tp_monitor("BTCUSDT", 50, 100)
        position = {"precio_entrada": 99, "cantidad": 1.1}
        p = database.get_protection("BTCUSDT")
        with patch.object(protection, "async_get_positions", AsyncMock(return_value=(position, None))), \
             patch.object(protection, "async_get_order", AsyncMock(return_value={
                 "executedQty": "0.1", "status": "PARTIALLY_FILLED",
             })), \
             patch.object(protection, "read_tp_fill", AsyncMock(return_value={
                 "orderId": 50, "status": "NEW",
             })), \
             patch.object(protection, "_cancel_tp_order", AsyncMock()) as cancel:
            messages, stopped = await protection._sync_protection(p, {})
        self.assertFalse(stopped)
        self.assertIn("/tp", " ".join(messages))
        cancel.assert_awaited_once_with("BTCUSDT", 50)
        self.assertEqual(database.get_tp_monitor("BTCUSDT")["status"], "REBUY")
        self.assertFalse(database.get_protection("BTCUSDT")["clean_tp_enabled"])

    async def test_manual_tp_is_never_canceled_after_rebuy(self):
        database.save_tp_monitor("BTCUSDT", 1, 2, "LONG")
        position = {"precio_entrada": 99, "cantidad": 1.1}
        with patch.object(protection, "async_get_positions", AsyncMock(return_value=(position, None))), \
             patch.object(protection, "async_get_order", AsyncMock(return_value={
                 "executedQty": "0.1", "status": "PARTIALLY_FILLED",
             })), patch.object(protection, "_cancel_tp_order", AsyncMock()) as cancel:
            await protection._sync_protection(database.get_protection("BTCUSDT"), {})
        cancel.assert_not_awaited()
        self.assertEqual(database.get_tp_monitor("BTCUSDT")["status"], "ACTIVE")

    async def test_creates_only_one_limit_order_across_monitor_cycles(self):
        p = database.get_protection("BTCUSDT")
        position = {"precio_entrada": 100, "cantidad": 1}
        order = {"orderId": 50, "status": "NEW", "origQty": "1", "executedQty": "0", "price": "103"}
        with patch.object(auto_tp, "async_get_positions", AsyncMock(return_value=(position, None))), \
             patch.object(auto_tp, "async_create_limit_order", AsyncMock(return_value=order)) as create, \
             patch.object(auto_tp, "async_find_order", AsyncMock(return_value=order)):
            await protection._sync_clean_tp(p, position)
            await protection._sync_clean_tp(p, position)
        create.assert_awaited_once()
        args = create.await_args.args
        self.assertEqual((args[0], args[1], args[2], args[4]), ("BTCUSDT", "SELL", 1, "LONG"))
        self.assertAlmostEqual(args[3], 103)

    async def test_reduce_only_rejection_stops_retries_without_touching_orders(self):
        p = database.get_protection("BTCUSDT")
        position = {"precio_entrada": 100, "cantidad": 1}
        response = SimpleNamespace(status_code=400, text='{"code":-2022,"msg":"ReduceOnly Order is rejected."}')
        rejection = BinanceAPIException(response, 400, response.text)
        with patch.object(auto_tp, "async_get_positions", AsyncMock(return_value=(position, None))), \
             patch.object(auto_tp, "async_create_limit_order", AsyncMock(side_effect=rejection)) as create, \
             patch.object(protection, "_cancel_tp_order", AsyncMock()) as cancel:
            message = await protection._sync_clean_tp(p, position)
            p = database.get_protection("BTCUSDT")
            with patch.object(protection, "async_get_positions", AsyncMock(return_value=(position, None))), \
                 patch.object(protection, "async_get_order", AsyncMock(return_value={
                     "executedQty": "0", "status": "NEW",
                 })):
                await protection._sync_protection(p, {})
        self.assertIn("-2022", message)
        self.assertIn("detuvieron los reintentos", message)
        create.assert_awaited_once()
        cancel.assert_not_awaited()
        self.assertFalse(p["clean_tp_enabled"])
        self.assertEqual(database.get_tp_monitor("BTCUSDT")["status"], "REJECTED")

    async def test_closing_tp_cancels_pending_entry_before_protection(self):
        database.save_tp_monitor("BTCUSDT", 1, 3, "LONG", mode="clean")
        database.update_tp_monitor("BTCUSDT", 50, 100)
        p = database.get_protection("BTCUSDT")
        p["entry_order_ids"] = [9]
        with patch.object(protection, "async_get_positions", AsyncMock(return_value=(None, None))), \
             patch.object(protection, "read_tp_fill", AsyncMock(return_value={
                 "orderId": 50, "status": "FILLED", "executedQty": "1",
             })), \
             patch.object(protection, "async_cancel_tracked_order", AsyncMock()) as cancel, \
             patch.object(protection, "_entry_state", AsyncMock(return_value="filled")), \
             patch.object(protection, "_remove_protection_orders", AsyncMock()) as remove:
            _, stopped = await protection._sync_protection(p, {})
        self.assertTrue(stopped)
        cancel.assert_awaited_once_with("BTCUSDT", 9)
        remove.assert_awaited_once()
        self.assertEqual(database.get_tp_monitor("BTCUSDT")["status"], "CLOSED")


if __name__ == "__main__":
    unittest.main()
