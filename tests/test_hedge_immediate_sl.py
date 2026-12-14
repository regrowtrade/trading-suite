import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import bot_handlers


class ImmediateStopTests(unittest.IsolatedAsyncioTestCase):
    async def test_filled_full_close_arms_stop_before_starting_monitor(self):
        position = {"cantidad": 10, "precio_entrada": 100}
        context = SimpleNamespace(bot=object(), user_data={
            "symbol": "BTCUSDT", "lado": "short",
            "orders": [{"cantidad": 10, "precio": 100}],
            "new_dist": 1, "sl_price": 99, "direction": "down",
            "pos_long": position, "pos_short": position,
        })
        query = SimpleNamespace(
            answer=AsyncMock(), edit_message_text=AsyncMock(), data="confirmar",
            message=SimpleNamespace(chat_id=1),
        )
        update = SimpleNamespace(callback_query=query)
        events = []

        async def create_sl(*args):
            events.append("sl")
            return {"algoId": 42}

        def start_monitor(coro):
            events.append("monitor")
            coro.close()
            return Mock()

        with patch.object(bot_handlers, "auth_filter", AsyncMock(return_value=True)), \
             patch.object(bot_handlers, "get_hedge", return_value=None), \
             patch.object(bot_handlers, "MONITORING_TASKS", {}), \
             patch.object(bot_handlers, "async_get_positions", AsyncMock(return_value=(position, position))), \
             patch.object(bot_handlers, "save_hedge"), \
             patch.object(bot_handlers, "update_grid_orders"), \
             patch.object(bot_handlers, "update_hedge_orders") as persist, \
             patch.object(bot_handlers, "async_create_limit_order", AsyncMock(return_value={"orderId": 1})), \
             patch.object(bot_handlers, "async_get_order", AsyncMock(return_value={"executedQty": "10"})), \
             patch.object(bot_handlers, "async_create_sl_market_order", AsyncMock(side_effect=create_sl)), \
             patch.object(bot_handlers, "safe_send", AsyncMock()), \
             patch.object(bot_handlers.asyncio, "create_task", side_effect=start_monitor):
            await bot_handlers.confirmar_ejecucion(update, context)
            self.assertEqual(events, ["sl", "monitor"])
            persist.assert_called_once_with("BTCUSDT", sl_order_id=42)
            self.assertEqual(bot_handlers.MONITORING_TASKS["BTCUSDT"]["sl_order_id"], 42)


if __name__ == "__main__":
    unittest.main()
