"""Módulo de Take Profit automático (conversión del bot automatic-tp a Telegram).

Permite iniciar el monitoreo de Take Profit sobre una posición abierta mediante
el comando /tp. El monitor corre de forma asíncrona y persiste su estado en
SQLite para restaurarse tras un reinicio.
"""

import asyncio
import math
from uuid import uuid4

from binance.exceptions import BinanceAPIException
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    CommandHandler,
    MessageHandler,
    CallbackQueryHandler,
    ConversationHandler,
    ContextTypes,
    filters,
)

from config import logger
from binance_service import (
    binance_cache,
    async_get_positions,
    async_create_limit_order,
    async_find_order,
    async_cancel_tracked_order,
    async_cancel_all_open_orders,
    OPEN_ORDER_STATUSES,
    FINAL_ORDER_STATUSES,
    position_order_locks,
)
from database import (
    save_tp_monitor,
    update_tp_monitor,
    mark_tp_status,
    get_tp_monitor,
    get_active_tp_monitors,
    record_tp_fill,
    update_protection_orders,
)
from bot_handlers import auth_filter, safe_send

# Estados de conversación
TP_SYMBOL, TP_PCT, TP_CONFIRM = range(3)

# Tareas en memoria
TP_TASKS = {}

_ENTRY_EPS = 1e-9


class CleanTpRejected(Exception):
    """Binance rechazó definitivamente la colocación del TP automático."""


def normalize_symbol(raw: str) -> str:
    s = raw.strip().upper()
    if not s.endswith("USDT"):
        s += "USDT"
    return s


# ─── Monitor de Take Profit ──────────────────────────────────────────────────

async def read_tp_fill(symbol: str, tp: dict | None):
    if not tp:
        return None
    order_id = tp["order_id"]
    if tp["pending_client_id"]:
        order = await async_find_order(symbol, client_id=tp["pending_client_id"])
        order_id = order["orderId"] if order else None
        update_tp_monitor(symbol, order_id, tp["entry_price"])
    else:
        order = await async_find_order(symbol, order_id) if order_id is not None else None
    if order:
        record_tp_fill(symbol, order_id, float(order["executedQty"]))
    return order


async def _cancel_tp_order(symbol: str, order_id: int):
    order = await async_cancel_tracked_order(symbol, order_id)
    if order:
        record_tp_fill(symbol, order_id, float(order["executedQty"]))
    update_tp_monitor(symbol, order_id=None)


async def _sync_tp(symbol: str, tp: dict):
    entry_price = tp["entry_price"]
    side, take_profit = tp["side"], tp["take_profit"]
    order = await read_tp_fill(symbol, tp)
    order_id = order["orderId"] if order else tp["order_id"]
    long, short = await async_get_positions(symbol)
    active, opposite = (long, short) if side == "LONG" else (short, long)

    if active and not opposite and order and order.get("status") in OPEN_ORDER_STATUSES:
        remaining = float(order["origQty"]) - float(order["executedQty"])
        if (entry_price is not None and abs(active["precio_entrada"] - entry_price) <= _ENTRY_EPS
                and math.isclose(remaining, active["cantidad"], rel_tol=0, abs_tol=1e-9)):
            return None

    if order_id is not None:
        if order and order.get("status") in OPEN_ORDER_STATUSES:
            await _cancel_tp_order(symbol, order_id)
            long, short = await async_get_positions(symbol)
            active, opposite = (long, short) if side == "LONG" else (short, long)
        elif not order or order.get("status") in FINAL_ORDER_STATUSES:
            update_tp_monitor(symbol, order_id=None)
        else:
            raise RuntimeError(f"Estado del TP #{order_id} sin confirmar: {order.get('status')}")

    if not active or opposite:
        mark_tp_status(symbol, "HEDGE_ACTIVATED" if opposite else "CLOSED")
        TP_TASKS.pop(symbol, None)
        if active and opposite:
            return f"⚠️ Cobertura activada en {symbol}: monitoreo TP detenido."
        return f"ℹ️ La posición {side} de {symbol} se cerró. Monitoreo TP detenido."

    cur_entry, qty = active["precio_entrada"], active["cantidad"]
    if cur_entry <= 0:
        return None
    offset = take_profit / 100 if side == "LONG" else -take_profit / 100
    tp_price = cur_entry * (1 + offset)
    tp_side = "SELL" if side == "LONG" else "BUY"
    client_id = uuid4().hex
    update_tp_monitor(symbol, None, cur_entry, pending_client_id=client_id)
    try:
        order = await async_create_limit_order(symbol, tp_side, qty, tp_price, side, client_id=client_id)
    except BinanceAPIException as exc:
        if tp.get("mode") == "clean" and exc.code == -2022:
            raise CleanTpRejected(str(exc)) from exc
        raise
    update_tp_monitor(symbol, order_id=order["orderId"], entry_price=cur_entry)
    return f"🎯 TP de {symbol}: `{qty:.12g}` a `{float(order.get('price') or tp_price):.12g}` ({take_profit}%)."


async def monitor_tp(
    context: ContextTypes.DEFAULT_TYPE,
    symbol: str,
    chat_id: int | str,
):
    bot = getattr(context, "bot", context)
    warned = False
    while True:
        await asyncio.sleep(2)
        try:
            async with position_order_locks[symbol]:
                tp = get_tp_monitor(symbol)
                if not tp or tp["status"] != "ACTIVE":
                    return
                message = await _sync_tp(symbol, tp)
                stopped = symbol not in TP_TASKS
            warned = False
            if message:
                await safe_send(bot, chat_id, message, parse_mode="Markdown")
            if stopped:
                return
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"[TP] Error en monitoreo de {symbol}: {e}")
            if not warned:
                await safe_send(bot, chat_id, f"⚠️ No se pudo verificar o actualizar el TP de {symbol}: {e}")
                warned = True


def restore_tp_monitor(application, tp):
    """Reinicia un monitor TP a partir del estado persistido."""
    symbol = tp["symbol"]
    TP_TASKS[symbol] = asyncio.create_task(monitor_tp(application, symbol, tp["chat_id"]))


# ─── Flujo de Conversación /tp ───────────────────────────────────────────────

async def iniciar_tp(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update):
        return ConversationHandler.END
    await update.message.reply_text("Ingresa el símbolo del par (ej: `BTC` o `BTCUSDT`):", parse_mode="Markdown")
    return TP_SYMBOL


async def recibir_tp_simbolo(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update):
        return ConversationHandler.END
    symbol = normalize_symbol(update.message.text)

    if not binance_cache.get_filters(symbol):
        await update.message.reply_text(f"❌ Símbolo `{symbol}` no disponible en Binance Futures.", parse_mode="Markdown")
        return ConversationHandler.END

    try:
        pos_long, pos_short = await async_get_positions(symbol)
    except Exception as e:
        logger.error(f"[TP] Error consultando posiciones de {symbol}: {e}")
        await update.message.reply_text(f"Error consultando posiciones de `{symbol}`: {e}")
        return ConversationHandler.END

    if pos_long and pos_short:
        await update.message.reply_text(
            f"⚠️ Ambas posiciones están abiertas en {symbol}: la cobertura ya fue activada. No se puede colocar un TP simple.",
            parse_mode="Markdown",
        )
        return ConversationHandler.END
    if not pos_long and not pos_short:
        await update.message.reply_text(f"❌ No hay posiciones abiertas en `{symbol}`.", parse_mode="Markdown")
        return ConversationHandler.END

    side = "LONG" if pos_long else "SHORT"
    qty = pos_long["cantidad"] if pos_long else pos_short["cantidad"]
    entry = pos_long["precio_entrada"] if pos_long else pos_short["precio_entrada"]

    context.user_data['tp_symbol'] = symbol
    context.user_data['tp_side'] = side
    context.user_data['tp_qty'] = qty
    context.user_data['tp_entry'] = entry

    await update.message.reply_text(
        f"📍 Posición detectada en `{symbol}`:\n"
        f"• {side}: `{qty:.4f}` @ `{entry:.6f}`\n\n"
        f"Ingresa el porcentaje de Take Profit (ej: `2`):",
        parse_mode="Markdown",
    )
    return TP_PCT


async def recibir_tp_pct(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update):
        return ConversationHandler.END
    try:
        pct = float(update.message.text.strip())
        if not math.isfinite(pct) or pct <= 0:
            raise ValueError
    except ValueError:
        await update.message.reply_text("⚠️ Porcentaje inválido. Ingresa un número mayor a 0:")
        return TP_PCT

    context.user_data['tp_pct'] = pct
    symbol = context.user_data['tp_symbol']
    side = context.user_data['tp_side']
    entry = context.user_data['tp_entry']

    tp_price = entry * (1 + pct / 100) if side == "LONG" else entry * (1 - pct / 100)
    context.user_data['tp_price'] = tp_price

    keyboard = [[
        InlineKeyboardButton("✅ Confirmar", callback_data="tp_confirm"),
        InlineKeyboardButton("❌ Cancelar", callback_data="tp_cancel"),
    ]]

    await update.message.reply_text(
        f"📝 **RESUMEN TP**\n\n"
        f"• Símbolo: `{symbol}`\n"
        f"• Lado: `{side}`\n"
        f"• Take Profit: `{pct}%` → `{tp_price:.6f}`",
        reply_markup=InlineKeyboardMarkup(keyboard),
        parse_mode="Markdown",
    )
    return TP_CONFIRM


async def confirmar_tp(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update):
        return ConversationHandler.END
    query = update.callback_query
    await query.answer()

    if query.data == "tp_cancel":
        await query.edit_message_text("❌ Operación cancelada por el usuario.")
        return ConversationHandler.END

    symbol = context.user_data['tp_symbol']
    pct = context.user_data['tp_pct']
    side = context.user_data['tp_side']
    chat_id = query.message.chat_id

    async with position_order_locks[symbol]:
        existing = get_tp_monitor(symbol)
        if symbol in TP_TASKS or (existing and existing["status"] == "ACTIVE"):
            await query.edit_message_text(f"⚠️ Ya existe un monitoreo TP activo para {symbol}.")
            return ConversationHandler.END
        save_tp_monitor(symbol=symbol, chat_id=chat_id, take_profit=pct, side=side)
        restore_tp_monitor(context, {"symbol": symbol, "chat_id": chat_id})

    await safe_send(
        context.bot, chat_id,
        f"✅ **Monitoreo TP activo para {symbol}** ({side}, {pct}%).\n"
        f"Usa `/tpstatus` para ver el estado o `/tpcancel {symbol}` para detenerlo.",
        parse_mode="Markdown",
    )
    return ConversationHandler.END


# ─── Comandos de Gestión ─────────────────────────────────────────────────────

async def tpstatus_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update):
        return
    active = get_active_tp_monitors()
    if not active and not TP_TASKS:
        await update.message.reply_text("ℹ️ No hay monitores TP activos.")
        return

    report = "🎯 **MONITORES DE TAKE PROFIT ACTIVOS**\n\n"
    for tp in active:
        symbol = tp["symbol"]
        order_id = tp.get("order_id")
        entry = tp.get("entry_price")
        entry_str = f"{entry:.6f}" if entry else "N/A"
        order_str = f"✅ Orden #{order_id}" if order_id else "⏳ Colocando..."
        report += (
            f"🔹 **{symbol}**\n"
            f"• Lado: `{tp['side']}`\n"
            f"• Tipo: `{'automático 1:1.5' if tp.get('mode') == 'clean' else 'manual'}`\n"
            f"• TP: `{tp['take_profit']}%`\n"
            f"• Entrada: `{entry_str}`\n"
            f"• Orden: {order_str}\n"
            f"• Detener: `/tpcancel {symbol}`\n\n"
        )
    await update.message.reply_text(report, parse_mode="Markdown")


async def tpcancel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update):
        return
    if not context.args:
        await update.message.reply_text("Uso: `/tpcancel SÍMBOLO` (Ej: `/tpcancel BTCUSDT`)", parse_mode="Markdown")
        return

    symbol = normalize_symbol(context.args[0])

    async with position_order_locks[symbol]:
        tp = get_tp_monitor(symbol)
        try:
            if tp and tp.get("mode") == "clean":
                update_protection_orders(symbol, clean_tp_enabled=0)
            if tp and tp["pending_client_id"]:
                await read_tp_fill(symbol, tp)
                tp = get_tp_monitor(symbol)
            if tp and tp["order_id"] is not None:
                await _cancel_tp_order(symbol, tp["order_id"])
        except Exception as exc:
            await update.message.reply_text(f"⚠️ No se confirmó la cancelación del TP de {symbol}: {exc}")
            return
        task = TP_TASKS.pop(symbol, None)
        if task:
            task.cancel()
        mark_tp_status(symbol, "STOPPED")
        canceled = True if tp and tp.get("mode") == "clean" else await async_cancel_all_open_orders(symbol)
    await update.message.reply_text(
        f"🛑 Monitoreo TP detenido para `{symbol}`. "
        + ("La protección y las recompras se mantienen." if tp and tp.get("mode") == "clean"
           else "Órdenes pendientes canceladas." if canceled else "No se confirmó la cancelación de las demás órdenes."),
        parse_mode="Markdown",
    )


# ─── Constructor del ConversationHandler ─────────────────────────────────────

def build_tp_conversation_handler() -> ConversationHandler:
    return ConversationHandler(
        entry_points=[CommandHandler("tp", iniciar_tp)],
        states={
            TP_SYMBOL: [MessageHandler(filters.TEXT & ~filters.COMMAND, recibir_tp_simbolo)],
            TP_PCT: [MessageHandler(filters.TEXT & ~filters.COMMAND, recibir_tp_pct)],
            TP_CONFIRM: [CallbackQueryHandler(confirmar_tp)],
        },
        fallbacks=[CommandHandler("cancel", lambda u, c: cancel_tp(u, c))],
        per_message=False,
    )


async def cancel_tp(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data.clear()
    await update.message.reply_text("Operación de Take Profit cancelada.")
    return ConversationHandler.END
