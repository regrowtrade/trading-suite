"""Protección automática de cuenta mediante cobertura (hedge) de riesgo controlado.

Detecta una ENTRADA (orden LIMIT pendiente o posición abierta) sin protección y,
de forma automática o por comando (/proteger), coloca:
  1. Recompras opcionales (0, 1 o 2) como órdenes LIMIT a una distancia porcentual.
  2. Una cobertura STOP_MARKET que ABRE la posición contraria con el tamaño total
     del stack, calculada para que la pérdida quede congelada en el % de riesgo.

Cuando la cobertura se activa, se notifica al usuario para que gestione el desmonte
con /cobertura (módulo de coberturas existente).
"""

import asyncio
import math
import time
from decimal import Decimal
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

from config import ALLOWED_CHAT_ID, logger
from strategy import round_price, round_quantity
from binance_service import (
    binance_cache,
    async_get_wallet_balance,
    async_get_positions,
    async_get_all_active_positions,
    async_get_all_open_orders,
    async_get_order,
    async_get_sl_order,
    async_find_order,
    async_find_algo_order,
    async_create_limit_order,
    async_create_stop_market_qty_order,
    async_cancel_order,
    async_cancel_tracked_order,
    async_cancel_algo_order,
    async_cancel_all_open_orders,
    async_cancel_all_algo_open_orders,
    FINAL_ORDER_STATUSES,
    position_order_locks,
)
from database import (
    save_protection,
    update_protection_orders,
    mark_protection_status,
    get_protection,
    get_active_protections,
    get_active_hedges,
    get_active_tp_monitors,
    get_tp_monitor,
    get_setting,
    set_setting,
    save_tp_monitor,
    update_tp_percentage,
    mark_tp_status,
)
from auto_tp import read_tp_fill, _sync_tp, _cancel_tp_order, CleanTpRejected
from bot_handlers import auth_filter, safe_send

# Estados de conversación de /proteger
PROT_SYMBOL, PROT_CONFIRM = range(2)

# Tareas en memoria
PROTECTION_TASKS = {}

# Cooldown para símbolos cuyo intento de protección falló (evita spam)
_FAILED_UNTIL = {}

# Valores por defecto
DEFAULT_RISK_PCT = 5.0
DEFAULT_DIST_PCT = 3.0
DEFAULT_NUM_RECOMPRAS = 2
DEFAULT_WORKING_TYPE = "MARK_PRICE"


def load_defaults() -> dict:
    return {
        "risk_pct": float(get_setting("risk_pct", DEFAULT_RISK_PCT)),
        "dist_pct": float(get_setting("dist_pct", DEFAULT_DIST_PCT)),
        "num_recompras": int(get_setting("num_recompras", DEFAULT_NUM_RECOMPRAS)),
        "working_type": get_setting("working_type", DEFAULT_WORKING_TYPE),
    }


def _map_working_type(raw: str) -> str:
    v = raw.strip().upper()
    if v in ("MARK", "MARK_PRICE"):
        return "MARK_PRICE"
    if v in ("LAST", "CONTRACT", "CONTRACT_PRICE", "LAST_PRICE"):
        return "CONTRACT_PRICE"
    return DEFAULT_WORKING_TYPE


def is_vigilante_enabled() -> bool:
    return get_setting("vigilante_enabled", "1") == "1"


def normalize_symbol(raw: str) -> str:
    s = raw.strip().upper()
    if not s.endswith("USDT"):
        s += "USDT"
    return s


async def _cancel_all_orders(symbol: str):
    """Cancela tanto órdenes regulares como algo orders (cobertura STOP_MARKET)."""
    await async_cancel_all_open_orders(symbol)
    await async_cancel_all_algo_open_orders(symbol)


# ─── Cálculo del plan de protección ──────────────────────────────────────────

def build_plan(direction: str, entry_price: float, entry_qty: float,
               dist_pct: float, num_recompras: int, filters: dict):
    """Calcula niveles (entrada + recompras), total y promedio. Devuelve niveles redondeados."""
    tick = filters["tickSize"]
    step = filters["stepSize"]

    levels = [(entry_price, entry_qty)]
    f = (1 - dist_pct / 100) if direction == "LONG" else (1 + dist_pct / 100)
    prev = entry_price
    if num_recompras >= 1:
        prev = prev * f
        levels.append((prev, entry_qty))
    if num_recompras >= 2:
        prev = prev * f
        levels.append((prev, 2 * entry_qty))

    rounded = []
    for p, q in levels:
        rp = float(round_price(p, tick))
        rq = float(round_quantity(q, step))
        rounded.append((rp, rq))

    total_qty = sum(q for _, q in rounded)
    avg = sum(p * q for p, q in rounded) / total_qty if total_qty > 0 else 0.0
    return rounded, total_qty, avg


# ─── Detección de posiciones sin proteger ────────────────────────────────────

async def get_unprotected_positions():
    """Devuelve [(symbol, direction, pos_dict)] de posiciones con un solo lado abierto."""
    positions = await async_get_all_active_positions()
    by_sym = {}
    for p in positions:
        d = by_sym.setdefault(p["symbol"], {"LONG": None, "SHORT": None})
        d[p["side"].upper()] = p

    out = []
    for sym, d in by_sym.items():
        has_long = d["LONG"] is not None
        has_short = d["SHORT"] is not None
        if has_long and has_short:
            continue  # es una cobertura ya activa
        if has_long:
            out.append((sym, "LONG", d["LONG"]))
        elif has_short:
            out.append((sym, "SHORT", d["SHORT"]))
    return out


def _get_known_order_ids() -> set:
    """IDs de órdenes que pertenecen al bot (para no confundirlas con entradas del usuario)."""
    ids = set()
    for p in get_active_protections():
        ids.update(p["entry_order_ids"])
        ids.update(p["recompra_order_ids"])
        if p.get("protection_order_id"):
            ids.add(p["protection_order_id"])
    for h in get_active_hedges():
        ids.update(h["order_ids"])
        if h.get("tp_order_id"):
            ids.add(h["tp_order_id"])
        if h.get("sl_order_id"):
            ids.add(h["sl_order_id"])
    for t in get_active_tp_monitors():
        if t.get("order_id"):
            ids.add(t["order_id"])
    return ids


def _managed_symbols() -> set:
    """Símbolos que ya tienen protección, cobertura o TP activo."""
    managed = set()
    for p in get_active_protections():
        managed.add(p["symbol"])
    for h in get_active_hedges():
        managed.add(h["symbol"])
    for t in get_active_tp_monitors():
        managed.add(t["symbol"])
    managed.update(PROTECTION_TASKS.keys())
    return managed


# ─── Colocación de la protección ─────────────────────────────────────────────

async def place_protection(context, symbol: str, direction: str, entry_price: float,
                           entry_qty: float, risk_pct: float, dist_pct: float,
                           num_recompras: int, chat_id, working_type: str = "MARK_PRICE",
                           entry_order_ids: list | None = None):
    entry_order_ids = entry_order_ids or []
    async with position_order_locks[symbol]:
        existing = get_protection(symbol)
        if existing and existing["status"] == "ACTIVE":
            raise ValueError(f"Ya existe una protección activa para {symbol}.")
        tp_filled = await _tp_filled_quantity(symbol)
        if not entry_order_ids:
            pos = _single_position(await async_get_positions(symbol), direction)
            if not pos:
                raise ValueError(f"Ya no hay una posición {direction} sin cobertura en {symbol}.")
            entry_price, entry_qty = pos["precio_entrada"], pos["cantidad"]
        result = await _place_protection_orders(
            symbol, direction, entry_price, entry_qty, risk_pct, dist_pct,
            num_recompras, chat_id, working_type, entry_order_ids, tp_filled,
        )
        _start_protection_monitor(context, symbol, chat_id)
        return result


async def _place_protection_orders(symbol, direction, entry_price, entry_qty, risk_pct,
                                   dist_pct, num_recompras, chat_id, working_type,
                                   entry_order_ids, tp_filled_at_start, rearm=False):
    filters = binance_cache.get_filters(symbol)
    if not filters:
        raise ValueError(f"Filtros no encontrados para {symbol}")

    balance = await async_get_wallet_balance()
    if balance <= 0:
        raise ValueError("No se pudo confirmar un saldo disponible para calcular el riesgo.")
    risk_usd = balance * risk_pct / 100

    levels, total_qty, avg = build_plan(direction, entry_price, entry_qty, dist_pct, num_recompras, filters)
    if total_qty <= 0:
        raise ValueError("La posición restante es demasiado pequeña para protegerla.")
    trigger = avg - risk_usd / total_qty if direction == "LONG" else avg + risk_usd / total_qty
    trigger = float(round_price(trigger, filters["tickSize"]))

    prices = [p for p, _ in levels]
    if trigger <= 0:
        raise ValueError(f"El riesgo de {risk_pct}% da un gatillo no positivo ({trigger:g}).")
    if (direction == "LONG" and trigger >= min(prices)) or (direction == "SHORT" and trigger <= max(prices)):
        raise ValueError(f"El gatillo calculado ({trigger:g}) se activaría antes de completar las recompras.")

    min_notional = filters.get("minNotional", Decimal("5.0"))
    for p, q in levels:
        if Decimal(str(q)) * Decimal(str(p)) < min_notional:
            raise ValueError(f"Nivel {q} @ {p} por debajo del mínimo nocional de Binance ({min_notional} USDT).")

    if rearm:
        position = _single_position(await async_get_positions(symbol), direction)
        if not position or (position["cantidad"], position["precio_entrada"]) != (entry_qty, entry_price):
            raise RuntimeError("La posición cambió durante el recálculo.")

    # 1. Colocar recompras (LIMIT)
    recompra_ids = []
    recompra_side = "BUY" if direction == "LONG" else "SELL"
    placed_levels = [levels[0]]  # la entrada ya existe (o está pendiente)
    errors = []
    for p, q in levels[1:]:
        client_id = uuid4().hex if rearm else None
        if rearm:
            update_protection_orders(symbol, pending_order=f"rebuy:{client_id}")
        try:
            res = await async_create_limit_order(symbol, recompra_side, q, p, direction, client_id=client_id)
        except Exception as e:
            if rearm and (not isinstance(e, BinanceAPIException) or e.status_code >= 500
                          or e.code in (-1000, -1001, -1006, -1007)):
                raise  # El próximo ciclo comprueba el ID antes de volver a colocar.
            res = await async_find_order(symbol, client_id=client_id) if rearm else None
            if not res:
                if rearm:
                    update_protection_orders(symbol, pending_order=None)
                errors.append(str(e))
                logger.error(f"[Proteccion] Error colocando recompra {q}@{p} en {symbol}: {e}")
                continue
        recompra_ids.append(res["orderId"])
        placed_levels.append((p, q))
        if rearm:
            update_protection_orders(symbol, recompra_order_ids=recompra_ids, pending_order=None)

    # 2. Recalcular con lo efectivamente colocado si hubo errores
    if errors:
        total_qty = sum(q for _, q in placed_levels)
        avg = sum(p * q for p, q in placed_levels) / total_qty if total_qty > 0 else 0.0
        trigger = avg - risk_usd / total_qty if direction == "LONG" else avg + risk_usd / total_qty
        trigger = float(round_price(trigger, filters["tickSize"]))

    # 3. Colocar cobertura STOP_MARKET (algo order)
    prot_side = "SELL" if direction == "LONG" else "BUY"
    prot_pos_side = "SHORT" if direction == "LONG" else "LONG"
    client_id = uuid4().hex if rearm else None
    if rearm:
        position = _single_position(await async_get_positions(symbol), direction)
        if not position or position["cantidad"] < entry_qty:
            raise RuntimeError("Se redujo la posición antes de colocar la nueva cobertura.")
        update_protection_orders(symbol, pending_order=f"stop:{client_id}")
    try:
        res = await async_create_stop_market_qty_order(
            symbol, prot_side, prot_pos_side, trigger, total_qty, working_type, client_id=client_id,
        )
        protection_order_id = res["algoId"]
    except Exception:
        if not rearm:
            for oid in recompra_ids:
                await async_cancel_tracked_order(symbol, oid)
        raise

    save_protection(
        symbol=symbol, chat_id=chat_id, direction=direction, risk_pct=risk_pct,
        risk_usd=risk_usd, dist_pct=dist_pct, num_recompras=num_recompras,
        entry_price=entry_price, entry_qty=entry_qty, total_qty=total_qty,
        avg_price=avg, trigger_price=trigger,
        entry_order_ids=entry_order_ids, recompra_order_ids=recompra_ids,
        protection_order_id=protection_order_id, working_type=working_type,
        tp_filled_at_start=tp_filled_at_start,
        clean_tp_enabled=not rearm,
    )

    return {
        "levels": placed_levels, "total_qty": total_qty, "avg": avg,
        "trigger": trigger, "risk_usd": risk_usd, "balance": balance,
        "errors": errors, "protection_order_id": protection_order_id,
    }


# ─── Monitor de protección ───────────────────────────────────────────────────

def _single_position(positions, direction):
    long, short = positions
    active, opposite = (long, short) if direction == "LONG" else (short, long)
    return active if not opposite else None


async def _tp_filled_quantity(symbol):
    tp = get_tp_monitor(symbol)
    if not tp:
        return 0
    if tp["status"] == "ACTIVE":
        await read_tp_fill(symbol, tp)
        tp = get_tp_monitor(symbol)
    return tp["filled_qty"]


async def _stop_clean_tp(symbol, status):
    """Retira únicamente el TP automático; nunca modifica un TP manual."""
    tp = get_tp_monitor(symbol)
    if not tp or tp.get("mode") != "clean" or tp["status"] != "ACTIVE":
        return False
    order = await read_tp_fill(symbol, tp)
    if order and order.get("status") not in FINAL_ORDER_STATUSES:
        await _cancel_tp_order(symbol, order["orderId"])
    elif tp["order_id"] is not None and not order:
        raise RuntimeError(f"No se pudo confirmar el estado del TP automático de {symbol}.")
    mark_tp_status(symbol, status)
    return True


async def _sync_clean_tp(p, pos):
    symbol, direction = p["symbol"], p["direction"]
    tp = get_tp_monitor(symbol)
    if tp and tp["status"] == "ACTIVE" and tp.get("mode") != "clean":
        return None
    entry = pos["precio_entrada"]
    trigger = p["trigger_price"]
    risk = entry - trigger if direction == "LONG" else trigger - entry
    if entry <= 0 or risk <= 0:
        raise ValueError(f"Cobertura no válida para calcular el TP automático de {symbol}.")
    target = entry + 1.5 * risk if direction == "LONG" else entry - 1.5 * risk
    if target <= 0:
        raise ValueError(f"El TP automático calculado para {symbol} no es positivo.")
    pct = 150 * risk / entry
    if not tp or tp["status"] != "ACTIVE":
        save_tp_monitor(symbol, p["chat_id"], pct, direction, mode="clean")
    else:
        update_tp_percentage(symbol, pct)
    try:
        message = await _sync_tp(symbol, get_tp_monitor(symbol))
    except CleanTpRejected as exc:
        # Solo un rechazo definitivo de la colocación; nunca cancelar órdenes ajenas.
        update_protection_orders(symbol, clean_tp_enabled=0)
        mark_tp_status(symbol, "REJECTED")
        logger.warning("[TP] Binance rechazó el TP automático de %s: %s", symbol, exc)
        return (f"⚠️ Binance rechazó el TP automático de {symbol} (error -2022). "
                "No se colocó este TP y se detuvieron los reintentos. "
                "Revisa en Binance la posición y las órdenes de cierre existentes; "
                "la cobertura y las recompras no se modificaron.")
    return f"{message}\n• Automático 1:1.5 respecto a cobertura `{trigger:.12g}`." if message else None


async def _cancel_protection_stop(symbol, algo_id, working_type=None):
    order = await async_get_sl_order(symbol, algo_id)
    working_type = working_type or order.get("workingType")
    if order.get("algoStatus") == "NEW":
        result = await async_cancel_algo_order(symbol, algo_id)
        if result and str(result.get("code")) == "200":
            return working_type
        order = await async_get_sl_order(symbol, algo_id)
    if (order.get("algoStatus") in {"CANCELED", "EXPIRED", "REJECTED"}
            and str(order.get("actualOrderId") or "0") == "0"):
        return working_type
    raise RuntimeError(f"No se confirmó que la cobertura #{algo_id} se canceló sin ejecutarse.")


async def _remove_protection_orders(p):
    symbol = p["symbol"]
    await _recover_protection_order(p)
    if p["protection_order_id"] is not None:
        working_type = await _cancel_protection_stop(symbol, p["protection_order_id"], p["working_type"])
        update_protection_orders(symbol, protection_order_id=None, working_type=working_type)
        p["working_type"] = working_type
    for oid in p["recompra_order_ids"]:
        await async_cancel_tracked_order(symbol, oid)
    update_protection_orders(symbol, recompra_order_ids=[])


async def _recover_protection_order(p):
    if not p["pending_order"]:
        return
    symbol = p["symbol"]
    kind, client_id = p["pending_order"].split(":", 1)
    if kind == "stop":
        stop = await async_find_algo_order(symbol, client_id=client_id)
        p["protection_order_id"] = stop["algoId"] if stop else None
    else:
        order = await async_find_order(symbol, client_id=client_id)
        if order:
            p["recompra_order_ids"].append(order["orderId"])
    update_protection_orders(symbol, protection_order_id=p["protection_order_id"],
                             recompra_order_ids=p["recompra_order_ids"], pending_order=None)


async def _rearm_protection(p):
    symbol, direction = p["symbol"], p["direction"]
    await _remove_protection_orders(p)
    tp_filled = await _tp_filled_quantity(symbol)
    pos = _single_position(await async_get_positions(symbol), direction)
    if not pos:
        return None  # El siguiente ciclo procesa el cierre o la activación de la cobertura.

    result = await _place_protection_orders(
        symbol, direction, pos["precio_entrada"], pos["cantidad"], p["risk_pct"],
        p["dist_pct"], p["num_recompras"], p["chat_id"],
        p["working_type"] or load_defaults()["working_type"], [], tp_filled, rearm=True,
    )
    rebuys = ", ".join(f"`{qty:.12g}` a `{price:.12g}`" for price, qty in result["levels"][1:]) or "ninguna"
    message = (f"🛡️ Protección recalculada en {symbol}: quedan `{pos['cantidad']:.12g}` a "
               f"`{pos['precio_entrada']:.12g}`.\n• Recompras confirmadas: {rebuys}\n"
               f"• Cobertura: `{result['total_qty']:.12g}` con gatillo en `{result['trigger']:.12g}`")
    if result["errors"]:
        message += f"\n⚠️ No se colocaron {len(result['errors'])} recompras. La cobertura cubre el tamaño confirmado."
    return message


async def _entry_state(symbol: str, entry_order_ids: list) -> str:
    """Estado de la entrada: 'active' (pendiente), 'filled' o 'dead' (cancelada)."""
    if not entry_order_ids:
        return "filled"  # entrada a mercado / detectada por posición
    statuses = []
    for oid in entry_order_ids:
        try:
            o = await async_get_order(symbol, oid)
            statuses.append(o.get("status"))
        except Exception:
            statuses.append("UNKNOWN")
    if any(s in ("NEW", "PARTIALLY_FILLED") for s in statuses):
        return "active"
    if any(s in ("CANCELED", "EXPIRED", "REJECTED") for s in statuses):
        return "dead"
    if statuses and all(s == "FILLED" for s in statuses):
        return "filled"
    return "active"


async def monitor_protection(context, symbol: str, chat_id):
    bot = getattr(context, "bot", context)
    reported = {}
    warned = False

    while True:
        await asyncio.sleep(3)
        try:
            async with position_order_locks[symbol]:
                p = get_protection(symbol)
                if not p or p["status"] != "ACTIVE":
                    return
                messages, stopped = await _sync_protection(p, reported)
                if stopped:
                    PROTECTION_TASKS.pop(symbol, None)
            warned = False
            for message in messages:
                await safe_send(bot, chat_id, message, parse_mode="Markdown")
            if stopped:
                return
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"[Proteccion] Error en monitor de {symbol}: {e}")
            if not warned:
                await safe_send(bot, chat_id, f"⚠️ No se pudo verificar o actualizar la protección de {symbol}: {e}")
                warned = True


async def _sync_protection(p, reported):
    symbol, direction = p["symbol"], p["direction"]
    long, short = await async_get_positions(symbol)
    pos, opposite = (long, short) if direction == "LONG" else (short, long)
    if opposite:
        await _stop_clean_tp(symbol, "HEDGE_ACTIVATED")
        await _recover_protection_order(p)
        for oid in p["recompra_order_ids"]:
            await async_cancel_tracked_order(symbol, oid)
        mark_protection_status(symbol, "TRIGGERED")
        return [f"🚨 Cobertura ejecutada en {symbol}. Usa `/cobertura` para gestionar el desmonte."], True
    if not pos:
        tp = get_tp_monitor(symbol)
        if tp and tp.get("mode") == "clean" and tp["status"] == "ACTIVE":
            order = await read_tp_fill(symbol, tp)
            if order and float(order["executedQty"]) > 0:
                for oid in p["entry_order_ids"]:
                    await async_cancel_tracked_order(symbol, oid)
                long, short = await async_get_positions(symbol)
                if long or short:
                    return [], False
                await _stop_clean_tp(symbol, "CLOSED")
        if await _entry_state(symbol, p["entry_order_ids"]) == "active":
            return [], False
        await _stop_clean_tp(symbol, "CLOSED")
        await _remove_protection_orders(p)
        mark_protection_status(symbol, "CLOSED")
        return [f"✅ Sin posición en {symbol}. Protección y recompras retiradas."], True
    if p["rearm_pending"]:
        if not p.get("clean_tp_enabled"):
            await _stop_clean_tp(symbol, "REBUY")
        message = await _rearm_protection(p)
        if message:
            reported.clear()
        return [message] if message else [], False

    messages = []
    filled = 0.0
    for oid in p["recompra_order_ids"]:
        order = reported.get(oid) or await async_get_order(symbol, oid)
        filled += float(order["executedQty"])
        status = order.get("status")
        if oid not in reported and status in FINAL_ORDER_STATUSES:
            reported[oid] = order
            if status == "FILLED":
                messages.append(f"📥 Recompra ejecutada en {symbol}: `{order['executedQty']}` a `{order.get('avgPrice') or order['price']}`.")
            else:
                messages.append(f"⚠️ Recompra cancelada externamente en {symbol}. Revisa el tamaño de la cobertura.")

    if filled > 0:
        if p.get("clean_tp_enabled"):
            update_protection_orders(symbol, clean_tp_enabled=0)
            p["clean_tp_enabled"] = 0
        if await _stop_clean_tp(symbol, "REBUY"):
            messages.append(f"ℹ️ Recompra ejecutada en {symbol}: TP automático retirado. Usa `/tp` para elegir la distancia.")
    elif not p.get("clean_tp_enabled"):
        await _stop_clean_tp(symbol, "REBUY")
    elif p.get("protection_order_id") is not None:
        message = await _sync_clean_tp(p, pos)
        if message:
            messages.append(message)

    # Una recompra puede haberse ejecutado y descargado entre dos lecturas de posición.
    # Su cantidad ejecutada permite detectar la descarga aunque vuelva al tamaño inicial.
    expected = p["entry_qty"] + filled
    if filled <= 0 or expected - pos["cantidad"] <= 1e-9:
        return messages, False
    if p["entry_order_ids"]:
        entries = [await async_get_order(symbol, oid) for oid in p["entry_order_ids"]]
        if any(order.get("status") not in FINAL_ORDER_STATUSES for order in entries):
            return messages, False
        expected = sum(float(order["executedQty"]) for order in entries) + filled

    tp_filled = await _tp_filled_quantity(symbol)
    expected -= max(0, tp_filled - p["tp_filled_at_start"])
    current = _single_position(await async_get_positions(symbol), direction)
    if (current and expected - current["cantidad"] > 1e-9
            and await _tp_filled_quantity(symbol) == tp_filled):
        update_protection_orders(symbol, rearm_pending=True)
        message = await _rearm_protection(p)
        if message:
            reported.clear()
            messages.append(message)
    return messages, False


def restore_protection_monitor(application, p):
    """Reinicia un monitor de protección a partir del estado persistido."""
    _start_protection_monitor(application, p["symbol"], p["chat_id"])


def _start_protection_monitor(context, symbol, chat_id):
    if symbol in PROTECTION_TASKS:
        return
    PROTECTION_TASKS[symbol] = asyncio.create_task(monitor_protection(context, symbol, chat_id))


# ─── Vigilante automático ────────────────────────────────────────────────────

async def _auto_protect(application, sym, direction, entry_price, entry_qty, entry_order_ids):
    defaults = load_defaults()
    chat_id = int(ALLOWED_CHAT_ID)
    await place_protection(
        application, sym, direction, entry_price, entry_qty,
        defaults["risk_pct"], defaults["dist_pct"], defaults["num_recompras"],
        chat_id, defaults["working_type"], entry_order_ids=entry_order_ids,
    )
    await safe_send(
        application.bot, chat_id,
        f"🛡️ **Protección automática colocada en {sym}** ({direction}, riesgo {defaults['risk_pct']}%).\n"
        f"Detalles en `/protecciones`.",
        parse_mode="Markdown",
    )


async def vigilante_once(application):
    managed = _managed_symbols()

    # 1. Detección por órdenes de entrada abiertas (entradas LIMIT pendientes)
    known_ids = _get_known_order_ids()
    open_orders = await async_get_all_open_orders()
    candidates = {}
    for o in open_orders:
        sym = o["symbol"]
        if sym in managed:
            continue
        if o.get("orderId") in known_ids:
            continue
        if o.get("type") not in ("LIMIT", "MARKET"):
            continue
        if o.get("reduceOnly") is True or str(o.get("reduceOnly")).lower() == "true":
            continue
        if o.get("closePosition") is True or str(o.get("closePosition")).lower() == "true":
            continue

        pos_side = o.get("positionSide", "BOTH")
        side = o.get("side")
        if pos_side == "LONG":
            direction = "LONG"
        elif pos_side == "SHORT":
            direction = "SHORT"
        else:
            direction = "LONG" if side == "BUY" else "SHORT"

        price = float(o.get("price") or 0)
        qty = float(o.get("origQty") or 0)
        if price <= 0 or qty <= 0:
            continue

        c = candidates.setdefault((sym, direction), {"price_sum": 0.0, "qty": 0.0, "order_ids": []})
        c["price_sum"] += price * qty
        c["qty"] += qty
        c["order_ids"].append(o["orderId"])

    for (sym, direction), c in candidates.items():
        if sym in managed or sym in PROTECTION_TASKS:
            continue
        if sym in _FAILED_UNTIL and time.time() < _FAILED_UNTIL[sym]:
            continue
        entry_price = c["price_sum"] / c["qty"]
        entry_qty = c["qty"]
        try:
            await _auto_protect(application, sym, direction, entry_price, entry_qty, c["order_ids"])
        except Exception as e:
            logger.error(f"[Proteccion] No se pudo proteger {sym} (orden): {e}")
            _FAILED_UNTIL[sym] = time.time() + 60
            await safe_send(application.bot, int(ALLOWED_CHAT_ID), f"⚠️ No se pudo proteger {sym}: {e}")

    # 2. Detección por posiciones (entradas a mercado o ya ejecutadas)
    for sym, direction, pos in await get_unprotected_positions():
        if sym in managed or sym in PROTECTION_TASKS:
            continue
        if sym in _FAILED_UNTIL and time.time() < _FAILED_UNTIL[sym]:
            continue
        try:
            await _auto_protect(application, sym, direction, pos["entryPrice"], pos["amount"], [])
        except Exception as e:
            logger.error(f"[Proteccion] No se pudo proteger {sym} (posición): {e}")
            _FAILED_UNTIL[sym] = time.time() + 60
            await safe_send(application.bot, int(ALLOWED_CHAT_ID), f"⚠️ No se pudo proteger {sym}: {e}")


async def vigilante_task(application):
    while True:
        try:
            if is_vigilante_enabled():
                await vigilante_once(application)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"[Proteccion] Error en vigilante: {e}")
        await asyncio.sleep(3)


# ─── Formato de resumen ──────────────────────────────────────────────────────

def _format_plan(symbol, direction, levels, total_qty, avg, trigger, risk_usd, balance, errors=None):
    side_label = "LONG" if direction == "LONG" else "SHORT"
    lines = [f"📝 **PLAN DE PROTECCIÓN — {symbol}**\n"]
    lines.append(f"• Dirección: `{side_label}`")
    lines.append(f"• Balance: `{balance:.2f} USDT` | Riesgo: `{risk_usd:.2f} USDT`\n")
    lines.append("**Niveles (cantidad @ precio):**")
    for i, (p, q) in enumerate(levels):
        tag = "Entrada" if i == 0 else f"Recompra {i}"
        lines.append(f"  - {tag}: `{q} @ {p}`")
    lines.append(f"\n• Total stack: `{total_qty}`")
    lines.append(f"• Precio promedio: `{avg:.6f}`")
    lines.append(f"• 🛡️ Gatillo cobertura: `{trigger:.6f}`")
    if errors:
        lines.append(f"\n⚠️ *Errores en recompras:* {'; '.join(errors)}")
    return "\n".join(lines)


# ─── Comando /proteger (conversación) ────────────────────────────────────────

async def iniciar_proteger(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update):
        return ConversationHandler.END
    chat_id = update.effective_chat.id
    context.user_data["prot_chat_id"] = chat_id

    defaults = load_defaults()
    symbol = None
    nums = []
    working_type = defaults["working_type"]
    for a in context.args:
        a = a.strip()
        try:
            nums.append(float(a))
        except ValueError:
            if a.upper() in ("MARK", "MARK_PRICE", "LAST", "CONTRACT", "CONTRACT_PRICE", "LAST_PRICE"):
                working_type = _map_working_type(a)
            else:
                symbol = a.upper()

    risk_pct = nums[0] if len(nums) > 0 else defaults["risk_pct"]
    dist_pct = nums[1] if len(nums) > 1 else defaults["dist_pct"]
    num_recompras = int(nums[2]) if len(nums) > 2 else defaults["num_recompras"]
    num_recompras = max(0, min(2, num_recompras))

    context.user_data["prot_risk"] = risk_pct
    context.user_data["prot_dist"] = dist_pct
    context.user_data["prot_recompras"] = num_recompras
    context.user_data["prot_working"] = working_type

    if symbol:
        return await _prepare_protection(update, context, symbol)

    unprotected = await get_unprotected_positions()
    if len(unprotected) == 0:
        await update.message.reply_text("ℹ️ No hay posiciones abiertas sin protección.")
        return ConversationHandler.END
    if len(unprotected) == 1:
        return await _prepare_protection(update, context, unprotected[0][0])

    syms = ", ".join(s[0] for s in unprotected)
    await update.message.reply_text(
        f"Hay varias posiciones sin proteger: `{syms}`.\n¿Cuál quieres proteger? (ej: `XRPUSDT`)",
        parse_mode="Markdown",
    )
    return PROT_SYMBOL


async def _prepare_protection(update, context, symbol):
    symbol = normalize_symbol(symbol)
    risk_pct = context.user_data.get("prot_risk")
    dist_pct = context.user_data.get("prot_dist")
    num_recompras = context.user_data.get("prot_recompras")

    if not binance_cache.get_filters(symbol):
        await update.message.reply_text(f"❌ Símbolo `{symbol}` no disponible en Binance Futures.", parse_mode="Markdown")
        return ConversationHandler.END

    pos_long, pos_short = await async_get_positions(symbol)
    if pos_long and pos_short:
        await update.message.reply_text(
            f"⚠️ {symbol} ya tiene LONG y SHORT abiertos (cobertura activa). No se puede proteger.",
            parse_mode="Markdown",
        )
        return ConversationHandler.END
    if not pos_long and not pos_short:
        await update.message.reply_text(
            f"❌ No hay posiciones abiertas en `{symbol}`.\n"
            f"(Las entradas LIMIT pendientes se protegen automáticamente por el vigilante).",
            parse_mode="Markdown",
        )
        return ConversationHandler.END

    direction = "LONG" if pos_long else "SHORT"
    entry_price = pos_long["precio_entrada"] if pos_long else pos_short["precio_entrada"]
    entry_qty = pos_long["cantidad"] if pos_long else pos_short["cantidad"]

    filters = binance_cache.get_filters(symbol)
    balance = await async_get_wallet_balance()
    risk_usd = balance * risk_pct / 100
    levels, total_qty, avg = build_plan(direction, entry_price, entry_qty, dist_pct, num_recompras, filters)
    trigger = avg - risk_usd / total_qty if direction == "LONG" else avg + risk_usd / total_qty
    trigger = float(round_price(trigger, filters["tickSize"]))

    context.user_data["prot_symbol"] = symbol
    context.user_data["prot_direction"] = direction
    context.user_data["prot_entry_price"] = entry_price
    context.user_data["prot_entry_qty"] = entry_qty

    prices = [p for p, _ in levels]
    invalid = (direction == "LONG" and (trigger <= 0 or trigger >= min(prices))) or \
              (direction == "SHORT" and trigger <= max(prices))
    text = _format_plan(symbol, direction, levels, total_qty, avg, trigger, risk_usd, balance)
    if invalid:
        text += "\n\n⚠️ *El gatillo calculado es inválido.* Reduce el % de riesgo o el tamaño de la operación."

    keyboard = [[
        InlineKeyboardButton("✅ Confirmar y proteger", callback_data="prot_confirm"),
        InlineKeyboardButton("❌ Cancelar", callback_data="prot_cancel"),
    ]]
    await update.message.reply_text(text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode="Markdown")
    return PROT_CONFIRM


async def recibir_proteger_simbolo(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update):
        return ConversationHandler.END
    symbol = update.message.text.strip().upper()
    return await _prepare_protection(update, context, symbol)


async def confirmar_proteger(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update):
        return ConversationHandler.END
    query = update.callback_query
    await query.answer()
    if query.data == "prot_cancel":
        await query.edit_message_text("❌ Operación cancelada.")
        return ConversationHandler.END

    symbol = context.user_data.get("prot_symbol")
    direction = context.user_data.get("prot_direction")
    entry_price = context.user_data.get("prot_entry_price")
    entry_qty = context.user_data.get("prot_entry_qty")
    risk_pct = context.user_data.get("prot_risk")
    dist_pct = context.user_data.get("prot_dist")
    num_recompras = context.user_data.get("prot_recompras")
    working_type = context.user_data.get("prot_working")
    chat_id = context.user_data.get("prot_chat_id", query.message.chat_id)

    if symbol in PROTECTION_TASKS or (get_protection(symbol) or {}).get("status") == "ACTIVE":
        await query.edit_message_text(f"⚠️ Ya existe una protección activa para {symbol}.")
        return ConversationHandler.END

    await query.edit_message_text("⏳ Colocando recompras y cobertura en Binance...")
    try:
        res = await place_protection(
            context, symbol, direction, entry_price, entry_qty, risk_pct,
            dist_pct, num_recompras, chat_id, working_type,
        )
        text = f"🛡️ **Protección colocada en {symbol}**\n\n"
        text += f"• Riesgo: `{res['risk_usd']:.2f} USDT` ({risk_pct}%)\n"
        text += f"• Total protegido: `{res['total_qty']}`\n"
        text += f"• Gatillo cobertura: `{res['trigger']:.6f}`\n"
        if res["errors"]:
            text += f"\n⚠️ Recompras fallidas: {'; '.join(res['errors'])}"
        await safe_send(context.bot, chat_id, text, parse_mode="Markdown")
    except Exception as e:
        logger.error(f"[Proteccion] Error ejecutando protección {symbol}: {e}")
        await safe_send(context.bot, chat_id, f"❌ Error colocando la protección en {symbol}: {e}")
    return ConversationHandler.END


def build_protection_conversation_handler() -> ConversationHandler:
    return ConversationHandler(
        entry_points=[CommandHandler("proteger", iniciar_proteger)],
        states={
            PROT_SYMBOL: [MessageHandler(filters.TEXT & ~filters.COMMAND, recibir_proteger_simbolo)],
            PROT_CONFIRM: [CallbackQueryHandler(confirmar_proteger, pattern=r"^prot_(confirm|cancel)$")],
        },
        fallbacks=[CommandHandler("cancel", _cancel_proteger)],
        per_message=False,
    )


async def _cancel_proteger(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data.clear()
    await update.message.reply_text("Operación de protección cancelada.")
    return ConversationHandler.END


# ─── Comandos de gestión ─────────────────────────────────────────────────────

async def protecciones_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update):
        return
    active = get_active_protections()
    if not active:
        await update.message.reply_text("ℹ️ No hay protecciones activas.")
        return
    report = "🛡️ **PROTECCIONES ACTIVAS**\n\n"
    for p in active:
        if p["rearm_pending"]:
            report += f"🔹 **{p['symbol']}** ({p['direction']}) — Recalculando; nuevas órdenes sin confirmar.\n\n"
            continue
        report += (
            f"🔹 **{p['symbol']}** ({p['direction']})\n"
            f"• Riesgo: `{p['risk_usd']:.2f} USDT` ({p['risk_pct']}%)\n"
            f"• Total protegido: `{p['total_qty']}`\n"
            f"• Promedio: `{p['avg_price']:.6f}`\n"
            f"• Gatillo: `{p['trigger_price']:.6f}`\n"
            f"• Entradas pendientes: `{len(p['entry_order_ids'])}`\n"
            f"• Recompras: `{len(p['recompra_order_ids'])}` órdenes\n"
            f"• Detener: `/protegercancelar {p['symbol']}`\n\n"
        )
    await update.message.reply_text(report, parse_mode="Markdown")


async def protegercancelar_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update):
        return
    if not context.args:
        await update.message.reply_text("Uso: `/protegercancelar SÍMBOLO`", parse_mode="Markdown")
        return
    symbol = normalize_symbol(context.args[0])

    async with position_order_locks[symbol]:
        await _stop_clean_tp(symbol, "STOPPED")
        task = PROTECTION_TASKS.pop(symbol, None)
        if task:
            task.cancel()
        await _cancel_all_orders(symbol)
        mark_protection_status(symbol, "CANCELED")
    await update.message.reply_text(
        f"🛑 Protección detenida para `{symbol}`. Recompras y cobertura pendientes canceladas.",
        parse_mode="Markdown",
    )


async def config_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update):
        return
    defaults = load_defaults()

    if not context.args:
        w = "Mark Price" if defaults["working_type"] == "MARK_PRICE" else "Last Price"
        await update.message.reply_text(
            f"⚙️ **Configuración de protección**\n\n"
            f"• Riesgo por operación: `{defaults['risk_pct']}%`\n"
            f"• Distancia recompras: `{defaults['dist_pct']}%`\n"
            f"• Nº de recompras: `{defaults['num_recompras']}` (0-2)\n"
            f"• Precio de gatillo: `{w}`\n\n"
            f"Para cambiar:\n"
            f"`/config riesgo 5`\n"
            f"`/config distancia 3`\n"
            f"`/config recompras 2`\n"
            f"`/config tipo MARK` (o LAST)",
            parse_mode="Markdown",
        )
        return

    key = context.args[0].lower()
    try:
        if key in ("riesgo", "risk") and len(context.args) > 1:
            set_setting("risk_pct", float(context.args[1]))
        elif key in ("distancia", "dist", "distance") and len(context.args) > 1:
            set_setting("dist_pct", float(context.args[1]))
        elif key in ("recompras", "recompra") and len(context.args) > 1:
            n = max(0, min(2, int(context.args[1])))
            set_setting("num_recompras", n)
        elif key in ("tipo", "type") and len(context.args) > 1:
            set_setting("working_type", _map_working_type(context.args[1]))
        else:
            await update.message.reply_text("Uso: `/config riesgo|distancia|recompras|tipo <valor>`", parse_mode="Markdown")
            return
    except ValueError:
        await update.message.reply_text("⚠️ Valor inválido.")
        return

    await update.message.reply_text("✅ Configuración actualizada.")


async def vigilante_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update):
        return
    if not context.args:
        state = "🟢 ACTIVADO" if is_vigilante_enabled() else "🔴 PAUSADO"
        await update.message.reply_text(
            f"Vigilante de protecciones: {state}\n\n"
            f"Usa `/vigilante off` para pausar la protección automática, o `/vigilante on` para reactivarla.",
            parse_mode="Markdown",
        )
        return
    v = context.args[0].lower()
    if v in ("on", "activar", "1", "si"):
        set_setting("vigilante_enabled", "1")
        await update.message.reply_text("🟢 Vigilante ACTIVADO. Se protegerán automáticamente las entradas nuevas.")
    elif v in ("off", "pausar", "0", "no"):
        set_setting("vigilante_enabled", "0")
        await update.message.reply_text(
            "🔴 Vigilante PAUSADO. No se colocarán protecciones automáticas nuevas.\n"
            "Las protecciones ya activas siguen funcionando.",
            parse_mode="Markdown",
        )
    else:
        await update.message.reply_text("Uso: `/vigilante on` o `/vigilante off`", parse_mode="Markdown")
