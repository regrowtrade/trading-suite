import asyncio
import math
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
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
from strategy import (
    distancia_pct,
    calcular_ordenes,
    calcular_sl_conservador,
    validate_notional,
    round_quantity,
    round_price,
)
from binance_service import (
    binance_cache,
    async_get_wallet_balance,
    async_get_positions,
    async_get_all_active_positions,
    async_get_ticker_price,
    async_get_order,
    async_get_sl_order,
    async_create_limit_order,
    async_create_sl_market_order,
    async_cancel_conflicting_sl_orders,
    async_cancel_order,
    async_cancel_sl_order,
    async_close_all_positions,
)
from database import (
    save_hedge,
    update_hedge_orders,
    mark_hedge_status,
    get_active_hedges,
    get_hedge,
    update_grid_orders,
)

# Estados de Conversación
SYMBOL, LADO, PCT, PRECIO_INICIO, PERDIDA_MAX, CONFIRMACION = range(6)

# Tareas en memoria: {symbol: {"task": Task, "orders": [ids], "tp_order_id": int, "sl_order_id": int, "chat_id": int}}
MONITORING_TASKS = {}
SHUTTING_DOWN = False

# ─── Seguridad y Envío Seguro de Mensajes ────────────────────────────────────

async def auth_filter(update: Update) -> bool:
    chat_id = update.effective_chat.id if update.effective_chat else None
    if not ALLOWED_CHAT_ID:
        logger.error("TELEGRAM_CHAT_ID no configurado en entorno.")
        return False
    if str(chat_id) != str(ALLOWED_CHAT_ID):
        logger.warning(f"Intento no autorizado desde chat_id: {chat_id}")
        if update.callback_query:
            await update.callback_query.answer("⛔ No tienes autorización para usar este bot.", show_alert=True)
        elif update.effective_message:
            await update.effective_message.reply_text("⛔ No tienes autorización para usar este bot.")
        return False
    return True

async def safe_send(bot, chat_id, text: str, **kwargs):
    try:
        return await bot.send_message(chat_id, text, **kwargs)
    except Exception as e:
        logger.warning(f"Error enviando mensaje con parse_mode: {e}. Reintentando texto plano.")
        kwargs.pop("parse_mode", None)
        try:
            return await bot.send_message(chat_id, text, **kwargs)
        except Exception as retry_error:
            logger.error("No se pudo enviar mensaje a Telegram: %s", retry_error)
            return None

# ─── Bucle de Monitoreo con Stop Loss Nativo en Binance y Persistencia ────────

async def monitorear_async(
    context: ContextTypes.DEFAULT_TYPE,
    symbol: str,
    order_ids: list,
    new_dist: float,
    sl_price: float | None,
    direction: str,
    tp_side: str,
    tp_pos_side: str,
    chat_id: int | str,
    initial_tp_id: int | None = None,
    initial_sl_id: int | None = None
):
    bot = getattr(context, "bot", context)
    filled = {}
    tp_order_id = initial_tp_id
    sl_order_id = initial_sl_id
    sl_error_count = 0

    # Si direction == "down" (cerrando SHORT), el riesgo de caída es de LONG -> SL vende LONG
    # Si direction == "up" (cerrando LONG), el riesgo de subida es de SHORT -> SL compra SHORT
    sl_side = "SELL" if direction == "down" else "BUY"
    sl_pos_side = "LONG" if direction == "down" else "SHORT"
    sl_str = f"{sl_price:.6f}" if sl_price else "N/A"

    logger.info(f"Iniciando bucle de monitoreo para {symbol} (SL: {sl_str})")

    first_pass = True
    while not SHUTTING_DOWN:
        if first_pass:
            first_pass = False
        else:
            await asyncio.sleep(1)
        if SHUTTING_DOWN:
            break

        # 🛑 PROTECCIÓN 1 y VERIFICACIÓN DE ÓRDENES EN UN SOLO PASE
        nuevas = False
        pendientes = 0
        errores_consulta = 0

        for i, oid in enumerate(order_ids):
            if i in filled and filled[i].get("complete"):
                continue
            try:
                st = await async_get_order(symbol, oid)
                status = st.get("status")
                fq = float(st.get("executedQty", 0))
                if fq > 0 and (i not in filled or fq != filled[i]["cantidad"]):
                    fp = float(st.get("avgPrice") or st.get("price", 0))
                    filled[i] = {"precio": fp, "cantidad": fq, "complete": status == "FILLED"}
                    nuevas = True
                    await safe_send(
                        bot,
                        chat_id,
                        f"✅ Orden {i+1} ejecutada: `{fq:.4f}` @ `{fp:.6f}`",
                        parse_mode="Markdown"
                    )
                if status in ["NEW", "PARTIALLY_FILLED"]:
                    pendientes += 1
                elif status == "FILLED" and i in filled:
                    filled[i]["complete"] = True
            except Exception as e:
                logger.warning(f"Error consultando orden {oid} en {symbol}: {e}")
                errores_consulta += 1

        # Si no hay órdenes ejecutadas, no quedan pendientes y no hubo errores de red/API,
        # significa que fueron canceladas externamente por el usuario en Binance.
        if order_ids and len(filled) == 0 and pendientes == 0 and errores_consulta == 0:
            await safe_send(
                bot,
                chat_id,
                f"⚠️ **Atención [{symbol}]**: Se detectó que las órdenes fueron canceladas externamente en Binance.\n\n"
                f"🛑 **Monitoreo cancelado automáticamente. Posiciones intactas.**",
                parse_mode="Markdown"
            )
            mark_hedge_status(symbol, "ABORTED")
            if symbol in MONITORING_TASKS:
                del MONITORING_TASKS[symbol]
            return

        # 🛑 PROTECCIÓN 2: Verificar si el Stop Loss Nativo en Binance fue ejecutado o cancelado
        if sl_order_id:
            try:
                sl_st = await async_get_sl_order(symbol, sl_order_id)
                sl_status = sl_st.get("algoStatus")
                actual_order_id = sl_st.get("actualOrderId")
                actual_order = await async_get_order(symbol, actual_order_id) if actual_order_id else {}
                if actual_order.get("status") == "FILLED":
                    logger.warning(f"Stop Loss nativo ejecutado en Binance para {symbol}")
                    
                    # Cancelar órdenes pendientes de la grilla
                    # Una orden parcialmente ejecutada también puede seguir abierta.
                    for oid in order_ids:
                        await async_cancel_order(symbol, oid)
                    if tp_order_id:
                        await async_cancel_order(symbol, tp_order_id)

                    # Salir de la posición residual para cerrar el hedge completamente
                    await async_close_all_positions(symbol)
                    mark_hedge_status(symbol, "STOPPED")

                    await safe_send(
                        bot,
                        chat_id,
                        f"🚨 **STOP LOSS EJECUTADO EN BINANCE** [{symbol}]\n\n"
                        f"• Gatillo activado: `{sl_str}`\n"
                        f"• Orden nativa `STOP_MARKET` ejecutada por el motor de Binance.\n"
                        f"• Cobertura cerrada y riesgo detenido según lo planificado.",
                        parse_mode="Markdown"
                    )
                    if symbol in MONITORING_TASKS:
                        del MONITORING_TASKS[symbol]
                    return
                elif sl_status in ["CANCELED", "REJECTED", "EXPIRED"]:
                    logger.warning(f"Stop Loss nativo {sl_order_id} cancelado externamente en Binance para {symbol}. Se rearmará.")
                    sl_order_id = None
                    update_hedge_orders(symbol, sl_order_id=None)
                    if symbol in MONITORING_TASKS:
                        MONITORING_TASKS[symbol]["sl_order_id"] = None
            except Exception as e:
                logger.error(f"Error verificando estado de SL {sl_order_id}: {e}")

        # ── Verificar si el Take Profit (TP) fue ejecutado
        if tp_order_id:
            try:
                tp_st = await async_get_order(symbol, tp_order_id)
                if tp_st.get("status") == "FILLED":
                    fp = float(tp_st.get("avgPrice") or tp_st.get("price", 0))
                    fq = float(tp_st.get("executedQty", 0))
                    await safe_send(
                        bot,
                        chat_id,
                        f"🎯 **TP Ejecutado**: `{fq:.4f}` @ `{fp:.6f}`",
                        parse_mode="Markdown"
                    )

                    # Cancelar órdenes pendientes de la grilla
                    for oid in order_ids:
                        await async_cancel_order(symbol, oid)

                    # Cancelar el Stop Loss nativo en Binance
                    if sl_order_id:
                        await async_cancel_sl_order(symbol, sl_order_id)

                    mark_hedge_status(symbol, "COMPLETED")
                    await safe_send(
                        bot,
                        chat_id,
                        "🏁 **Ciclo completado con éxito.** Stop Loss cancelado en Binance."
                    )
                    if symbol in MONITORING_TASKS:
                        del MONITORING_TASKS[symbol]
                    return
            except Exception as e:
                logger.error(f"Error consultando TP {tp_order_id}: {e}")

        # 🛡️ REGLA PRINCIPAL: Asegurar STOP LOSS Nativo en Binance apenas haya al menos 1 orden ejecutada
        # Se ejecuta de forma persistente hasta tener un sl_order_id activo
        if len(filled) > 0 and sl_price and sl_order_id is None:
            try:
                logger.info(f"Colocando STOP_MARKET nativo en Binance para {symbol} @ {sl_price}")
                sl_res = await async_create_sl_market_order(symbol, sl_side, sl_pos_side, sl_price)
                sl_order_id = sl_res["algoId"]
                sl_error_count = 0
                update_hedge_orders(symbol, sl_order_id=sl_order_id)
                if symbol in MONITORING_TASKS:
                    MONITORING_TASKS[symbol]["sl_order_id"] = sl_order_id

                await safe_send(
                    bot,
                    chat_id,
                    f"🛡️ **STOP LOSS NATIVO ARMADO EN BINANCE**\n"
                    f"• Símbolo: `{symbol}`\n"
                    f"• Posición protegida: `{sl_pos_side}`\n"
                    f"• Tipo: `STOP_MARKET` ({sl_side})\n"
                    f"• Gatillo: `{sl_price:.6f}`\n"
                    f"• Binance gestionará el gatillo; el precio de ejecución no está garantizado.",
                    parse_mode="Markdown"
                )
            except Exception as e:
                sl_error_count += 1
                logger.critical(f"Error al colocar Stop Loss nativo en Binance ({symbol}, intento #{sl_error_count}): {e}")
                # Notificar en el primer fallo y luego aproximadamente cada minuto.
                if sl_error_count == 1 or sl_error_count % 60 == 0:
                    await safe_send(
                        bot,
                        chat_id,
                        f"⚠️ **Error al armar SL nativo en Binance**: {e}\n"
                        f"Se continuará reintentando automáticamente en segundo plano en cada ronda."
                    )

        # ── Recalcular y colocar TP promedio en Binance al ejecutarse nuevas órdenes
        if nuevas or (len(filled) > 0 and tp_order_id is None):
            total_q = sum(o["cantidad"] for o in filled.values())
            avg_p   = sum(o["precio"] * o["cantidad"] for o in filled.values()) / total_q
            tp_price = avg_p * (1 + new_dist/100) if direction == "down" else avg_p * (1 - new_dist/100)

            if tp_order_id:
                if not await async_cancel_order(symbol, tp_order_id):
                    logger.error("No se pudo cancelar el TP anterior %s; no se creará otro.", tp_order_id)
                    continue
                tp_order_id = None
                update_hedge_orders(symbol, tp_order_id=None)
                if symbol in MONITORING_TASKS:
                    MONITORING_TASKS[symbol]["tp_order_id"] = None

            try:
                res = await async_create_limit_order(symbol, tp_side, total_q, tp_price, tp_pos_side)
                tp_order_id = res["orderId"]
                update_hedge_orders(symbol, tp_order_id=tp_order_id)
                if symbol in MONITORING_TASKS:
                    MONITORING_TASKS[symbol]["tp_order_id"] = tp_order_id

                await safe_send(
                    bot,
                    chat_id,
                    f"🔄 **TP Actualizado en Binance**: `{total_q:.4f}` @ `{tp_price:.6f}`",
                    parse_mode="Markdown"
                )
            except Exception as e:
                logger.error(f"Error actualizando TP para {symbol}: {e}")
                await safe_send(bot, chat_id, f"⚠️ Error actualizando TP: {e}")

# ─── Comandos Informativos y de Utilidad ─────────────────────────────────────

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update): return ConversationHandler.END
    msg = (
        "🤖 **Regrow Trade Sentinel**\n\n"
        "Comandos disponibles:\n"
        "• `/proteger` - Proteger una posición con cobertura de riesgo controlado\n"
        "• `/cobertura` - Iniciar desmonte de cobertura asistido\n"
        "• `/tp` - Activar Take Profit automático en una posición\n"
        "• `/protecciones` - Ver protecciones activas\n"
        "• `/config` - Ajustar riesgo %, distancia y recompras\n"
        "• `/vigilante on|off` - Activar/pausar protección automática\n"
        "• `/status` - Ver estado de coberturas y órdenes activas\n"
        "• `/posiciones` - Ver posiciones abiertas en Binance Futures\n"
        "• `/tpstatus` - Ver monitores de Take Profit activos\n"
        "• `/tpcancel SÍMBOLO` - Detener un monitor de Take Profit\n"
        "• `/protegercancelar SÍMBOLO` - Detener una protección\n"
        "• `/abortar SÍMBOLO` - Cancelar cobertura y órdenes específicas\n"
        "• `/apagar` - Cancelar grillas pendientes y apagar el programa\n"
        "• `/help` - Explicación detallada del funcionamiento\n"
        "• `/cancel` - Cancelar menú interactivo actual"
    )
    await update.message.reply_text(msg, parse_mode="Markdown")
    return ConversationHandler.END

async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update): return
    msg = (
        "📖 **Manual de Operación y Protección**\n\n"
        "1. **Protección de cuenta (`/proteger`)**:\n"
        "   - Detecta tu posición y coloca una cobertura `STOP_MARKET` de riesgo controlado.\n"
        "   - Puede añadir 0, 1 o 2 recompras LIMIT a una distancia % configurable.\n"
        "   - Si descargas una recompra, el bot recalcula el plan con la posición restante.\n"
        "   - Al activarse, tu pérdida queda congelada y gestionas el desmonte con `/cobertura`.\n\n"
        "2. **Desmonte de Cobertura (`/cobertura`)**:\n"
        "   - Selecciona si deseas cerrar la posición SHORT o LONG.\n"
        "   - Define el porcentaje inicial (5%, 10%, 25%, 50% o 100%).\n"
        "   - Ingresa el precio de inicio y la pérdida máxima en USD.\n\n"
        "3. **Take Profit Automático (`/tp`)**:\n"
        "   - Indica el símbolo y el porcentaje de TP.\n"
        "   - El bot ajusta la orden si cambia la entrada o la cantidad, y la repone si desaparece mientras la posición sigue abierta.\n"
        "   - Se detiene solo si la posición se cierra o se activa una cobertura.\n\n"
        "4. **Protección de Stop Loss Nativo**:\n"
        "   - El Stop Loss **NO** se coloca de inmediato para permitir que el hedge permanezca delta-neutral.\n"
        "   - Al detectar una ejecución total o parcial, el bot intenta colocar una orden `STOP_MARKET` en Binance.\n"
        "   - La detección y colocación tienen latencia; el precio de ejecución no está garantizado.\n\n"
        "5. **Persistencia contra caídas**:\n"
        "   - El estado se almacena en SQLite. Tras un reinicio se reanudan las coberturas, TP y protecciones activas; "
        "las pausadas mediante /apagar no se reanudan automáticamente.\n\n"
        "6. **Aviso de conexión con Binance**:\n"
        "   - Si Binance deja de aceptar la clave del bot (VPN desconectada, IP no autorizada o sin red), "
        "el bot te avisa por este chat.\n"
        "   - También te avisa cuando vuelve a tener acceso."
    )
    await safe_send(update.get_bot(), update.effective_chat.id, msg, parse_mode="Markdown")

async def status_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update): return
    active_in_db = get_active_hedges()

    active_symbols = list({h['symbol'] for h in active_in_db} | set(MONITORING_TASKS.keys()))
    if not active_symbols:
        await update.message.reply_text("ℹ️ No hay coberturas activas bajo monitoreo en este momento.")
        return

    report = "📊 **ESTADO DE COBERTURAS ACTIVAS**\n\n"
    for sym in active_symbols:
        h = get_hedge(sym) or {}
        mem = MONITORING_TASKS.get(sym, {})

        sl_price = h.get('sl_price')
        sl_str = f"{sl_price:.6f}" if sl_price else "N/A"
        sl_id = mem.get('sl_order_id') or h.get('sl_order_id')
        tp_id = mem.get('tp_order_id') or h.get('tp_order_id')

        sl_activo = f"✅ En Binance (#{sl_id})" if sl_id else "⏳ En espera de 1ra orden"
        tp_activo = f"✅ Orden #{tp_id}" if tp_id else "⏳ En espera"
        lado = str(h.get('lado') or mem.get('lado') or 'N/A').upper()
        order_count = len(h.get('order_ids') or mem.get('orders') or [])

        report += (
            f"🔹 **{sym}**\n"
            f"• Lado: Cierre de `{lado}`\n"
            f"• Órdenes grilla: `{order_count}` órdenes\n"
            f"• Stop Loss: `{sl_str}` ({sl_activo})\n"
            f"• Take Profit: {tp_activo}\n"
            f"• Cancelar: `/abortar {sym}`\n\n"
        )

    await update.message.reply_text(report, parse_mode="Markdown")

async def posiciones_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update): return
    await update.message.reply_text("Consultando posiciones abiertas en Binance Futures...")
    positions = await async_get_all_active_positions()

    if not positions:
        await update.message.reply_text("ℹ️ No tienes posiciones abiertas en Binance Futures.")
        return

    msg = "📈 **POSICIONES ABIERTAS EN BINANCE FUTURES**\n\n"
    for p in positions:
        pnl = p['unrealizedProfit']
        emoji_pnl = "🟢" if pnl >= 0 else "🔴"
        ep = p['entryPrice']
        mp = p['markPrice']
        ep_str = f"{ep:.6g}" if ep < 1 else f"{ep:.4f}"
        mp_str = f"{mp:.6g}" if mp < 1 else f"{mp:.4f}"
        msg += (
            f"• **{p['symbol']}** ({p['side']} {p['leverage']}x)\n"
            f"  Cantidad: `{p['amount']}` | Entrada: `{ep_str}`\n"
            f"  Mark: `{mp_str}` | PnL: {emoji_pnl} `{pnl:+.2f} USDT`\n\n"
        )

    await update.message.reply_text(msg, parse_mode="Markdown")

def restore_monitor(application, hedge):
    """Reinicia un monitor a partir del estado persistido."""
    symbol = hedge["symbol"]
    task = asyncio.create_task(monitorear_async(
        application, symbol, hedge["order_ids"], hedge["new_dist"],
        hedge["sl_price"], hedge["direction"], hedge["tp_side"],
        hedge["tp_pos_side"], hedge["chat_id"], hedge["tp_order_id"],
        hedge["sl_order_id"],
    ))
    MONITORING_TASKS[symbol] = {
        "task": task, "orders": hedge["order_ids"],
        "tp_order_id": hedge["tp_order_id"], "sl_order_id": hedge["sl_order_id"],
        "chat_id": hedge["chat_id"], "lado": hedge["lado"],
    }


async def apagar_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update):
        return
    keyboard = [[
        InlineKeyboardButton("Sí, apagar", callback_data="shutdown:confirm"),
        InlineKeyboardButton("Cancelar", callback_data="shutdown:cancel"),
    ]]
    await update.effective_message.reply_text(
        "⚠️ Se cancelarán las órdenes pendientes de grilla del bot. "
        "Las posiciones y los TP/SL existentes permanecerán en Binance. "
        "El monitoreo terminará y tendrás que iniciar el programa manualmente. ¿Continuar?",
        reply_markup=InlineKeyboardMarkup(keyboard),
    )


async def apagar_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global SHUTTING_DOWN
    try:
        await _apagar_callback(update, context)
    except Exception:
        logger.exception("Error inesperado durante el apagado")
        SHUTTING_DOWN = False
        for hedge in get_active_hedges():
            task = MONITORING_TASKS.get(hedge["symbol"], {}).get("task")
            if hedge["order_ids"] and (task is None or task.done()):
                restore_monitor(context.application, hedge)
        if update.effective_chat:
            await safe_send(context.bot, update.effective_chat.id,
                            "⚠️ No se completó el apagado. Revisa inmediatamente las órdenes "
                            "y posiciones en Binance; algunas grillas podrían haber sido canceladas.")


async def _apagar_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global SHUTTING_DOWN
    if not await auth_filter(update):
        return
    query = update.callback_query
    await query.answer()
    if query.data == "shutdown:cancel":
        await query.edit_message_text("Apagado cancelado.")
        return
    if SHUTTING_DOWN:
        await query.edit_message_text("Ya hay un apagado en curso.")
        return

    SHUTTING_DOWN = True
    await query.edit_message_text("⏳ Deteniendo monitores y verificando órdenes en Binance...")
    # Los monitores terminan su iteración en curso, incluidas las llamadas a
    # hilos, antes de que la cancelación de la grilla pueda comenzar.
    tasks = [info["task"] for info in MONITORING_TASKS.values()]
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    MONITORING_TASKS.clear()

    errors, warnings = [], []
    hedges = get_active_hedges()
    for hedge in hedges:
        symbol = hedge["symbol"]
        if not hedge["order_ids"]:
            errors.append(f"{symbol}: no hay IDs de grilla confirmados; revisa Binance")
            continue
        executed = False
        for oid in hedge["order_ids"]:
            try:
                order = await async_get_order(symbol, oid)
                if order.get("status") in ("NEW", "PARTIALLY_FILLED"):
                    await async_cancel_order(symbol, oid)
                    order = await async_get_order(symbol, oid)
                if order.get("status") not in ("FILLED", "CANCELED", "EXPIRED", "REJECTED"):
                    errors.append(f"{symbol} orden {oid}: estado {order.get('status')} sin confirmar")
                executed |= float(order.get("executedQty", 0)) > 0
            except Exception as e:
                errors.append(f"{symbol} orden {oid}: {e}")

        try:
            pos_long, pos_short = await async_get_positions(symbol)
            long_qty = pos_long["cantidad"] if pos_long else 0
            short_qty = pos_short["cantidad"] if pos_short else 0
            exposed = abs(long_qty - short_qty) > 1e-12
        except Exception as e:
            errors.append(f"{symbol}: no se pudieron verificar posiciones ({e})")
            exposed = True

        if executed or exposed:
            try:
                sl = await async_get_sl_order(symbol, hedge["sl_order_id"]) if hedge["sl_order_id"] else {}
                if sl.get("algoStatus") != "NEW":
                    warnings.append(f"{symbol}: Stop Loss activo no confirmado")
                tp = await async_get_order(symbol, hedge["tp_order_id"]) if hedge["tp_order_id"] else {}
                if tp.get("status") not in ("NEW", "PARTIALLY_FILLED"):
                    warnings.append(f"{symbol}: Take Profit activo no confirmado")
            except Exception as e:
                warnings.append(f"{symbol}: no se pudo verificar TP/SL ({e})")

    forced = query.data == "shutdown:force"
    if errors or (warnings and not forced):
        SHUTTING_DOWN = False
        for hedge in get_active_hedges():
            if hedge["order_ids"]:
                restore_monitor(context.application, hedge)
        details = "\n".join(errors + warnings)
        text = ("⚠️ No se apagó el bot. Las grillas ya canceladas no se recrearán. "
                "Revisa Binance; los monitores disponibles se reanudaron.\n\n" + details)
        keyboard = None
        if warnings and not errors:
            text += "\n\n¿Apagar de todos modos asumiendo el riesgo?"
            keyboard = InlineKeyboardMarkup([[
                InlineKeyboardButton("Apagar de todos modos", callback_data="shutdown:force"),
                InlineKeyboardButton("Cancelar", callback_data="shutdown:cancel"),
            ]])
        await safe_send(context.bot, query.message.chat_id, text, reply_markup=keyboard)
        return

    for hedge in get_active_hedges():
        mark_hedge_status(hedge["symbol"], "PAUSED")
    message = ("🛑 Programa apagándose. Grillas canceladas; posiciones y TP/SL "
               "existentes permanecen en Binance. No habrá monitoreo automático. "
               "Al reiniciar, las coberturas pausadas no se reanudan automáticamente.")
    if warnings:
        message += "\n⚠️ Protecciones no verificadas:\n" + "\n".join(warnings)
    await safe_send(context.bot, query.message.chat_id, message)
    context.application.stop_running()

# ─── Flujo de Conversación de Cobertura ──────────────────────────────────────

async def iniciar_cobertura(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update): return ConversationHandler.END
    if SHUTTING_DOWN:
        await update.message.reply_text("El bot se está apagando; no se aceptan nuevas coberturas.")
        return ConversationHandler.END
    await update.message.reply_text("Ingrese el símbolo del par (ejemplo: `BTCUSDT`):", parse_mode="Markdown")
    return SYMBOL

async def recibir_simbolo(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update): return ConversationHandler.END
    symbol = update.message.text.strip().upper()
    try:
        if not binance_cache.get_filters(symbol):
            raise ValueError("Símbolo no disponible en Binance Futures")
        pos_long, pos_short = await async_get_positions(symbol)
        if not pos_long or not pos_short:
            await update.message.reply_text(
                f"❌ No se detecta cobertura en `{symbol}`. Se requieren posiciones LONG y SHORT abiertas simultáneamente.",
                parse_mode="Markdown"
            )
            return ConversationHandler.END

        context.user_data['symbol'] = symbol
        context.user_data['pos_long'] = pos_long
        context.user_data['pos_short'] = pos_short

        keyboard = [
            [InlineKeyboardButton("Cerrar SHORT", callback_data="short")],
            [InlineKeyboardButton("Cerrar LONG", callback_data="long")]
        ]

        text = (
            f"📍 **Posiciones detectadas en {symbol}**:\n"
            f"• LONG: `{pos_long['cantidad']:.4f}` @ `{pos_long['precio_entrada']:.6f}`\n"
            f"• SHORT: `{pos_short['cantidad']:.4f}` @ `{pos_short['precio_entrada']:.6f}`\n\n"
            f"¿Qué posición desea cerrar?"
        )

        await update.message.reply_text(text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode="Markdown")
        return LADO
    except Exception as e:
        logger.error(f"Error consultando par {symbol}: {e}")
        await update.message.reply_text(f"Error consultando par `{symbol}`: {e}")
        return ConversationHandler.END

async def recibir_lado(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update): return ConversationHandler.END
    query = update.callback_query
    await query.answer()
    lado = query.data
    context.user_data['lado'] = lado

    keyboard = [
        [InlineKeyboardButton("5 %", callback_data="5"), InlineKeyboardButton("10 %", callback_data="10")],
        [InlineKeyboardButton("25 %", callback_data="25"), InlineKeyboardButton("50 %", callback_data="50"),
         InlineKeyboardButton("100 %", callback_data="100")]
    ]
    await query.edit_message_text(
        f"Seleccionaste cerrar **{lado.upper()}**.\nPorcentaje de monedas a cerrar:",
        reply_markup=InlineKeyboardMarkup(keyboard),
        parse_mode="Markdown"
    )
    return PCT

async def recibir_pct(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update): return ConversationHandler.END
    query = update.callback_query
    await query.answer()
    if query.data not in {"5", "10", "25", "50", "100"}:
        await query.edit_message_text("⚠️ Porcentaje inválido. Inicia /cobertura nuevamente.")
        return ConversationHandler.END
    pct = float(query.data)
    context.user_data['pct'] = pct

    pos_l, pos_s = context.user_data['pos_long'], context.user_data['pos_short']
    hedge_dist = distancia_pct(pos_l["precio_entrada"], pos_s["precio_entrada"])
    mult_distancia = 1.50 if pct == 5 else 1.20
    new_dist = hedge_dist * mult_distancia

    context.user_data['hedge_dist'] = hedge_dist
    context.user_data['new_dist'] = new_dist

    await query.edit_message_text(
        f"Distancia cobertura: `{hedge_dist:.2f}%` → Distancia órdenes ({mult_distancia}x): `{new_dist:.2f}%`\n\n"
        f"Ingresa el **Precio de inicio de cierre**:",
        parse_mode="Markdown"
    )
    return PRECIO_INICIO

async def recibir_precio_inicio(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update): return ConversationHandler.END
    try:
        precio_inicio = float(update.message.text.strip())
        if not math.isfinite(precio_inicio) or precio_inicio <= 0:
            raise ValueError("El precio debe ser positivo y finito")
        context.user_data['precio_inicio'] = precio_inicio

        wallet = await async_get_wallet_balance()
        await update.message.reply_text(
            f"Balance wallet disponible: `{wallet:.2f} USDT`\n\n"
            f"Ingresa la **Pérdida máxima en USD** a arriesgar en SL (ej. 15):",
            parse_mode="Markdown"
        )
        return PERDIDA_MAX
    except ValueError:
        await update.message.reply_text("⚠️ Precio inválido. Ingresa un número válido:")
        return PRECIO_INICIO

async def recibir_perdida_max(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update): return ConversationHandler.END
    try:
        perdida_max_usd = float(update.message.text.strip())
        if not math.isfinite(perdida_max_usd) or perdida_max_usd <= 0:
            await update.message.reply_text("El monto debe ser mayor a 0. Reintenta:")
            return PERDIDA_MAX

        context.user_data['perdida_max_usd'] = perdida_max_usd

        symbol = context.user_data['symbol']
        lado = context.user_data['lado']
        pct = context.user_data['pct']
        precio_inicio = context.user_data['precio_inicio']
        new_dist = context.user_data['new_dist']
        pos_long = context.user_data['pos_long']
        pos_short = context.user_data['pos_short']

        direction = "down" if lado == "short" else "up"
        total_qty = pos_short["cantidad"] if lado == "short" else pos_long["cantidad"]
        init_qty = float(Decimal(str(total_qty)) * Decimal(str(pct)) / Decimal("100"))
        orders = calcular_ordenes(precio_inicio, init_qty, new_dist, direction, total_qty)

        # Validación del filtro MIN_NOTIONAL de Binance
        filters_sym = binance_cache.get_filters(symbol)
        if not filters_sym:
            await update.message.reply_text("⚠️ No se pudieron consultar los filtros de Binance. Operación cancelada.")
            return ConversationHandler.END
        min_notional = filters_sym.get("minNotional", Decimal("5.0"))
        for idx, o in enumerate(orders):
            qty = Decimal(round_quantity(o["cantidad"], filters_sym["stepSize"]))
            price = Decimal(round_price(o["precio"], filters_sym["tickSize"]))
            if qty < filters_sym["minQty"] or price <= 0 or not validate_notional(qty, price, min_notional):
                await update.message.reply_text(
                    f"⚠️ La orden #{idx+1} no cumple los límites de cantidad, precio o valor mínimo "
                    f"de Binance ({min_notional} USDT). Cancela con /cancel e intenta con otro porcentaje.",
                    parse_mode="Markdown"
                )
                return PERDIDA_MAX
            o["cantidad"] = float(qty)
            o["precio"] = float(price)

        total_cerrar = sum(o["cantidad"] for o in orders)
        sl_price = calcular_sl_conservador(
            pos_long["cantidad"], pos_short["cantidad"], orders, perdida_max_usd, direction
        )
        if sl_price is None or not math.isfinite(sl_price):
            await update.message.reply_text("⚠️ No se pudo calcular un Stop Loss válido. Operación cancelada.")
            return ConversationHandler.END
        tick = filters_sym["tickSize"]
        rounding = ROUND_CEILING if direction == "down" else ROUND_FLOOR
        sl_price = float((Decimal(str(sl_price)) / tick).to_integral_value(rounding=rounding) * tick)
        if sl_price <= 0 or (direction == "down" and sl_price >= orders[0]["precio"]) or (
                direction == "up" and sl_price <= orders[0]["precio"]):
            await update.message.reply_text(
                "⚠️ El Stop Loss calculado no es válido respecto al precio inicial y al tick de Binance. "
                "Operación cancelada."
            )
            return ConversationHandler.END

        context.user_data['orders'] = orders
        context.user_data['direction'] = direction
        context.user_data['sl_price'] = sl_price

        resumen = f"📝 **RESUMEN DE OPERACIÓN** [{symbol}]\n\n"
        resumen += f"• Posición a cerrar: `{lado.upper()}`\n"
        resumen += f"• Cierre inicial: `{pct:g}%` de la posición\n"
        resumen += f"• Total en grilla: `{total_cerrar:.4f}` ({total_cerrar / total_qty * 100:.2f}% de la posición)\n"
        resumen += f"• Stop Loss Nativo: `{f'{sl_price:.6f}' if sl_price else 'N/A'}`\n"
        resumen += "  *(Se intentará colocar tras la primera ejecución; el riesgo no está garantizado.)*\n\n"
        resumen += "**Órdenes Límite (Grilla):**\n"
        for i, o in enumerate(orders):
            resumen += f"  - Ord {i+1}: `{o['cantidad']:.4f}` @ `{o['precio']:.6f}`\n"

        keyboard = [
            [InlineKeyboardButton("✅ Confirmar y Ejecutar", callback_data="confirmar")],
            [InlineKeyboardButton("❌ Cancelar", callback_data="cancelar")]
        ]

        await update.message.reply_text(resumen, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode="Markdown")
        return CONFIRMACION

    except ValueError:
        await update.message.reply_text("⚠️ Monto inválido. Ingresa un número entero/decimal:")
        return PERDIDA_MAX

async def confirmar_ejecucion(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update): return ConversationHandler.END
    query = update.callback_query
    await query.answer()
    if SHUTTING_DOWN:
        await query.edit_message_text("El bot se está apagando; operación cancelada.")
        return ConversationHandler.END

    if query.data == "cancelar":
        await query.edit_message_text("❌ Operación cancelada por el usuario.")
        return ConversationHandler.END

    await query.edit_message_text("⏳ Colocando órdenes en Binance Futures...")

    symbol = context.user_data['symbol']
    lado = context.user_data['lado']
    orders = context.user_data['orders']
    new_dist = context.user_data['new_dist']
    sl_price = context.user_data['sl_price']
    direction = context.user_data['direction']

    close_side     = "BUY"   if lado == "short" else "SELL"
    close_pos_side = "SHORT" if lado == "short" else "LONG"
    tp_side        = "SELL"  if lado == "short" else "BUY"
    tp_pos_side    = "LONG"  if lado == "short" else "SHORT"
    prev_hedge = get_hedge(symbol)
    if symbol in MONITORING_TASKS or (prev_hedge and prev_hedge["status"] in ("ACTIVE", "PAUSED")):
        await safe_send(context.bot, query.message.chat_id,
                        f"⚠️ Ya existe una cobertura activa o pausada para {symbol}. Revisa sus órdenes antes de crear otra.")
        return ConversationHandler.END

    order_ids = []
    sl_order_id = None
    try:
        current_long, current_short = await async_get_positions(symbol)
        original_long = context.user_data["pos_long"]["cantidad"]
        original_short = context.user_data["pos_short"]["cantidad"]
        if (not current_long or not current_short
                or Decimal(str(current_long["cantidad"])) != Decimal(str(original_long))
                or Decimal(str(current_short["cantidad"])) != Decimal(str(original_short))):
            await safe_send(context.bot, query.message.chat_id,
                            "⚠️ Las posiciones cambiaron desde el cálculo. No se colocaron órdenes; "
                            "inicia /cobertura nuevamente.")
            return ConversationHandler.END
        save_hedge(symbol=symbol, chat_id=query.message.chat_id, lado=lado,
                   direction=direction, new_dist=new_dist, sl_price=sl_price,
                   tp_side=tp_side, tp_pos_side=tp_pos_side, order_ids=[])
        for o in orders:
            res = await async_create_limit_order(symbol, close_side, o["cantidad"], o["precio"], close_pos_side)
            order_ids.append(res["orderId"])
            update_grid_orders(symbol, order_ids)

            # Una orden LIMIT puede ejecutarse antes de devolver la respuesta.
            # Consultar también las anteriores, que pudieron llenarse mientras se
            # colocaba el siguiente nivel, y no esperar al monitor para armar el SL.
            if sl_order_id is None:
                for oid in order_ids:
                    state = await async_get_order(symbol, oid)
                    if float(state.get("executedQty", 0)) > 0:
                        sl_side = "SELL" if direction == "down" else "BUY"
                        sl_pos_side = "LONG" if direction == "down" else "SHORT"
                        sl_res = await async_create_sl_market_order(symbol, sl_side, sl_pos_side, sl_price)
                        sl_order_id = sl_res["algoId"]
                        update_hedge_orders(symbol, sl_order_id=sl_order_id)
                        break

        # Iniciar tarea asíncrona de monitoreo
        task = asyncio.create_task(
            monitorear_async(
                context, symbol, order_ids, new_dist,
                sl_price, direction, tp_side, tp_pos_side, query.message.chat_id,
                initial_sl_id=sl_order_id
            )
        )
        MONITORING_TASKS[symbol] = {
            "task": task,
            "orders": order_ids,
            "tp_order_id": None,
            "sl_order_id": sl_order_id,
            "chat_id": query.message.chat_id,
            "lado": lado
        }

        await safe_send(
            context.bot,
            query.message.chat_id,
            f"✅ **Órdenes colocadas y monitoreo activo.**\n"
            f"SL: {'armado en Binance' if sl_order_id else 'pendiente de la primera ejecución'}.\n"
            f"Para ver el estado usa `/status` o para detener `/abortar {symbol}`",
            parse_mode="Markdown"
        )

    except Exception as e:
        logger.error(f"Error ejecutando órdenes para {symbol}: {e}")
        # Mantener las órdenes conocidas bajo monitoreo: pueden haberse ejecutado
        # parcialmente y una cancelación por sí sola no elimina la exposición.
        if order_ids and symbol not in MONITORING_TASKS:
            task = asyncio.create_task(monitorear_async(
                context, symbol, order_ids, new_dist, sl_price, direction,
                tp_side, tp_pos_side, query.message.chat_id, initial_sl_id=sl_order_id))
            MONITORING_TASKS[symbol] = {
                "task": task, "orders": order_ids, "tp_order_id": None,
                "sl_order_id": sl_order_id, "chat_id": query.message.chat_id, "lado": lado,
            }
        await safe_send(context.bot, query.message.chat_id,
                        f"❌ Error creando la grilla: {e}. Revisa Binance: "
                        "puede haber órdenes o ejecuciones cuyo resultado no se confirmó. "
                        "Las órdenes conocidas seguirán bajo monitoreo.")

    return ConversationHandler.END

async def abortar_cobertura(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update): return
    if not context.args:
        await update.message.reply_text("Uso: `/abortar SÍMBOLO` (Ej: `/abortar BTCUSDT`)", parse_mode="Markdown")
        return

    symbol = context.args[0].upper()

    # Cancelar tarea en memoria si está activa
    task_info = MONITORING_TASKS.get(symbol)
    if task_info:
        task_info["task"].cancel()
        del MONITORING_TASKS[symbol]

    # Obtener registro de persistencia
    hedge_data = get_hedge(symbol)
    canceladas = 0

    order_ids_to_cancel = set()
    sl_ids = set()
    if task_info:
        for oid in task_info.get("orders", []):
            order_ids_to_cancel.add(oid)
        if task_info.get("tp_order_id"):
            order_ids_to_cancel.add(task_info["tp_order_id"])
        if task_info.get("sl_order_id"):
            sl_ids.add(task_info["sl_order_id"])

    if hedge_data:
        for oid in hedge_data.get("order_ids", []):
            order_ids_to_cancel.add(oid)
        if hedge_data.get("tp_order_id"):
            order_ids_to_cancel.add(hedge_data["tp_order_id"])
        if hedge_data.get("sl_order_id"):
            sl_ids.add(hedge_data["sl_order_id"])

    failures = []
    for oid in order_ids_to_cancel:
        res = await async_cancel_order(symbol, oid)
        if res:
            canceladas += 1
        else:
            try:
                status = (await async_get_order(symbol, oid)).get("status")
                if status not in ("FILLED", "CANCELED", "EXPIRED", "REJECTED"):
                    failures.append(str(oid))
            except Exception:
                failures.append(str(oid))

    for oid in sl_ids:
        try:
            await async_cancel_sl_order(symbol, oid)
            canceladas += 1
        except Exception as e:
            logger.warning("No se pudo cancelar SL %s: %s", oid, e)
            failures.append(f"SL {oid}")

    if hedge_data and not failures:
        mark_hedge_status(symbol, "ABORTED")

    await update.message.reply_text(
        f"🛑 Monitoreo detenido; {canceladas} cancelaciones confirmadas para `{symbol}`.\n"
        f"Las posiciones quedan intactas y pueden quedar sin protección. "
        f"{'⚠️ Revisa estas órdenes: ' + ', '.join(failures) if failures else ''}",
        parse_mode="Markdown"
    )

async def cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await auth_filter(update): return ConversationHandler.END
    context.user_data.clear()
    await update.message.reply_text("Operación o menú interactivo cancelado.")
    return ConversationHandler.END
