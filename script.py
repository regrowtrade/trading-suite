import signal
import asyncio
import time
from telegram.ext import (
    Application,
    CommandHandler,
    MessageHandler,
    CallbackQueryHandler,
    ConversationHandler,
    filters,
)

from config import TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID_ALERTAS, logger
from database import init_db, get_active_hedges, get_active_tp_monitors, get_active_protections
from binance_service import binance_cache
from bot_handlers import (
    start,
    help_command,
    status_command,
    posiciones_command,
    apagar_command,
    apagar_callback,
    abortar_cobertura,
    cancel,
    iniciar_cobertura,
    recibir_simbolo,
    recibir_lado,
    recibir_pct,
    recibir_precio_inicio,
    recibir_perdida_max,
    confirmar_ejecucion,
    restore_monitor,
    safe_send,
    SYMBOL,
    LADO,
    PCT,
    PRECIO_INICIO,
    PERDIDA_MAX,
    CONFIRMACION,
)
from auto_tp import (
    build_tp_conversation_handler,
    restore_tp_monitor,
    tpstatus_command,
    tpcancel_command,
)
from alerts import run_alerts
from protection import (
    build_protection_conversation_handler,
    restore_protection_monitor,
    protecciones_command,
    protegercancelar_command,
    config_command,
    vigilante_command,
    vigilante_task,
)
from binance_watchdog import watchdog_task

# Tareas de segundo plano lanzadas en post_init; se cancelan al detener la aplicación
BACKGROUND_TASKS = []


def _spawn(coro) -> None:
    """Lanza una tarea de segundo plano conservando su referencia."""
    BACKGROUND_TASKS.append(asyncio.create_task(coro))


def preload_binance_filters(max_wait: float = 60.0, delay: float = 5.0) -> None:
    """
    Precarga los filtros de símbolos esperando a que la red esté disponible.

    Al encender el equipo el servicio arranca antes de que haya red. En vez de
    fallar, reintenta durante max_wait segundos. Si Binance sigue sin responder,
    el bot arranca igual (los filtros se recargan al usarse) y el vigilante de
    conexión avisa por Telegram.
    """
    deadline = time.monotonic() + max_wait
    while True:
        try:
            binance_cache.refresh()
            return
        except Exception as e:
            logger.warning(f"Binance aún no responde ({str(e)[:120]}). Reintento en {delay:.0f} s...")
            if time.monotonic() >= deadline:
                logger.error("No se pudieron cargar los filtros de Binance: se arranca sin caché.")
                return
            time.sleep(delay)


async def post_init(application: Application):
    """
    Se ejecuta al iniciar el event loop.
    Restaura y reconecta automáticamente las coberturas y los monitores TP
    activos desde SQLite tras un reinicio, y arranca el escáner de alertas.
    """
    logger.info("Verificando coberturas activas en SQLite...")
    active_hedges = get_active_hedges()
    if not active_hedges:
        logger.info("No hay coberturas pendientes de restauración.")
    else:
        logger.info(f"Reactivando {len(active_hedges)} coberturas activas desde SQLite...")
        for h in active_hedges:
            restore_monitor(application, h)
            await safe_send(
                application.bot,
                h['chat_id'],
                f"🔄 **Servidor Reiniciado**: Monitoreo reconectado automáticamente para `{h['symbol']}`.\n"
                f"Tus órdenes y Stop Loss siguen protegidos.",
                parse_mode="Markdown"
            )

    logger.info("Verificando monitores de Take Profit activos en SQLite...")
    active_tps = get_active_tp_monitors()
    if not active_tps:
        logger.info("No hay monitores TP pendientes de restauración.")
    else:
        logger.info(f"Reactivando {len(active_tps)} monitores TP desde SQLite...")
        for tp in active_tps:
            if tp.get("mode") != "clean":
                restore_tp_monitor(application, tp)

    logger.info("Verificando protecciones activas en SQLite...")
    active_prots = get_active_protections()
    if not active_prots:
        logger.info("No hay protecciones pendientes de restauración.")
    else:
        logger.info(f"Reactivando {len(active_prots)} protecciones desde SQLite...")
        for p in active_prots:
            restore_protection_monitor(application, p)

    logger.info("Arrancando vigilante de protecciones automáticas...")
    _spawn(vigilante_task(application))

    logger.info("Arrancando vigilante de conexión con Binance...")
    _spawn(watchdog_task(application))

    if TELEGRAM_CHAT_ID_ALERTAS:
        logger.info(f"Arrancando escáner de alertas hacia el canal {TELEGRAM_CHAT_ID_ALERTAS}...")
        _spawn(run_alerts(application.bot, TELEGRAM_CHAT_ID_ALERTAS))
    else:
        logger.warning("Escáner de alertas desactivado: TELEGRAM_CHAT_ID_ALERTAS no configurado.")


async def post_stop(application: Application):
    """Cancela las tareas de segundo plano para que el bucle de eventos se cierre sin avisos."""
    for task in BACKGROUND_TASKS:
        task.cancel()
    if BACKGROUND_TASKS:
        await asyncio.gather(*BACKGROUND_TASKS, return_exceptions=True)
        BACKGROUND_TASKS.clear()


def main():
    logger.info("Iniciando Regrow Trade Sentinel v1.0...")

    # 1. Inicializar almacenamiento SQLite
    init_db()

    # 2. Pre-cargar filtros de símbolos en memoria (esperando a que haya red)
    preload_binance_filters()

    # 3. Construir aplicación de Telegram con hook post_init
    app = Application.builder().token(TELEGRAM_BOT_TOKEN).post_init(post_init).post_stop(post_stop).build()

    # 4. Flujo interactivo de cobertura
    conv_handler = ConversationHandler(
        entry_points=[CommandHandler("cobertura", iniciar_cobertura)],
        states={
            SYMBOL: [MessageHandler(filters.TEXT & ~filters.COMMAND, recibir_simbolo)],
            LADO: [CallbackQueryHandler(recibir_lado)],
            PCT: [CallbackQueryHandler(recibir_pct)],
            PRECIO_INICIO: [MessageHandler(filters.TEXT & ~filters.COMMAND, recibir_precio_inicio)],
            PERDIDA_MAX: [MessageHandler(filters.TEXT & ~filters.COMMAND, recibir_perdida_max)],
            CONFIRMACION: [CallbackQueryHandler(confirmar_ejecucion)],
        },
        fallbacks=[
            CommandHandler("cancel", cancel),
            CommandHandler("abortar", abortar_cobertura)
        ],
        per_message=False,
    )

    # 5. Registrar Handlers y Comandos
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CommandHandler("status", status_command))
    app.add_handler(CommandHandler("posiciones", posiciones_command))
    app.add_handler(CommandHandler("apagar", apagar_command))
    app.add_handler(CallbackQueryHandler(apagar_callback, pattern=r"^shutdown:(confirm|cancel|force)$"))
    app.add_handler(CommandHandler("abortar", abortar_cobertura))
    app.add_handler(conv_handler)

    # Módulo de Take Profit automático
    app.add_handler(build_tp_conversation_handler())
    app.add_handler(CommandHandler("tpstatus", tpstatus_command))
    app.add_handler(CommandHandler("tpcancel", tpcancel_command))

    # Módulo de Protección automática (cobertura de riesgo controlado)
    app.add_handler(build_protection_conversation_handler())
    app.add_handler(CommandHandler("protecciones", protecciones_command))
    app.add_handler(CommandHandler("protegercancelar", protegercancelar_command))
    app.add_handler(CommandHandler("config", config_command))
    app.add_handler(CommandHandler("vigilante", vigilante_command))

    logger.info("Bot listo y escuchando en Telegram.")

    # 6. Ejecutar polling con manejo seguro de señales de terminación
    app.run_polling(
        drop_pending_updates=True,
        close_loop=True,
        stop_signals=(signal.SIGTERM, signal.SIGINT, signal.SIGABRT)
    )


if __name__ == "__main__":
    main()
