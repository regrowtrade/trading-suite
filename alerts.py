"""Escáner de movimiento de mercado (pumps/dumps) integrado como tarea asíncrona.

Convierte el bot original de alertas (criptomovementalerts) en un módulo que corre
dentro del mismo event loop del bot unificado. Las alertas se envían al canal
privado configurado en TELEGRAM_CHAT_ID_ALERTAS.
"""

import asyncio
import time
from collections import defaultdict
from datetime import datetime
from zoneinfo import ZoneInfo

from binance.exceptions import BinanceAPIException

from config import logger, binance_client

# ====== Parámetros de Escaneo ======
VARIACION_30M = 5.0
VARIACION_30M_LOWVOL = 7.0
VARIACION_FAST_2M = 2.0
MIN_QUOTE_VOL = 100_000_000  # 100M USDT
TOP_SIMBOLOS = 80
SLEEP_ENTRE_KLINES = 0.1
SLEEP_CICLO = 30
REFRESH_SIMBOLOS_CADA = 600  # 10 min

# ====== Zona Horaria y Estadísticas ======
VET_TIMEZONE = ZoneInfo("America/Caracas")
alert_stats = defaultdict(int)

_ultimo_reporte_enviado = ""
_ultimo_reset_diario = ""

_simbolos_usdt = []
_simbolos_last_refresh = 0.0


# ====== Estadísticas por Franja Horaria (VET) ======

def get_time_bucket(dt_vet: datetime) -> str:
    """Determina la franja horaria de 4 horas correspondiente en horario VET."""
    hour = dt_vet.hour
    if 0 <= hour < 4:
        return "12:00 AM - 04:00 AM"
    elif 4 <= hour < 8:
        return "04:00 AM - 08:00 AM"
    elif 8 <= hour < 12:
        return "08:00 AM - 12:00 PM"
    elif 12 <= hour < 16:
        return "12:00 PM - 04:00 PM"
    elif 16 <= hour < 20:
        return "04:00 PM - 08:00 PM"
    else:
        return "08:00 PM - 12:00 AM"


def registrar_alerta_horaria() -> str:
    """Registra la alerta en la franja horaria de Venezuela actual y devuelve la franja asignada."""
    now_vet = datetime.now(VET_TIMEZONE)
    bucket = get_time_bucket(now_vet)
    alert_stats[bucket] += 1
    return bucket


def obtener_resumen_estadisticas() -> str:
    """Genera un bloque de texto en formato Markdown para las estadísticas horarias."""
    time_slots = [
        "08:00 AM - 12:00 PM",
        "12:00 PM - 04:00 PM",
        "04:00 PM - 08:00 PM",
        "08:00 PM - 12:00 AM",
        "12:00 AM - 04:00 AM",
        "04:00 AM - 08:00 AM",
    ]
    texto = "📊 *REPORTE DE VOLATILIDAD - ESTADÍSTICAS (VET)*\n"
    texto += "───────────────\n"
    total_alertas = 0
    for slot in time_slots:
        count = alert_stats.get(slot, 0)
        total_alertas += count
        texto += f"• `{slot}`: *{count}* alertas\n"
    texto += f"\n📈 *Total acumulado:* *{total_alertas}* alertas"
    return texto


# ====== Envío a Telegram ======

async def send_alert(bot, chat_id: str, message: str) -> None:
    try:
        await bot.send_message(chat_id, message, parse_mode="Markdown", disable_web_page_preview=True)
    except Exception as e:
        logger.warning(f"[Alertas] Error enviando a Telegram (reintento en texto plano): {e}")
        try:
            await bot.send_message(chat_id, message, disable_web_page_preview=True)
        except Exception as e2:
            logger.error(f"[Alertas] No se pudo enviar mensaje a Telegram: {e2}")


async def verificar_envio_reporte_programado(bot, chat_id):
    """Envía el resumen de estadísticas 1 minuto antes del cambio de franja horaria VET."""
    global _ultimo_reporte_enviado, _ultimo_reset_diario

    now_vet = datetime.now(VET_TIMEZONE)
    horas_objetivo = [3, 7, 11, 15, 19, 23]

    if now_vet.hour in horas_objetivo and now_vet.minute == 59:
        clave_minuto = now_vet.strftime("%Y-%m-%d-%H:%M")
        if _ultimo_reporte_enviado != clave_minuto:
            logger.info(f"[Alertas] Enviando reporte de cierre de bloque VET ({clave_minuto})...")
            await send_alert(bot, chat_id, obtener_resumen_estadisticas())
            _ultimo_reporte_enviado = clave_minuto

            if now_vet.hour == 23:
                alert_stats.clear()
                _ultimo_reset_diario = now_vet.strftime("%Y-%m-%d")
                logger.info("[Alertas] Contadores de estadísticas reiniciados (nuevo día VET).")

    # Respaldo: reiniciar contadores al cruzar la medianoche si no se hizo a las 23:59
    ahora_vet = datetime.now(VET_TIMEZONE)
    hoy = ahora_vet.strftime("%Y-%m-%d")
    if ahora_vet.hour == 0 and _ultimo_reset_diario != hoy:
        alert_stats.clear()
        _ultimo_reset_diario = hoy


# ====== Datos de Mercado ======

async def cargar_simbolos_usdt():
    global _simbolos_usdt, _simbolos_last_refresh
    ahora = time.time()
    if (ahora - _simbolos_last_refresh > REFRESH_SIMBOLOS_CADA) or not _simbolos_usdt:
        try:
            lista_ticks = await asyncio.to_thread(binance_client.futures_symbol_ticker)
            _simbolos_usdt = [t['symbol'] for t in lista_ticks if t['symbol'].endswith('USDT')]
            _simbolos_last_refresh = ahora
            logger.info(f"[Alertas] Símbolos USDT actualizados: {len(_simbolos_usdt)}")
        except Exception as e:
            logger.error(f"[Alertas] No se pudo cargar símbolos: {e}")
    return _simbolos_usdt


async def get_klines_safe(symbol, limit=30):
    """Obtiene klines con manejo de errores y respeto del rate limit."""
    try:
        return await asyncio.to_thread(
            binance_client.futures_klines, symbol=symbol, interval='1m', limit=limit
        )
    except BinanceAPIException as e:
        if e.status_code == 429:
            logger.warning("[Alertas] Rate limit alcanzado. Durmiendo 10s...")
            await asyncio.sleep(10)
        return None
    except Exception:
        return None


def human_format(num):
    magnitude = 0
    while abs(num) >= 1000:
        magnitude += 1
        num /= 1000.0
    return f"{num:.2f}{['', 'K', 'M', 'B', 'T'][magnitude]}"


def evaluar_porcentajes(symbol, klines, info_24h):
    """Evalúa variaciones 30m/2m y devuelve el mensaje de alerta (o None)."""
    if not klines or len(klines) < 30:
        return None

    closes = [float(kline[4]) for kline in klines]

    p_inicial_30m = closes[0]
    p_final = closes[-1]
    p_inicial_2m = closes[-3]

    qvol = float(info_24h.get('quoteVolume', 0))
    var_30m = ((p_final - p_inicial_30m) / p_inicial_30m) * 100
    var_2m = ((p_final - p_inicial_2m) / p_inicial_2m) * 100

    msg = ""

    # Lógica SHORT / LONG 30m
    abs_var_30m = abs(var_30m)
    umbral = VARIACION_30M if qvol > MIN_QUOTE_VOL else VARIACION_30M_LOWVOL

    if abs_var_30m >= umbral:
        tipo = "🚀 *PUMP DETECTADO*" if var_30m > 0 else "🔥 *DUMP DETECTADO*"
        msg += f"{tipo}\nSímbolo: #{symbol}\nVar 30m: {var_30m:.2f}%\n"

    # Lógica FAST 2m
    if abs(var_2m) >= VARIACION_FAST_2M:
        tipo_rapido = "🚀 *PUMP RÁPIDO*" if var_2m > 0 else "🔥 *DUMP RÁPIDO*"
        msg += f"⚡ {tipo_rapido}\nSímbolo: #{symbol}\nVar 2m: {var_2m:.2f}%\n"

    if msg:
        franja_actual = registrar_alerta_horaria()
        msg += f"\n💰 Vol 24h: ${human_format(qvol)}\n"
        msg += f"💵 Precio actual: {p_final}\n"
        msg += f"🕒 Franja: `{franja_actual}`\n"
        msg += f"🔗 [Gráfica en Binance](https://www.binance.com/en/futures/{symbol})"
        return msg
    return None


async def ciclo(bot, chat_id):
    simbolos = await cargar_simbolos_usdt()

    info24_list = await asyncio.to_thread(binance_client.futures_ticker)
    info24_map = {x['symbol']: x for x in info24_list if x['symbol'] in simbolos}

    candidatos = sorted(
        info24_map.values(),
        key=lambda x: float(x['quoteVolume']),
        reverse=True
    )[:TOP_SIMBOLOS]

    logger.info(f"[Alertas] Iniciando escaneo de {len(candidatos)} tokens...")

    for item in candidatos:
        symbol = item['symbol']
        klines = await get_klines_safe(symbol)
        if klines:
            msg = evaluar_porcentajes(symbol, klines, item)
            if msg:
                await send_alert(bot, chat_id, msg)
        await asyncio.sleep(SLEEP_ENTRE_KLINES)


async def run_alerts(bot, chat_id):
    """Bucle principal del escáner. Se lanza como tarea asíncrona en segundo plano."""
    await send_alert(bot, chat_id, "🤖 *Bot de Escaneo Iniciado con Reportes Programados VET*")
    while True:
        try:
            await ciclo(bot, chat_id)
            await verificar_envio_reporte_programado(bot, chat_id)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"[Alertas] Error en ciclo de escaneo: {e}")
        await asyncio.sleep(SLEEP_CICLO)
