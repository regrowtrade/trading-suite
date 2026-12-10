"""Vigilancia del acceso a Binance.

Comprueba de forma periódica que Binance acepte las consultas firmadas del bot
(red, clave de API e IP autorizada). Cuando deja de aceptarlas avisa por Telegram
al chat autorizado, repite el aviso cada cierto tiempo y notifica cuando el
acceso se recupera. Sin este aviso, una VPN desconectada o una IP no autorizada
dejan al bot sin ver posiciones ni colocar protecciones sin que el usuario lo note.
"""

import asyncio
import re
import time

from binance.exceptions import BinanceAPIException

from config import ALLOWED_CHAT_ID, binance_client, logger
from bot_handlers import safe_send

# Segundos entre comprobaciones
CHECK_INTERVAL = 15
# Fallo consecutivo mínimo antes de avisar, por tipo: los fallos breves de red no avisan
ALERT_DELAY = {"auth": 15, "limit": 15, "network": 60}
# Segundos entre recordatorios mientras Binance siga inaccesible
REMINDER_INTERVAL = 3600

# Códigos con los que Binance rechaza la clave, la firma, la IP o los permisos de la API
_AUTH_CODES = (-2014, -2015, -2016, -1022, -1023)
_REQUEST_IP = re.compile(r"request ip:\s*([0-9A-Fa-f:.]+)")


# ─── Comprobación y clasificación de fallos ─────────────────────────────────

def _sync_check_access() -> None:
    """Consulta firmada mínima a Binance; lanza su excepción si el acceso falla."""
    binance_client.futures_account_balance()


def describe_failure(e: Exception) -> tuple[str, str, str]:
    """Clasifica un fallo de acceso y devuelve (tipo, motivo, sugerencia)."""
    if isinstance(e, BinanceAPIException) and e.code:
        if e.code in _AUTH_CODES:
            ip = _REQUEST_IP.search(e.message or "")
            ip_txt = f" IP de salida: {ip.group(1)}." if ip else ""
            return (
                "auth",
                f"Binance rechazó la clave de API (error {e.code}).{ip_txt}",
                "Revisa que la VPN esté conectada o que esa IP esté autorizada en tu clave de Binance.",
            )
        if e.code == -1021:
            return (
                "auth",
                "Binance rechazó la consulta porque la hora del equipo no coincide (error -1021).",
                "Revisa la fecha y la hora del equipo.",
            )
        if e.code == -1003:
            return (
                "limit",
                "Binance limitó las consultas del bot (error -1003).",
                "Suele durar unos minutos; evita reiniciar el bot.",
            )
        return (
            "network",
            f"Binance respondió con el error {e.code}: {e.message}",
            "Revisa la conexión a internet o la VPN.",
        )
    return (
        "network",
        f"Binance no respondió ({type(e).__name__}).",
        "Revisa la conexión a internet o la VPN.",
    )


def format_duration(seconds: float) -> str:
    """Duración en texto corto: '45 s', '3 min 20 s', '2 h 05 min'."""
    seconds = int(seconds)
    if seconds < 60:
        return f"{seconds} s"
    minutes, seconds = divmod(seconds, 60)
    if minutes < 60:
        return f"{minutes} min {seconds} s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours} h {minutes:02d} min"


def build_outage_notice(elapsed: float, reason: str, hint: str, reminder: bool = False) -> str:
    estado = "sigue sin" if reminder else "no tiene"
    return (
        f"🔴 El bot {estado} acceso a Binance (desde hace {format_duration(elapsed)}).\n"
        f"{reason}\n"
        f"{hint}"
    )


# ─── Bucle de vigilancia ────────────────────────────────────────────────────

async def watchdog_task(application):
    down_since = None   # inicio de la racha de fallos actual (None si hay acceso)
    noticed = False     # el aviso de caída ya llegó a Telegram
    last_notice = 0.0
    verified = False    # la primera comprobación correcta deja constancia en el registro
    chat_id = int(ALLOWED_CHAT_ID)

    while True:
        try:
            await asyncio.to_thread(_sync_check_access)
            failure = None
        except Exception as e:
            failure = describe_failure(e)

        now = time.monotonic()
        if failure is None:
            if not verified:
                logger.info("[Conexion] Acceso a Binance verificado.")
                verified = True
            if noticed:
                duracion = format_duration(now - down_since)
                logger.info(f"[Conexion] Acceso a Binance recuperado tras {duracion}.")
                await safe_send(
                    application.bot, chat_id,
                    f"✅ Acceso a Binance recuperado. El bot estuvo sin acceso {duracion}.",
                )
            down_since, noticed = None, False
        else:
            tipo, motivo, sugerencia = failure
            if down_since is None:
                down_since = now
                logger.error(f"[Conexion] Binance inaccesible: {motivo}")
            else:
                elapsed = now - down_since
                reminder = noticed and now - last_notice >= REMINDER_INTERVAL
                if (not noticed and elapsed >= ALERT_DELAY[tipo]) or reminder:
                    # Si Telegram no acepta el mensaje se reintenta en la siguiente vuelta
                    if await safe_send(
                        application.bot, chat_id,
                        build_outage_notice(elapsed, motivo, sugerencia, reminder),
                    ) is not None:
                        noticed = True
                        last_notice = now
                        logger.info(f"[Conexion] {'Recordatorio' if reminder else 'Aviso de caída'} enviado por Telegram.")

        await asyncio.sleep(CHECK_INTERVAL)
