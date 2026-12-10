import os
import logging
from dotenv import load_dotenv
from binance.client import Client

# Configuración global de logging con timestamps y nivel estructurado
logging.basicConfig(
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    level=logging.INFO
)
logger = logging.getLogger("trading_suite")

# httpx registra cada petición con su URL completa, que incluye el token del bot.
# Se limita a avisos y errores para no dejar el token en los registros.
logging.getLogger("httpx").setLevel(logging.WARNING)

load_dotenv()

# Variables de Entorno
BINANCE_API_KEY = os.getenv("BINANCE_API_KEY")
BINANCE_SECRET_KEY = os.getenv("BINANCE_SECRET_KEY")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
TELEGRAM_CHAT_ID_ALERTAS = os.getenv("TELEGRAM_CHAT_ID_ALERTAS")
ALLOWED_CHAT_ID = TELEGRAM_CHAT_ID

# Validaciones Críticas de Seguridad
if not TELEGRAM_BOT_TOKEN:
    raise ValueError("CRÍTICO: TELEGRAM_BOT_TOKEN no configurado en variables de entorno / .env")
if not ALLOWED_CHAT_ID:
    raise ValueError("CRÍTICO: TELEGRAM_CHAT_ID no configurado en variables de entorno / .env. Configure un ID para restringir acceso.")
if not TELEGRAM_CHAT_ID_ALERTAS:
    logger.warning("TELEGRAM_CHAT_ID_ALERTAS no configurado: el escáner de alertas de mercado quedará desactivado.")

# Cliente Central de Binance
# ping=False: este módulo se importa al arrancar el servicio, que en el encendido
# del equipo puede ejecutarse antes de que la red esté disponible.
binance_client = Client(BINANCE_API_KEY, BINANCE_SECRET_KEY, tld='com',
                        requests_params={"timeout": 10}, ping=False)
