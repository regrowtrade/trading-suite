import sqlite3
import json
from datetime import datetime, timezone
from config import logger

DB_FILE = "hedge_state.db"
_UNSET = object()

def get_connection():
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    """Inicializa la tabla de coberturas si no existe."""
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS active_hedges (
                symbol TEXT PRIMARY KEY,
                chat_id INTEGER NOT NULL,
                lado TEXT NOT NULL,
                direction TEXT NOT NULL,
                new_dist REAL NOT NULL,
                sl_price REAL,
                tp_side TEXT NOT NULL,
                tp_pos_side TEXT NOT NULL,
                order_ids TEXT NOT NULL,
                tp_order_id INTEGER,
                sl_order_id INTEGER,
                status TEXT NOT NULL DEFAULT 'ACTIVE',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS tp_monitors (
                symbol TEXT PRIMARY KEY,
                chat_id INTEGER NOT NULL,
                side TEXT NOT NULL,
                take_profit REAL NOT NULL,
                order_id INTEGER,
                entry_price REAL,
                status TEXT NOT NULL DEFAULT 'ACTIVE',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
        """)
        conn.commit()
    logger.info("Base de datos SQLite de persistencia inicializada correctamente.")

def save_hedge(symbol: str, chat_id: int, lado: str, direction: str, new_dist: float,
               sl_price: float | None, tp_side: str, tp_pos_side: str, order_ids: list):
    """Guarda o actualiza una cobertura activa."""
    now = datetime.now(timezone.utc).isoformat()
    order_ids_json = json.dumps(order_ids)
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO active_hedges (
                symbol, chat_id, lado, direction, new_dist, sl_price,
                tp_side, tp_pos_side, order_ids, status, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?, ?)
            ON CONFLICT(symbol) DO UPDATE SET
                chat_id=excluded.chat_id,
                lado=excluded.lado,
                direction=excluded.direction,
                new_dist=excluded.new_dist,
                sl_price=excluded.sl_price,
                tp_side=excluded.tp_side,
                tp_pos_side=excluded.tp_pos_side,
                order_ids=excluded.order_ids,
                tp_order_id=NULL,
                sl_order_id=NULL,
                status='ACTIVE',
                updated_at=excluded.updated_at
        """, (symbol, chat_id, lado, direction, new_dist, sl_price, tp_side, tp_pos_side, order_ids_json, now, now))
        conn.commit()

def update_hedge_orders(symbol: str, tp_order_id=_UNSET, sl_order_id=_UNSET):
    """Actualiza los IDs de órdenes de TP o SL nativo en Binance."""
    now = datetime.now(timezone.utc).isoformat()
    with get_connection() as conn:
        cursor = conn.cursor()
        if tp_order_id is not _UNSET and sl_order_id is not _UNSET:
            cursor.execute("""
                UPDATE active_hedges SET tp_order_id=?, sl_order_id=?, updated_at=? WHERE symbol=?
            """, (tp_order_id, sl_order_id, now, symbol))
        elif tp_order_id is not _UNSET:
            cursor.execute("""
                UPDATE active_hedges SET tp_order_id=?, updated_at=? WHERE symbol=?
            """, (tp_order_id, now, symbol))
        elif sl_order_id is not _UNSET:
            cursor.execute("""
                UPDATE active_hedges SET sl_order_id=?, updated_at=? WHERE symbol=?
            """, (sl_order_id, now, symbol))
        conn.commit()

def mark_hedge_status(symbol: str, status: str):
    """Actualiza el estado de la cobertura ('COMPLETED', 'STOPPED', 'ABORTED')."""
    now = datetime.now(timezone.utc).isoformat()
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            UPDATE active_hedges SET status=?, updated_at=? WHERE symbol=?
        """, (status, now, symbol))
        conn.commit()

def update_grid_orders(symbol: str, order_ids: list):
    """Persiste cada orden de grilla tan pronto como Binance la confirma."""
    with get_connection() as conn:
        conn.execute(
            "UPDATE active_hedges SET order_ids=?, updated_at=? WHERE symbol=?",
            (json.dumps(order_ids), datetime.now(timezone.utc).isoformat(), symbol),
        )

def get_active_hedges() -> list[dict]:
    """Recupera todas las coberturas con estado 'ACTIVE' para restaurarlas tras reinicio."""
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM active_hedges WHERE status='ACTIVE'")
        rows = cursor.fetchall()
        result = []
        for r in rows:
            d = dict(r)
            d['order_ids'] = json.loads(d['order_ids'])
            result.append(d)
        return result

def get_hedge(symbol: str) -> dict | None:
    """Recupera la información de cobertura para un símbolo específico."""
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM active_hedges WHERE symbol=?", (symbol,))
        row = cursor.fetchone()
        if row:
            d = dict(row)
            d['order_ids'] = json.loads(d['order_ids'])
            return d
        return None

# ─── Persistencia de Monitores de Take Profit Automático ─────────────────────

def save_tp_monitor(symbol: str, chat_id: int, take_profit: float, side: str):
    """Crea o reinicia un monitor de Take Profit automático para un símbolo."""
    now = datetime.now(timezone.utc).isoformat()
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO tp_monitors (symbol, chat_id, side, take_profit, status, created_at, updated_at)
            VALUES (?, ?, ?, ?, 'ACTIVE', ?, ?)
            ON CONFLICT(symbol) DO UPDATE SET
                chat_id=excluded.chat_id,
                side=excluded.side,
                take_profit=excluded.take_profit,
                order_id=NULL,
                entry_price=NULL,
                status='ACTIVE',
                updated_at=excluded.updated_at
        """, (symbol, chat_id, side, take_profit, now, now))
        conn.commit()

def update_tp_monitor(symbol: str, order_id=_UNSET, entry_price=_UNSET):
    """Actualiza la orden TP vigente y/o el precio de entrada asociado."""
    now = datetime.now(timezone.utc).isoformat()
    with get_connection() as conn:
        cursor = conn.cursor()
        if order_id is not _UNSET and entry_price is not _UNSET:
            cursor.execute("""
                UPDATE tp_monitors SET order_id=?, entry_price=?, updated_at=? WHERE symbol=?
            """, (order_id, entry_price, now, symbol))
        elif order_id is not _UNSET:
            cursor.execute("""
                UPDATE tp_monitors SET order_id=?, updated_at=? WHERE symbol=?
            """, (order_id, now, symbol))
        elif entry_price is not _UNSET:
            cursor.execute("""
                UPDATE tp_monitors SET entry_price=?, updated_at=? WHERE symbol=?
            """, (entry_price, now, symbol))
        conn.commit()

def mark_tp_status(symbol: str, status: str):
    """Actualiza el estado del monitor TP ('CLOSED', 'HEDGE_ACTIVATED', 'STOPPED')."""
    now = datetime.now(timezone.utc).isoformat()
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            UPDATE tp_monitors SET status=?, updated_at=? WHERE symbol=?
        """, (status, now, symbol))
        conn.commit()

def get_tp_monitor(symbol: str) -> dict | None:
    """Recupera el monitor TP para un símbolo específico."""
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM tp_monitors WHERE symbol=?", (symbol,))
        row = cursor.fetchone()
        return dict(row) if row else None

def get_active_tp_monitors() -> list[dict]:
    """Recupera todos los monitores TP con estado 'ACTIVE' para restaurarlos tras reinicio."""
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM tp_monitors WHERE status='ACTIVE'")
        return [dict(r) for r in cursor.fetchall()]
