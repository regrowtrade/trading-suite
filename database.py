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
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS protections (
                symbol TEXT PRIMARY KEY,
                chat_id INTEGER NOT NULL,
                direction TEXT NOT NULL,
                risk_pct REAL NOT NULL,
                risk_usd REAL NOT NULL,
                dist_pct REAL NOT NULL,
                num_recompras INTEGER NOT NULL,
                entry_price REAL NOT NULL,
                entry_qty REAL NOT NULL,
                total_qty REAL NOT NULL,
                avg_price REAL NOT NULL,
                trigger_price REAL NOT NULL,
                entry_order_ids TEXT NOT NULL DEFAULT '[]',
                recompra_order_ids TEXT NOT NULL,
                protection_order_id INTEGER,
                status TEXT NOT NULL DEFAULT 'ACTIVE',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
        """)
        for table, columns in {
            "protections": {
                "entry_order_ids": "TEXT NOT NULL DEFAULT '[]'",
                "working_type": "TEXT",
                "tp_filled_at_start": "REAL NOT NULL DEFAULT 0",
                "rearm_pending": "INTEGER NOT NULL DEFAULT 0",
                "pending_order": "TEXT",
                "clean_tp_enabled": "INTEGER NOT NULL DEFAULT 0",
            },
            "tp_monitors": {
                "filled_qty": "REAL NOT NULL DEFAULT 0",
                "order_filled_qty": "REAL NOT NULL DEFAULT 0",
                "pending_client_id": "TEXT",
                "mode": "TEXT NOT NULL DEFAULT 'manual'",
            },
        }.items():
            existing = {row["name"] for row in cursor.execute(f"PRAGMA table_info({table})")}
            for name, definition in columns.items():
                if name not in existing:
                    cursor.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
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

def save_tp_monitor(symbol: str, chat_id: int, take_profit: float, side: str, mode: str = "manual"):
    """Crea o reinicia un monitor de Take Profit automático para un símbolo."""
    now = datetime.now(timezone.utc).isoformat()
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO tp_monitors (symbol, chat_id, side, take_profit, mode, status, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, 'ACTIVE', ?, ?)
            ON CONFLICT(symbol) DO UPDATE SET
                chat_id=excluded.chat_id,
                side=excluded.side,
                take_profit=excluded.take_profit,
                mode=excluded.mode,
                order_id=NULL,
                entry_price=NULL,
                order_filled_qty=0,
                pending_client_id=NULL,
                status='ACTIVE',
                updated_at=excluded.updated_at
        """, (symbol, chat_id, side, take_profit, mode, now, now))
        conn.commit()

def update_tp_monitor(symbol: str, order_id: int | None, entry_price: float | None = None,
                      pending_client_id: str | None = None):
    """Guarda el intento de colocación del TP o confirma su orden de Binance."""
    now = datetime.now(timezone.utc).isoformat()
    with get_connection() as conn:
        conn.execute("""
            UPDATE tp_monitors SET order_id=?, entry_price=?, pending_client_id=?, order_filled_qty=0,
                updated_at=? WHERE symbol=?
        """, (order_id, entry_price, pending_client_id, now, symbol))


def update_tp_percentage(symbol: str, take_profit: float):
    with get_connection() as conn:
        conn.execute("UPDATE tp_monitors SET take_profit=? WHERE symbol=?", (take_profit, symbol))

def record_tp_fill(symbol: str, order_id: int, executed_qty: float):
    """Acumula ejecuciones del TP sin contar dos veces la misma cantidad."""
    with get_connection() as conn:
        conn.execute("""
            UPDATE tp_monitors
            SET filled_qty=filled_qty + (? - order_filled_qty), order_filled_qty=?
            WHERE symbol=? AND order_id=? AND order_filled_qty < ?
        """, (executed_qty, executed_qty, symbol, order_id, executed_qty))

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

# ─── Persistencia de Protecciones (Cobertura de Protección) ───────────────────

def save_protection(symbol: str, chat_id: int, direction: str, risk_pct: float, risk_usd: float,
                    dist_pct: float, num_recompras: int, entry_price: float, entry_qty: float,
                    total_qty: float, avg_price: float, trigger_price: float,
                    entry_order_ids: list, recompra_order_ids: list, protection_order_id: int | None = None,
                    working_type: str | None = None, tp_filled_at_start: float = 0,
                    clean_tp_enabled: bool = False):
    """Crea o actualiza una protección activa para un símbolo."""
    now = datetime.now(timezone.utc).isoformat()
    entry_json = json.dumps(entry_order_ids)
    recompra_json = json.dumps(recompra_order_ids)
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO protections (
                symbol, chat_id, direction, risk_pct, risk_usd, dist_pct, num_recompras,
                entry_price, entry_qty, total_qty, avg_price, trigger_price,
                entry_order_ids, recompra_order_ids, protection_order_id, working_type,
                tp_filled_at_start, clean_tp_enabled, status, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?, ?)
            ON CONFLICT(symbol) DO UPDATE SET
                chat_id=excluded.chat_id,
                direction=excluded.direction,
                risk_pct=excluded.risk_pct,
                risk_usd=excluded.risk_usd,
                dist_pct=excluded.dist_pct,
                num_recompras=excluded.num_recompras,
                entry_price=excluded.entry_price,
                entry_qty=excluded.entry_qty,
                total_qty=excluded.total_qty,
                avg_price=excluded.avg_price,
                trigger_price=excluded.trigger_price,
                entry_order_ids=excluded.entry_order_ids,
                recompra_order_ids=excluded.recompra_order_ids,
                protection_order_id=excluded.protection_order_id,
                working_type=excluded.working_type,
                tp_filled_at_start=excluded.tp_filled_at_start,
                clean_tp_enabled=excluded.clean_tp_enabled,
                rearm_pending=0,
                pending_order=NULL,
                status='ACTIVE',
                updated_at=excluded.updated_at
        """, (symbol, chat_id, direction, risk_pct, risk_usd, dist_pct, num_recompras,
              entry_price, entry_qty, total_qty, avg_price, trigger_price,
              entry_json, recompra_json, protection_order_id, working_type, tp_filled_at_start,
              int(clean_tp_enabled), now, now))
        conn.commit()

def update_protection_orders(symbol: str, protection_order_id=_UNSET, recompra_order_ids=_UNSET,
                             rearm_pending=_UNSET, working_type=_UNSET, pending_order=_UNSET,
                             clean_tp_enabled=_UNSET):
    """Guarda el progreso del reemplazo de las órdenes de protección."""
    fields = {
        "protection_order_id": protection_order_id,
        "recompra_order_ids": json.dumps(recompra_order_ids) if recompra_order_ids is not _UNSET else _UNSET,
        "rearm_pending": rearm_pending,
        "working_type": working_type,
        "pending_order": pending_order,
        "clean_tp_enabled": clean_tp_enabled,
    }
    changes = {key: value for key, value in fields.items() if value is not _UNSET}
    changes["updated_at"] = datetime.now(timezone.utc).isoformat()
    assignments = ", ".join(f"{key}=?" for key in changes)
    with get_connection() as conn:
        conn.execute(f"UPDATE protections SET {assignments} WHERE symbol=?", (*changes.values(), symbol))

def mark_protection_status(symbol: str, status: str):
    """Actualiza el estado de la protección ('TRIGGERED', 'CLOSED', 'CANCELED')."""
    now = datetime.now(timezone.utc).isoformat()
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("UPDATE protections SET status=?, updated_at=? WHERE symbol=?", (status, now, symbol))
        conn.commit()

def get_protection(symbol: str) -> dict | None:
    """Recupera la protección para un símbolo."""
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM protections WHERE symbol=?", (symbol,))
        row = cursor.fetchone()
        if row:
            d = dict(row)
            d['recompra_order_ids'] = json.loads(d['recompra_order_ids'])
            d['entry_order_ids'] = json.loads(d.get('entry_order_ids', '[]'))
            return d
        return None

def get_active_protections() -> list[dict]:
    """Recupera todas las protecciones ACTIVAS para restaurarlas tras reinicio."""
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM protections WHERE status='ACTIVE'")
        result = []
        for r in cursor.fetchall():
            d = dict(r)
            d['recompra_order_ids'] = json.loads(d['recompra_order_ids'])
            d['entry_order_ids'] = json.loads(d.get('entry_order_ids', '[]'))
            result.append(d)
        return result

# ─── Ajustes Persistentes (defaults configurables por Telegram) ───────────────

def get_setting(key: str, default=None):
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT value FROM settings WHERE key=?", (key,))
        row = cursor.fetchone()
        return row["value"] if row else default

def set_setting(key: str, value):
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO settings (key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
        """, (key, str(value)))
        conn.commit()
