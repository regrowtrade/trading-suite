import asyncio
from collections import defaultdict
from decimal import Decimal
from binance.exceptions import BinanceAPIException
from config import binance_client, logger
from strategy import round_price, round_quantity

position_order_locks = defaultdict(asyncio.Lock)
OPEN_ORDER_STATUSES = {"NEW", "PARTIALLY_FILLED"}
FINAL_ORDER_STATUSES = {"FILLED", "CANCELED", "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"}

class BinanceCache:
    def __init__(self):
        self._symbols_info = {}
        self._last_update = 0

    def refresh(self):
        logger.info("Cargando y parseando filtros de Binance Futures en caché...")
        info = binance_client.futures_exchange_info()
        parsed = {}
        for s in info['symbols']:
            sym = s['symbol']
            tick_size = Decimal("0.01")
            step_size = Decimal("0.001")
            min_qty = Decimal("0.001")
            min_notional = Decimal("5.0")

            for f in s.get('filters', []):
                if f['filterType'] == 'PRICE_FILTER':
                    tick_size = Decimal(str(f['tickSize']))
                elif f['filterType'] == 'LOT_SIZE':
                    step_size = Decimal(str(f['stepSize']))
                    min_qty = Decimal(str(f['minQty']))
                elif f['filterType'] == 'MIN_NOTIONAL':
                    min_notional = Decimal(str(f.get('notional', 5.0)))

            parsed[sym] = {
                "tickSize": tick_size,
                "stepSize": step_size,
                "minQty": min_qty,
                "minNotional": min_notional,
            }
        self._symbols_info = parsed
        logger.info(f"Caché de filtros cargada con {len(parsed)} símbolos.")

    def get_filters(self, symbol: str) -> dict | None:
        if not self._symbols_info:
            self.refresh()
        return self._symbols_info.get(symbol)

binance_cache = BinanceCache()

# ─── Operaciones Síncronas Auxiliares ────────────────────────────────────────

def _sync_get_wallet_balance() -> float:
    try:
        acc = binance_client.futures_account()
        for asset in acc.get('assets', []):
            if asset['asset'] == 'USDT':
                return float(asset['walletBalance'])
    except Exception as e:
        logger.error(f"Error consultando balance USDT: {e}")
    return 0.0

def _sync_get_positions(symbol: str):
    pos_long = pos_short = None
    for pos in binance_client.futures_position_information(symbol=symbol):
        amt = float(pos['positionAmt'])
        entry = float(pos['entryPrice'])
        if amt > 0:
            pos_long = {"cantidad": amt, "precio_entrada": entry}
        elif amt < 0:
            pos_short = {"cantidad": abs(amt), "precio_entrada": entry}
    return pos_long, pos_short

def _sync_get_all_active_positions() -> list[dict]:
    """Obtiene todas las posiciones abiertas actualmente en Binance Futures."""
    active = []
    try:
        for pos in binance_client.futures_position_information():
            amt = float(pos['positionAmt'])
            if amt != 0:
                active.append({
                    "symbol": pos['symbol'],
                    "side": "LONG" if amt > 0 else "SHORT",
                    "positionSide": pos.get('positionSide', 'BOTH'),
                    "amount": abs(amt),
                    "entryPrice": float(pos['entryPrice']),
                    "markPrice": float(pos.get('markPrice', 0.0)),
                    "unrealizedProfit": float(pos.get('unRealizedProfit', 0.0)),
                    "leverage": int(pos.get('leverage', 1))
                })
    except Exception as e:
        logger.error(f"Error obteniendo posiciones activas: {e}")
    return active

def _sync_create_limit_order(symbol: str, side: str, qty: float, price: float, pos_side: str,
                             client_id: str | None = None):
    filters = binance_cache.get_filters(symbol)
    if not filters:
        raise ValueError(f"Filtros no encontrados para el símbolo {symbol}")
    
    formatted_qty = round_quantity(qty, filters['stepSize'])
    formatted_price = round_price(price, filters['tickSize'])
    
    params = {
        "symbol": symbol,
        "side": side,
        "positionSide": pos_side,
        "type": "LIMIT",
        "quantity": formatted_qty,
        "price": formatted_price,
        "timeInForce": "GTC",
    }
    if client_id:
        params["newClientOrderId"] = client_id
    return binance_client.futures_create_order(**params)

def _sync_create_market_order(symbol: str, side: str, qty: float, pos_side: str):
    filters = binance_cache.get_filters(symbol)
    if not filters:
        raise ValueError(f"Filtros no encontrados para {symbol}")
    
    formatted_qty = round_quantity(qty, filters['stepSize'])
    params = {
        "symbol": symbol,
        "side": side,
        "positionSide": pos_side,
        "type": "MARKET",
        "quantity": formatted_qty,
    }
    return binance_client.futures_create_order(**params)

def _sync_cancel_conflicting_sl_orders(symbol: str, pos_side: str):
    """
    Cancela órdenes abiertas condicionales previas (STOP_MARKET, TAKE_PROFIT_MARKET, STOP)
    o con closePosition=True para el mismo positionSide.
    Esto previene el error Binance -4130:
    'An open stop or take profit order with GTE and closePosition in the direction is existing.'
    """
    try:
        open_orders = binance_client.futures_get_open_orders(symbol=symbol)
        for o in open_orders:
            if o.get("positionSide") == pos_side:
                is_close_pos = o.get("closePosition") is True or str(o.get("closePosition")).lower() == "true"
                is_stop_type = o.get("type") in ["STOP_MARKET", "STOP", "TAKE_PROFIT_MARKET", "TAKE_PROFIT"]
                if is_close_pos or is_stop_type:
                    logger.warning(
                        f"Cancelando orden previa conflictiva {o['orderId']} ({o.get('type')}) en {symbol} [{pos_side}] "
                        f"para liberar slot closePosition y evitar error -4130."
                    )
                    try:
                        binance_client.futures_cancel_order(symbol=symbol, orderId=o["orderId"])
                    except Exception as ce:
                        logger.warning(f"Aviso cancelando orden previa conflictiva {o['orderId']}: {ce}")
    except Exception as e:
        logger.warning(f"Error verificando órdenes abiertas en {symbol}: {e}")

def _sync_create_sl_market_order(symbol: str, side: str, pos_side: str, stop_price: float):
    """
    Coloca una orden condicional STOP_MARKET en Binance con closePosition=True.
    No cancela órdenes preexistentes: un conflicto debe ser revisado por el usuario.
    """
    filters = binance_cache.get_filters(symbol)
    if not filters:
        raise ValueError(f"Filtros no encontrados para {symbol}")
    
    formatted_stop = round_price(stop_price, filters['tickSize'])
    params = {
        "symbol": symbol,
        "side": side,
        "positionSide": pos_side,
        "type": "STOP_MARKET",
        "algoType": "CONDITIONAL",
        "triggerPrice": formatted_stop,
        "closePosition": "true",
    }

    return binance_client.futures_create_algo_order(**params)

def _sync_create_stop_market_qty_order(symbol: str, side: str, pos_side: str, stop_price: float, qty: float,
                                      working_type: str = "MARK_PRICE", client_id: str | None = None):
    """
    Coloca una orden condicional STOP_MARKET que ABRE una posición contraria con una
    cantidad específica (usado para la cobertura de protección).

    Usa el endpoint de Algo Orders de Binance Futures (migración 2025-12): la respuesta
    trae 'algoId' y la orden se gestiona con los endpoints de algo orders.
    """
    filters = binance_cache.get_filters(symbol)
    if not filters:
        raise ValueError(f"Filtros no encontrados para {symbol}")

    formatted_stop = round_price(stop_price, filters['tickSize'])
    formatted_qty = round_quantity(qty, filters['stepSize'])
    params = {
        "symbol": symbol,
        "side": side,
        "positionSide": pos_side,
        "type": "STOP_MARKET",
        "algoType": "CONDITIONAL",
        "triggerPrice": formatted_stop,
        "quantity": formatted_qty,
        "workingType": working_type,
    }
    if client_id:
        params["clientAlgoId"] = client_id
    return binance_client.futures_create_algo_order(**params)

def _sync_cancel_algo_order(symbol: str, algo_id: int):
    try:
        return binance_client.futures_cancel_algo_order(symbol=symbol, algoId=algo_id)
    except Exception as e:
        logger.warning(f"Aviso cancelando orden algo {algo_id} en {symbol}: {e}")
        return None

def _sync_cancel_all_algo_open_orders(symbol: str):
    try:
        return binance_client.futures_cancel_all_algo_open_orders(symbol=symbol)
    except Exception as e:
        logger.warning(f"Aviso cancelando órdenes algo abiertas en {symbol}: {e}")
        return None

def _sync_cancel_order(symbol: str, order_id: int):
    try:
        return binance_client.futures_cancel_order(symbol=symbol, orderId=order_id)
    except Exception as e:
        logger.warning(f"Aviso cancelando orden {order_id} en {symbol}: {e}")
        return None

def _sync_cancel_all_open_orders(symbol: str):
    try:
        return binance_client.futures_cancel_all_open_orders(symbol=symbol)
    except Exception as e:
        logger.warning(f"Aviso cancelando todas las órdenes abiertas en {symbol}: {e}")
        return None

def _sync_get_all_open_orders() -> list:
    try:
        return binance_client.futures_get_open_orders()
    except Exception as e:
        logger.warning(f"Error consultando órdenes abiertas: {e}")
        return []

def _sync_close_all_positions(symbol: str):
    try:
        binance_client.futures_cancel_all_open_orders(symbol=symbol)
    except Exception as e:
        logger.error(f"Error cancelando órdenes previas en {symbol}: {e}")
        
    pos_long, pos_short = _sync_get_positions(symbol)
    if pos_long and pos_long["cantidad"] > 0:
        _sync_create_market_order(symbol, "SELL", pos_long["cantidad"], "LONG")
    if pos_short and pos_short["cantidad"] > 0:
        _sync_create_market_order(symbol, "BUY", pos_short["cantidad"], "SHORT")

# ─── Wrappers Asíncronos Seguros (No Bloquean Asyncio) ───────────────────────

async def async_get_wallet_balance() -> float:
    return await asyncio.to_thread(_sync_get_wallet_balance)

async def async_get_positions(symbol: str):
    return await asyncio.to_thread(_sync_get_positions, symbol)

async def async_get_all_open_orders() -> list:
    return await asyncio.to_thread(_sync_get_all_open_orders)

async def async_get_all_active_positions() -> list[dict]:
    return await asyncio.to_thread(_sync_get_all_active_positions)

async def async_get_ticker_price(symbol: str) -> float:
    def _get():
        return float(binance_client.futures_symbol_ticker(symbol=symbol)["price"])
    return await asyncio.to_thread(_get)

async def async_get_order(symbol: str, order_id: int):
    return await asyncio.to_thread(binance_client.futures_get_order, symbol=symbol, orderId=order_id)

async def async_find_order(symbol: str, order_id: int | None = None, *, client_id: str | None = None):
    try:
        if client_id is None:
            return await async_get_order(symbol, order_id)
        return await asyncio.to_thread(binance_client.futures_get_order, symbol=symbol, origClientOrderId=client_id)
    except BinanceAPIException as exc:
        if exc.code == -2013:  # Binance no encuentra la orden.
            return None
        raise

async def async_cancel_tracked_order(symbol: str, order_id: int):
    """Devuelve la orden final (si Binance aún la conserva) o falla si sigue abierta."""
    order = await async_cancel_order(symbol, order_id)
    if not order or order.get("status") not in FINAL_ORDER_STATUSES:
        order = await async_find_order(symbol, order_id)
    if order and order.get("status") not in FINAL_ORDER_STATUSES:
        raise RuntimeError(f"No se confirmó la cancelación de la orden #{order_id}")
    return order

async def async_get_sl_order(symbol: str, order_id: int):
    return await asyncio.to_thread(binance_client.futures_get_algo_order, symbol=symbol, algoId=order_id)

async def async_find_algo_order(symbol: str, *, client_id: str):
    try:
        return await asyncio.to_thread(binance_client.futures_get_algo_order, symbol=symbol, clientAlgoId=client_id)
    except BinanceAPIException as exc:
        if exc.code == -2013:
            return None
        raise

async def async_cancel_sl_order(symbol: str, order_id: int):
    return await asyncio.to_thread(binance_client.futures_cancel_algo_order, symbol=symbol, algoId=order_id)

async def async_create_limit_order(symbol: str, side: str, qty: float, price: float, pos_side: str,
                                   *, client_id: str | None = None):
    return await asyncio.to_thread(_sync_create_limit_order, symbol, side, qty, price, pos_side, client_id)

async def async_create_market_order(symbol: str, side: str, qty: float, pos_side: str):
    return await asyncio.to_thread(_sync_create_market_order, symbol, side, qty, pos_side)

async def async_create_sl_market_order(symbol: str, side: str, pos_side: str, stop_price: float):
    return await asyncio.to_thread(_sync_create_sl_market_order, symbol, side, pos_side, stop_price)

async def async_create_stop_market_qty_order(symbol: str, side: str, pos_side: str, stop_price: float, qty: float,
                                            working_type: str = "MARK_PRICE", *, client_id: str | None = None):
    return await asyncio.to_thread(_sync_create_stop_market_qty_order, symbol, side, pos_side, stop_price,
                                   qty, working_type, client_id)

async def async_cancel_algo_order(symbol: str, algo_id: int):
    return await asyncio.to_thread(_sync_cancel_algo_order, symbol, algo_id)

async def async_cancel_all_algo_open_orders(symbol: str):
    return await asyncio.to_thread(_sync_cancel_all_algo_open_orders, symbol)

async def async_cancel_conflicting_sl_orders(symbol: str, pos_side: str):
    return await asyncio.to_thread(_sync_cancel_conflicting_sl_orders, symbol, pos_side)

async def async_cancel_order(symbol: str, order_id: int):
    return await asyncio.to_thread(_sync_cancel_order, symbol, order_id)

async def async_cancel_all_open_orders(symbol: str):
    return await asyncio.to_thread(_sync_cancel_all_open_orders, symbol)

# Alias para compatibilidad de nomenclatura
async_cancelar_orden = async_cancel_order

async def async_close_all_positions(symbol: str):
    return await asyncio.to_thread(_sync_close_all_positions, symbol)
