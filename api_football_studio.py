# Football Studio collector for RJbet Intelligence.
# Uses the authenticated Evolution lobby WebSocket supplied through
# FOOTBALL_STUDIO_WS_URL. Never commit session URLs or credentials.

import csv
import datetime as dt
import hashlib
import json
import os
import threading
import time
import uuid

from flask import Blueprint, jsonify

try:
    import websocket
except ImportError:
    websocket = None

football_studio_bp = Blueprint("football_studio", __name__)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.getenv("FOOTBALL_STUDIO_DATA_DIR", os.path.join(BASE_DIR, "dados"))
TABLE_ID = os.getenv("FOOTBALL_STUDIO_TABLE_ID", "TopCard000000001")
GAME_ID = "85be4822dc92885ab10733b363addab169b2ec8c"

_lock = threading.Lock()
_worker = None
_connected = False
_last_event_at = None
_last_error = None
_saved_ids = set()
_stop = threading.Event()

os.makedirs(DATA_DIR, exist_ok=True)


def _today_file():
    day = dt.datetime.now().strftime("%Y-%m-%d")
    return os.path.join(DATA_DIR, "football_studio_" + day + ".csv")


def _normalize_winner(value):
    if not isinstance(value, str):
        return None
    value = value.strip().lower().replace("-", "_").replace(" ", "_")
    if value in {"home", "casa", "home_win", "homewon", "home_won"}:
        return "CASA"
    if value in {"away", "visitante", "away_win", "awaywon", "away_won"}:
        return "VISITANTE"
    if value in {"tie", "draw", "empate", "push"}:
        return "EMPATE"
    return None


def _find_winner(value):
    if isinstance(value, dict):
        priority = (
            "winner", "outcome", "winningSide", "winning_side",
            "winnerSide", "winner_side", "result", "side"
        )
        for key in priority:
            if key in value:
                found = _find_winner(value[key])
                if found:
                    return found
        for child in value.values():
            found = _find_winner(child)
            if found:
                return found
    elif isinstance(value, list):
        for child in value:
            found = _find_winner(child)
            if found:
                return found
    else:
        return _normalize_winner(value)
    return None


def _extract_results(message):
    args = message.get("args") or {}
    table_data = args.get(TABLE_ID) if isinstance(args, dict) else None
    if not isinstance(table_data, dict):
        return []
    results = table_data.get("results")
    if isinstance(results, list):
        return results
    if results is not None:
        return [results]
    return []


def _save_result(item):
    global _last_event_at

    raw = json.dumps(item, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    if isinstance(item, dict):
        round_id = (
            item.get("id") or item.get("roundId") or item.get("round_id")
            or item.get("gameId") or item.get("eventId")
        )
    else:
        round_id = None

    if not round_id:
        round_id = hashlib.sha1(raw.encode("utf-8")).hexdigest()

    round_id = str(round_id)
    with _lock:
        if round_id in _saved_ids:
            return False

        path = _today_file()
        is_new = not os.path.exists(path)
        row = {
            "capturado_em": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
            "id_rodada": round_id,
            "resultado": _find_winner(item) or "NAO_MAPEADO",
            "table_id": TABLE_ID,
            "raw_json": raw,
        }
        with open(path, "a", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=list(row.keys()))
            if is_new:
                writer.writeheader()
            writer.writerow(row)

        _saved_ids.add(round_id)
        _last_event_at = row["capturado_em"]
        return True


def _on_open(ws):
    global _connected, _last_error
    _connected = True
    _last_error = None
    ws.send(json.dumps({
        "id": uuid.uuid4().hex[:10],
        "type": "lobby.initLobby",
        "args": {"version": 2},
    }))

    def ping_loop():
        while not _stop.wait(15):
            try:
                if not ws.sock or not ws.sock.connected:
                    return
                ws.send(json.dumps({
                    "id": uuid.uuid4().hex[:10],
                    "type": "metrics.ping",
                    "args": {"t": int(time.time() * 1000)},
                }))
            except Exception:
                return

    threading.Thread(target=ping_loop, daemon=True).start()


def _on_message(ws, raw_message):
    global _last_error
    try:
        if isinstance(raw_message, bytes):
            raw_message = raw_message.decode("utf-8")
        message = json.loads(raw_message)
        if isinstance(message, str):
            message = json.loads(message)
        if not isinstance(message, dict):
            return

        event_type = str(message.get("type", ""))
        if event_type != "lobby.historyUpdated":
            return

        results = _extract_results(message)
        for item in results:
            _save_result(item)
    except Exception as exc:
        _last_error = "Falha ao interpretar mensagem: " + str(exc)


def _on_error(ws, error):
    global _last_error, _connected
    _connected = False
    _last_error = str(error)


def _on_close(ws, close_status_code, close_msg):
    global _connected
    _connected = False


def _collector_loop():
    global _last_error, _connected

    while not _stop.is_set():
        ws_url = os.getenv("FOOTBALL_STUDIO_WS_URL", "").strip()
        if not ws_url:
            _connected = False
            _last_error = "Configure FOOTBALL_STUDIO_WS_URL nas variaveis de ambiente."
            return

        if websocket is None:
            _last_error = "Dependencia websocket-client ausente."
            return

        try:
            client = websocket.WebSocketApp(
                ws_url,
                on_open=_on_open,
                on_message=_on_message,
                on_error=_on_error,
                on_close=_on_close,
            )
            origin = os.getenv("FOOTBALL_STUDIO_ORIGIN", "https://dpg.evo-games.com")
            client.run_forever(origin=origin)
        except Exception as exc:
            _connected = False
            _last_error = str(exc)

        if not _stop.is_set():
            time.sleep(5)


def iniciar_coletor():
    global _worker
    if not os.getenv("FOOTBALL_STUDIO_WS_URL", "").strip():
        return False
    with _lock:
        if _worker and _worker.is_alive():
            return True
        _stop.clear()
        _worker = threading.Thread(target=_collector_loop, daemon=True)
        _worker.start()
    return True


def _read_history(limit=50):
    path = _today_file()
    if not os.path.exists(path):
        return []
    with open(path, newline="", encoding="utf-8") as file:
        rows = list(csv.DictReader(file))
    output = []
    for row in rows[-limit:]:
        try:
            row["dados_brutos"] = json.loads(row.pop("raw_json"))
        except Exception:
            pass
        output.append(row)
    return output


@football_studio_bp.get("/football-studio/status")
def football_studio_status():
    return jsonify({
        "jogo": "Football Studio",
        "game_id": GAME_ID,
        "table_id": TABLE_ID,
        "configurado": bool(os.getenv("FOOTBALL_STUDIO_WS_URL", "").strip()),
        "conectado": _connected,
        "ultima_captura": _last_event_at,
        "erro": _last_error,
        "amostra": "Resultados desconhecidos ficam como NAO_MAPEADO ate validar o formato real do evento.",
    })


@football_studio_bp.get("/football-studio/ultima")
def football_studio_ultima():
    rows = _read_history(1)
    return jsonify(rows[-1] if rows else {"status": "aguardando_resultado_real"})


@football_studio_bp.get("/football-studio/historico")
def football_studio_historico():
    return jsonify(_read_history(100))
