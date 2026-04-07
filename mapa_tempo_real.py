#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Mapa em Tempo Real - FastAPI + WebSocket + Leaflet
Aplicacao integrada que conecta ao FastAPI via WebSocket, classifica estradas e
envia os dados instantaneamente ao navegador via WebSocket.
"""

import json
import math
import numpy as np
import sys
import signal
import threading
import os
import pandas as pd
import requests
import websocket
from datetime import datetime, timezone
from collections import deque
from flask import Flask, Response, jsonify, render_template_string, request
from flask_socketio import SocketIO

# API_URL / WS_URL: usados no startup (prints) e WS do Python. O HTML do mapa usa
# resolver_api_url_para_browser() — com MAP_API_PROXY=1 (padrão), URLs relativas na mesma
# origem (:5000), encaminhadas ao FastAPI em FASTAPI_INTERNAL_URL (outro PC só precisa da 5000).
API_URL = os.getenv("API_URL", "http://localhost:8000")
WS_URL = os.getenv("WS_URL", "ws://localhost:8000/ws")
FASTAPI_INTERNAL_URL = os.getenv("FASTAPI_INTERNAL_URL", "http://127.0.0.1:8000").rstrip("/")
MAP_API_PROXY = os.getenv("MAP_API_PROXY", "1").strip().lower() in ("1", "true", "yes", "on")


def _hostname_from_request_host(host: str) -> str:
    """Extrai hostname de Host:port (IPv4, nome ou [IPv6]:port)."""
    host = (host or "").strip()
    if host.startswith("["):
        end = host.find("]")
        return host[: end + 1] if end != -1 else host
    if ":" in host:
        return host.rsplit(":", 1)[0]
    return host


def _is_loopback_api_url(url: str) -> bool:
    """URLs internas (localhost / 127.0.0.1 em qualquer porta) — navegador deve usar proxy, não chamar direto."""
    import re
    u = (url or "").rstrip("/").lower()
    return bool(re.match(r"https?://(localhost|127\.0\.0\.1)(:\d+)?$", u))


def resolver_api_url_para_browser(req) -> str:
    """URL base para fetch no navegador: vazio = mesma origem (proxy MAP_API_PROXY), ou host:8000, ou API_URL."""
    env = os.getenv("API_URL", "").strip()
    if env and not _is_loopback_api_url(env):
        return env.rstrip("/")
    if MAP_API_PROXY:
        return ""
    hostname = _hostname_from_request_host(req.host)
    scheme = req.headers.get("X-Forwarded-Proto", req.scheme)
    if scheme not in ("http", "https"):
        scheme = "http"
    return f"{scheme}://{hostname}:8000"

LIMIAR_STD = 0.18
JANELA_CLASS = 60

dispositivos = {}
todos_pontos = []
lock = threading.Lock()

CORES_DISPOSITIVOS = [
    '#2196F3', '#FF9800', '#9C27B0', '#00BCD4',
    '#E91E63', '#4CAF50', '#FF5722', '#607D8B',
]
cor_idx = 0

app = Flask(__name__)
app.config['SECRET_KEY'] = 'estrada_realtime'
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='threading')


def obter_cor_dispositivo(mac):
    global cor_idx
    if mac not in dispositivos:
        cor = CORES_DISPOSITIVOS[cor_idx % len(CORES_DISPOSITIVOS)]
        cor_idx += 1
        dispositivos[mac] = {
            'buffer': deque(maxlen=JANELA_CLASS),
            'pontos': [],
            'ultimo_tipo': 'Indefinido',
            'cor': cor,
            'nome': '',
        }
    return dispositivos[mac]


def classificar_janela(buffer):
    if len(buffer) < 10:
        return "Indefinido"
    std = np.std(list(buffer))
    return "Ruim" if std > LIMIAR_STD else "Boa"


ws_client = None
msg_counter = 0
ws_connected = False

def on_ws_message(ws, message):
    global msg_counter
    msg_counter += 1
    try:
        dados = json.loads(message)
        msg_type = dados.get('type', '')

        if msg_type == 'connected':
            print(f"[OK] Conectado ao FastAPI via WebSocket", flush=True)
            return

        if msg_type == 'novos_pontos':
            pontos = dados.get('pontos', [])
            batch = []
            for ponto_api in pontos:
                mac = ponto_api.get('mac', 'N/A')
                nome = ponto_api.get('nome', 'N/A')
                with lock:
                    dev = obter_cor_dispositivo(mac)
                    dev['nome'] = nome
                modulo = ponto_api.get('modulo', 0)
                with lock:
                    dev['buffer'].append(modulo)
                    tipo = classificar_janela(dev['buffer'])
                    dev['ultimo_tipo'] = tipo
                cor_ponto = '#f44336' if tipo == 'Ruim' else '#4CAF50' if tipo == 'Boa' else '#FFC107'
                std_val = round(float(np.std(list(dev['buffer']))) if len(dev['buffer']) >= 10 else 0, 4)
                ts_str = ponto_api.get('timestamp', datetime.now(timezone.utc).isoformat())
                try:
                    dt = datetime.fromisoformat(ts_str.replace('Z', '+00:00'))
                    hora = dt.strftime('%H:%M:%S')
                except Exception:
                    hora = datetime.now().strftime('%H:%M:%S')
                ponto = {
                    'lat': ponto_api.get('lat'),
                    'lon': ponto_api.get('lon'),
                    'mac': mac, 'nome': nome, 'tipo': tipo,
                    'modulo': round(modulo, 4), 'std': std_val, 'hora': hora,
                    'cor': cor_ponto, 'cor_device': dev['cor'],
                    'tem_gps': ponto_api.get('tem_gps', False),
                }
                batch.append(ponto)
                with lock:
                    dev['pontos'].append(ponto)
                    todos_pontos.append({
                        'Hora': hora,
                        'Accel_X(g)': ponto_api.get('x', 0),
                        'Accel_Y(g)': ponto_api.get('y', 0),
                        'Accel_Z(g)': ponto_api.get('z', 0),
                        'Accel_Modulo(g)': modulo,
                        'GPS_Latitude': ponto_api.get('lat'),
                        'GPS_Longitude': ponto_api.get('lon'),
                        'GPS_Status': 'OK' if ponto_api.get('tem_gps') else 'N/A',
                        'Tipo_Estrada': tipo,
                        'device_name': nome, 'device_address': mac,
                        'timestamp_iso': ts_str,
                    })
            if batch:
                socketio.emit('novos_pontos', {'pontos': batch})
                total = sum(len(d['pontos']) for d in dispositivos.values())
                if total % 50 < len(batch):
                    tipos = {mac: d['ultimo_tipo'] for mac, d in dispositivos.items()}
                    print(f"  [{total}] pontos | Dispositivos: {len(dispositivos)} | Tipos: {tipos}", flush=True)

        elif msg_type == 'device_event':
            event = dados.get('event', '')
            nome = dados.get('nome', '?')
            mac = dados.get('mac', '?')
            print(f"  Evento: {event} - {nome} ({mac})", flush=True)
            if event == 'device_connected' and mac != '?':
                dev = obter_cor_dispositivo(mac)
                dev['nome'] = nome
                socketio.emit('device_event', {'event': event, 'mac': mac, 'nome': nome, 'cor': dev['cor']})

    except json.JSONDecodeError:
        print(f"  [ERRO] JSON invalido: {message[:100]}", flush=True)
    except Exception as e:
        print(f"  [ERRO] Processando mensagem WebSocket: {e}", flush=True)


def on_ws_error(ws, error):
    global ws_connected
    ws_connected = False
    print(f"[ERRO] WebSocket: {error}", flush=True)


def on_ws_close(ws, close_status_code, close_msg):
    global ws_connected
    ws_connected = False
    print(f"[AVISO] WebSocket desconectado. Tentando reconectar...", flush=True)
    import time
    time.sleep(5)
    iniciar_websocket()


def on_ws_open(ws):
    global ws_connected
    ws_connected = True
    print(f"[OK] WebSocket conectado ao FastAPI", flush=True)


def salvar_csv():
    with lock:
        if not todos_pontos:
            return
        df = pd.DataFrame(todos_pontos)
    if 'device_address' in df.columns:
        df['Arquivo'] = 'API_' + df['device_address'].str[-5:].str.replace(':', '')
    else:
        df['Arquivo'] = 'API_00000'
    df.to_csv('dados_api.csv', index=False, encoding='utf-8-sig')


def salvar_periodicamente():
    while True:
        import time
        time.sleep(30)
        salvar_csv()


@app.after_request
def add_no_cache(response):
    response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    response.headers['Pragma'] = 'no-cache'
    response.headers['Expires'] = '0'
    return response

@app.route('/')
def index():
    api_url = resolver_api_url_para_browser(request)
    return render_template_string(MAPA_HTML, API_URL=api_url)


@app.route('/igara-ruas-ruins.json')
def igara_ruas_ruins_json():
    """Geometrias OSM (ruas marcadas como Ruim) — servido pelo Flask para não conflitar com proxy /api → FastAPI."""
    base = os.path.dirname(os.path.abspath(__file__))
    p = os.path.join(base, 'data', 'igara_ruas_ruins.json')
    if not os.path.isfile(p):
        return jsonify({"buffer_m": 28, "polylines": [], "error": "ficheiro ausente"}), 200
    with open(p, 'r', encoding='utf-8') as f:
        return Response(f.read(), mimetype='application/json; charset=utf-8')


# Parâmetros OSRM (ajustáveis; ver docs/OSRM_ROTA.md)
OSRM_MATCH_CHUNK = int(os.getenv("OSRM_MATCH_CHUNK", "72"))
OSRM_MATCH_OVERLAP = int(os.getenv("OSRM_MATCH_OVERLAP", "20"))
OSRM_RADIUS_M = int(os.getenv("OSRM_RADIUS_M", "78"))
OSRM_DENSIFY_MAX_M = float(os.getenv("OSRM_DENSIFY_MAX_M", "85"))
OSRM_ROUTE_GAP_M = float(os.getenv("OSRM_ROUTE_GAP_M", "10"))
OSRM_BASE = os.getenv("OSRM_BASE", "https://router.project-osrm.org").rstrip("/")
OSRM_TIMEOUT_ROUTE = float(os.getenv("OSRM_TIMEOUT_ROUTE_SEC", "15"))
OSRM_TIMEOUT_MATCH = float(os.getenv("OSRM_TIMEOUT_MATCH_SEC", "25"))
OSRM_CIRCUIT_MAX = int(os.getenv("OSRM_CIRCUIT_MAX", "8"))
OSRM_DISABLED = os.getenv("OSRM_DISABLED", "").strip().lower() in ("1", "true", "yes", "on")

# Valhalla (backend primário — mais estável que o OSRM público)
VALHALLA_BASE = os.getenv("VALHALLA_BASE", "https://valhalla1.openstreetmap.de").rstrip("/")
VALHALLA_TIMEOUT = float(os.getenv("VALHALLA_TIMEOUT_SEC", "18"))
VALHALLA_ENABLED = os.getenv("VALHALLA_ENABLED", "1").strip().lower() not in ("0", "false", "no", "off")

# Contador por thread (requisição Flask) para circuit breaker do OSRM
_osrm_tls = threading.local()


def _osrm_reset():
    _osrm_tls.fail = 0
    _osrm_tls._circuit_logged = False


def _osrm_fail():
    _osrm_tls.fail = getattr(_osrm_tls, "fail", 0) + 1


def _osrm_skip():
    return getattr(_osrm_tls, "fail", 0) >= OSRM_CIRCUIT_MAX


# SNAP_BACKEND=valhalla | osrm | mapbox
SNAP_BACKEND = os.getenv("SNAP_BACKEND", "valhalla").strip().lower()
MAPBOX_FALLBACK_OSRM = os.getenv("MAPBOX_FALLBACK_OSRM", "true").strip().lower() in ("1", "true", "yes", "on")


def _decode_polyline6(encoded):
    """Decode Valhalla encoded polyline (precision 6)."""
    inv = 1.0 / 1e6
    decoded = []
    previous = [0, 0]
    i = 0
    while i < len(encoded):
        for dim in range(2):
            shift = 0
            result = 0
            while True:
                b = ord(encoded[i]) - 63
                i += 1
                result |= (b & 0x1f) << shift
                shift += 5
                if b < 0x20:
                    break
            if result & 1:
                result = ~result
            result >>= 1
            previous[dim] += result
        decoded.append([previous[0] * inv, previous[1] * inv])
    return decoded


def _valhalla_route_pair(a, b):
    """Rota entre dois pontos [lat,lon] via Valhalla (segue ruas)."""
    if not VALHALLA_ENABLED:
        return None
    try:
        body = {
            "locations": [
                {"lat": float(a[0]), "lon": float(a[1])},
                {"lat": float(b[0]), "lon": float(b[1])},
            ],
            "costing": "auto",
            "directions_options": {"units": "km"},
        }
        r = requests.post(
            f"{VALHALLA_BASE}/route", json=body, timeout=VALHALLA_TIMEOUT
        )
        if r.status_code != 200:
            return None
        data = r.json()
        legs = data.get("trip", {}).get("legs", [])
        if not legs:
            return None
        shape = legs[0].get("shape", "")
        if not shape:
            return None
        coords = _decode_polyline6(shape)
        return coords if len(coords) >= 2 else None
    except Exception as e:
        print(f"[Valhalla] Erro route: {e}", flush=True)
        return None


def _valhalla_trace_route(coords_lat_lon):
    """Map-match via Valhalla trace_route (como OSRM /match)."""
    if not VALHALLA_ENABLED or not coords_lat_lon or len(coords_lat_lon) < 2:
        return None
    try:
        shape = [{"lat": float(c[0]), "lon": float(c[1])} for c in coords_lat_lon]
        body = {
            "shape": shape,
            "costing": "auto",
            "shape_match": "map_snap",
            "directions_options": {"units": "km"},
        }
        r = requests.post(
            f"{VALHALLA_BASE}/trace_route", json=body, timeout=VALHALLA_TIMEOUT + 10
        )
        if r.status_code != 200:
            return None
        data = r.json()
        legs = data.get("trip", {}).get("legs", [])
        if not legs:
            return None
        all_coords = []
        for leg in legs:
            shape_enc = leg.get("shape", "")
            if shape_enc:
                decoded = _decode_polyline6(shape_enc)
                if all_coords and decoded:
                    if _dist_m_ll(all_coords[-1], decoded[0]) < 15:
                        all_coords.extend(decoded[1:])
                    else:
                        all_coords.extend(decoded)
                else:
                    all_coords.extend(decoded)
        return all_coords if len(all_coords) >= 2 else None
    except Exception as e:
        print(f"[Valhalla] Erro trace_route: {e}", flush=True)
        return None


def snap_valhalla(coords_lat_lon):
    """Reconstrução de rota completa via Valhalla: trace_route primeiro, depois route par a par."""
    if not coords_lat_lon or len(coords_lat_lon) < 2:
        return coords_lat_lon
    MAX_TRACE = 200
    if len(coords_lat_lon) <= MAX_TRACE:
        result = _valhalla_trace_route(coords_lat_lon)
        if result and len(result) >= 2:
            print(f"[Valhalla] trace_route OK: {len(coords_lat_lon)}->{len(result)} pts", flush=True)
            return result
    if len(coords_lat_lon) > MAX_TRACE:
        merged = []
        step = MAX_TRACE - 20
        start = 0
        while start < len(coords_lat_lon):
            chunk = coords_lat_lon[start: start + MAX_TRACE]
            if len(chunk) < 2:
                break
            part = _valhalla_trace_route(chunk)
            if not part or len(part) < 2:
                part = _valhalla_route_pairs(chunk)
            if part and len(part) >= 2:
                if merged and _dist_m_ll(merged[-1], part[0]) < 20:
                    merged.extend(part[1:])
                else:
                    merged.extend(part if not merged else part)
            else:
                raw = [[float(c[0]), float(c[1])] for c in chunk]
                if merged:
                    merged.extend(raw[1:])
                else:
                    merged.extend(raw)
            if start + MAX_TRACE >= len(coords_lat_lon):
                break
            start += step
        if len(merged) >= 2:
            print(f"[Valhalla] chunks OK: {len(coords_lat_lon)}->{len(merged)} pts", flush=True)
            return merged
    result = _valhalla_route_pairs(coords_lat_lon)
    if result and len(result) >= 2:
        return result
    return coords_lat_lon


def _valhalla_route_pairs(coords_lat_lon):
    """Rota par a par via Valhalla /route (fallback quando trace_route falha)."""
    if not coords_lat_lon or len(coords_lat_lon) < 2:
        return coords_lat_lon
    merged = []
    fail_count = 0
    for i in range(len(coords_lat_lon) - 1):
        if fail_count >= 5:
            raw = [[float(c[0]), float(c[1])] for c in coords_lat_lon[i:]]
            merged.extend(raw if not merged else raw[1:])
            break
        a = coords_lat_lon[i]
        b = coords_lat_lon[i + 1]
        d = _dist_m_ll(a, b)
        if d < 10:
            pt = [float(a[0]), float(a[1])]
            if not merged:
                merged.append(pt)
            merged.append([float(b[0]), float(b[1])])
            continue
        seg = _valhalla_route_pair(a, b)
        if seg and len(seg) >= 2:
            if not merged:
                merged.extend(seg)
            elif _dist_m_ll(merged[-1], seg[0]) < 20:
                merged.extend(seg[1:])
            else:
                merged.extend(seg)
        else:
            fail_count += 1
            pt_a = [float(a[0]), float(a[1])]
            pt_b = [float(b[0]), float(b[1])]
            if not merged:
                merged.append(pt_a)
            merged.append(pt_b)
    return merged if len(merged) >= 2 else coords_lat_lon
MAPBOX_MAX_COORDS = int(os.getenv("MAPBOX_MAX_COORDS", "100"))
MAPBOX_CHUNK_OVERLAP = int(os.getenv("MAPBOX_CHUNK_OVERLAP", "12"))


def _sample_points(points, max_pts):
    if not points or len(points) <= max_pts:
        return points
    out = [points[0]]
    step = (len(points) - 1) / (max_pts - 1)
    for i in range(1, max_pts - 1):
        idx = int(round(i * step))
        if idx < len(points):
            out.append(points[idx])
    out.append(points[-1])
    return out


def _dist_m_ll(a, b):
    """Distância em metros entre [lat, lon] e [lat, lon]."""
    lat1, lon1, lat2, lon2 = map(math.radians, [a[0], a[1], b[0], b[1]])
    dlat, dlon = lat2 - lat1, lon2 - lon1
    x = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    return 2 * 6371000 * math.atan2(math.sqrt(x), math.sqrt(1 - x))


def _densify_by_distance(coords_lat_lon, max_segment_m=85.0):
    """
    Insere pontos intermediários em segmentos longos antes do OSRM.
    Evita que o match una dois GPS distantes com uma reta atravessando quadras.
    """
    if not coords_lat_lon or len(coords_lat_lon) < 2:
        return coords_lat_lon
    out = [list(coords_lat_lon[0])]
    for i in range(1, len(coords_lat_lon)):
        b = coords_lat_lon[i]
        a = out[-1]
        d = _dist_m_ll(a, b)
        if d <= max_segment_m + 0.5:
            out.append([float(b[0]), float(b[1])])
            continue
        steps = max(2, int(math.ceil(d / max_segment_m)))
        for s in range(1, steps):
            t = s / steps
            out.append(
                [
                    float(a[0]) + t * (float(b[0]) - float(a[0])),
                    float(a[1]) + t * (float(b[1]) - float(a[1])),
                ]
            )
        out.append([float(b[0]), float(b[1])])
    return out


def _densify_segment_fallback(a, b, max_segment_m=85.0):
    """Lista de [lat,lon] entre a e b (incluindo extremos) quando a rota não está disponível."""
    a = [float(a[0]), float(a[1])]
    b = [float(b[0]), float(b[1])]
    d = _dist_m_ll(a, b)
    if d <= max_segment_m + 0.5:
        return [a, b]
    out = [a]
    steps = max(2, int(math.ceil(d / max_segment_m)))
    for s in range(1, steps):
        t = s / steps
        out.append(
            [
                a[0] + t * (b[0] - a[0]),
                a[1] + t * (b[1] - a[1]),
            ]
        )
    out.append(b)
    return out


def _route_pair_driving(a, b):
    """
    Geometria da viagem entre dois pontos seguindo a malha viária (OSRM /route).
    """
    if OSRM_DISABLED:
        return None
    if _osrm_skip():
        if not getattr(_osrm_tls, "_circuit_logged", False):
            _osrm_tls._circuit_logged = True
            print(
                "[OSRM] Servico instavel - restante do trajeto usa so GPS (sem ajuste as ruas).",
                flush=True,
            )
        return None
    try:
        lon1, lat1 = float(a[1]), float(a[0])
        lon2, lat2 = float(b[1]), float(b[0])
        url = f"{OSRM_BASE}/route/v1/driving/{lon1},{lat1};{lon2},{lat2}"
        params = {
            "geometries": "geojson",
            "overview": "full",
            "steps": "false",
        }
        r = requests.get(url, params=params, timeout=OSRM_TIMEOUT_ROUTE)
        if r.status_code != 200:
            _osrm_fail()
            return None
        data = r.json()
        routes = data.get("routes")
        if not routes:
            _osrm_fail()
            return None
        geom = routes[0].get("geometry", {}).get("coordinates")
        if not geom or len(geom) < 2:
            _osrm_fail()
            return None
        return [[float(lat), float(lon)] for lon, lat in geom]
    except Exception as e:
        _osrm_fail()
        if getattr(_osrm_tls, "fail", 0) <= OSRM_CIRCUIT_MAX:
            print(f"[OSRM] Erro route A->B: {e}", flush=True)
        return None


def _expand_long_gaps_with_route(coords_lat_lon, gap_m=None):
    """
    Entre dois GPS consecutivos muito distantes, substitui a reta por uma geometria
    de direção (route) para evitar linhas atravessando quadras.
    """
    gap_m = gap_m if gap_m is not None else OSRM_ROUTE_GAP_M
    if not coords_lat_lon or len(coords_lat_lon) < 2:
        return coords_lat_lon
    out = []
    for i in range(len(coords_lat_lon) - 1):
        a = [float(coords_lat_lon[i][0]), float(coords_lat_lon[i][1])]
        b = [float(coords_lat_lon[i + 1][0]), float(coords_lat_lon[i + 1][1])]
        d = _dist_m_ll(a, b)
        if d >= gap_m:
            seg = _route_pair_driving(a, b)
            if seg and len(seg) >= 2:
                if not out:
                    out.extend(seg)
                else:
                    if _dist_m_ll(out[-1], seg[0]) < 15:
                        out.extend(seg[1:])
                    else:
                        out.extend(seg)
            else:
                sub = _densify_segment_fallback(a, b, max_segment_m=OSRM_DENSIFY_MAX_M)
                if not out:
                    out.extend(sub)
                else:
                    out.extend(sub[1:])
        else:
            if not out:
                out.append(a)
            out.append(b)
    return out if len(out) >= 2 else coords_lat_lon


def _snap_match_single(coords_lat_lon, radius_m=None):
    """
    Uma chamada OSRM /match. coords: [[lat,lon], ...], máx. ~100 por URL.
    """
    if OSRM_DISABLED or _osrm_skip():
        return None
    if not coords_lat_lon or len(coords_lat_lon) < 2:
        return coords_lat_lon
    sampled = coords_lat_lon
    if len(sampled) > 100:
        sampled = _sample_points(coords_lat_lon, 100)
    coords_str = ";".join(f"{lon},{lat}" for lat, lon in sampled)
    url = f"{OSRM_BASE}/match/v1/driving/{coords_str}"
    rad = radius_m if radius_m is not None else OSRM_RADIUS_M
    params = {
        "geometries": "geojson",
        "overview": "full",
        "steps": "false",
        "radiuses": ";".join([str(rad)] * len(sampled)),
    }
    try:
        r = requests.get(url, params=params, timeout=OSRM_TIMEOUT_MATCH)
        if r.status_code != 200:
            _osrm_fail()
            return None
        data = r.json()
        if not data.get("matchings"):
            _osrm_fail()
            return None
        geom = data["matchings"][0].get("geometry", {}).get("coordinates")
        if not geom:
            _osrm_fail()
            return None
        return [[lat, lon] for lon, lat in geom]
    except Exception as e:
        _osrm_fail()
        if getattr(_osrm_tls, "fail", 0) <= OSRM_CIRCUIT_MAX:
            print(f"[OSRM] Erro match (single): {e}", flush=True)
        return None


def _route_chunk_fallback(chunk):
    """Se /match falhar, reconstrói por /route entre cada par consecutivo (segue ruas)."""
    if not chunk or len(chunk) < 2:
        return None
    merged = []
    for i in range(len(chunk) - 1):
        a = [float(chunk[i][0]), float(chunk[i][1])]
        b = [float(chunk[i + 1][0]), float(chunk[i + 1][1])]
        d = _dist_m_ll(a, b)
        if d < 8:
            if not merged:
                merged.append(a)
            merged.append(b)
            continue
        seg = _route_pair_driving(a, b)
        if seg and len(seg) >= 2:
            if not merged:
                merged.extend(seg)
            else:
                if _dist_m_ll(merged[-1], seg[0]) < 15:
                    merged.extend(seg[1:])
                else:
                    merged.extend(seg)
        else:
            if not merged:
                merged.append(a)
            merged.append(b)
    return merged if len(merged) >= 2 else None


def _snap_mapbox_single_chunk(coords_lat_lon, token: str):
    """Mapbox Map Matching v5: path com lon,lat;lon,lat (máx. ~100 pontos)."""
    if len(coords_lat_lon) < 2:
        return None
    path = ";".join(f"{float(p[1])},{float(p[0])}" for p in coords_lat_lon)
    url = f"https://api.mapbox.com/matching/v5/mapbox/driving/{path}"
    params = {
        "access_token": token,
        "geometries": "geojson",
        "overview": "full",
    }
    try:
        r = requests.get(url, params=params, timeout=50)
        if r.status_code != 200:
            print(f"[Mapbox] HTTP {r.status_code}: {r.text[:400]}", flush=True)
            return None
        data = r.json()
        matchings = data.get("matchings") or []
        if not matchings:
            if data.get("message"):
                print(f"[Mapbox] {data.get('message')}", flush=True)
            return None
        geom = matchings[0].get("geometry", {}).get("coordinates")
        if not geom or len(geom) < 2:
            return None
        return [[float(lat), float(lon)] for lon, lat in geom]
    except Exception as e:
        print(f"[Mapbox] Erro match: {e}", flush=True)
        return None


def snap_mapbox_matching(coords_lat_lon):
    """Encadeia chunks de até MAPBOX_MAX_COORDS pontos com sobreposição."""
    token = os.getenv("MAPBOX_ACCESS_TOKEN", "").strip()
    if not token or len(coords_lat_lon) < 2:
        return None
    nmax = max(2, MAPBOX_MAX_COORDS)
    overlap = max(0, min(MAPBOX_CHUNK_OVERLAP, nmax - 2))
    if len(coords_lat_lon) <= nmax:
        return _snap_mapbox_single_chunk(coords_lat_lon, token)
    merged = []
    step = max(1, nmax - overlap)
    start = 0
    while start < len(coords_lat_lon):
        chunk = coords_lat_lon[start : start + nmax]
        if len(chunk) < 2:
            break
        part = _snap_mapbox_single_chunk(chunk, token)
        if not part or len(part) < 2:
            return None
        if not merged:
            merged.extend(part)
        else:
            if _dist_m_ll(merged[-1], part[0]) < 15:
                merged.extend(part[1:])
            else:
                merged.extend(part)
        if start + nmax >= len(coords_lat_lon):
            break
        start += step
    return merged if len(merged) >= 2 else None


def snap_to_roads(coords_lat_lon):
    """
    Reconstrói rota nas ruas. Prioridade: Valhalla > OSRM > raw GPS.
    """
    _osrm_reset()
    backend = SNAP_BACKEND
    if backend == "valhalla" and VALHALLA_ENABLED:
        v = snap_valhalla(coords_lat_lon)
        if v and len(v) >= 2 and v is not coords_lat_lon:
            return v, "valhalla"
        print("[Valhalla] Fallback para OSRM...", flush=True)
        if not OSRM_DISABLED:
            o = snap_to_roads_osrm(coords_lat_lon)
            return o, "osrm"
        return coords_lat_lon, "raw"
    if OSRM_DISABLED:
        return coords_lat_lon, "disabled"
    if backend == "mapbox":
        m = snap_mapbox_matching(coords_lat_lon)
        if m and len(m) >= 2:
            return m, "mapbox"
        if MAPBOX_FALLBACK_OSRM:
            o = snap_to_roads_osrm(coords_lat_lon)
            return o, "osrm"
        return coords_lat_lon, "raw"
    o = snap_to_roads_osrm(coords_lat_lon)
    return o, "osrm"


def snap_to_roads_osrm(coords_lat_lon):
    """
    Reconstrói o trajeto nas ruas: cada trecho entre GPS usa OSRM /route (limiar baixo),
    depois refina com /match em chunks. Não re-densifica em reta (isso cortava curvas).
    """
    if not coords_lat_lon or len(coords_lat_lon) < 2:
        return coords_lat_lon
    if OSRM_DISABLED:
        return coords_lat_lon
    coords_lat_lon = _expand_long_gaps_with_route(coords_lat_lon)
    if len(coords_lat_lon) <= OSRM_MATCH_CHUNK:
        part = _snap_match_single(coords_lat_lon)
        if not part or len(part) < 2:
            part = _snap_match_single(coords_lat_lon, radius_m=115)
        if not part or len(part) < 2:
            part = _route_chunk_fallback(coords_lat_lon)
        return part if part else coords_lat_lon

    merged = []
    step = max(1, OSRM_MATCH_CHUNK - OSRM_MATCH_OVERLAP)
    start = 0
    while start < len(coords_lat_lon):
        chunk = coords_lat_lon[start : start + OSRM_MATCH_CHUNK]
        if len(chunk) < 2:
            break
        part = _snap_match_single(chunk)
        if not part or len(part) < 2:
            part = _snap_match_single(chunk, radius_m=115)
        if not part or len(part) < 2:
            part = _route_chunk_fallback(chunk)
        if not part or len(part) < 2:
            part = _expand_long_gaps_with_route(chunk, gap_m=OSRM_ROUTE_GAP_M)
        if not part or len(part) < 2:
            part = [[float(p[0]), float(p[1])] for p in chunk]
        if not merged:
            merged.extend(part)
        else:
            if _dist_m_ll(merged[-1], part[0]) < 15:
                merged.extend(part[1:])
            else:
                merged.extend(part)
        if start + OSRM_MATCH_CHUNK >= len(coords_lat_lon):
            break
        start += step
    return merged if len(merged) >= 2 else coords_lat_lon


@app.route("/snap-route", methods=["POST"])
def api_snap_route():
    try:
        body = request.get_json() or {}
        points = body.get("points", [])
        if not points:
            return {"error": "points vazio"}, 400
        coords = []
        for p in points:
            if isinstance(p, (list, tuple)) and len(p) >= 2:
                coords.append([float(p[0]), float(p[1])])
            elif isinstance(p, dict) and ("lat" in p or "latitude" in p):
                lat = p.get("lat") or p.get("latitude")
                lon = p.get("lon") or p.get("longitude")
                if lat is not None and lon is not None:
                    coords.append([float(lat), float(lon)])
        if len(coords) < 2:
            return {"error": "precisa de pelo menos 2 pontos"}, 400
        snapped, used = snap_to_roads(coords)
        return {"coordinates": snapped, "backend": used}
    except Exception as e:
        return {"error": str(e)}, 500


def _proxy_skip_header(name: str) -> bool:
    n = name.lower()
    return n in ("host", "connection", "content-length", "transfer-encoding")


def _proxy_headers_to_backend():
    return {k: v for k, v in request.headers if not _proxy_skip_header(k)}


if MAP_API_PROXY:

    @app.route("/health", methods=["GET", "HEAD", "OPTIONS"])
    def proxy_health():
        url = f"{FASTAPI_INTERNAL_URL}/health"
        if request.query_string:
            url += "?" + request.query_string.decode()
        try:
            r = requests.request(
                method=request.method,
                url=url,
                headers=_proxy_headers_to_backend(),
                timeout=60,
                allow_redirects=False,
            )
        except requests.RequestException as e:
            return jsonify({"error": "proxy", "detail": str(e)}), 502
        hdrs = [(k, v) for k, v in r.headers.items() if k.lower() not in ("transfer-encoding", "connection")]
        return Response(r.content, status=r.status_code, headers=hdrs)

    @app.route("/api/<path:path>", methods=["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"])
    def proxy_api(path):
        url = f"{FASTAPI_INTERNAL_URL}/api/{path}"
        if request.query_string:
            url += "?" + request.query_string.decode()
        try:
            r = requests.request(
                method=request.method,
                url=url,
                headers=_proxy_headers_to_backend(),
                data=request.get_data(),
                timeout=120,
                allow_redirects=False,
            )
        except requests.RequestException as e:
            return jsonify({"error": "proxy", "detail": str(e)}), 502
        hdrs = [(k, v) for k, v in r.headers.items() if k.lower() not in ("transfer-encoding", "connection")]
        return Response(r.content, status=r.status_code, headers=hdrs)


# ─── HTML do mapa ─────────────────────────────────────────────────────────────

MAPA_HTML = r"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<meta http-equiv="Cache-Control" content="no-cache, no-store, must-revalidate">
<title>Creare Sistemas - Monitoramento de Estradas</title>
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/leaflet@1.9.3/dist/leaflet.css"/>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap" rel="stylesheet"/>
<script src="https://cdn.jsdelivr.net/npm/leaflet@1.9.3/dist/leaflet.js"></script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/socket.io/4.7.4/socket.io.min.js"></script>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<style>
*{margin:0;padding:0;box-sizing:border-box}
html,body{font-family:'Inter','Segoe UI',sans-serif;width:100%;height:100%;overflow:hidden;background:#f0f2f5}
#panel{position:fixed;top:0;left:0;bottom:0;width:280px;background:#fff;z-index:1000;display:flex;flex-direction:column;border-right:1px solid #e2e8f0;box-shadow:2px 0 16px rgba(0,0,0,.08)}
#panel-header{padding:14px 16px;border-bottom:1px solid #e2e8f0;display:flex;align-items:center;gap:10px;flex-shrink:0;background:linear-gradient(135deg,#0d9488,#14b8a6)}
#panel-header h1{font-size:15px;color:#fff;font-weight:700;letter-spacing:-.2px}
#panel-header .logo{width:34px;height:34px;border-radius:8px;background:#fff;display:flex;align-items:center;justify-content:center;overflow:hidden}
#panel-header .logo svg{width:26px;height:26px}
#panel-header .brand-sub{font-size:9px;color:rgba(255,255,255,.8);font-weight:500;margin-top:-2px}
#panel-tabs{display:flex;border-bottom:1px solid #e2e8f0;flex-shrink:0}
.panel-tab{flex:1;padding:10px 8px;text-align:center;font-size:12px;font-weight:600;color:#94a3b8;cursor:pointer;border-bottom:2px solid transparent;background:none;border-top:none;border-left:none;border-right:none;transition:all .2s}
.panel-tab:hover{color:#0d9488;background:#f0fdfa}
.panel-tab.active{color:#0d9488;border-bottom-color:#0d9488}
#device-list{flex:1;overflow-y:auto;padding:8px 0}
.dev-item{display:flex;align-items:center;gap:10px;padding:10px 20px;cursor:pointer;transition:background .15s;border-left:3px solid transparent}
.dev-item:hover{background:#f1f5f9}
.dev-item.selected{background:#f0fdfa;border-left-color:#0d9488}
.dev-icon{width:36px;height:36px;border-radius:50%;display:flex;align-items:center;justify-content:center;color:#fff;font-weight:700;font-size:13px;flex-shrink:0}
.dev-info{flex:1;min-width:0}
.dev-info .name{font-size:13px;font-weight:600;color:#1e293b;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.dev-info .mac{font-size:11px;color:#94a3b8}
.dev-status-col{display:flex;flex-direction:column;align-items:flex-end;gap:5px;flex-shrink:0;min-width:64px}
.dev-led{width:10px;height:10px;border-radius:50%;flex-shrink:0}
.dev-led.online{background:#22c55e;box-shadow:0 0 0 2px rgba(34,197,94,.2)}
.dev-led.offline{background:#94a3b8}
.dev-status-text{font-size:10px;font-weight:600;line-height:1.2;text-align:right}
#period-section{border-top:1px solid #e2e8f0;padding:12px 16px;flex-shrink:0;display:none;background:#f8fafc;overflow-y:auto}
#period-section .sec-title{font-size:11px;color:#94a3b8;font-weight:600;text-transform:uppercase;letter-spacing:.5px;margin-bottom:8px}
#btn-carregar-dados{width:100%;margin-top:12px;padding:10px 16px;background:linear-gradient(135deg,#0d9488,#14b8a6);color:#fff;border:none;border-radius:8px;font-size:13px;font-weight:600;cursor:pointer;transition:all .2s}
#btn-carregar-dados:hover{background:linear-gradient(135deg,#0f766e,#0d9488);transform:translateY(-1px);box-shadow:0 4px 12px rgba(13,148,136,.3)}
.datetime-row{display:flex;gap:8px;align-items:center;margin-bottom:8px}
.datetime-row label{font-size:11px;color:#64748b;min-width:28px}
.datetime-row input[type="datetime-local"]{flex:1;padding:6px 8px;font-size:12px;border:1px solid #e2e8f0;border-radius:6px}
#chart-section{border-top:1px solid #e2e8f0;padding:12px 16px;flex-shrink:0;display:none;background:#fff;max-height:300px}
#chart-section .sec-title{font-size:11px;color:#94a3b8;font-weight:600;text-transform:uppercase;letter-spacing:.5px;margin-bottom:10px}
#chart-container{position:relative;height:200px;width:100%}
#map{position:fixed;top:0;left:280px;right:0;bottom:0;z-index:1}
#summary-card{position:fixed;bottom:20px;left:296px;z-index:1001;background:rgba(255,255,255,.95);backdrop-filter:blur(8px);border-radius:12px;padding:14px 18px;box-shadow:0 4px 20px rgba(0,0,0,.1);border:1px solid rgba(226,232,240,.6);font-size:12px;min-width:180px}
#summary-card h3{font-size:13px;font-weight:700;color:#1e293b;margin-bottom:8px}
.sum-row{display:flex;align-items:center;gap:8px;padding:3px 0}
.sum-dot{width:10px;height:10px;border-radius:50%;flex-shrink:0}
.sum-label{color:#64748b;flex:1}.sum-val{font-weight:700;color:#1e293b}
#loading{position:fixed;top:50%;left:calc(280px + (100% - 280px)/2);transform:translate(-50%,-50%);z-index:9999;background:#fff;color:#0d9488;border:1px solid #e2e8f0;border-radius:10px;padding:12px 24px;font-size:13px;display:none;box-shadow:0 4px 20px rgba(0,0,0,.1)}
.leaflet-popup-content-wrapper{background:#fff !important;color:#1e293b !important;border-radius:10px !important;box-shadow:0 4px 20px rgba(0,0,0,.12) !important;border:1px solid #e2e8f0 !important}
.leaflet-popup-tip{background:#fff !important}
.leaflet-popup-content{margin:10px 14px !important}
#legenda{position:fixed;bottom:20px;right:16px;z-index:1001;background:rgba(255,255,255,.95);backdrop-filter:blur(8px);border-radius:12px;padding:12px 18px;font-size:12px;box-shadow:0 4px 20px rgba(0,0,0,.1);border:1px solid rgba(226,232,240,.6);color:#475569}
.leg-item{display:flex;align-items:center;gap:8px;padding:2px 0}
.leg-bar{width:20px;height:4px;border-radius:2px}
.preset-row{display:flex;gap:6px;flex-wrap:wrap;margin-bottom:10px}
.preset-btn{flex:1;min-width:48px;padding:7px 4px;font-size:11px;font-weight:600;background:#f1f5f9;color:#475569;border:1px solid #e2e8f0;border-radius:6px;cursor:pointer;transition:all .15s;text-align:center}
.preset-btn:hover{background:#ccfbf1;color:#0d9488;border-color:#5eead4}
.preset-btn.active{background:linear-gradient(135deg,#0d9488,#14b8a6);color:#fff;border-color:#0d9488}
.custom-range-toggle{font-size:11px;color:#3b82f6;cursor:pointer;text-align:center;padding:4px 0;font-weight:500}
.custom-range-toggle:hover{text-decoration:underline}
.custom-range-body{display:none;margin-top:8px}
.custom-range-body.open{display:block}
.road-tooltip{font-size:11px;line-height:1.5;min-width:220px;max-width:300px}
.road-tooltip .tt-header{font-size:13px;font-weight:700;margin-bottom:6px;padding-bottom:5px;border-bottom:1px solid #e2e8f0;display:flex;align-items:center;gap:6px}
.road-tooltip .tt-row{display:flex;justify-content:space-between;padding:2px 0}
.road-tooltip .tt-label{color:#64748b}
.road-tooltip .tt-val{font-weight:600;color:#1e293b}
.road-tooltip .tt-section{margin-top:6px;padding-top:5px;border-top:1px solid #f1f5f9;font-size:10px;color:#94a3b8}
.accel-badge{display:inline-block;padding:3px 10px;border-radius:20px;font-size:11px;font-weight:700;color:#fff;letter-spacing:.3px}
.accel-badge.boa{background:linear-gradient(135deg,#10b981,#059669)}
.accel-badge.irregular{background:linear-gradient(135deg,#f59e0b,#d97706)}
.accel-badge.ruim{background:linear-gradient(135deg,#ef4444,#dc2626)}
.accel-badge.indef{background:linear-gradient(135deg,#94a3b8,#64748b)}
#legenda .leg-title{font-size:11px;font-weight:700;color:#1e293b;margin-bottom:6px}
::-webkit-scrollbar{width:5px}
::-webkit-scrollbar-track{background:transparent}
::-webkit-scrollbar-thumb{background:#cbd5e1;border-radius:3px}
#map-side-fabs{position:fixed;bottom:118px;right:16px;top:auto;transform:none;z-index:1002;display:flex;flex-direction:column;align-items:flex-end}
.rota-user-fab-circle{width:58px;height:58px;border-radius:50%;border:2px solid #e2e8f0;cursor:pointer;box-shadow:0 4px 18px rgba(15,23,42,.18);background:linear-gradient(165deg,#ffffff 0%,#f8fafc 100%);display:flex;align-items:center;justify-content:center;padding:0;position:relative;font-family:inherit;transition:transform .15s,box-shadow .15s}
.rota-user-fab-circle:hover{transform:scale(1.06);box-shadow:0 6px 22px rgba(13,148,136,.25);border-color:#99f6e4}
.rota-user-fab-circle:active{transform:scale(.98)}
.rota-fab-inner{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:3px;padding-top:2px}
.rota-fab-brush{width:24px;height:24px;color:#0d9488;flex-shrink:0}
.rota-fab-nv-stripes{display:flex;gap:3px;height:5px;border-radius:3px;overflow:hidden;box-shadow:0 1px 2px rgba(0,0,0,.08)}
.rota-fab-nv-stripes .nv-s{width:8px;height:100%;border-radius:1px}
.rota-fab-nv-stripes .nv-s.g{background:linear-gradient(180deg,#34d399,#10b981)}
.rota-fab-nv-stripes .nv-s.y{background:linear-gradient(180deg,#fbbf24,#f59e0b)}
.rota-fab-nv-stripes .nv-s.r{background:linear-gradient(180deg,#f87171,#ef4444)}
.sv-pegman-icon{flex-shrink:0;display:block}
a.sv-pegman-link:hover{opacity:0.9}
#rota-user-panel{position:fixed;top:0;right:0;bottom:0;width:min(318px,94vw);z-index:1003;background:#fff;box-shadow:-4px 0 24px rgba(0,0,0,.12);border-left:1px solid #e2e8f0;padding:16px;display:none;overflow-y:auto;font-size:13px}
#rota-user-panel h3{font-size:14px;color:#1e293b;margin-bottom:10px}
.rota-user-cond-row{display:flex;gap:8px;flex-wrap:wrap;margin-top:8px}
.rota-user-cond-opt{display:flex;align-items:center;gap:6px;padding:6px 10px;border:2px solid #e2e8f0;border-radius:8px;cursor:pointer;font-size:11px;font-weight:600}
.rota-user-cond-opt.on{border-color:#0d9488;background:#f0fdfa}
.rota-user-cond-dot{width:10px;height:10px;border-radius:50%;flex-shrink:0}
</style>
</head>
<body>
<div id="panel">
    <div id="panel-header"><div class="logo"><svg viewBox="0 0 100 100" fill="none" xmlns="http://www.w3.org/2000/svg"><polygon points="50,10 90,75 10,75" fill="#0d9488" stroke="#0d9488" stroke-width="4" stroke-linejoin="round"/><text x="50" y="62" text-anchor="middle" font-size="28" font-weight="800" fill="#fff" font-family="Inter,sans-serif">C</text></svg></div><div><h1>Creare Sistemas</h1><div class="brand-sub">Monitoramento de Estradas</div></div></div>
    <div id="panel-tabs">
        <button class="panel-tab active" onclick="tabDispositivos()">Dispositivos</button>
        <button class="panel-tab" onclick="tabJornada()">Jornada</button>
    </div>
    <div id="device-list"><div style="padding:20px;text-align:center;color:#64748b;font-size:13px">Carregando...</div></div>
    <div id="period-section">
        <div id="device-mac-panel">
            <div class="sec-title">Dispositivo em uso</div>
            <div id="device-name-line" style="font-size:14px;font-weight:600;color:#1e293b;margin-top:4px">—</div>
            <div id="device-mac-line" style="font-size:12px;color:#64748b;font-family:ui-monospace,monospace;margin-top:2px;word-break:break-all">—</div>
            <div id="device-last-db" style="font-size:11px;color:#94a3b8;margin-top:6px">Último registro no banco: —</div>
        </div>
        <div id="datetime-range" style="margin-top:12px;padding-top:12px;border-top:1px solid #e2e8f0">
            <div class="sec-title">Período de análise</div>
            <div class="preset-row">
                <button class="preset-btn" onclick="presetPeriodo(1)">1h</button>
                <button class="preset-btn" onclick="presetPeriodo(6)">6h</button>
                <button class="preset-btn" onclick="presetPeriodo(12)">12h</button>
                <button class="preset-btn active" onclick="presetPeriodo(24)">24h</button>
                <button class="preset-btn" onclick="presetPeriodo(168)">7d</button>
            </div>
            <div class="custom-range-toggle" onclick="toggleCustomRange()">Personalizar período ▾</div>
            <div class="custom-range-body" id="custom-range-body">
                <div class="datetime-row"><label for="input-datetime-de">De:</label><input type="datetime-local" id="input-datetime-de" /></div>
                <div class="datetime-row"><label for="input-datetime-ate">Até:</label><input type="datetime-local" id="input-datetime-ate" /></div>
                <button type="button" onclick="carregarDadosClick()" style="width:100%;margin-top:6px;padding:7px;font-size:11px;background:#0369a1;color:#fff;border:none;border-radius:6px;cursor:pointer;font-weight:600">Buscar período personalizado</button>
            </div>
        </div>
        <div id="map-viz-options" style="margin-top:12px;padding-top:12px;border-top:1px solid #e2e8f0">
            <div class="sec-title">Visualização</div>
            <label style="display:flex;align-items:center;gap:8px;font-size:12px;color:#334155;margin-top:6px;cursor:pointer"><input type="checkbox" id="chk-ajustar-ruas" checked/> Ajustar trajeto às ruas <span style="color:#64748b;font-weight:400">(recomendado — segue as ruas e reduz saltos de GPS; pode demorar um pouco em jornadas longas)</span></label>
            <div style="font-size:10px;color:#94a3b8;margin-top:8px">Sem ajuste: aplica suavização leve no GPS. Clique no trajeto para o gráfico da região.</div>
        </div>
        <button type="button" id="btn-carregar-dados" onclick="carregarDadosClick()">Carregar dados no mapa</button>
    </div>
    <div id="chart-section">
        <div class="sec-title">Acelerômetro (módulo g)</div>
        <p id="chart-highlight-info" style="display:none;font-size:11px;color:#1e293b;background:#fef2f2;border:1px solid #fecaca;border-radius:8px;padding:8px 10px;margin-bottom:8px;line-height:1.45"></p>
        <div id="chart-map-links" style="display:none;align-items:center;gap:12px;flex-wrap:wrap;margin-bottom:8px;padding:8px 10px;background:#f0fdfa;border:1px solid #99f6e4;border-radius:8px;font-size:11px">
            <span style="color:#64748b;font-weight:600">Ver no mapa:</span>
            <a id="chart-link-gmaps" href="#" target="_blank" rel="noopener noreferrer" style="display:inline-flex;align-items:center;gap:4px;color:#0d9488;font-weight:600;text-decoration:underline"><span style="font-size:13px">◎</span> Google Maps</a>
            <a id="chart-link-sv" href="#" target="_blank" rel="noopener noreferrer" class="sv-pegman-link" style="display:inline-flex;align-items:center;gap:5px;color:#c2410c;font-weight:700;text-decoration:none" title="Street View"><span class="sv-pegman-icon" style="width:20px;height:24px;background:linear-gradient(180deg,#ffb74d 0%,#ff9800 35%,#f57c00 100%);border-radius:10px 10px 6px 6px;position:relative;box-shadow:0 1px 3px rgba(0,0,0,.2)"><span style="position:absolute;top:4px;left:4px;width:4px;height:4px;background:#fff;border-radius:50%"></span><span style="position:absolute;top:4px;right:4px;width:4px;height:4px;background:#fff;border-radius:50%"></span></span><span>Street View</span></a>
        </div>
        <p style="font-size:10px;color:#94a3b8;margin-bottom:6px">Clique na <strong>linha colorida</strong> do trajeto para ver o gráfico da região.</p>
        <div id="chart-container"><canvas id="accelChart"></canvas></div>
    </div>
</div>
<div id="map"></div>
<div id="map-side-fabs">
<button type="button" id="rota-user-fab" class="rota-user-fab-circle" title="Desenhar rota (2 cliques) — cores NV: Bom · Irregular · Ruim">
<span class="rota-fab-inner" aria-hidden="true">
<svg class="rota-fab-brush" viewBox="0 0 24 24" fill="none" xmlns="http://www.w3.org/2000/svg"><path d="M12 19l6.5-6.5a2.12 2.12 0 00-3-3L9 16v3h3z" stroke="currentColor" stroke-width="1.75" stroke-linejoin="round"/><path d="M5 16l6.5-6.5M14.5 5.5L18 9l-2 2M9.5 4.5L12 7" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"/></svg>
<span class="rota-fab-nv-stripes"><span class="nv-s g"></span><span class="nv-s y"></span><span class="nv-s r"></span></span>
</span>
</button>
</div>
<div id="rota-user-panel">
    <h3>Rota no mapa</h3>
    <p style="font-size:11px;color:#64748b;margin-bottom:10px;line-height:1.45">Escolha a condição da via (mesmas cores do acelerômetro), depois marque <strong>origem</strong> e <strong>destino</strong> com dois cliques no mapa. Clique na linha para ver detalhes, Google Maps e Street View.</p>
    <div style="font-size:11px;font-weight:600;color:#475569;margin-bottom:4px">Condição da via</div>
    <div class="rota-user-cond-row" id="rota-user-cond-wrap">
        <label class="rota-user-cond-opt on" data-tipo="Bom"><span class="rota-user-cond-dot" style="background:#10b981"></span> Bom</label>
        <label class="rota-user-cond-opt" data-tipo="Irregular"><span class="rota-user-cond-dot" style="background:#f59e0b"></span> Irregular</label>
        <label class="rota-user-cond-opt" data-tipo="Ruim"><span class="rota-user-cond-dot" style="background:#ef4444"></span> Ruim</label>
    </div>
    <label style="display:flex;align-items:center;gap:8px;margin-top:12px;font-size:11px;color:#334155;cursor:pointer"><input type="checkbox" id="chk-rota-user-snap" checked/> Ajustar linha às ruas (recomendado)</label>
    <button type="button" id="rota-user-btn-pick" style="width:100%;margin-top:12px;padding:10px 12px;background:#f5f3ff;border:1px solid #c4b5fd;border-radius:8px;color:#5b21b6;font-weight:600;font-size:12px;cursor:pointer">Marcar origem e destino (2 cliques)</button>
    <button type="button" id="rota-user-btn-clear" style="width:100%;margin-top:8px;padding:8px 12px;background:#fef2f2;border:1px solid #fecaca;border-radius:8px;color:#b91c1c;font-weight:600;font-size:11px;cursor:pointer">Limpar todas as rotas</button>
    <div style="margin-top:14px;padding-top:12px;border-top:1px solid #e2e8f0">
        <div style="font-size:11px;font-weight:600;color:#475569;margin-bottom:6px">Rotas desenhadas</div>
        <ul id="rota-user-list" style="list-style:none;max-height:220px;overflow-y:auto;margin:0;padding:0"></ul>
    </div>
    <button type="button" id="rota-user-close" style="width:100%;margin-top:12px;padding:8px;background:#f1f5f9;border:1px solid #e2e8f0;border-radius:8px;cursor:pointer;font-size:12px">Fechar</button>
    <div id="rota-user-msg" style="margin-top:10px;font-size:11px;min-height:1.2em;color:#64748b"></div>
</div>
<div id="loading">Carregando...</div>
<div id="summary-card">
    <h3>Resumo Geral</h3>
    <div id="summary-body">
        <div class="sum-row"><div class="sum-dot" style="background:#22c55e"></div><span class="sum-label">Online</span><span class="sum-val" id="s-online">0</span></div>
        <div class="sum-row"><div class="sum-dot" style="background:#94a3b8"></div><span class="sum-label">Dispositivos</span><span class="sum-val" id="s-total">0</span></div>
    </div>
</div>
<div id="legenda">
    <div class="leg-title">Qualidade da Via</div>
    <div style="font-size:10px;color:#94a3b8;margin-bottom:8px">Módulo mediano (g) por trecho</div>
    <div class="leg-item"><div class="leg-bar" style="background:linear-gradient(90deg,#10b981,#059669);height:5px"></div> Bom (módulo ≤ 1,300g)</div>
    <div class="leg-item"><div class="leg-bar" style="background:linear-gradient(90deg,#f59e0b,#d97706);height:5px"></div> Irregular (módulo 1,301–1,600g)</div>
    <div class="leg-item"><div class="leg-bar" style="background:linear-gradient(90deg,#ef4444,#dc2626);height:5px"></div> Ruim (módulo &gt; 1,600g)</div>
    <div class="leg-item"><div class="leg-bar" style="background:linear-gradient(90deg,#94a3b8,#64748b);height:5px"></div> Sem dados</div>
</div>
<script>
const API_URL='{{ API_URL }}';
const CORES=['#3b82f6','#f59e0b','#a855f7','#06b6d4','#ec4899','#22c55e','#ef4444','#64748b'];
let corIdx=0,map=null,deviceMarkers=[],routeLayers=[],selMarkerRoute=null,macSelecionado=null,refreshInterval=null;
var userManualRouteLayers=[],rotaUserIdSeq=1,rotaUserTipo='Bom',rotaUserMapHandler=null,rotaUserTempMarkers=[];
let deviceCache={},allDevices=[],accelChart=null,chartData=[];
const ROTA_MODO_BRUTO=false;

function show(id,v){const el=document.getElementById(id);if(el)el.style.display=v?'block':'none'}
function limparRota(){if(map){routeLayers.forEach(l=>map.removeLayer(l));if(selMarkerRoute){map.removeLayer(selMarkerRoute);selMarkerRoute=null}}routeLayers=[];hideChartMapLinks()}
function limparMarkers(){if(map){deviceMarkers.forEach(m=>map.removeLayer(m))}deviceMarkers=[]}
function corParaMac(mac){if(!deviceCache[mac])deviceCache[mac]={cor:CORES[corIdx++%CORES.length]};return deviceCache[mac].cor}

/**
 * Classificação pelo módulo do acelerômetro:
 *   Bom: módulo ≤ 1.300g
 *   Irregular: módulo 1.301–1.600g
 *   Ruim: módulo > 1.600g
 *   mod < 0.50 → erro de sensor → ignorar
 */
function classificarPonto(p){
    var m=Number(p.modulo);
    if(Number.isFinite(m)&&m<0.50)return'Bom';
    if(Number.isFinite(m)){
        if(m>1.600)return'Ruim';
        if(m>1.300)return'Irregular';
        return'Bom';
    }
    return'Indefinido';
}
function classificarModuloPonto(mod){
    var m=Number(mod);
    if(!Number.isFinite(m))return'Indefinido';
    if(m<0.50)return'Bom';
    if(m>1.600)return'Ruim';
    if(m>1.300)return'Irregular';
    return'Bom';
}

/** Janela (mediana) — opcional; rota usa classificarModuloPonto por leitura. */
function classificarBuffer(buf){
    if(!buf||buf.length<1)return'Indefinido';
    const sorted=[...buf].sort((a,b)=>a-b);
    const med=sorted[Math.floor(sorted.length/2)];
    return classificarModuloPonto(med);
}

function corPorCondicao(tipo){
    if(tipo==='Bom')return'#10b981';
    if(tipo==='Irregular')return'#f59e0b';
    if(tipo==='Ruim')return'#ef4444';
    return'#94a3b8';
}

function badgeClassCondicao(tipo){
    if(tipo==='Bom')return'boa';
    if(tipo==='Irregular')return'irregular';
    if(tipo==='Ruim')return'ruim';
    return'indef';
}

function labelCondicao(tipo){
    if(tipo==='Bom')return'Trajeto da Via Bom';
    if(tipo==='Irregular')return'Trajeto da Via Irregular';
    if(tipo==='Ruim')return'Trajeto da Via Ruim';
    return'Dados insuficientes';
}

function calcDist(a,b){const R=6371e3,toR=Math.PI/180;const dp=(b[0]-a[0])*toR,dl=(b[1]-a[1])*toR;const x=Math.sin(dp/2)**2+Math.cos(a[0]*toR)*Math.cos(b[0]*toR)*Math.sin(dl/2)**2;return R*2*Math.atan2(Math.sqrt(x),Math.sqrt(1-x))}
function urlsGoogleMapsExternos(lat,lon){
    var la=Number(lat),lo=Number(lon);
    if(!Number.isFinite(la)||!Number.isFinite(lo))return null;
    var q=encodeURIComponent(la+','+lo);
    return{maps:'https://www.google.com/maps/search/?api=1&query='+q,street:'https://www.google.com/maps?q=&layer=c&cbll='+la+','+lo+'&cbp=12,0,0,0,0'};
}
function polylineLengthM(coords){
    if(!coords||coords.length<2)return 0;
    var s=0;
    for(var i=0;i<coords.length-1;i++)s+=calcDist(coords[i],coords[i+1]);
    return s;
}
function pegmanSvgForPopup(){
    return '<svg class="sv-pegman-icon" width="20" height="26" viewBox="0 0 36 44" xmlns="http://www.w3.org/2000/svg" aria-hidden="true"><ellipse cx="18" cy="36" rx="11" ry="5" fill="#bf360c"/><circle cx="18" cy="11" r="9" fill="#ff9800"/><ellipse cx="18" cy="22" rx="10" ry="12" fill="#ff9800"/><circle cx="14" cy="10" r="2" fill="#fff"/><circle cx="22" cy="10" r="2" fill="#fff"/><circle cx="14" cy="10" r="1.1" fill="#5d4037"/><circle cx="22" cy="10" r="1.1" fill="#5d4037"/><path d="M10 24 L6 38 L11 38 L14 28 L18 32 L22 28 L25 38 L30 38 L26 24 Z" fill="#f57c00"/></svg>';
}
function htmlRowMapasExternos(urlsMap){
    if(!urlsMap)return'';
    var gm=urlsMap.maps.replace(/&/g,'&amp;'),st=urlsMap.street.replace(/&/g,'&amp;');
    return '<div style="display:flex;align-items:center;gap:14px;flex-wrap:wrap;margin-top:8px;padding-top:8px;border-top:1px solid #e2e8f0">'+
        '<a href="'+gm+'" target="_blank" rel="noopener noreferrer" style="display:inline-flex;align-items:center;gap:5px;color:#0d9488;font-weight:600;font-size:12px"><span style="font-size:14px;line-height:1">◎</span> Google Maps</a>'+
        '<a href="'+st+'" target="_blank" rel="noopener noreferrer" class="sv-pegman-link" style="display:inline-flex;align-items:center;gap:4px;color:#c2410c;font-weight:700;font-size:12px;text-decoration:none" title="Street View">'+pegmanSvgForPopup()+'<span>Street View</span></a></div>';
}
function hideChartMapLinks(){
    var box=document.getElementById('chart-map-links');
    if(!box)return;
    box.style.display='none';
    var a=document.getElementById('chart-link-gmaps'),b=document.getElementById('chart-link-sv');
    if(a)a.setAttribute('href','#');
    if(b)b.setAttribute('href','#');
}
function showChartMapLinks(urls){
    var box=document.getElementById('chart-map-links'),a=document.getElementById('chart-link-gmaps'),b=document.getElementById('chart-link-sv');
    if(!box||!a||!b||!urls)return;
    a.href=urls.maps;b.href=urls.street;
    box.style.display='flex';
}
/** Distância (m) do ponto ao segmento [a,b] — amostragem ao longo da corda (precisão suficiente para ~25 m). */
function distPointToSegmentMeters(lat,lon,a,b){
    const lat1=a[0],lon1=a[1],lat2=b[0],lon2=b[1];
    let best=1e18;
    for(let t=0;t<=24;t++){
        const f=t/24;
        const ilat=lat1+f*(lat2-lat1),ilon=lon1+f*(lon2-lon1);
        best=Math.min(best,calcDist([lat,lon],[ilat,ilon]));
    }
    return best;
}
/** Distância (m) do GPS à polyline snapada; hintIdx reduz custo (vizinhos no índice). */
function distPontoRotaSnap(lat,lon,poly,hintIdx){
    if(!poly||poly.length<2)return 0;
    var lo=Math.max(0,(hintIdx|0)-12),hi=Math.min(poly.length-2,(hintIdx|0)+12);
    var best=1e18;
    for(var i=lo;i<=hi;i++)best=Math.min(best,distPointToSegmentMeters(lat,lon,poly[i],poly[i+1]));
    if(best<=55)return best;
    for(var i=0;i<poly.length-1;i++)best=Math.min(best,distPointToSegmentMeters(lat,lon,poly[i],poly[i+1]));
    return best;
}
/** Ponto mais próximo na rota snapada (para corrigir início/fim). */
function snapGpsParaRota(lat,lon,poly,hintIdx){
    if(!poly||poly.length<2)return{lat:lat,lon:lon,dist:0};
    var bestD=1e18,bLat=lat,bLon=lon;
    function scanSeg(i0,i1){
        for(var i=i0;i<i1;i++){
            var a=poly[i],b=poly[i+1];
            for(var t=0;t<=24;t++){
                var f=t/24;
                var ilat=a[0]+f*(b[0]-a[0]),ilon=a[1]+f*(b[1]-a[1]);
                var d=calcDist([lat,lon],[ilat,ilon]);
                if(d<bestD){bestD=d;bLat=ilat;bLon=ilon;}
            }
        }
    }
    var lo=Math.max(0,(hintIdx|0)-14),hi=Math.min(poly.length-2,(hintIdx|0)+14);
    scanSeg(lo,hi+1);
    if(bestD>60)scanSeg(0,poly.length-1);
    return{lat:bLat,lon:bLon,dist:bestD};
}
/** Interpola leitura entre dois pontos (t em [0,1]) para fechar lacunas com cor coerente. */
function interpLeituraRota(a,b,t){
    if(t<0)t=0;if(t>1)t=1;
    function F(x,y){var xa=Number(x),yb=Number(y);if(!Number.isFinite(xa))xa=0;if(!Number.isFinite(yb))yb=0;return xa+(yb-xa)*t;}
    var lat=F(a.lat,b.lat),lon=F(a.lon,b.lon);
    var p={lat:lat,lon:lon,modulo:F(a.modulo,b.modulo),accel_x:F(a.accel_x,b.accel_x),accel_y:F(a.accel_y,b.accel_y),accel_z:F(a.accel_z,b.accel_z),gps_speed:(Number.isFinite(Number(a.gps_speed))&&Number.isFinite(Number(b.gps_speed)))?F(a.gps_speed,b.gps_speed):null,timestamp:a.timestamp,created_at:a.created_at,mac:a.mac||b.mac,_speedInferred:a._speedInferred,_rawSpeed:a._rawSpeed};
    p.tipo=classificarPonto(p);
    return p;
}
var IGARA_RUAS_RUINS=null;
function pontoDentroZona(lat,lon){
    if(!IGARA_RUAS_RUINS)return false;
    var zones=IGARA_RUAS_RUINS.zones;
    if(!zones)return false;
    for(var i=0;i<zones.length;i++){
        var z=zones[i];
        if(lat>=z.lat_min&&lat<=z.lat_max&&lon>=z.lon_min&&lon<=z.lon_max)return true;
    }
    return false;
}
function aplicarRuasRuinsNosPontos(pts){
    if(!pts||!pts.length||!IGARA_RUAS_RUINS)return;
    for(var i=0;i<pts.length;i++){
        if(pontoDentroZona(pts[i].lat,pts[i].lon)){pts[i].tipo='Ruim';pts[i]._ruaRuim=1}
    }
}
async function loadIgaraRuas(){
    try{
        const u=(typeof location!=='undefined'&&location.origin?location.origin:'')+'/igara-ruas-ruins.json';
        const r=await fetch(u,{cache:'no-store'});
        if(r.ok)IGARA_RUAS_RUINS=await r.json();
    }catch(e){}
}
/** Média móvel em lat/lon — só geometria do mapa; reduz zigue-zague do GPS bruto. */
function mediaMovelPolyline(coords,win){
    if(!coords||coords.length<3)return coords||[];
    let w=win>=3?Math.floor(win):5;if(w%2===0)w++;
    const half=(w-1)/2,out=[];
    for(let i=0;i<coords.length;i++){
        let sl=0,so=0,n=0;
        for(let j=Math.max(0,i-half);j<=Math.min(coords.length-1,i+half);j++){sl+=coords[j][0];so+=coords[j][1];n++}
        out.push([sl/n,so/n]);
    }
    return out;
}
/** Reduz pontos da rota por distância mínima (m). Deve existir antes de carregarRota. */
function simplificarRota(pontos,minDist){
    if(!pontos||pontos.length<3||minDist<=0)return pontos;
    const out=[pontos[0]];
    for(let i=1;i<pontos.length;i++){
        const p=pontos[i],last=out[out.length-1];
        if(calcDist([last.lat,last.lon],[p.lat,p.lon])>=minDist)out.push(p);
    }
    const u=pontos[pontos.length-1],lo=out[out.length-1];
    if(u!==lo)out.push(u);
    return out;
}
function fmtNumAccel(v){return v!=null&&Number.isFinite(Number(v))?Number(v).toFixed(3):'—'}
let lastChartReadings=[];
function destacarNoGrafico(p){
    if(!p)return;
    const iso=p.created_at||p.timestamp;
    updateChart(lastChartReadings,iso);
    const el=document.getElementById('chart-highlight-info');
    if(el){
        let spdTxt='';
        const vms=typeof velocidadeMsPonto==='function'?velocidadeMsPonto(p):null;
        if(vms!=null&&Number.isFinite(vms))spdTxt=' · Vel. '+(vms*3.6).toFixed(1)+' km/h ('+vms.toFixed(2)+' m/s)';
        el.style.display='block';
        const idxHi=lastChartReadings.findIndex(x=>(x.created_at||x.timestamp)===(p.created_at||p.timestamp));
        let deltaTxt='';
        if(idxHi>0){const pr=lastChartReadings[idxHi-1];const a=Number(pr.modulo),b=Number(p.modulo);if(Number.isFinite(a)&&Number.isFinite(b))deltaTxt=' · Δ módulo vs ant. '+((b-a)>=0?'+':'')+(b-a).toFixed(3)+' g'}
        const tpLbl=labelCondicao(classificarPonto(p));
        el.innerHTML='<strong>'+tpLbl+'</strong> · X '+fmtNumAccel(p.accel_x)+' · Y '+fmtNumAccel(p.accel_y)+' · Z '+fmtNumAccel(p.accel_z)+' · Módulo '+fmtNumAccel(p.modulo)+' g'+deltaTxt+spdTxt;
    }
    const cs=document.getElementById('chart-section');
    if(cs)try{cs.scrollIntoView({behavior:'smooth',block:'nearest'})}catch(e){}
}

/** Ordem cronológica na estrada: horário do tablet (timestamp), depois servidor; empate por id. */
function ordenarPorChegada(readings){
    if(!readings||readings.length===0)return[];
    return readings.slice().sort((a,b)=>{
        const ta=new Date(a.timestamp||a.created_at||0).getTime();
        const tb=new Date(b.timestamp||b.created_at||0).getTime();
        if(ta!==tb)return ta-tb;
        const ia=a.id!=null?a.id:0,ib=b.id!=null?b.id:0;
        return ia-ib;
    });
}

/**
 * Vários pacotes no mesmo instante (mesma janela de ms no servidor): mesmo GPS ruidoso,
 * acelerômetro diferente. Funde num único ponto: média de lat/lon e média dos eixos.
 * JANELA_MS: ex. 1000 = 1s; pacotes no mesmo segundo viram um vértice da rota.
 */
const JANELA_AGREGACAO_MS=450;
function agregarPacotesGPS(readings){
    if(!readings||readings.length===0)return[];
    const out=[];
    let i=0;
    while(i<readings.length){
        const t0=new Date(readings[i].timestamp||readings[i].created_at||0).getTime();
        const bucket=Math.floor(t0/JANELA_AGREGACAO_MS);
        let j=i+1;
        while(j<readings.length){
            const tj=new Date(readings[j].timestamp||readings[j].created_at||0).getTime();
            if(Math.floor(tj/JANELA_AGREGACAO_MS)!==bucket)break;
            j++;
        }
        const chunk=readings.slice(i,j);
        let sumLat=0,sumLon=0,sumMod=0,sumX=0,sumY=0,sumZ=0,sumSpd=0,n=0,nSpd=0;
        for(let k=0;k<chunk.length;k++){
            const r=chunk[k];
            const lat=Number(r.lat),lon=Number(r.lon);
            if(!Number.isFinite(lat)||!Number.isFinite(lon)||(lat===0&&lon===0))continue;
            sumLat+=lat;sumLon+=lon;
            sumMod+=(r.modulo!=null?Number(r.modulo):0);
            sumX+=(r.accel_x!=null?Number(r.accel_x):0);
            sumY+=(r.accel_y!=null?Number(r.accel_y):0);
            sumZ+=(r.accel_z!=null?Number(r.accel_z):0);
            if(r.gps_speed!=null&&Number.isFinite(Number(r.gps_speed))){sumSpd+=Number(r.gps_speed);nSpd++}
            n++;
        }
        if(n>0){
            const base={...chunk[chunk.length-1]};
            base.lat=sumLat/n;base.lon=sumLon/n;base.modulo=sumMod/n;
            base.accel_x=sumX/n;base.accel_y=sumY/n;base.accel_z=sumZ/n;
            base.created_at=chunk[0].created_at;base.timestamp=chunk[0].timestamp;
            let gss=nSpd>0?sumSpd/nSpd:null;
            if(gss!=null&&gss<0.55)gss=0;
            base.gps_speed=gss;
            out.push(base);
        }
        i=j;
    }
    return out;
}

/**
 * Agrupa leituras com GPS quase igual (< 4m) e usa a MEDIANA
 * do accel_y e modulo para representar o ponto.
 * Evita que oscilações rápidas do acelerômetro (uma mesma posição GPS)
 * gerem classificações falsas.
 */
const DIST_COLAPSO_M=1;
function _mediana(arr){
    if(!arr.length)return 0;
    var s=arr.slice().sort(function(a,b){return a-b});
    var mid=Math.floor(s.length/2);
    return s.length%2?s[mid]:(s[mid-1]+s[mid])/2;
}
function colapsarPontosQuaseIguais(readings){
    if(!readings||readings.length<=1)return readings||[];
    var groups=[],cur=[readings[0]];
    for(var i=1;i<readings.length;i++){
        var r=readings[i],base=cur[0];
        var d=calcDist([Number(base.lat),Number(base.lon)],[Number(r.lat),Number(r.lon)]);
        if(d<DIST_COLAPSO_M){cur.push(r)}
        else{groups.push(cur);cur=[r]}
    }
    groups.push(cur);
    var out=[];
    for(var g=0;g<groups.length;g++){
        var grp=groups[g];
        var repr=Object.assign({},grp[0]);
        if(grp.length>1){
            var ys=[],ms=[];
            for(var k=0;k<grp.length;k++){
                var yv=Number(grp[k].accel_y);
                var mv=Number(grp[k].modulo);
                if(Number.isFinite(yv))ys.push(yv);
                if(Number.isFinite(mv))ms.push(mv);
            }
            if(ys.length)repr.accel_y=_mediana(ys);
            if(ms.length)repr.modulo=_mediana(ms);
        }
        out.push(repr);
    }
    return out;
}

function filtrarPontosGPS(readings,modoBruto){
    if(!readings||readings.length===0)return[];
    const MAX_VEL=120,MAX_SALTO=200,SALTO_CURTO_MS=4000,SALTO_CURTO_M=50,filtrados=[];
    for(let i=0;i<readings.length;i++){
        const r=readings[i];
        const lat=r.lat!=null?Number(r.lat):null,lon=r.lon!=null?Number(r.lon):null;
        if(lat==null||lon==null||lat===0||lon===0||!Number.isFinite(lat)||!Number.isFinite(lon))continue;
        if(modoBruto){filtrados.push(r);continue}
        const ts=new Date(r.timestamp||r.created_at||0).getTime();
        if(filtrados.length===0){filtrados.push(r);continue}
        const prev=filtrados[filtrados.length-1];
        const pLat=Number(prev.lat),pLon=Number(prev.lon);
        const pTs=new Date(prev.timestamp||prev.created_at||0).getTime();
        const d=calcDist([pLat,pLon],[lat,lon]),dt=(ts-pTs)/1000;
        const vMs=r.gps_speed!=null&&Number.isFinite(Number(r.gps_speed))?Number(r.gps_speed):null;
        const pMs=prev.gps_speed!=null&&Number.isFinite(Number(prev.gps_speed))?Number(prev.gps_speed):null;
        if(vMs!=null&&pMs!=null&&vMs<0.8&&pMs<0.8&&d>35)continue;
        const impliedMs=dt>0?d/dt:0;
        if(vMs!=null&&dt>0&&dt<5&&impliedMs>vMs*6+1.5)continue;
        if(dt>0&&dt*1000<SALTO_CURTO_MS&&d>SALTO_CURTO_M)continue;
        if(dt>0&&dt<30&&d>MAX_SALTO)continue;
        const vel=dt>0?(d/1000)/(dt/3600):0;
        if(vel>MAX_VEL&&dt>0)continue;
        filtrados.push(r);
    }
    return filtrados;
}
/** Remove vértice “pico” (V): se A–C é quase reto e B é desvio grande, elimina B. */
function filtrarSaltosGPS(readings){
    if(!readings||readings.length<3)return readings||[];
    const out=[readings[0]];
    for(let i=1;i<readings.length;i++){
        const C=readings[i];
        if(out.length<2){out.push(C);continue}
        const A=out[out.length-2],B=out[out.length-1];
        const dAC=calcDist([Number(A.lat),Number(A.lon)],[Number(C.lat),Number(C.lon)]);
        const dAB=calcDist([Number(A.lat),Number(A.lon)],[Number(B.lat),Number(B.lon)]);
        const dBC=calcDist([Number(B.lat),Number(B.lon)],[Number(C.lat),Number(C.lon)]);
        const excess=dAB+dBC-dAC;
        if(dAC<500&&excess>35&&dAB>12&&dBC>12){out.pop()}
        out.push(C);
    }
    return out;
}

function removerPontosRepetidos(readings,minDist){
    if(!readings||readings.length<=1)return readings||[];
    const MIN=minDist>=0?minDist:3,out=[readings[0]];
    for(let i=1;i<readings.length;i++){
        const r=readings[i],lat=Number(r.lat),lon=Number(r.lon);
        if(!Number.isFinite(lat)||!Number.isFinite(lon))continue;
        const last=out[out.length-1];
        const d=calcDist([Number(last.lat),Number(last.lon)],[lat,lon]);
        if(d>=MIN)out.push(r);
    }
    const u=readings[readings.length-1],lo=out[out.length-1];
    if(u!==lo&&(u.lat!==lo.lat||u.lon!==lo.lon))out.push(u);
    return out;
}

/** Lat/lon: validação e 7 decimais. */
function normalizarLeituraAPI(r){
    if(!r)return null;
    const rawLat=r.lat!=null?r.lat:r.latitude!=null?r.latitude:r.GPS_Latitude;
    const rawLon=r.lon!=null?r.lon:r.longitude!=null?r.longitude:r.GPS_Longitude;
    let lat=Number(rawLat),lon=Number(rawLon);
    if(!Number.isFinite(lat)||!Number.isFinite(lon))return null;
    if(Math.abs(lat)>90||Math.abs(lon)>180)return null;
    if(Math.abs(lat)<1e-8&&Math.abs(lon)<1e-8)return null;
    lat=Math.round(lat*1e7)/1e7;
    lon=Math.round(lon*1e7)/1e7;
    let gs=null;
    if(r.GPS_Speed_m_s!=null&&Number.isFinite(Number(r.GPS_Speed_m_s)))gs=Number(r.GPS_Speed_m_s);
    else if(r.gps_speed!=null&&Number.isFinite(Number(r.gps_speed)))gs=Number(r.gps_speed);
    if(gs!=null&&gs<0.55)gs=0;
    return{...r,lat,lon,modulo:r.modulo!=null?Number(r.modulo):null,gps_speed:gs,accel_x:r.accel_x!=null?Number(r.accel_x):null,accel_y:r.accel_y!=null?Number(r.accel_y):null,accel_z:r.accel_z!=null?Number(r.accel_z):null};
}

function enriquecerVelocidade(pts){
    const V_PARADO_GPS=0.55;
    const D_CURTA_M=8;
    if(!pts||pts.length===0)return[];
    return pts.map((p,i)=>{
        let gs=p.gps_speed!=null&&Number.isFinite(Number(p.gps_speed))?Number(p.gps_speed):null;
        if(gs!=null&&gs<V_PARADO_GPS)gs=0;
        if(gs!=null&&gs>=0)return{...p,gps_speed:gs,_speedInferred:null};
        if(i>0){
            const p0=pts[i-1];
            const t0=new Date(p0.created_at||p0.timestamp||0).getTime();
            const t1=new Date(p.created_at||p.timestamp||0).getTime();
            const dt=(t1-t0)/1000;
            if(dt>0.05){
                const d=calcDist([Number(p0.lat),Number(p0.lon)],[Number(p.lat),Number(p.lon)]);
                if(d<D_CURTA_M)return{...p,gps_speed:gs,_speedInferred:0};
                let inf=d/dt;
                if(!Number.isFinite(inf)||inf>=100)return{...p,gps_speed:gs,_speedInferred:null};
                if(d<22&&inf<2.8)inf=0;
                if(inf<0.45)inf=0;
                return{...p,gps_speed:gs,_speedInferred:inf};
            }
        }
        return{...p,gps_speed:gs,_speedInferred:null};
    });
}

/** Se deslocamento horizontal entre leituras é pequeno, não manter velocidade aparente (GPS/ruído). */
function corrigirVelocidadeParadoEncadeado(pts){
    const D_LIM_M=14;
    if(!pts||pts.length<2)return pts||[];
    return pts.map((p,i)=>{
        if(i===0)return p;
        const p0=pts[i-1];
        const d=calcDist([Number(p0.lat),Number(p0.lon)],[Number(p.lat),Number(p.lon)]);
        let gs=p.gps_speed,inf=p._speedInferred;
        if(d<D_LIM_M){
            const vG=gs!=null&&Number.isFinite(gs)?gs:-1;
            const vI=inf!=null&&Number.isFinite(inf)?inf:-1;
            const vmax=Math.max(vG,vI);
            if(vmax>=0&&vmax<2.4){gs=0;inf=0;}
        }
        return{...p,gps_speed:gs,_speedInferred:inf};
    });
}

function velocidadeMsPonto(p){
    if(p._rawSpeed!=null&&Number.isFinite(p._rawSpeed)&&p._rawSpeed>=0)return p._rawSpeed;
    if(p.gps_speed!=null&&Number.isFinite(Number(p.gps_speed))&&Number(p.gps_speed)>=0)return Number(p.gps_speed);
    if(p._speedInferred!=null&&Number.isFinite(p._speedInferred)&&p._speedInferred>=0)return p._speedInferred;
    return null;
}
function velocidadeKmh(p){
    var v=velocidadeMsPonto(p);
    if(v==null)return null;
    var kmh=v*3.6;
    if(kmh<1)return 0;
    return kmh;
}

function projectLatLngOntoSegment(p,a,b){
    const ax=a[0],ay=a[1],bx=b[0],by=b[1],px=p[0],py=p[1];
    const vx=bx-ax,vy=by-ay;
    const wx=px-ax,wy=py-ay;
    const c2=vx*vx+vy*vy;
    let t=c2>1e-18?(vx*wx+vy*wy)/c2:0;
    t=Math.max(0,Math.min(1,t));
    return[ax+t*vx,ay+t*vy];
}

function closestOnPolyline(lat,lon,poly){
    if(!poly||poly.length<2)return{lat,lon,distM:0,segIdx:0};
    const p=[lat,lon];
    let bestD=Infinity,best=[lat,lon];
    for(let i=0;i<poly.length-1;i++){
        const q=projectLatLngOntoSegment(p,poly[i],poly[i+1]);
        const d=calcDist(q,p);
        if(d<bestD){bestD=d;best=q;}
    }
    return{lat:best[0],lon:best[1],distM:bestD};
}

function projectarPontosNaRota(pts,poly){
    if(!poly||poly.length<2)return pts.map(p=>({...p,mapLat:p.lat,mapLon:p.lon}));
    return pts.map(p=>{
        const c=closestOnPolyline(Number(p.lat),Number(p.lon),poly);
        return{...p,mapLat:c.lat,mapLon:c.lon,_projDistM:c.distM};
    });
}

function amostrarPolyline(coords,maxPts){
    if(!coords||coords.length<=maxPts)return coords||[];
    const out=[coords[0]];
    const step=(coords.length-1)/(maxPts-1);
    for(let i=1;i<maxPts-1;i++){
        const idx=Math.min(coords.length-1,Math.round(i*step));
        out.push(coords[idx]);
    }
    out.push(coords[coords.length-1]);
    return out;
}

function subAmostraPtsVel(pts,maxN){
    if(!pts||pts.length<=maxN)return pts||[];
    const out=[];const step=pts.length/maxN;
    for(let s=0;s<pts.length;s+=step)out.push(pts[Math.min(pts.length-1,Math.floor(s))]);
    if(out[out.length-1]!==pts[pts.length-1])out.push(pts[pts.length-1]);
    return out;
}
function velocidadePorVertice(coords,pts){
    const K=4;
    const lite=subAmostraPtsVel(pts,2800);
    return coords.map(c=>{
        const scored=[];
        for(let i=0;i<lite.length;i++){
            const p=lite[i];
            const d=calcDist([Number(p.lat),Number(p.lon)],c);
            const v=velocidadeMsPonto(p);
            scored.push({d,v});
        }
        scored.sort((a,b)=>a.d-b.d);
        const vals=[];
        for(let j=0;j<Math.min(K,scored.length);j++){
            if(scored[j].v!=null&&Number.isFinite(scored[j].v))vals.push(scored[j].v);
        }
        if(vals.length===0)return null;
        vals.sort((a,b)=>a-b);
        return vals[Math.floor(vals.length/2)];
    });
}

function corPorVelocidadeMs(ms){
    if(ms==null||!Number.isFinite(ms))return'#64748b';
    const kmh=ms*3.6;
    if(kmh<15)return'#0ea5e9';
    if(kmh<50)return'#22c55e';
    if(kmh<90)return'#eab308';
    return'#ef4444';
}

function indicesPicosIrregularidade(pts){
    const n=pts?pts.length:0;
    if(n===0)return[];
    if(n<=25){
        const a=[];for(let i=0;i<n;i++)a.push(i);return a;
    }
    const mods=pts.map(p=>Number(p.modulo)||0);
    const sorted=[...mods].sort((a,b)=>a-b);
    const med=sorted[Math.floor(sorted.length/2)];
    const p80=sorted[Math.min(sorted.length-1,Math.floor(sorted.length*0.80))];
    const thresh=Math.max(med+0.06,p80);
    const cand=new Set();
    for(let i=1;i<n-1;i++){
        if(mods[i]>=mods[i-1]&&mods[i]>=mods[i+1]&&mods[i]>=thresh)cand.add(i);
    }
    const ranked=[...Array(n).keys()].sort((a,b)=>mods[b]-mods[a]);
    for(let k=0;k<Math.min(100,n);k++)cand.add(ranked[k]);
    cand.add(0);cand.add(n-1);
    const arr=[...cand].sort((a,b)=>a-b);
    const ded=[];
    for(const idx of arr){
        if(ded.length===0){ded.push(idx);continue}
        const last=ded[ded.length-1];
        const d=calcDist([Number(pts[idx].lat),Number(pts[idx].lon)],[Number(pts[last].lat),Number(pts[last].lon)]);
        if(d>9||idx-last>2)ded.push(idx);
    }
    return ded;
}

function indicesAmostrasUniformes(len,maxN){
    if(len<=maxN){
        const a=[];for(let i=0;i<len;i++)a.push(i);return a;
    }
    const idx=[];const s=Math.ceil(len/maxN);
    for(let i=0;i<len;i+=s)idx.push(i);
    if(idx[idx.length-1]!==len-1)idx.push(len-1);
    return idx;
}

function initChart(){
    const ctx=document.getElementById('accelChart');
    if(!ctx)return;
    accelChart=new Chart(ctx,{type:'line',data:{labels:[],datasets:[
        {label:'Módulo (g)',data:[],borderColor:'#0d9488',backgroundColor:'rgba(13,148,136,0.1)',borderWidth:2,fill:true,tension:0.4,pointRadius:0,pointHoverRadius:6,pointBackgroundColor:'transparent',pointBorderColor:'transparent'},
        {label:'Limiar (0.18g)',data:[],borderColor:'#ef4444',borderWidth:1,borderDash:[5,5],fill:false,pointRadius:0}
    ]},options:{responsive:true,maintainAspectRatio:false,plugins:{legend:{display:true,position:'top',labels:{font:{size:11},usePointStyle:true}},tooltip:{mode:'index',intersect:false}},scales:{x:{display:true,title:{display:true,text:'Tempo',font:{size:11}},ticks:{font:{size:10}}},y:{display:true,title:{display:true,text:'g',font:{size:11}},ticks:{font:{size:10}},beginAtZero:false}},interaction:{mode:'nearest',axis:'x',intersect:false}}});
}

const CHART_MAX=500;
function updateChart(readings,highlightIso){
    lastChartReadings=readings||[];
    const hi=document.getElementById('chart-highlight-info');
    if(hi&&!highlightIso){hi.style.display='none';hi.innerHTML=''}
    if(!accelChart||!readings||readings.length===0)return;
    const labels=[],modulos=[],limiar=[];
    const n=readings.length;
    const step=n<=CHART_MAX?1:Math.ceil(n/CHART_MAX);
    let hIdx=-1;
    if(highlightIso){
        const tH=new Date(highlightIso).getTime();
        let bestD=Infinity,cp=0;
        for(let i=0;i<n;i+=step){
            const tr=new Date(readings[i].created_at||readings[i].timestamp).getTime();
            const df=Math.abs(tr-tH);
            if(df<bestD){bestD=df;hIdx=cp;}
            cp++;
        }
    }
    for(let i=0;i<n;i+=step){
        const r=readings[i],ts=new Date(r.created_at||r.timestamp);
        labels.push(ts.toLocaleTimeString('pt-BR',{hour:'2-digit',minute:'2-digit',second:'2-digit'}));
        modulos.push(r.modulo||0);limiar.push(0.18);
    }
    const radii=labels.map((_,j)=>j===hIdx?9:0);
    const bgc=labels.map((_,j)=>j===hIdx?'#dc2626':'transparent');
    const bdc=labels.map((_,j)=>j===hIdx?'#7f1d1d':'transparent');
    accelChart.data.labels=labels;
    accelChart.data.datasets[0].data=modulos;
    accelChart.data.datasets[0].pointRadius=radii;
    accelChart.data.datasets[0].pointBackgroundColor=bgc;
    accelChart.data.datasets[0].pointBorderColor=bdc;
    accelChart.data.datasets[0].pointBorderWidth=labels.map((_,j)=>j===hIdx?2:0);
    accelChart.data.datasets[1].data=limiar;
    accelChart.update('none');
}

let _mcC=0,_mcInst=null;
function showTrechoChart(latlng,tipo,chartPts,clickedPt){
    if(!chartPts||chartPts.length===0)return;
    var latMap=clickedPt&&clickedPt.lat!=null?Number(clickedPt.lat):Number(latlng.lat);
    var lonMap=clickedPt&&clickedPt.lon!=null?Number(clickedPt.lon):Number(latlng.lng);
    var urlsMap=urlsGoogleMapsExternos(latMap,lonMap);
    if(urlsMap)showChartMapLinks(urlsMap);else hideChartMapLinks();
    var linksPop=htmlRowMapasExternos(urlsMap);
    var cid='mc-'+(++_mcC),n=chartPts.length;
    var avgMod=chartPts.reduce(function(s,p){return s+(p.modulo||0)},0)/n;
    var maxMod=Math.max.apply(null,chartPts.map(function(p){return p.modulo||0}));
    var minMod=Math.min.apply(null,chartPts.map(function(p){return p.modulo||0}));
    var rangeMod=maxMod-minMod;
    var speeds=chartPts.map(function(p){return velocidadeKmh(p)}).filter(function(v){return v!=null&&Number.isFinite(v)});
    var avgSpd=speeds.length>0?speeds.reduce(function(a,b){return a+b},0)/speeds.length:null;
    var spdStr=avgSpd!=null?avgSpd.toFixed(1)+' km/h':'—';
    var maxSpd=speeds.length>0?Math.max.apply(null,speeds):null;
    var maxSpdStr=maxSpd!=null?maxSpd.toFixed(1)+' km/h':'—';
    var cor=corPorCondicao(tipo);
    var t0s=chartPts[0]&&(chartPts[0].timestamp||chartPts[0].created_at);
    var t1s=chartPts[n-1]&&(chartPts[n-1].timestamp||chartPts[n-1].created_at);
    var t0=t0s?new Date(t0s):null;
    var t1=t1s?new Date(t1s):null;
    var rngStr=(t0&&t1&&!isNaN(t0.getTime())&&!isNaN(t1.getTime()))?(t0.toLocaleTimeString('pt-BR',{hour:'2-digit',minute:'2-digit',second:'2-digit'})+'–'+t1.toLocaleTimeString('pt-BR',{hour:'2-digit',minute:'2-digit',second:'2-digit'})):'';
    var ptHtml='';
    if(clickedPt){
        var vKmh=velocidadeKmh(clickedPt);
        var vS=vKmh!=null?(vKmh<1?'Parado':vKmh.toFixed(1)+' km/h'):'—';
        var ptTs=clickedPt.timestamp||clickedPt.created_at;
        var ptTime=ptTs?new Date(ptTs).toLocaleTimeString('pt-BR',{hour:'2-digit',minute:'2-digit',second:'2-digit'}):'—';
        ptHtml='<div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:8px 10px;margin-bottom:8px;font-size:11px">'+
            '<div style="font-weight:700;color:#0d9488;margin-bottom:4px;font-size:12px">Ponto clicado ('+ptTime+')</div>'+
            '<div style="display:grid;grid-template-columns:1fr 1fr;gap:2px 12px">'+
            '<span style="color:#64748b">Módulo:</span><span style="font-weight:600">'+fmtNumAccel(clickedPt.modulo)+' g</span>'+
            '<span style="color:#64748b">Eixo X:</span><span style="font-weight:600">'+fmtNumAccel(clickedPt.accel_x)+' g</span>'+
            '<span style="color:#64748b">Eixo Y:</span><span style="font-weight:600">'+fmtNumAccel(clickedPt.accel_y)+' g</span>'+
            '<span style="color:#64748b">Eixo Z:</span><span style="font-weight:600">'+fmtNumAccel(clickedPt.accel_z)+' g</span>'+
            '<span style="color:#64748b">Velocidade:</span><span style="font-weight:600">'+vS+'</span>'+
            '<span style="color:#64748b">Lat/Lon:</span><span style="font-weight:600;font-size:10px">'+Number(clickedPt.lat).toFixed(6)+', '+Number(clickedPt.lon).toFixed(6)+'</span>'+
            '</div></div>';
    }
    var html='<div style="min-width:340px;max-width:440px">'+
        ptHtml+
        linksPop+
        '<div style="display:flex;align-items:center;gap:8px;margin-bottom:6px">'+
        '<span class="accel-badge '+badgeClassCondicao(tipo)+'" style="font-size:12px;padding:3px 10px">'+labelCondicao(tipo)+'</span>'+
        '<span style="font-size:11px;color:#64748b">'+rngStr+'</span></div>'+
        '<div style="font-size:11px;color:#475569;margin-bottom:4px;display:flex;gap:8px;flex-wrap:wrap">'+
        '<span>Vel. média: <b>'+spdStr+'</b></span><span>Vel. máx: <b>'+maxSpdStr+'</b></span></div>'+
        '<div style="font-size:11px;color:#475569;margin-bottom:6px;display:flex;gap:8px;flex-wrap:wrap">'+
        '<span>Módulo médio: <b>'+avgMod.toFixed(3)+' g</b></span><span>Máx: <b>'+maxMod.toFixed(3)+'</b></span><span>Mín: <b>'+minMod.toFixed(3)+'</b></span><span>Amplitude: <b>'+rangeMod.toFixed(3)+'</b></span></div>'+
        '<div style="font-size:10px;color:#94a3b8;margin-bottom:4px">'+n+' amostras na região</div>'+
        '<div style="height:150px"><canvas id="'+cid+'" style="width:100%;height:100%"></canvas></div></div>';
    L.popup({maxWidth:480,minWidth:360}).setLatLng(latlng).setContent(html).openOn(map);
    setTimeout(function(){
        var cv=document.getElementById(cid);if(!cv)return;
        if(_mcInst){try{_mcInst.destroy()}catch(e){}_mcInst=null}
        var step=n>120?Math.ceil(n/120):1;
        var sample=chartPts.filter(function(_,i){return i%step===0||i===n-1});
        var labs=sample.map(function(p){try{return new Date(p.timestamp||p.created_at).toLocaleTimeString('pt-BR',{hour:'2-digit',minute:'2-digit',second:'2-digit'})}catch(e){return''}});
        var mods=sample.map(function(p){return p.modulo||0});
        var spds2=sample.map(function(p){return velocidadeKmh(p)});
        _mcInst=new Chart(cv,{type:'line',data:{labels:labs,datasets:[
            {label:'Módulo (g)',data:mods,borderColor:cor,backgroundColor:cor+'20',borderWidth:2,fill:true,tension:0.3,pointRadius:mods.length>50?0:2,pointBackgroundColor:cor,yAxisID:'y'},
            {label:'Velocidade (km/h)',data:spds2,borderColor:'#0ea5e9',backgroundColor:'transparent',borderWidth:1.5,borderDash:[4,3],fill:false,tension:0.3,pointRadius:0,yAxisID:'y2'}
        ]},options:{responsive:true,maintainAspectRatio:false,plugins:{legend:{display:true,position:'top',labels:{font:{size:10},usePointStyle:true}},tooltip:{mode:'index',intersect:false}},scales:{x:{display:true,ticks:{font:{size:8},maxTicksLimit:6}},y:{display:true,position:'left',title:{display:true,text:'g',font:{size:9}},ticks:{font:{size:9}}},y2:{display:true,position:'right',title:{display:true,text:'km/h',font:{size:9}},ticks:{font:{size:9}},grid:{drawOnChartArea:false}}}}});
    },250);
}

function tabDispositivos(){
    document.querySelectorAll('.panel-tab').forEach((t,i)=>t.classList.toggle('active',i===0));
    show('period-section',false);show('chart-section',false);
    hideChartMapLinks();
    macSelecionado=null;
    if(refreshInterval){clearInterval(refreshInterval);refreshInterval=null}
    limparRota();limparMarkers();
    renderDeviceList();carregarDispositivos();
}

function tabJornada(){
    document.querySelectorAll('.panel-tab').forEach((t,i)=>t.classList.toggle('active',i===1));
    show('period-section',true);renderDeviceList();updateMacPanel();
    show('chart-section',!!macSelecionado);
}

function updateMacPanel(){
    const elN=document.getElementById('device-name-line'),elM=document.getElementById('device-mac-line'),elL=document.getElementById('device-last-db');
    if(!elN||!elM||!elL)return;
    if(!macSelecionado){elN.textContent='Selecione um dispositivo';elM.textContent='—';elL.textContent='Último registro no banco: —';return}
    const dev=allDevices.find(d=>d.mac_address===macSelecionado);
    elN.textContent=dev?(dev.device_name||macSelecionado):macSelecionado;
    elM.textContent=macSelecionado;
    if(dev&&dev.last_reading_at){try{elL.textContent='Último no banco: '+new Date(dev.last_reading_at).toLocaleString('pt-BR')}catch(e){elL.textContent='Último no banco: '+dev.last_reading_at}}
    else{elL.textContent='Último registro no banco: —'}
}

/** Online/offline: usa o campo `online` da API (mesmo limiar que offline_threshold_seconds no servidor). */
function isOnline(d){return!!(d&&d.online===true)}
function fmtUltimo(iso){if(!iso)return'Sem dados';try{return new Date(iso).toLocaleString('pt-BR',{day:'2-digit',month:'2-digit',hour:'2-digit',minute:'2-digit'})}catch(e){return String(iso)}}

function renderDeviceList(){
    const c=document.getElementById('device-list');
    if(!allDevices.length){c.innerHTML='<div style="padding:20px;text-align:center;color:#94a3b8;font-size:13px">Carregando...</div>';return}
    c.innerHTML=allDevices.map(d=>{
        const mac=d.mac_address,nome=d.device_name||mac,cor=corParaMac(mac);
        const sel=macSelecionado===mac?'selected':'';
        const on=isOnline(d),lbl=on?'Online':'Offline',clr=on?'#15803d':'#64748b',led=on?'online':'offline';
        const ult=fmtUltimo(d.last_reading_at);
        const thrSec=d.offline_threshold_seconds!=null?d.offline_threshold_seconds:300;
        const ultTablet=d.last_device_at?fmtUltimo(d.last_device_at):'—';
        const plaus=d.timestamp_plausible===false?' · relógio tablet fora do esperado':'';
        return'<div class="dev-item '+sel+'" onclick="selecionarDevice(\''+mac+'\')">'+
            '<div class="dev-icon" style="background:'+cor+'">'+nome.charAt(0).toUpperCase()+'</div>'+
            '<div class="dev-info"><div class="name">'+nome+'</div><div class="mac">'+mac+'</div><div class="mac" style="font-size:10px;color:#94a3b8;margin-top:2px">Último no servidor: '+ult+' · Tablet: '+ultTablet+plaus+'</div><div class="mac" style="font-size:9px;color:#cbd5e1">Online se envio há &lt; '+Math.round(thrSec/60)+' min</div></div>'+
            '<div class="dev-status-col"><span class="dev-led '+led+'" title="'+lbl+'"></span><span class="dev-status-text" style="color:'+clr+'">'+lbl+'</span></div></div>';
    }).join('');
}

function selecionarDevice(mac){
    macSelecionado=mac;renderDeviceList();
    document.querySelectorAll('.panel-tab').forEach((t,i)=>t.classList.toggle('active',i===1));
    show('period-section',true);show('chart-section',true);updateMacPanel();
    limparMarkers();limparRota();
    if(map&&allDevices.length){
        const dev=allDevices.find(d=>d.mac_address===mac);
        if(dev){
            const nome=dev.device_name||mac,cor=corParaMac(mac);
            const lat=dev.last_latitude,lon=dev.last_longitude;
            if(lat&&lon&&lat!==0&&lon!==0){
                const mk=L.marker([lat,lon],{icon:L.divIcon({className:'',html:'<div style="width:32px;height:32px;border-radius:50%;background:'+cor+';border:3px solid #fff;box-shadow:0 2px 8px rgba(0,0,0,.25);display:flex;align-items:center;justify-content:center;font-size:12px;font-weight:700;color:#fff">'+nome.charAt(0).toUpperCase()+'</div>',iconSize:[32,32],iconAnchor:[16,16]})}).addTo(map);
                mk.bindTooltip(nome+' ('+mac+')',{permanent:false,direction:'top',offset:[0,-18]});
                deviceMarkers.push(mk);map.setView([lat,lon],14);
            }
        }
    }
    if(refreshInterval){clearInterval(refreshInterval);refreshInterval=null}
}

let _presetHoras=24;
function presetPeriodo(horas){
    _presetHoras=horas;
    document.querySelectorAll('.preset-btn').forEach(b=>b.classList.remove('active'));
    event.target.classList.add('active');
    const crBody=document.getElementById('custom-range-body');
    if(crBody)crBody.classList.remove('open');
    if(macSelecionado)carregarDadosClick();
}

function toggleCustomRange(){
    const el=document.getElementById('custom-range-body');
    if(el)el.classList.toggle('open');
}

function setarOntemHoje(){
    const h=new Date(),o=new Date(h);o.setDate(o.getDate()-1);o.setHours(0,0,0,0);
    const fmt=d=>d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-'+String(d.getDate()).padStart(2,'0')+'T'+String(d.getHours()).padStart(2,'0')+':'+String(d.getMinutes()).padStart(2,'0');
    const eD=document.getElementById('input-datetime-de'),eA=document.getElementById('input-datetime-ate');
    if(eD)eD.value=fmt(o);if(eA)eA.value=fmt(h);
}

const FETCH_TIMEOUT=60000,HEALTH_TIMEOUT=20000;
/** Mensagem legível quando fetch é cancelado por timeout (evita "signal is aborted without reason"). */
function msgErroFetch(e){
    if(!e)return 'Erro desconhecido';
    if(e.name==='AbortError')return 'Tempo esgotado. Reduza o período ou tente de novo.';
    var m=String(e.message||'');
    if(/aborted|AbortError|signal is aborted/i.test(m))return 'Tempo esgotado. Reduza o período ou tente de novo.';
    return m;
}
function fetchT(url,opts,ms){
    var lim=ms||FETCH_TIMEOUT;
    var ac=new AbortController();
    var id=setTimeout(function(){
        try{ac.abort(new DOMException('timeout','AbortError'))}catch(_){ac.abort()}
    },lim);
    return fetch(url,{...opts,signal:ac.signal}).finally(function(){clearTimeout(id)});
}
function getBaseUrl(){return API_URL.endsWith('/')?API_URL.slice(0,-1):API_URL}
/** Com proxy (API_URL vazio), usa origin do mapa para URL absoluta — evita falhas em alguns proxies e melhora o diagnóstico. */
function apiRootForFetch(){const b=getBaseUrl();if(b)return b;if(typeof location!=='undefined'&&location.origin)return location.origin;return ''}
function apiPath(p){const r=apiRootForFetch();return(r||'')+(p.startsWith('/')?p:'/'+p)}
function apiLabel(){const b=getBaseUrl();if(b)return b;if(typeof location!=='undefined'&&location.origin)return location.origin+' (proxy → API :8000)';return 'mesma origem'}

async function carregarDispositivos(){
    const el=document.getElementById('device-list');
    el.innerHTML='<div style="padding:20px;text-align:center;color:#94a3b8;font-size:13px">Verificando API...</div>';
    limparMarkers();const base=getBaseUrl();
    try{const h=await fetchT(apiPath('/health'),{method:'GET'},HEALTH_TIMEOUT);if(!h.ok)throw new Error('HTTP '+h.status)}
    catch(e){el.innerHTML='<div style="padding:16px;text-align:center;color:#ef4444;font-size:12px;line-height:1.5">API indisponível ('+apiLabel()+').<br>'+msgErroFetch(e)+'</div><button type="button" onclick="carregarDispositivos()" style="margin:10px auto;display:block;padding:8px 16px;background:#0d9488;color:#fff;border:none;border-radius:6px;cursor:pointer">Tentar de novo</button>';document.getElementById('s-total').textContent='0';document.getElementById('s-online').textContent='0';return}
    try{
        const resp=await fetchT(apiPath('/api/devices'),{},15000);
        const data=await resp.json();allDevices=Array.isArray(data)?data:[];
        if(!allDevices.length){el.innerHTML='<div style="padding:16px;text-align:center;color:#64748b;font-size:12px">Nenhum dispositivo no banco.</div><button type="button" onclick="carregarDispositivos()" style="margin:10px auto;display:block;padding:8px 16px;background:#0d9488;color:#fff;border:none;border-radius:6px;cursor:pointer;font-size:12px">Tentar de novo</button>';document.getElementById('s-total').textContent='0';document.getElementById('s-online').textContent='0';return}
        document.getElementById('s-total').textContent=allDevices.length;
        document.getElementById('s-online').textContent=allDevices.filter(d=>isOnline(d)).length;
        renderDeviceList();updateMacPanel();
        if(map&&macSelecionado){
            const d=allDevices.find(x=>x.mac_address===macSelecionado);
            if(d){const nome=d.device_name||d.mac_address,cor=corParaMac(macSelecionado);deviceCache[macSelecionado].nome=nome;
            const lat=d.last_latitude,lon=d.last_longitude;
            if(lat&&lon&&lat!==0&&lon!==0){const mk=L.marker([lat,lon],{icon:L.divIcon({className:'',html:'<div style="width:32px;height:32px;border-radius:50%;background:'+cor+';border:3px solid #fff;box-shadow:0 2px 8px rgba(0,0,0,.25);display:flex;align-items:center;justify-content:center;font-size:12px;font-weight:700;color:#fff">'+nome.charAt(0).toUpperCase()+'</div>',iconSize:[32,32],iconAnchor:[16,16]})}).addTo(map);mk.bindTooltip(nome,{permanent:false,direction:'top',offset:[0,-18]});deviceMarkers.push(mk);map.setView([lat,lon],14)}}
        }
    }catch(e){el.innerHTML='<div style="padding:16px;text-align:center;color:#ef4444;font-size:12px">Erro: '+msgErroFetch(e)+'</div><button type="button" onclick="carregarDispositivos()" style="margin:10px auto;display:block;padding:8px 16px;background:#0d9488;color:#fff;border:none;border-radius:6px;cursor:pointer">Tentar de novo</button>'}
}

function carregarDadosClick(){
    if(!macSelecionado){alert('Selecione um dispositivo primeiro.');return}
    const dV=document.getElementById('input-datetime-de'),aV=document.getElementById('input-datetime-ate');
    const de=dV&&dV.value?dV.value.trim():'',ate=aV&&aV.value?aV.value.trim():'';
    let s=null,u=null;
    if(de&&ate){s=new Date(de).toISOString();u=new Date(ate).toISOString();if(s>=u){alert('Data inicial deve ser anterior à final.');return}}
    else{const agora=new Date();const inicio=new Date(agora.getTime()-(_presetHoras||24)*3600000);s=inicio.toISOString();u=agora.toISOString()}
    carregarRota(s,u);
}

async function carregarRota(since,until){
    if(!macSelecionado||!map)return;
    show('loading',true);limparRota();limparMarkers();
    const safety=setTimeout(()=>{show('loading',false);alert('Timeout. Tente período menor.')},190000);
    const elAjust=document.getElementById('chk-ajustar-ruas');
    const ROTA_AJUSTAR_RUAS=elAjust?elAjust.checked:true;
        
    try{
        if(!since||!until){show('loading',false);clearTimeout(safety);return}
        let url=apiPath('/api/readings/route')+'?limit=200000&sample_interval_sec=5&sample_agg=max_module&period_basis=timestamp&mac_address='+encodeURIComponent(macSelecionado)+'&since='+encodeURIComponent(since)+'&until='+encodeURIComponent(until);
        const resp=await fetchT(url,{method:'GET',headers:{'Accept':'application/json'}},180000);
        if(!resp.ok)throw new Error('HTTP '+resp.status);
        let readings=await resp.json();
        const nome=deviceCache[macSelecionado]?.nome||macSelecionado;
        readings=(readings||[]).map(normalizarLeituraAPI).filter(x=>x!==null);
        if(!readings||readings.length===0){clearTimeout(safety);show('loading',false);if(accelChart){accelChart.data.labels=[];accelChart.data.datasets[0].data=[];accelChart.data.datasets[1].data=[];accelChart.update('none')}return}
        const ordenados=ordenarPorChegada(readings);
        const paraGrafico=ordenados;
        let paraMapa=agregarPacotesGPS(ordenados);
        paraMapa=colapsarPontosQuaseIguais(paraMapa);
        paraMapa=filtrarPontosGPS(paraMapa,ROTA_MODO_BRUTO);
        if(!ROTA_MODO_BRUTO)paraMapa=filtrarSaltosGPS(paraMapa);
        if(!paraMapa.length){clearTimeout(safety);show('loading',false);if(accelChart){accelChart.data.labels=[];accelChart.data.datasets[0].data=[];accelChart.data.datasets[1].data=[];accelChart.update('none')}return}
        const rotaBase=removerPontosRepetidos(paraMapa,3);
        rotaBase.forEach(function(p){p._rawSpeed=(p.gps_speed!=null&&Number.isFinite(Number(p.gps_speed)))?Number(p.gps_speed):null});
        const rotaVel=corrigirVelocidadeParadoEncadeado(enriquecerVelocidade(rotaBase));
        const pts=rotaVel.map(r=>{
            const lat=Number(r.lat),lon=Number(r.lon);
            const p={lat:Number.isFinite(lat)?lat:0,lon:Number.isFinite(lon)?lon:0,tipo:'Indefinido',modulo:r.modulo||0,timestamp:r.timestamp,created_at:r.created_at,mac:r.mac||macSelecionado,accel_x:r.accel_x,accel_y:r.accel_y,accel_z:r.accel_z,gps_speed:r.gps_speed,_speedInferred:r._speedInferred,_rawSpeed:r._rawSpeed};
            p.tipo=classificarPonto(p);
            return p;
        });
        if(!IGARA_RUAS_RUINS)await loadIgaraRuas();
        aplicarRuasRuinsNosPontos(pts);
        /** Um único snap para todo o trajeto (seguir ruas). Só não desenha aresta se salto GPS > limite (evita “corte” falso). */
        const SALTO_GPS_SEM_LINHA_M=450;
        var coordsSnap=null;
        if(ROTA_AJUSTAR_RUAS&&pts.length>=2){
            try{
                var snapMsAll=Math.min(180000,45000+Math.min(pts.length,8000)*15);
                var srAll=await fetchT('/snap-route',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({points:pts.map(function(p){return[p.lat,p.lon]})})},snapMsAll);
                if(srAll.ok){var sdAll=await srAll.json();if(sdAll.coordinates&&sdAll.coordinates.length>=2)coordsSnap=sdAll.coordinates}
            }catch(e){console.warn('[Rota] Snap global falhou:',e)}
        }
        var snapIdxForPt=null;
        if(coordsSnap&&coordsSnap.length>=2){
            snapIdxForPt=[];
            var from=0;
            for(var i=0;i<pts.length;i++){
                var pLat=Number(pts[i].lat),pLon=Number(pts[i].lon);
                var best=from,bd=calcDist([pLat,pLon],coordsSnap[Math.min(from,coordsSnap.length-1)]);
                var lo=Math.max(0,from-10),hi=Math.min(coordsSnap.length,from+Math.max(80,Math.ceil(coordsSnap.length/Math.max(1,pts.length))*4));
                for(var s=lo;s<hi;s++){var dd=calcDist([pLat,pLon],coordsSnap[s]);if(dd<bd){bd=dd;best=s}}
                if(bd>100){for(var s=0;s<coordsSnap.length;s++){var dd=calcDist([pLat,pLon],coordsSnap[s]);if(dd<bd){bd=dd;best=s}}}
                snapIdxForPt.push(best);
                from=best;
            }
            for(var i=1;i<snapIdxForPt.length;i++){if(snapIdxForPt[i]<snapIdxForPt[i-1])snapIdxForPt[i]=snapIdxForPt[i-1]}
        }
        function fmtDH(ts){if(!ts)return'—';const d=new Date(ts);return d.toLocaleString('pt-BR',{day:'2-digit',month:'2-digit',year:'numeric',hour:'2-digit',minute:'2-digit',second:'2-digit'})}
        function fmtSpdLabel(p){const v=velocidadeKmh(p);if(v==null)return'—';if(v<1)return'Parado';return v.toFixed(1)+' km/h'}
        function pontoMaisProximo(coord){
            let best=null,bd=Infinity;
            for(var k=0;k<pts.length;k++){var d=calcDist(coord,[Number(pts[k].lat),Number(pts[k].lon)]);if(d<bd){bd=d;best=pts[k]}}
            return best;
        }
        function pontosNoTrecho(coords){
            if(!coords||coords.length<2)return[];
            var cSet=new Set();
            for(var ci=0;ci<coords.length;ci++){
                var best=-1,bd=Infinity;
                for(var k=0;k<pts.length;k++){
                    var d=calcDist(coords[ci],[Number(pts[k].lat),Number(pts[k].lon)]);
                    if(d<bd){bd=d;best=k;cSet.add(k)}
                }
            }
            var idxs=[...cSet].sort(function(a,b){return a-b});
            return idxs.map(function(i){return pts[i]});
        }
        const bounds=[];
        function bindPontoClick(pt,idx,lineOrMarker){
            lineOrMarker.bindTooltip('',{sticky:true,direction:'top'});
            lineOrMarker.on('mouseover',function(){
                var tpPonto=pt.tipo||classificarPonto(pt);
                var vKmh=velocidadeKmh(pt);
                var vStr=vKmh!=null?(vKmh<1?'Parado':vKmh.toFixed(1)+' km/h'):'—';
                var html='<div class="road-tooltip">'+
                    '<div class="tt-header"><span class="accel-badge '+badgeClassCondicao(tpPonto)+'">'+labelCondicao(tpPonto)+'</span></div>'+
                    '<div class="tt-row"><span class="tt-label">Módulo</span><span class="tt-val">'+fmtNumAccel(pt.modulo)+' g</span></div>'+
                    '<div class="tt-row"><span class="tt-label">Eixo X</span><span class="tt-val">'+fmtNumAccel(pt.accel_x)+' g</span></div>'+
                    '<div class="tt-row"><span class="tt-label">Eixo Y</span><span class="tt-val">'+fmtNumAccel(pt.accel_y)+' g</span></div>'+
                    '<div class="tt-row"><span class="tt-label">Eixo Z</span><span class="tt-val">'+fmtNumAccel(pt.accel_z)+' g</span></div>'+
                    '<div class="tt-row"><span class="tt-label">Velocidade</span><span class="tt-val">'+vStr+'</span></div>'+
                    '<div class="tt-row"><span class="tt-label">Lat / Lon</span><span class="tt-val">'+Number(pt.lat).toFixed(6)+', '+Number(pt.lon).toFixed(6)+'</span></div>'+
                    '<div class="tt-row"><span class="tt-label">Horário</span><span class="tt-val">'+fmtDH(pt.timestamp)+'</span></div>'+
                    '<div class="tt-section">Clique para ver gráfico desta região</div></div>';
                lineOrMarker.setTooltipContent(html);
            });
            lineOrMarker.on('click',function(e){
                var WIN=Math.min(15,Math.max(5,Math.floor(pts.length*0.008)));
                var half=Math.floor(WIN/2);
                var i0=Math.max(0,idx-half);
                var i1=Math.min(pts.length-1,idx+half);
                var localPts=pts.slice(i0,i1+1);
                var tipoLocal=pt.tipo||classificarPonto(pt);
                if(selMarkerRoute&&map){map.removeLayer(selMarkerRoute);selMarkerRoute=null}
                var ll=e.latlng||(e.originalEvent&&map.mouseEventToLatLng(e.originalEvent));
                showTrechoChart(ll||{lat:Number(pt.lat),lng:Number(pt.lon)},tipoLocal,localPts,pt);
            });
        }
        if(pts.length>=2){
            var addSegPoly=function(segCoords,cor,ptBind,idxBind){
                if(!segCoords||segCoords.length<2)return;
                var plShadow=L.polyline(segCoords,{color:'#1e293b',weight:10,opacity:0.12,smoothFactor:1.2,lineCap:'round',lineJoin:'round'}).addTo(map);
                routeLayers.push(plShadow);
                var pl=L.polyline(segCoords,{color:cor,weight:7,opacity:0.95,smoothFactor:1.2,lineCap:'round',lineJoin:'round',interactive:true}).addTo(map);
                bindPontoClick(ptBind,idxBind,pl);
                routeLayers.push(pl);
                bounds.push.apply(bounds,segCoords);
            };
            for(var i=0;i<pts.length-1;i++){
                var dGps=calcDist([Number(pts[i].lat),Number(pts[i].lon)],[Number(pts[i+1].lat),Number(pts[i+1].lon)]);
                var temSnap=snapIdxForPt&&coordsSnap&&coordsSnap.length>=2;
                if(dGps>SALTO_GPS_SEM_LINHA_M&&!temSnap){
                    var stepM=100;
                    var n=Math.min(120,Math.max(2,Math.ceil(dGps/stepM)));
                    for(var j=0;j<n;j++){
                        var t0=j/n,t1=(j+1)/n;
                        var pm=interpLeituraRota(pts[i],pts[i+1],(t0+t1)/2);
                        var cor=corPorCondicao(pm.tipo);
                        var la0=Number(pts[i].lat)+(Number(pts[i+1].lat)-Number(pts[i].lat))*t0;
                        var lo0=Number(pts[i].lon)+(Number(pts[i+1].lon)-Number(pts[i].lon))*t0;
                        var la1=Number(pts[i].lat)+(Number(pts[i+1].lat)-Number(pts[i].lat))*t1;
                        var lo1=Number(pts[i].lon)+(Number(pts[i+1].lon)-Number(pts[i].lon))*t1;
                        addSegPoly([[la0,lo0],[la1,lo1]],cor,pm,i);
                    }
                    continue;
                }
                var segCoords;
                if(temSnap){
                    var si=snapIdxForPt[i],ei=snapIdxForPt[i+1];
                    if(ei<=si)ei=Math.min(si+1,coordsSnap.length-1);
                    segCoords=coordsSnap.slice(si,ei+1);
                    if(segCoords.length<2)segCoords=[[Number(pts[i].lat),Number(pts[i].lon)],[Number(pts[i+1].lat),Number(pts[i+1].lon)]];
                }else{
                    segCoords=[[Number(pts[i].lat),Number(pts[i].lon)],[Number(pts[i+1].lat),Number(pts[i+1].lon)]];
                }
                var cor=corPorCondicao(pts[i].tipo);
                addSegPoly(segCoords,cor,pts[i],i);
            }
        }
        // Início / fim: posição na via (snap) se GPS estiver fora da rua
        var first=pts[0],last=pts[pts.length-1];
        var fLat=Number(first.lat),fLon=Number(first.lon),lLat=Number(last.lat),lLon=Number(last.lon);
        if(coordsSnap&&coordsSnap.length>=2&&snapIdxForPt){
            var sf=snapGpsParaRota(fLat,fLon,coordsSnap,snapIdxForPt[0]);
            if(sf.dist<=120){fLat=sf.lat;fLon=sf.lon}
            var sl=snapGpsParaRota(lLat,lLon,coordsSnap,snapIdxForPt[snapIdxForPt.length-1]);
            if(sl.dist<=120){lLat=sl.lat;lLon=sl.lon}
        }
        var mI=L.marker([fLat,fLon],{icon:L.divIcon({className:'',html:'<div style="width:14px;height:14px;border-radius:50%;background:#22c55e;border:2px solid #fff;box-shadow:0 0 6px rgba(0,0,0,.4)"></div>',iconSize:[14,14],iconAnchor:[7,7]})}).addTo(map);
        mI.bindTooltip('Início · '+fmtDH(first.timestamp),{permanent:false,direction:'top'});routeLayers.push(mI);
        var mF=L.marker([lLat,lLon],{icon:L.divIcon({className:'',html:'<div style="width:14px;height:14px;border-radius:50%;background:#ef4444;border:2px solid #fff;box-shadow:0 0 6px rgba(0,0,0,.4)"></div>',iconSize:[14,14],iconAnchor:[7,7]})}).addTo(map);
        mF.bindTooltip('Fim · '+fmtDH(last.timestamp),{permanent:false,direction:'top'});routeLayers.push(mF);
        if(bounds.length)map.fitBounds(bounds,{padding:[60,60],maxZoom:16});
        chartData=paraGrafico;requestAnimationFrame(()=>updateChart(paraGrafico));
    }catch(e){alert('Erro: '+msgErroFetch(e))}finally{clearTimeout(safety);show('loading',false)}
}

function cancelRotaUserPick(){
    if(rotaUserMapHandler&&map){try{map.off('click',rotaUserMapHandler)}catch(e){}rotaUserMapHandler=null;}
    if(map&&map.getContainer())map.getContainer().style.cursor='';
    rotaUserTempMarkers.forEach(function(m){try{map.removeLayer(m)}catch(e){}});
    rotaUserTempMarkers=[];
}
function limparRotasUsuario(){
    if(!map)return;
    userManualRouteLayers.forEach(function(o){try{map.removeLayer(o.shadow);map.removeLayer(o.line)}catch(e){}});
    userManualRouteLayers=[];
    renderRotaUserList();
}
function excluirRotaUsuario(rid){
    if(!map)return;
    var idx=userManualRouteLayers.findIndex(function(o){return o.id===rid});
    if(idx<0)return;
    var o=userManualRouteLayers[idx];
    try{map.removeLayer(o.shadow);map.removeLayer(o.line)}catch(e){}
    userManualRouteLayers.splice(idx,1);
    renderRotaUserList();
    var m=document.getElementById('rota-user-msg');if(m)m.textContent='Rota removida.';
}
function renderRotaUserList(){
    var ul=document.getElementById('rota-user-list');
    if(!ul)return;
    if(userManualRouteLayers.length===0){ul.innerHTML='<li style="color:#94a3b8;font-size:11px;padding:6px 0">Nenhuma rota desenhada.</li>';return;}
    ul.innerHTML=userManualRouteLayers.map(function(o){
        var km=(o.dist/1000).toFixed(2);
        var lbl=o.tipo==='Bom'?'Bom':(o.tipo==='Irregular'?'Irregular':(o.tipo==='Ruim'?'Ruim':String(o.tipo)));
        var dot=corPorCondicao(o.tipo);
        return'<li style="display:flex;align-items:center;justify-content:space-between;gap:8px;padding:8px 0;border-bottom:1px solid #f1f5f9;font-size:12px"><span style="min-width:0"><span style="color:'+dot+';font-weight:800">●</span> '+lbl+' · <span style="color:#64748b">'+km+' km</span></span><button type="button" class="rota-user-del-btn" data-rid="'+o.id+'" style="flex-shrink:0;padding:5px 10px;font-size:11px;border-radius:6px;border:1px solid #fecaca;background:#fef2f2;color:#b91c1c;cursor:pointer;font-weight:600">Excluir</button></li>';
    }).join('');
    ul.querySelectorAll('.rota-user-del-btn').forEach(function(btn){
        btn.addEventListener('click',function(){excluirRotaUsuario(Number(btn.getAttribute('data-rid')));});
    });
}
async function drawUserManualRoute(a,b,tipo,useSnap){
    var coords=[[a.lat,a.lng],[b.lat,b.lng]];
    if(useSnap){
        try{
            var r=await fetchT('/snap-route',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({points:[[a.lat,a.lng],[b.lat,b.lng]]})},30000);
            if(r.ok){var j=await r.json();if(j.coordinates&&j.coordinates.length>=2)coords=j.coordinates;}
        }catch(e){console.warn('[Rota user] snap',e);}
    }
    var dist=polylineLengthM(coords);
    var mi=Math.floor(coords.length/2);
    var midLat=coords[mi][0],midLon=coords[mi][1];
    var cor=corPorCondicao(tipo);
    var sh=L.polyline(coords,{color:'#1e293b',weight:10,opacity:0.12,smoothFactor:1.2,lineCap:'round',lineJoin:'round'}).addTo(map);
    var pl=L.polyline(coords,{color:cor,weight:7,opacity:0.95,smoothFactor:1.2,lineCap:'round',lineJoin:'round',interactive:true}).addTo(map);
    var rid=rotaUserIdSeq++;
    var entry={id:rid,shadow:sh,line:pl,tipo:tipo,dist:dist,a:a,b:b,midLat:midLat,midLon:midLon};
    userManualRouteLayers.push(entry);
    renderRotaUserList();
    pl.on('click',function(ev){
        var u=urlsGoogleMapsExternos(midLat,midLon);
        var badge='<span class="accel-badge '+badgeClassCondicao(tipo)+'" style="font-size:11px;padding:4px 10px">'+labelCondicao(tipo)+'</span>';
        var html='<div style="min-width:270px;max-width:340px;padding:2px 0">'+
            '<div style="font-weight:700;font-size:14px;color:#1e293b;margin-bottom:8px;border-bottom:1px solid #e2e8f0;padding-bottom:6px">Rota definida pelo utilizador</div>'+
            '<div style="margin-bottom:8px">'+badge+'</div>'+
            '<div style="font-size:11px;color:#475569;margin-bottom:4px"><strong>Comprimento:</strong> '+(dist/1000).toFixed(2)+' km</div>'+
            '<div style="font-size:10px;color:#64748b;line-height:1.5;margin-bottom:4px"><strong>Origem:</strong> '+Number(a.lat).toFixed(5)+', '+Number(a.lng).toFixed(5)+'<br/><strong>Destino:</strong> '+Number(b.lat).toFixed(5)+', '+Number(b.lng).toFixed(5)+'</div>'+
            htmlRowMapasExternos(u)+'</div>';
        L.popup({maxWidth:360}).setLatLng(ev.latlng).setContent(html).openOn(map);
    });
}
function initRotaUserUi(){
    var fab=document.getElementById('rota-user-fab');
    var panel=document.getElementById('rota-user-panel');
    if(!fab||!panel)return;
    document.querySelectorAll('#rota-user-cond-wrap .rota-user-cond-opt').forEach(function(el){
        el.addEventListener('click',function(ev){
            ev.preventDefault();
            document.querySelectorAll('#rota-user-cond-wrap .rota-user-cond-opt').forEach(function(x){x.classList.remove('on')});
            el.classList.add('on');
            rotaUserTipo=el.getAttribute('data-tipo')||'Irregular';
        });
    });
    fab.addEventListener('click',function(){
        var willOpen=panel.style.display!=='block';
        panel.style.display=willOpen?'block':'none';
        if(!willOpen)cancelRotaUserPick();
        if(willOpen)renderRotaUserList();
    });
    var btnCl=document.getElementById('rota-user-close');
    if(btnCl)btnCl.addEventListener('click',function(){panel.style.display='none';cancelRotaUserPick();});
    var btnClr=document.getElementById('rota-user-btn-clear');
    if(btnClr)btnClr.addEventListener('click',function(){
        limparRotasUsuario();
        var m=document.getElementById('rota-user-msg');if(m)m.textContent='Rotas manuais removidas.';
    });
    var step=0,pA=null;
    var btnPick=document.getElementById('rota-user-btn-pick');
    if(btnPick)btnPick.addEventListener('click',function(){
        if(!map){alert('Mapa indisponível.');return;}
        cancelRotaUserPick();
        step=0;pA=null;
        var msg=document.getElementById('rota-user-msg');
        if(msg)msg.textContent='Clique no mapa: 1.º ponto = origem.';
        map.getContainer().style.cursor='crosshair';
        rotaUserMapHandler=function(e){
            if(step===0){
                pA=e.latlng;
                var mk=L.circleMarker([pA.lat,pA.lng],{radius:6,color:'#059669',weight:2,fillColor:'#34d399',fillOpacity:0.9}).addTo(map);
                rotaUserTempMarkers.push(mk);
                step=1;
                if(msg)msg.textContent='Clique no destino (2.º ponto).';
            }else{
                var pB=e.latlng;
                map.off('click',rotaUserMapHandler);rotaUserMapHandler=null;
                map.getContainer().style.cursor='';
                rotaUserTempMarkers.forEach(function(x){try{map.removeLayer(x)}catch(z){}});
                rotaUserTempMarkers=[];
                var snapEl=document.getElementById('chk-rota-user-snap');
                var useS=snapEl?snapEl.checked:true;
                if(msg)msg.textContent='A desenhar rota...';
                drawUserManualRoute(pA,pB,rotaUserTipo,useS).then(function(){if(msg)msg.textContent='Rota criada. Veja a lista abaixo ou clique na linha.';}).catch(function(){if(msg)msg.textContent='Erro ao criar rota.';});
            }
        };
        map.on('click',rotaUserMapHandler);
    });
    renderRotaUserList();
}

function initMapAndDevices(){
    if(typeof L!=='undefined'){try{map=L.map('map',{zoomControl:false}).setView([-15.78,-47.93],4);L.control.zoom({position:'topright'}).addTo(map);L.tileLayer('https://{s}.basemaps.cartocdn.com/light_all/{z}/{x}/{y}{r}.png',{maxZoom:19,attribution:'&copy; OpenStreetMap &copy; CARTO',subdomains:'abcd'}).addTo(map)}catch(e){map=null}}
    try{if(typeof Chart!=='undefined')initChart()}catch(e){}
    carregarDispositivos();
}

var socket=null,_debDev=null,_debRoute=null;
function initSocket(){if(typeof io!=='undefined'){socket=io();socket.on('novos_pontos',function(){
    if(_debDev)clearTimeout(_debDev);
    _debDev=setTimeout(function(){try{carregarDispositivos()}catch(e){}},2000);
    if(macSelecionado&&_presetHoras){
        if(_debRoute)clearTimeout(_debRoute);
        _debRoute=setTimeout(function(){try{
            var agora=new Date();
            var inicio=new Date(agora.getTime()-(_presetHoras||24)*3600000);
            carregarRota(inicio.toISOString(),agora.toISOString());
        }catch(e){}},8000);
    }
})}}

if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',onReady);else onReady();
function onReady(){loadIgaraRuas().finally(function(){initMapAndDevices();initRotaUserUi();initSocket()})}
</script>
</body>
</html>"""


def signal_handler(sig, frame):
    print("\n\n[AVISO] Encerrando...")
    salvar_csv()
    print("[OK] Dados salvos em dados_api.csv")
    global ws_client
    if ws_client:
        ws_client.close()
    sys.exit(0)


def iniciar_websocket():
    global ws_client
    try:
        ws_client = websocket.WebSocketApp(
            WS_URL,
            on_message=on_ws_message,
            on_error=on_ws_error,
            on_close=on_ws_close,
            on_open=on_ws_open
        )
        ws_client.run_forever()
    except Exception as e:
        print(f"[ERRO] Falha ao iniciar WebSocket: {e}", flush=True)
        import time
        time.sleep(5)
        iniciar_websocket()


def main():
    signal.signal(signal.SIGINT, signal_handler)
    print("=" * 80)
    print("  MAPA EM TEMPO REAL - FastAPI + WebSocket")
    print("=" * 80)
    print()
    print(f"  API (Python WS): {WS_URL}")
    print(f"  Proxy HTTP (MAP_API_PROXY): {MAP_API_PROXY} -> {FASTAPI_INTERNAL_URL}")
    _api_env = os.getenv("API_URL", "").strip()
    if _api_env and _api_env.rstrip("/") != "http://localhost:8000":
        print(f"  API (navegador): {_api_env.rstrip('/')} (API_URL no ambiente; ignora proxy no JS)")
    elif MAP_API_PROXY:
        print("  API (navegador): mesma origem do mapa (porta 5000) - proxy para FastAPI")
    else:
        print("  API (navegador): mesmo host/porta 8000 do endereço que você abrir no mapa")
    print(f"  Limiar std  : {LIMIAR_STD}g")
    print(f"  Janela      : {JANELA_CLASS} leituras")
    print()
    t_csv = threading.Thread(target=salvar_periodicamente, daemon=True)
    t_csv.start()
    t_ws = threading.Thread(target=iniciar_websocket, daemon=True)
    t_ws.start()
    print()
    print("  >>> Neste PC: http://localhost:5000")
    if MAP_API_PROXY:
        print("  >>> Outro PC na rede: http://<IP-deste-PC>:5000 (firewall: TCP 5000; API via proxy)")
    else:
        print("  >>> Outro PC na rede: http://<IP-deste-PC>:5000 (firewall: TCP 5000 e 8000)")
    print("  >>> Pressione Ctrl+C para encerrar")
    print()
    socketio.run(app, host='0.0.0.0', port=5000, debug=False, allow_unsafe_werkzeug=True)


if __name__ == '__main__':
    main()
