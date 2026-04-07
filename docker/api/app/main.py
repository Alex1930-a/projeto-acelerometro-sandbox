"""FastAPI app para receber dados do tablet e armazenar no PostgreSQL"""
import os
from fastapi import FastAPI, Depends, HTTPException, WebSocket, WebSocketDisconnect, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session
from sqlalchemy import desc
from datetime import datetime, timezone
import json
import math
from typing import List, Optional

from .database import get_db, engine, Base
from sqlalchemy import text as sql_text
from .models import Reading
from .schemas import (
    TabletDataRequest, DeviceEventRequest
)

# URL pública base da API (sandbox, IP ou domínio) — o app envia POST para {PUBLIC_BASE_URL}/api/data
# Ex.: PUBLIC_BASE_URL=http://163.176.188.186:8000 (definir no docker-compose / .env do servidor)
PUBLIC_BASE_URL = os.getenv("PUBLIC_BASE_URL", "").rstrip("/")

# Aceitar apenas dados do aplicativo (BeaconX Pro). Outros dispositivos são rejeitados.
ALLOWED_DEVICE_NAMES = ["BeaconX Pro"]
# MACs conhecidos + extras via env (vírgula): ALLOWED_MAC_ADDRESSES="AA:BB:...,CC:DD:..."
_DEFAULT_MACS = ["E6:66:86:6F:E5:0B", "CE:41:88:1E:AD:C1", "EC:E7:B9:FD:29:3E", "C3:5F:12:51:93:E2"]
_extra_macs = [m.strip() for m in os.getenv("ALLOWED_MAC_ADDRESSES", "").split(",") if m.strip()]
ALLOWED_MAC_ADDRESSES = list(dict.fromkeys(_DEFAULT_MACS + _extra_macs))  # ordem preservada, sem duplicata

# Lotes gigantes (ex.: app envia backlog) travam o worker: flush por item + WS com 24k pontos bloqueiam a API.
MAX_ACCEL_BATCH = int(os.getenv("MAX_ACCEL_BATCH", "32000"))
WS_BROADCAST_MAX = int(os.getenv("WS_BROADCAST_MAX", "200"))

# Validação de timestamp do dispositivo na gravação (POST /api/data)
TS_MAX_FUTURE_SEC = int(os.getenv("TS_MAX_FUTURE_SEC", "300"))
TS_MIN_YEAR = int(os.getenv("TS_MIN_YEAR", "2020"))
TS_MAX_BACKLOG_DAYS = int(os.getenv("TS_MAX_BACKLOG_DAYS", "30"))
# Se > 0, rejeita timestamps mais antigos que N dias em relação ao servidor (backlog além disso é descartado).
# 0 = não aplica limite de passado (só ano mínimo e futuro).

# Online: se true, exige relógio do tablet plausível para marcar online (além de recência de created_at).
REQUIRE_PLAUSIBLE_DEVICE_TIME_FOR_ONLINE = os.getenv(
    "REQUIRE_PLAUSIBLE_DEVICE_TIME_FOR_ONLINE", ""
).lower() in ("1", "true", "yes")
# Consideramos o horário do tablet "plausível" se estiver dentro deste desvio do relógio do servidor.
MAX_DEVICE_TIMESTAMP_SKEW_SECONDS = int(os.getenv("MAX_DEVICE_TIMESTAMP_SKEW_SECONDS", str(48 * 3600)))

# Criar tabelas se nao existirem
Base.metadata.create_all(bind=engine)

app = FastAPI(title="Tablet Data API", version="1.0.0")


@app.get("/health")
def health():
    """Endpoint leve para verificar se a API está no ar (sem acessar o banco)."""
    return {"status": "ok", "service": "tablet-api"}


# CORS: mapa, app e clientes externos (dispositivos POST /api/data)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def log_post_data(request: Request, call_next):
    """Registra toda requisição POST /api/data para debug."""
    if request.url.path == "/api/data" and request.method == "POST":
        cl = request.headers.get("content-length", "?")
        print(f"[API] POST /api/data recebido (Content-Length: {cl} bytes)", flush=True)
    response = await call_next(request)
    return response


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    """Loga erros de validação (422) para debug do payload do app."""
    body = b""
    try:
        body = await request.body()
    except Exception:
        pass
    err_msg = exc.errors() if hasattr(exc, "errors") else str(exc)
    print(f"[API] ERRO 422 Validação em {request.url.path}: {err_msg}", flush=True)
    print(f"[API] Body (primeiros 500 chars): {body[:500]}", flush=True)
    return JSONResponse(status_code=422, content={"detail": exc.errors(), "body_preview": body[:500].decode("utf-8", errors="replace")})

# Gerenciador de conexoes WebSocket
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        """Envia mensagem para todos os clientes WebSocket conectados"""
        disconnected = []
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                disconnected.append(connection)
        
        # Remove conexoes desconectadas
        for conn in disconnected:
            self.disconnect(conn)

manager = ConnectionManager()


def parse_timestamp(ts_str) -> datetime:
    """Converte string ou número (ms epoch) de timestamp para datetime."""
    if ts_str is None:
        return datetime.now(timezone.utc)
    try:
        # Número (milissegundos desde epoch) - ex.: app envia 1710234567890
        if isinstance(ts_str, (int, float)):
            return datetime.fromtimestamp(float(ts_str) / 1000.0, tz=timezone.utc)
        s = str(ts_str).strip()
        if not s:
            return datetime.now(timezone.utc)
        # String ISO
        s = s.replace('Z', '+00:00')
        if '+' not in s and (len(s) < 6 or '-' not in s[-6:]):
            s += '+00:00'
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return datetime.now(timezone.utc)


def parse_timestamp_optional(ts_str) -> Optional[datetime]:
    """Parse de timestamp do dispositivo; None se vazio ou inválido (sem mascarar com 'now')."""
    if ts_str is None:
        return None
    try:
        if isinstance(ts_str, (int, float)):
            return datetime.fromtimestamp(float(ts_str) / 1000.0, tz=timezone.utc)
        s = str(ts_str).strip()
        if not s:
            return None
        s = s.replace("Z", "+00:00")
        if "+" not in s and (len(s) < 6 or "-" not in s[-6:]):
            s += "+00:00"
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None


def _to_utc_aware(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def validate_device_timestamp(dt: datetime, now: Optional[datetime] = None) -> bool:
    """True se o timestamp do tablet é aceitável para gravar (limites de futuro/passado)."""
    now = now or datetime.now(timezone.utc)
    dt = _to_utc_aware(dt)
    now = _to_utc_aware(now)
    if dt.year < TS_MIN_YEAR:
        return False
    if (dt - now).total_seconds() > TS_MAX_FUTURE_SEC:
        return False
    if TS_MAX_BACKLOG_DAYS > 0 and (now - dt).total_seconds() > TS_MAX_BACKLOG_DAYS * 86400:
        return False
    return True


def calculate_module(x: float, y: float, z: float) -> float:
    """Calcula modulo do vetor aceleracao"""
    return math.sqrt(x**2 + y**2 + z**2)


def _safe_float(val, default: float = 0.0) -> float:
    """Converte valor para float sem exceção (aceita None ou string)."""
    if val is None:
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def _gps_speed_ms_from_dict(item_dict: Optional[dict]) -> Optional[float]:
    """Extrai velocidade GPS em m/s. Prioriza GPS_Speed_m_s (nome usado pelo app). Aceita km/h se valor > 55."""
    if not item_dict:
        return None
    v = None
    for key in (
        "GPS_Speed_m_s",
        "gps_speed_m_s",
        "gps_speed_ms",  # model_dump do Pydantic (alias GPS_Speed_m_s)
        "speed",
        "gps_speed",
        "GPS_Speed",
        "velocity",
    ):
        if key in item_dict and item_dict[key] is not None:
            v = item_dict[key]
            break
    if v is None:
        return None
    try:
        f = float(v)
        if not math.isfinite(f) or f < 0:
            return None
        if f > 55:
            return f / 3.6
        return f
    except (TypeError, ValueError):
        return None


def ensure_gps_speed_column():
    """Adiciona coluna gps_speed em bases já existentes (PostgreSQL)."""
    try:
        with engine.begin() as conn:
            conn.execute(sql_text("ALTER TABLE readings ADD COLUMN IF NOT EXISTS gps_speed DOUBLE PRECISION"))
    except Exception as e:
        print(f"[API] Aviso migrate gps_speed: {e}", flush=True)


@app.on_event("startup")
def startup_event():
    """Exibe no log a URL pública configurada para receber dados do aplicativo."""
    ensure_gps_speed_column()
    if PUBLIC_BASE_URL:
        print(f"[API] URL pública (endpoint do app): {PUBLIC_BASE_URL}/api/data", flush=True)
    else:
        print("[API] PUBLIC_BASE_URL não definido — defina no .env (ex.: http://IP:8000)", flush=True)


@app.get("/")
def root():
    pub = f"{PUBLIC_BASE_URL}/api/data" if PUBLIC_BASE_URL else None
    return {
        "message": "Tablet Data API",
        "docs": "/docs",
        "public_data_endpoint": pub,
        "endpoints": {
            "POST /api/data": "Receber dados do tablet",
            "POST /api/device_event": "Eventos de dispositivo",
            "GET /api/readings": "Consultar leituras",
            "GET /api/devices": "Listar dispositivos",
            "WebSocket /ws": "Conexao em tempo real"
        }
    }


@app.post("/api/data")
async def receive_data(data: TabletDataRequest, db: Session = Depends(get_db)):
    """Recebe dados brutos do tablet e armazena. Aceita apenas BeaconX Pro (aplicativo)."""
    import logging
    logger = logging.getLogger(__name__)
    
    # Aceitar device_address vazio e normalizar (app pode enviar "" em alguns fluxos)
    device_address = (data.device_address or "").strip()
    if not device_address:
        device_address = data.device_name or "unknown"
    device_name = (data.device_name or device_address).strip()

    # BeaconX Pro pelo nome OU MAC na lista (nome costuma bastar; MAC lista = reserva / dispositivos sem nome)
    allowed = device_name in ALLOWED_DEVICE_NAMES or device_address in ALLOWED_MAC_ADDRESSES
    if not allowed:
        print(f"[API] Rejeitado (não é BeaconX Pro): device_name={device_name!r}, device_address={device_address!r}", flush=True)
        raise HTTPException(
            status_code=403,
            detail="Aceito apenas dados do aplicativo BeaconX Pro. Dispositivo enviado não está na lista permitida."
        )

    accel_data_len = len(data.accel_data) if data.accel_data else 0
    logger.info(f"Dados recebidos: device_address={device_address}, accel_data_len={accel_data_len}")
    readings_created: list[dict] = []
    batch_readings: list[Reading] = []

    # Processar array de dados (formato accel_data) - um flush no lote (evita milhares de round-trips ao PG)
    if data.accel_data:
        if accel_data_len > MAX_ACCEL_BATCH:
            raise HTTPException(
                status_code=413,
                detail=(
                    f"Máximo de {MAX_ACCEL_BATCH} leituras por requisição (recebido {accel_data_len}). "
                    "Envie em lotes menores ou aumente MAX_ACCEL_BATCH no servidor."
                ),
            )
        items_processados = 0
        skipped_ts = 0
        for idx, item in enumerate(data.accel_data):
            try:
                if hasattr(item, 'model_dump'):
                    item_dict = item.model_dump()
                elif hasattr(item, 'dict'):
                    item_dict = item.dict()
                elif isinstance(item, dict):
                    item_dict = item
                else:
                    continue

                x = _safe_float(item_dict.get('x') or item_dict.get('Accel_X'), 0.0)
                y = _safe_float(item_dict.get('y') or item_dict.get('Accel_Y'), 0.0)
                z = _safe_float(item_dict.get('z') or item_dict.get('Accel_Z'), 0.0)
                module = calculate_module(x, y, z)

                lat = item_dict.get('lat') or item_dict.get('GPS_Latitude') or item_dict.get('latitude')
                lon = item_dict.get('lon') or item_dict.get('GPS_Longitude') or item_dict.get('longitude')
                ts_str = item_dict.get('ts') or item_dict.get('timestamp')
                timestamp = parse_timestamp_optional(ts_str)
                if timestamp is None or not validate_device_timestamp(timestamp):
                    skipped_ts += 1
                    continue
                spd = _gps_speed_ms_from_dict(item_dict)

                reading = Reading(
                    mac_address=device_address,
                    device_name=device_name,
                    timestamp=timestamp,
                    accel_x=x,
                    accel_y=y,
                    accel_z=z,
                    accel_module=module,
                    latitude=float(lat) if lat is not None and lon is not None and lat != 0 and lon != 0 else None,
                    longitude=float(lon) if lat is not None and lon is not None and lat != 0 and lon != 0 else None,
                    gps_speed=spd,
                )
                db.add(reading)
                batch_readings.append(reading)
                items_processados += 1
            except Exception as e:
                print(f"[ERROR] Erro ao processar item {idx}: {e}", flush=True)
                import traceback
                print(traceback.format_exc(), flush=True)

        if skipped_ts:
            print(
                f"[API] POST /api/data: {skipped_ts} itens ignorados (timestamp ausente ou inválido)",
                flush=True,
            )
        if items_processados:
            db.flush()
            readings_created = [
                {
                    "id": r.id,
                    "timestamp": r.timestamp.isoformat(),
                    "has_gps": r.latitude is not None and r.longitude is not None,
                }
                for r in batch_readings
            ]
            print(f"[API] POST /api/data: {items_processados} leituras gravadas (device={device_address})", flush=True)

    # Processar ponto individual (formato Accel_X/Y/Z direto)
    elif data.Accel_X is not None and data.Accel_Y is not None and data.Accel_Z is not None:
        x = float(data.Accel_X)
        y = float(data.Accel_Y)
        z = float(data.Accel_Z)
        module = calculate_module(x, y, z)

        timestamp = parse_timestamp_optional(data.timestamp)
        if timestamp is None or not validate_device_timestamp(timestamp):
            raise HTTPException(
                status_code=400,
                detail="timestamp ausente ou inválido (fora dos limites aceitos pelo servidor)",
            )
        spd_single = _gps_speed_ms_from_dict(
            {
                "GPS_Speed_m_s": data.GPS_Speed_m_s,
                "GPS_Speed": data.GPS_Speed,
            }
        )

        # Criar reading com dados do dispositivo diretamente na tabela
        reading = Reading(
            mac_address=device_address,
            device_name=device_name,
            timestamp=timestamp,
            accel_x=x,
            accel_y=y,
            accel_z=z,
            accel_module=module,
            latitude=float(data.GPS_Latitude) if data.GPS_Latitude and data.GPS_Longitude else None,
            longitude=float(data.GPS_Longitude) if data.GPS_Latitude and data.GPS_Longitude else None,
            gps_speed=spd_single,
        )
        db.add(reading)
        batch_readings.append(reading)
        db.flush()

        readings_created.append({
            'id': reading.id,
            'timestamp': reading.timestamp.isoformat(),
            'has_gps': reading.latitude is not None and reading.longitude is not None
        })
    else:
        raise HTTPException(status_code=400, detail="Nenhum dado de acelerometro encontrado")

    # WebSocket: só os últimos N pontos (evita travar cliente/servidor com dezenas de milhares de pontos)
    pontos_ws: list[dict] = []
    if readings_created and batch_readings:
        src = batch_readings[-WS_BROADCAST_MAX:] if len(batch_readings) > WS_BROADCAST_MAX else batch_readings
        for r in src:
            ponto = {
                'id': r.id,
                'mac': r.mac_address,
                'nome': r.device_name or r.mac_address,
                'timestamp': r.timestamp.isoformat(),
                'modulo': r.accel_module,
                'x': r.accel_x,
                'y': r.accel_y,
                'z': r.accel_z,
            }
            if r.latitude is not None and r.longitude is not None:
                ponto['lat'] = r.latitude
                ponto['lon'] = r.longitude
                ponto['tem_gps'] = True
            else:
                ponto['tem_gps'] = False
            if r.gps_speed is not None:
                ponto['gps_speed'] = r.gps_speed
            pontos_ws.append(ponto)

    db.commit()

    if pontos_ws:
        await manager.broadcast({
            'type': 'novos_pontos',
            'pontos': pontos_ws
        })

    return {
        "status": "success",
        "mac_address": device_address,
        "readings_created": len(readings_created),
        "readings": readings_created
    }


@app.post("/api/device_event")
async def device_event(event: DeviceEventRequest, db: Session = Depends(get_db)):
    """Registra eventos de conexao/desconexao de dispositivos"""
    if not event.device_address:
        raise HTTPException(status_code=400, detail="device_address e obrigatorio")

    device_name = event.device_name or event.device_address

    # Enviar evento via WebSocket
    await manager.broadcast({
        'type': 'device_event',
        'event': event.event,
        'mac': event.device_address,
        'nome': device_name
    })

    return {
        "status": "success",
        "event": event.event,
        "mac_address": event.device_address
    }


# Limiar para considerar dispositivo online (segundos desde o último envio)
# O envio do app não é em tempo real; 5 min dá margem para delay.
OFFLINE_THRESHOLD_SECONDS = int(os.getenv("OFFLINE_THRESHOLD_SECONDS", "300"))


@app.get("/api/devices")
def list_devices(db: Session = Depends(get_db)):
    """Lista dispositivos com último registro.

    IMPORTANTE:
    - Para 'última comunicação' e status online/offline usamos created_at,
      que reflete a hora de inserção no banco (o que você vê na coluna created_at).
    - O campo timestamp continua existindo para representar a hora enviada pelo dispositivo.
    - last_device_at expõe o timestamp do tablet na mesma última linha; timestamp_plausible
      indica se esse horário está alinhado ao relógio do servidor (opcionalmente exigido para online).
    """
    from sqlalchemy import text
    try:
        now = datetime.now(timezone.utc)
        # Um seek por MAC em vez de varrer toda a tabela.
        # Aqui usamos created_at para refletir a ordem real de chegada ao banco.
        rows = db.execute(text("""
            SELECT r.mac_address, r.device_name, r.created_at, r.timestamp, r.latitude, r.longitude
            FROM (SELECT DISTINCT mac_address FROM readings) m
            CROSS JOIN LATERAL (
                SELECT mac_address, device_name, created_at, timestamp, latitude, longitude
                FROM readings
                WHERE readings.mac_address = m.mac_address
                ORDER BY readings.created_at DESC
                LIMIT 1
            ) r
        """)).fetchall()
    except Exception as e:
        print(f"[API] Erro ao listar dispositivos: {e}", flush=True)
        return []
    devices = []
    for row in rows:
        mac, name, last_created, last_device_ts, lat, lon = (
            row[0],
            row[1],
            row[2],
            row[3],
            row[4],
            row[5],
        )
        # ISO em UTC para o frontend (Date.parse)
        if last_created:
            if last_created.tzinfo is None:
                last_utc = last_created.replace(tzinfo=timezone.utc)
            else:
                last_utc = last_created
            last_reading_at = last_utc.isoformat().replace("+00:00", "Z")
        else:
            last_reading_at = None

        if last_device_ts:
            if last_device_ts.tzinfo is None:
                dev_utc = last_device_ts.replace(tzinfo=timezone.utc)
            else:
                dev_utc = last_device_ts
            last_device_at = dev_utc.isoformat().replace("+00:00", "Z")
            dev_for_skew = dev_utc if dev_utc.tzinfo else dev_utc.replace(tzinfo=timezone.utc)
            skew_sec = abs((now - dev_for_skew).total_seconds())
            timestamp_plausible = skew_sec <= MAX_DEVICE_TIMESTAMP_SKEW_SECONDS
        else:
            last_device_at = None
            timestamp_plausible = False

        # Online se a última criação foi há menos de OFFLINE_THRESHOLD_SECONDS
        if last_created:
            ts_for_diff = last_created.replace(tzinfo=timezone.utc) if last_created.tzinfo is None else last_created
            diff_sec = (now - ts_for_diff).total_seconds()
        else:
            diff_sec = 999999
        online_recv = diff_sec <= OFFLINE_THRESHOLD_SECONDS
        if REQUIRE_PLAUSIBLE_DEVICE_TIME_FOR_ONLINE:
            online = online_recv and timestamp_plausible
        else:
            online = online_recv

        devices.append({
            "mac_address": mac,
            "device_name": name or mac,
            "last_reading_at": last_reading_at,
            "last_device_at": last_device_at,
            "last_latitude": lat,
            "last_longitude": lon,
            "online": online,
            "offline_threshold_seconds": OFFLINE_THRESHOLD_SECONDS,
            "timestamp_plausible": timestamp_plausible,
        })
    return devices


@app.get("/api/readings/latest/{mac_address}")
def get_latest_reading(mac_address: str, db: Session = Depends(get_db)):
    """Retorna o último registro de um MAC específico"""
    reading = db.query(Reading).filter(
        Reading.mac_address == mac_address
    ).order_by(desc(Reading.created_at)).first()
    
    if not reading:
        raise HTTPException(status_code=404, detail="Dispositivo não encontrado")
    
    ponto = {
        'id': reading.id,
        'mac': reading.mac_address,
        'nome': reading.device_name or reading.mac_address,
        'timestamp': reading.timestamp.isoformat(),
        'modulo': reading.accel_module,
        'x': reading.accel_x,
        'y': reading.accel_y,
        'z': reading.accel_z,
    }
    if reading.latitude is not None and reading.longitude is not None:
        ponto['lat'] = reading.latitude
        ponto['lon'] = reading.longitude
        ponto['tem_gps'] = True
    else:
        ponto['tem_gps'] = False
    
    return ponto


@app.get("/api/readings")
def get_readings(
    mac_address: Optional[str] = None,
    limit: int = 1000,
    offset: int = 0,
    only_gps: bool = False,
    since: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """Consulta leituras com filtros opcionais - retorna formato simplificado para o mapa
    
    Args:
        mac_address: Filtrar por endereço MAC do dispositivo
        limit: Número máximo de registros (0 = sem limite)
        offset: Número de registros para pular (paginação)
        only_gps: Se True, retorna apenas leituras com GPS válido
        since: Filtrar leituras a partir desta data/hora (ISO format)
    """
    query = db.query(Reading)

    if mac_address:
        query = query.filter(Reading.mac_address == mac_address)

    if since:
        try:
            since_dt = parse_timestamp(since)
            # Mesmo critério da rota / listagem: recência pelo registro no banco
            query = query.filter(Reading.created_at >= since_dt)
        except Exception:
            pass

    # Filtrar apenas dados com GPS se solicitado
    if only_gps:
        query = query.filter(
            Reading.latitude.isnot(None),
            Reading.longitude.isnot(None),
            Reading.latitude != 0,
            Reading.longitude != 0
        )

    # Ordenar pelo momento em que a leitura foi criada no banco (mais recente primeiro)
    query = query.order_by(desc(Reading.created_at))
    
    # Aplicar paginação se limit > 0
    if limit > 0:
        query = query.offset(offset).limit(limit)
    elif offset > 0:
        query = query.offset(offset)
    
    readings = query.all()

    # Converter para formato esperado pelo mapa
    result = []
    for reading in readings:
        ponto = {
            'id': reading.id,
            'mac': reading.mac_address,
            'nome': reading.device_name or reading.mac_address,
            'timestamp': reading.timestamp.isoformat(),
            'modulo': reading.accel_module,
            'x': reading.accel_x,
            'y': reading.accel_y,
            'z': reading.accel_z,
        }
        if reading.latitude is not None and reading.longitude is not None:
            ponto['lat'] = reading.latitude
            ponto['lon'] = reading.longitude
            ponto['tem_gps'] = True
        else:
            ponto['tem_gps'] = False
        
        result.append(ponto)
    
    return result


def _normalize_period_basis(period_basis: Optional[str]) -> str:
    if period_basis not in ("created_at", "timestamp", "both"):
        return "created_at"
    return period_basis


def _route_point_dict_from_row(row) -> Optional[dict]:
    """Converte uma linha ORM Reading ou resultado SQL em dict para /api/readings/route."""
    lat_val = getattr(row, "latitude", None)
    lon_val = getattr(row, "longitude", None)
    if lat_val is not None and lon_val is not None:
        try:
            lat_f = float(lat_val)
            lon_f = float(lon_val)
        except (TypeError, ValueError):
            return None
        if not (abs(lat_f) <= 90 and abs(lon_f) <= 180):
            return None
    else:
        return None
    ts = getattr(row, "timestamp", None)
    ca = getattr(row, "created_at", None)
    return {
        "id": getattr(row, "id", None),
        "mac": getattr(row, "mac_address", None),
        "nome": getattr(row, "device_name", None) or getattr(row, "mac_address", None),
        "timestamp": ts.isoformat() if ts else None,
        "created_at": ca.isoformat() if ca else None,
        "modulo": getattr(row, "accel_module", None),
        "accel_x": getattr(row, "accel_x", None),
        "accel_y": getattr(row, "accel_y", None),
        "accel_z": getattr(row, "accel_z", None),
        "lat": lat_f,
        "lon": lon_f,
        "gps_speed": getattr(row, "gps_speed", None),
    }


def _fetch_route_readings_sampled(
    db: Session,
    bucket_sec: int,
    sample_agg: str,
    mac_address: Optional[str],
    since_dt: Optional[datetime],
    until_dt: Optional[datetime],
    recent: bool,
    limit: int,
    period_basis: str = "created_at",
) -> List[dict]:
    """Uma linha por janela de tempo por MAC: prioriza pior vibração (max_module) ou última leitura."""
    pb = _normalize_period_basis(period_basis)
    if sample_agg not in ("max_module", "last"):
        sample_agg = "max_module"

    if pb == "timestamp":
        bucket_expr = "(extract(epoch FROM timestamp)::bigint / :bucket_sec)"
        filter_extra = "timestamp IS NOT NULL"
        since_clause = "(:since_ts IS NULL OR timestamp >= :since_ts)"
        until_clause = "(:until_ts IS NULL OR timestamp <= :until_ts)"
        if sample_agg == "max_module":
            part_order = "accel_module DESC NULLS LAST, timestamp DESC, id DESC"
        else:
            part_order = "timestamp DESC, id DESC"
        order_col = "timestamp"
    elif pb == "both":
        bucket_expr = "(extract(epoch FROM timestamp)::bigint / :bucket_sec)"
        filter_extra = "timestamp IS NOT NULL"
        since_clause = (
            "(:since_ts IS NULL OR (created_at >= :since_ts AND timestamp >= :since_ts))"
        )
        until_clause = (
            "(:until_ts IS NULL OR (created_at <= :until_ts AND timestamp <= :until_ts))"
        )
        if sample_agg == "max_module":
            part_order = "accel_module DESC NULLS LAST, timestamp DESC, id DESC"
        else:
            part_order = "timestamp DESC, id DESC"
        order_col = "timestamp"
    else:
        bucket_expr = "(extract(epoch FROM created_at)::bigint / :bucket_sec)"
        filter_extra = "TRUE"
        since_clause = "(:since_ts IS NULL OR created_at >= :since_ts)"
        until_clause = "(:until_ts IS NULL OR created_at <= :until_ts)"
        if sample_agg == "max_module":
            part_order = "accel_module DESC NULLS LAST, created_at DESC, id DESC"
        else:
            part_order = "created_at DESC, id DESC"
        order_col = "created_at"

    sql = f"""
WITH filtered AS (
  SELECT
    id, mac_address, device_name, timestamp, created_at,
    accel_x, accel_y, accel_z, accel_module, latitude, longitude, gps_speed,
    {bucket_expr} AS time_bucket
  FROM readings
  WHERE latitude IS NOT NULL AND longitude IS NOT NULL
    AND latitude != 0 AND longitude != 0
    AND ({filter_extra})
    AND (:mac IS NULL OR mac_address = :mac)
    AND {since_clause}
    AND {until_clause}
),
ranked AS (
  SELECT
    id, mac_address, device_name, timestamp, created_at,
    accel_x, accel_y, accel_z, accel_module, latitude, longitude, gps_speed,
    ROW_NUMBER() OVER (
      PARTITION BY mac_address, time_bucket
      ORDER BY {part_order}
    ) AS rn
  FROM filtered
)
SELECT id, mac_address, device_name, timestamp, created_at,
       accel_x, accel_y, accel_z, accel_module, latitude, longitude, gps_speed
FROM ranked
WHERE rn = 1
"""
    params = {
        "bucket_sec": int(bucket_sec),
        "mac": mac_address,
        "since_ts": since_dt,
        "until_ts": until_dt,
    }
    if recent:
        sql += f" ORDER BY {order_col} DESC"
        if limit > 0:
            sql += " LIMIT :lim"
            params["lim"] = limit
    else:
        sql += f" ORDER BY {order_col} ASC, id ASC"
        if limit > 0:
            sql += " LIMIT :lim"
            params["lim"] = limit

    rows = db.execute(sql_text(sql), params).fetchall()
    if recent:
        rows = list(reversed(rows))

    result: List[dict] = []
    for row in rows:
        d = _route_point_dict_from_row(row)
        if d:
            result.append(d)
    return result


@app.get("/api/readings/route")
def get_route_readings(
    mac_address: Optional[str] = None,
    since: Optional[str] = None,
    until: Optional[str] = None,
    limit: int = 5000,
    recent: bool = False,
    sample_interval_sec: int = 0,
    sample_agg: str = "max_module",
    period_basis: str = "created_at",
    db: Session = Depends(get_db),
):
    """Endpoint otimizado para visualizacao de rotas - retorna dados ordenados ASC (antigo -> recente).
    Inclui eixos do acelerometro e modulo para o mapa.

    Args:
        mac_address: Filtrar por endereço MAC do dispositivo (opcional)
        since: Filtrar leituras a partir desta data/hora (ISO format)
        until: Filtrar leituras ate esta data/hora (ISO format, opcional)
        limit: Numero maximo de registros (padrao: 5000)
        recent: Se True, retorna os ÚLTIMOS N pontos (mais recentes), em ordem ASC. Útil para
                "Tudo" no mapa: a rota termina onde está o marcador do dispositivo.
        sample_interval_sec: Se > 0, retorna no máximo um ponto por janela (segundos) por MAC,
            para análise de via sem transportar milhares de linhas/s. Recomendado: 5.
        sample_agg: Com sample_interval_sec > 0: "max_module" = pior vibração na janela (via irregular),
            "last" = última leitura na janela.
        period_basis: "created_at" (padrão, compatível), "timestamp" (horário do tablet), ou "both".

    Returns:
        Lista de pontos ordenados por timestamp ASC, apenas com GPS valido
    """
    from sqlalchemy import asc, desc

    since_dt = None
    until_dt = None
    if since:
        try:
            since_dt = parse_timestamp(since)
        except Exception:
            pass
    if until:
        try:
            until_dt = parse_timestamp(until)
        except Exception:
            pass

    pb = _normalize_period_basis(period_basis)

    use_sample = sample_interval_sec and sample_interval_sec > 0
    if use_sample:
        eff_limit = limit
        if since and until and eff_limit < 100000:
            eff_limit = 500000
        return _fetch_route_readings_sampled(
            db,
            bucket_sec=sample_interval_sec,
            sample_agg=sample_agg,
            mac_address=mac_address,
            since_dt=since_dt,
            until_dt=until_dt,
            recent=recent,
            limit=eff_limit,
            period_basis=pb,
        )

    query = db.query(Reading)

    query = query.filter(
        Reading.latitude.isnot(None),
        Reading.longitude.isnot(None),
        Reading.latitude != 0,
        Reading.longitude != 0,
    )

    if mac_address:
        query = query.filter(Reading.mac_address == mac_address)

    if pb == "timestamp":
        query = query.filter(Reading.timestamp.isnot(None))
        if since_dt is not None:
            query = query.filter(Reading.timestamp >= since_dt)
        if until_dt is not None:
            query = query.filter(Reading.timestamp <= until_dt)
    elif pb == "both":
        query = query.filter(Reading.timestamp.isnot(None))
        if since_dt is not None:
            query = query.filter(
                Reading.created_at >= since_dt,
                Reading.timestamp >= since_dt,
            )
        if until_dt is not None:
            query = query.filter(
                Reading.created_at <= until_dt,
                Reading.timestamp <= until_dt,
            )
    else:
        if since_dt is not None:
            query = query.filter(Reading.created_at >= since_dt)
        if until_dt is not None:
            query = query.filter(Reading.created_at <= until_dt)

    # Quando há filtro por período (since E until), retornar TODOS os pontos do período (até 500k)
    # para desenhar a rota completa no mapa (ex.: ontem até hoje).
    if since and until and limit < 100000:
        limit = 500000

    if recent and not since and not until:
        if pb == "timestamp":
            query = query.order_by(desc(Reading.timestamp), desc(Reading.id))
        else:
            query = query.order_by(desc(Reading.created_at))
        if limit > 0:
            query = query.limit(limit)
        readings = query.all()
        readings = list(reversed(readings))
    else:
        if pb in ("timestamp", "both"):
            query = query.order_by(asc(Reading.timestamp), asc(Reading.id))
        else:
            query = query.order_by(asc(Reading.created_at))
        if limit > 0:
            query = query.limit(limit)
        readings = query.all()

    result = []
    for reading in readings:
        d = _route_point_dict_from_row(reading)
        if d:
            result.append(d)
    return result


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket para push em tempo real"""
    await manager.connect(websocket)
    try:
        # Enviar mensagem de boas-vindas
        await websocket.send_json({
            'type': 'connected',
            'message': 'Conectado ao servidor'
        })

        # Manter conexao aberta
        while True:
            # Aguardar mensagens do cliente (pode ser usado para ping/pong)
            data = await websocket.receive_text()
            # Echo opcional
            await websocket.send_json({'type': 'pong', 'data': data})
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as e:
        manager.disconnect(websocket)
        print(f"Erro WebSocket: {e}")
