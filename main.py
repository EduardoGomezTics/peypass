import base64
import binascii
import hashlib
import hmac
import json
import math
import os
import random
import re
import threading
import time
import uuid
from collections import OrderedDict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import paho.mqtt.client as mqtt
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.concurrency import run_in_threadpool

# ================= CONFIGURACIÓN MQTT (ESP32) =================
MQTT_BROKER = "broker.hivemq.com"
MQTT_PORT = 1883
MQTT_TOPIC = "eduardo_tics_actopan_2026/pey_codi/torniquete_01"
MQTT_QOS = 1

# Token compartido con el firmware del ESP32. Se lee desde entorno; el valor por defecto
# solo existe para mantener compatibilidad con el firmware actual y debe rotarse en producción.
_MQTT_TOKEN_FIRMWARE_LEGADO = "PEY_HACK_9842_SECURE"
MQTT_SECRET_TOKEN = os.getenv("MQTT_SECRET_TOKEN", _MQTT_TOKEN_FIRMWARE_LEGADO).strip()

# ================= CONFIGURACIÓN PEY Y SEGURIDAD (Exclusivamente desde variables de entorno) =================
PEY_API_KEY = os.getenv("PEY_API_KEY", "").strip()
PEY_WEBHOOK_SECRET = os.getenv("PEY_WEBHOOK_SECRET", "").strip()
ADMIN_PIN = os.getenv("ADMIN_PIN", "").strip()
PEY_QR_URL = "https://api.pey.mx/codi/qr"

COBRO_MONTO = 0.01
RATE_LIMIT_SEGUNDOS = 3.0
COBRO_TTL_SEGUNDOS = 30 * 60
MAX_PAGOS_PROCESADOS = 500
WEBHOOK_TOLERANCIA_SEGUNDOS = 300
EVENTO_PAGO_CODI = "codi.qr.payment_received"
WEBHOOK_SIGNATURE_HEADERS = (
    "webhook-signature",
    "svix-signature",
    "x-webhook-signature",
    "x-pey-signature",
    "pey-signature",
    "signature",
)

if MQTT_SECRET_TOKEN == _MQTT_TOKEN_FIRMWARE_LEGADO:
    print("[SEGURIDAD] MQTT_SECRET_TOKEN no definido: usando el token legado del firmware. Rota el token en producción.")
if not ADMIN_PIN:
    print("[SEGURIDAD] ADMIN_PIN no definido: /api/generar-cobro queda abierto (solo recomendado en local).")
if not PEY_WEBHOOK_SECRET:
    print("[SEGURIDAD] PEY_WEBHOOK_SECRET no definido: /webhook/pey acepta eventos sin firma (solo recomendado en local).")

# ================= ESTADO EN MEMORIA =================
# Idempotencia: últimas MAX_PAGOS_PROCESADOS transacciones (transactionId -> timestamp)
pagos_procesados: OrderedDict[str, float] = OrderedDict()
# Cobros CoDi generados (numRef -> {numRef, amount, created_at, status, ...}), TTL de 30 minutos
cobros_activos: dict[str, dict[str, Any]] = {}
_estado_lock = threading.Lock()
_ultimo_cobro_ts: float | None = None

# ================= CLIENTE MQTT =================
mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
mqtt_client.reconnect_delay_set(min_delay=1, max_delay=10)
_mqtt_connected_event = threading.Event()


def _on_mqtt_connect(client, userdata, flags, reason_code, properties):
    if not reason_code.is_failure:
        _mqtt_connected_event.set()
        print(f"[MQTT] Conectado a {MQTT_BROKER}:{MQTT_PORT} -> {MQTT_TOPIC} (rc={reason_code})")
    else:
        _mqtt_connected_event.clear()
        print(f"[MQTT] Fallo de conexión a {MQTT_BROKER}:{MQTT_PORT} (rc={reason_code})")


def _on_mqtt_disconnect(client, userdata, flags, reason_code, properties):
    _mqtt_connected_event.clear()
    print(f"[MQTT] Desconectado de {MQTT_BROKER}:{MQTT_PORT} (rc={reason_code})")


mqtt_client.on_connect = _on_mqtt_connect
mqtt_client.on_disconnect = _on_mqtt_disconnect


@asynccontextmanager
async def lifespan(app: FastAPI):
    mqtt_client.reconnect_delay_set(min_delay=1, max_delay=10)
    try:
        mqtt_client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
        mqtt_client.loop_start()
        _mqtt_connected_event.wait(timeout=5.0)
        print(
            f"[MQTT] Startup completado | connected={mqtt_client.is_connected()} "
            f"| broker={MQTT_BROKER}:{MQTT_PORT} | topic={MQTT_TOPIC}"
        )
    except Exception as exc:
        print(f"[MQTT] Error al conectar en startup: {exc}")

    yield

    mqtt_client.loop_stop()
    mqtt_client.disconnect()
    print("[MQTT] Cliente detenido y desconectado")


app = FastAPI(title="PeyPass - Acceso Express CoDi", lifespan=lifespan)

STATIC_DIR = Path(__file__).resolve().parent / "static"
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


def enviar_comando_esp32(payload_dict: dict[str, Any]) -> dict[str, Any]:
    if not mqtt_client.is_connected():
        print("[MQTT] Cliente desconectado antes de publicar, reconectando...")
        try:
            mqtt_client.reconnect()
        except Exception as exc:
            print(f"[MQTT] reconnect() falló ({exc}), intentando connect()...")
            try:
                mqtt_client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
                mqtt_client.loop_start()
            except Exception as exc_connect:
                print(f"[MQTT] connect() falló: {exc_connect}")
        _mqtt_connected_event.wait(timeout=5.0)

    cmd_id = uuid.uuid4().hex[:12]
    # token y cmd_id van al final para que el payload de negocio no pueda sobrescribirlos
    payload = {**payload_dict, "token": MQTT_SECRET_TOKEN, "cmd_id": cmd_id}
    mensaje = json.dumps(payload)

    info = mqtt_client.publish(MQTT_TOPIC, mensaje, qos=1, retain=False)
    try:
        if info.rc == mqtt.MQTT_ERR_SUCCESS:
            info.wait_for_publish(timeout=5)
    except Exception as exc:
        print(f"[MQTT] Error esperando confirmación de publish: {exc}")

    diagnostico = {
        "mqtt_connected": mqtt_client.is_connected(),
        "mqtt_rc": int(info.rc),
        "cmd_id": cmd_id,
    }
    payload_log = json.dumps({**payload, "token": "***"})
    print(
        f"[MQTT -> ESP32] connected={diagnostico['mqtt_connected']} "
        f"rc={diagnostico['mqtt_rc']} payload={payload_log}"
    )
    return diagnostico


# ================= HELPERS DE SEGURIDAD =================
def _exigir_admin_pin(request: Request) -> None:
    """Si ADMIN_PIN está configurado, exige el header X-Admin-Pin coincidente (HTTP 401 si no)."""
    if not ADMIN_PIN:
        return
    recibido = (request.headers.get("X-Admin-Pin") or "").strip()
    if not recibido or not hmac.compare_digest(
        recibido.encode("utf-8"), ADMIN_PIN.encode("utf-8")
    ):
        raise HTTPException(status_code=401, detail="No autorizado")


def _extraer_header_firma(request: Request) -> tuple[str | None, str | None]:
    """Busca la firma del webhook en los encabezados soportados (case-insensitive)."""
    headers_por_lower = {k.lower(): (k, v) for k, v in request.headers.items()}
    detectado_vacio: tuple[str, str] | None = None
    for candidato in WEBHOOK_SIGNATURE_HEADERS:
        if candidato in headers_por_lower:
            nombre_original, valor = headers_por_lower[candidato]
            if valor.strip():
                return nombre_original, valor
            if detectado_vacio is None:
                detectado_vacio = (nombre_original, valor)
    return detectado_vacio if detectado_vacio is not None else (None, None)


def _decodificar_base64_seguro(texto: str) -> bytes | None:
    limpio = texto.strip()
    if not limpio:
        return None
    padding = "=" * (-len(limpio) % 4)
    try:
        return base64.b64decode(limpio + padding, validate=False)
    except (binascii.Error, ValueError):
        return None


def _claves_standard_webhooks(secreto: str) -> list[bytes]:
    """Obtiene las llaves binarias candidatas según la especificación Standard Webhooks."""
    claves: list[bytes] = []
    if secreto.startswith("whsec_"):
        parte_b64 = secreto[6:]
        decodificada = _decodificar_base64_seguro(parte_b64)
        if decodificada:
            claves.append(decodificada)
        if parte_b64:
            claves.append(parte_b64.encode("utf-8"))
        claves.append(secreto.encode("utf-8"))
    else:
        claves.append(secreto.encode("utf-8"))
        decodificada = _decodificar_base64_seguro(secreto)
        if decodificada:
            claves.append(decodificada)
    return claves


def _verificar_standard_webhooks(
    raw_body: bytes,
    webhook_id: str | None,
    webhook_timestamp: str | None,
    signature_header: str | None,
) -> bool:
    """Valida firmas Standard Webhooks: HMAC-SHA256 en Base64 sobre '{id}.{timestamp}.{raw_body}'."""
    if not (PEY_WEBHOOK_SECRET and webhook_id and webhook_timestamp and signature_header):
        return False

    wid = webhook_id.strip()
    wts = webhook_timestamp.strip()
    if not wid or not wts:
        return False

    candidatas_b64: list[bytes] = []
    for token in signature_header.strip().split():
        if token.lower().startswith("v1,"):
            firma_b64 = token[3:].strip()
            if firma_b64:
                candidatas_b64.append(firma_b64.encode("utf-8", "replace"))

    if not candidatas_b64:
        return False

    signed_payload = f"{wid}.{wts}.".encode("utf-8") + raw_body
    esperadas_b64 = [
        base64.b64encode(hmac.new(key, signed_payload, hashlib.sha256).digest())
        for key in _claves_standard_webhooks(PEY_WEBHOOK_SECRET)
    ]

    valida = False
    for recibida in candidatas_b64:
        for esperada in esperadas_b64:
            if hmac.compare_digest(recibida, esperada):
                valida = True
    return valida


def _claves_hmac_webhook(secreto: str) -> list[bytes]:
    """Genera las claves HMAC candidatas (secreto tal cual y sin prefijo 'whsec_' si aplica)."""
    claves = [secreto.encode("utf-8")]
    if secreto.startswith("whsec_"):
        sin_prefijo = secreto[len("whsec_"):]
        if sin_prefijo:
            claves.append(sin_prefijo.encode("utf-8"))
    return claves


def _verificar_firma_webhook(raw_body: bytes, header: str | None) -> bool:
    """Valida la firma del webhook con HMAC-SHA256 sobre el cuerpo crudo.

    Formatos soportados:
      - "<hex>"
      - "v1=<hex>"
      - "v1,<hex>"
      - "sha256=<hex>"
      - "t=<ts>,v1=<hex>"
      - "t=<ts>,v1,<hex>"
    """
    if not header or not PEY_WEBHOOK_SECRET:
        return False

    timestamp: str | None = None
    firmas: list[str] = []
    for token in re.split(r"[,\s]+", header.strip()):
        if not token:
            continue
        if "=" in token:
            clave, valor = token.split("=", 1)
            clave = clave.strip().lower()
            valor = valor.strip()
            if clave == "t":
                timestamp = valor
            elif clave in ("v1", "sha256") and valor:
                firmas.append(valor)
        else:
            if token.lower() in ("v1", "v0", "sha256"):
                continue
            firmas.append(token)

    if not firmas:
        return False

    mensajes = [raw_body]
    if timestamp is not None:
        if not timestamp:
            return False
        try:
            ts = float(timestamp)
        except ValueError:
            return False
        if ts > 1e12:  # timestamp en milisegundos
            ts /= 1000.0
        if abs(time.time() - ts) > WEBHOOK_TOLERANCIA_SEGUNDOS:
            return False
        mensajes.insert(0, timestamp.encode("utf-8") + b"." + raw_body)

    claves_secretas = _claves_hmac_webhook(PEY_WEBHOOK_SECRET)
    esperadas = [
        hmac.new(clave_secreta, mensaje, hashlib.sha256).hexdigest().encode("ascii")
        for clave_secreta in claves_secretas
        for mensaje in mensajes
    ]

    valida = False
    for firma in firmas:
        firma_bytes = firma.lower().encode("utf-8", "replace")
        for esperada in esperadas:
            # Sin cortocircuito: se comparan todas las combinaciones en tiempo constante
            if hmac.compare_digest(firma_bytes, esperada):
                valida = True
    return valida


def _parsear_monto(valor: Any) -> float | None:
    if isinstance(valor, bool):
        return None
    if isinstance(valor, (int, float)):
        monto = float(valor)
    elif isinstance(valor, str):
        try:
            monto = float(valor.strip())
        except ValueError:
            return None
    else:
        return None
    return monto if math.isfinite(monto) else None


def _limpiar_cobros_expirados(ahora: float) -> None:
    """Elimina cobros con más de COBRO_TTL_SEGUNDOS. Llamar con _estado_lock adquirido."""
    expirados = [
        ref for ref, cobro in cobros_activos.items()
        if ahora - cobro["created_at"] > COBRO_TTL_SEGUNDOS
    ]
    for ref in expirados:
        del cobros_activos[ref]


def _registrar_pago(tx_id: str) -> bool:
    """Registra el transactionId. Devuelve False si ya había sido procesado."""
    with _estado_lock:
        if tx_id in pagos_procesados:
            return False
        pagos_procesados[tx_id] = time.time()
        while len(pagos_procesados) > MAX_PAGOS_PROCESADOS:
            pagos_procesados.popitem(last=False)
        return True


def _liberar_pago(tx_id: str) -> None:
    """Permite reintentar un pago cuya orden de apertura no llegó al broker."""
    with _estado_lock:
        pagos_procesados.pop(tx_id, None)


def _es_cadena_qr_valida(valor: Any) -> bool:
    if not isinstance(valor, str):
        return False
    texto = valor.strip()
    if len(texto) <= 10:
        return False
    if texto.lower().startswith("data:image/"):
        return False
    return True


def _parece_payload_codi(texto: str) -> bool:
    t = texto.strip()
    if t.lower().startswith("data:image/"):
        return False
    if t.startswith("{") and t.endswith("}") and any(
        k in t for k in ('"TYP"', '"DEV"', '"CRY"', '"AMO"', '"v"')
    ):
        return True
    if t.startswith("000201"):
        return True
    return False


def extraer_cadena_qr(data: Any) -> str | None:
    """Recorre recursivamente el JSON de Pey buscando la cadena de texto del QR CoDi.

    Ignora cualquier valor que empiece con 'data:image/' para no enviar imágenes Base64 por MQTT.
    """
    posibles_claves = (
        "qrData",
        "qr_data",
        "qrString",
        "qr_string",
        "qrText",
        "qr_text",
        "codiQr",
        "codi_qr",
        "cadenaQr",
        "cadena_qr",
        "cadena",
        "payload",
        "emv",
        "rawQr",
        "raw_qr",
        "qr",
        "code",
    )
    posibles_claves_lower = {k.lower(): idx for idx, k in enumerate(posibles_claves)}

    def buscar_por_claves(nodo: Any) -> str | None:
        if isinstance(nodo, dict):
            claves_coincidentes = sorted(
                (k for k in nodo if isinstance(k, str) and k.lower() in posibles_claves_lower),
                key=lambda k: posibles_claves_lower[k.lower()],
            )
            for clave in claves_coincidentes:
                valor = nodo[clave]
                if _es_cadena_qr_valida(valor):
                    return valor.strip()
                if isinstance(valor, (dict, list)):
                    encontrado = buscar_por_claves(valor)
                    if encontrado:
                        return encontrado

            for clave, valor in nodo.items():
                if isinstance(clave, str) and clave.lower() in posibles_claves_lower:
                    continue
                if isinstance(valor, (dict, list)):
                    encontrado = buscar_por_claves(valor)
                    if encontrado:
                        return encontrado
        elif isinstance(nodo, list):
            for item in nodo:
                encontrado = buscar_por_claves(item)
                if encontrado:
                    return encontrado
        return None

    def buscar_por_patron_codi(nodo: Any) -> str | None:
        if isinstance(nodo, str):
            if _es_cadena_qr_valida(nodo) and _parece_payload_codi(nodo):
                return nodo.strip()
        elif isinstance(nodo, dict):
            for valor in nodo.values():
                encontrado = buscar_por_patron_codi(valor)
                if encontrado:
                    return encontrado
        elif isinstance(nodo, list):
            for item in nodo:
                encontrado = buscar_por_patron_codi(item)
                if encontrado:
                    return encontrado
        return None

    return buscar_por_claves(data) or buscar_por_patron_codi(data)


# ================= HEALTH CHECK (Render / Railway) =================
@app.get("/health")
def health_check():
    return {
        "status": "ok",
        "service": "peypass-api",
        "mqtt_connected": mqtt_client.is_connected(),
    }


# ================= INTERFAZ WEB DE CONTROL =================
@app.get("/", response_class=HTMLResponse)
def panel_control():
    return """
    <!DOCTYPE html>
    <html lang="es">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>peypass | Acceso Express CoDi</title>
        <link rel="icon" type="image/svg+xml" href="/static/favicon.svg">
        <link rel="preconnect" href="https://fonts.googleapis.com">
        <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
        <link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500;600&family=Plus+Jakarta+Sans:wght@400;500;600;700;800&display=swap" rel="stylesheet">
        <style>
            :root {
                --bg-base: #060d1a;
                --bg-surface: #0c1629;
                --bg-elevated: #111f38;
                --border-subtle: rgba(148, 163, 184, 0.14);
                --border-strong: rgba(148, 163, 184, 0.26);
                --text-primary: #f8fafc;
                --text-secondary: #94a3b8;
                --text-muted: #64748b;
                --mint: #14d39a;
                --mint-hover: #10be89;
                --mint-soft: rgba(20, 211, 154, 0.12);
                --mint-border: rgba(20, 211, 154, 0.35);
                --amber: #f59e0b;
                --amber-soft: rgba(245, 158, 11, 0.12);
                --amber-border: rgba(245, 158, 11, 0.32);
                --cyan: #38bdf8;
                --rose: #fb7185;
                --rose-soft: rgba(251, 113, 133, 0.12);
                --rose-border: rgba(251, 113, 133, 0.35);
            }

            * {
                box-sizing: border-box;
                margin: 0;
                padding: 0;
            }

            body {
                font-family: 'Plus Jakarta Sans', system-ui, -apple-system, sans-serif;
                background-color: var(--bg-base);
                background-image:
                    radial-gradient(circle at 12% 10%, rgba(20, 211, 154, 0.10), transparent 36%),
                    radial-gradient(circle at 88% 85%, rgba(56, 189, 248, 0.08), transparent 40%);
                color: var(--text-primary);
                min-height: 100vh;
                display: flex;
                flex-direction: column;
                align-items: center;
                padding: 1.5rem 1.25rem 2.5rem;
                -webkit-font-smoothing: antialiased;
            }

            .shell {
                width: 100%;
                max-width: 680px;
                display: flex;
                flex-direction: column;
                gap: 1.25rem;
            }

            /* Header */
            .topbar {
                display: flex;
                align-items: center;
                justify-content: space-between;
                gap: 1rem;
                padding: 0.75rem 1.15rem;
                background: rgba(12, 22, 41, 0.85);
                backdrop-filter: blur(12px);
                border: 1px solid var(--border-subtle);
                border-radius: 16px;
            }

            .brand-logo {
                height: 30px;
                width: auto;
                display: block;
            }

            .mqtt-badge {
                display: inline-flex;
                align-items: center;
                gap: 0.5rem;
                padding: 0.42rem 0.8rem;
                border-radius: 999px;
                background: var(--mint-soft);
                border: 1px solid var(--mint-border);
                font-family: 'JetBrains Mono', monospace;
                font-size: 0.70rem;
                font-weight: 500;
                letter-spacing: 0.04em;
                color: var(--mint);
                white-space: nowrap;
            }

            .pulse-dot {
                width: 8px;
                height: 8px;
                border-radius: 50%;
                background: var(--mint);
                box-shadow: 0 0 0 0 rgba(20, 211, 154, 0.7);
                animation: pulse 2s infinite;
                flex-shrink: 0;
            }

            @keyframes pulse {
                0% { box-shadow: 0 0 0 0 rgba(20, 211, 154, 0.65); }
                70% { box-shadow: 0 0 0 7px rgba(20, 211, 154, 0); }
                100% { box-shadow: 0 0 0 0 rgba(20, 211, 154, 0); }
            }

            /* Main Terminal Card */
            .terminal-card {
                background: var(--bg-surface);
                border: 1px solid var(--border-subtle);
                border-radius: 22px;
                padding: 1.75rem;
                box-shadow: 0 24px 60px -24px rgba(0, 0, 0, 0.75);
                display: flex;
                flex-direction: column;
                gap: 1.4rem;
            }

            .card-meta {
                display: flex;
                align-items: center;
                justify-content: space-between;
                gap: 0.75rem;
                flex-wrap: wrap;
            }

            .pass-pill {
                display: inline-flex;
                align-items: center;
                gap: 0.4rem;
                font-size: 0.74rem;
                font-weight: 700;
                letter-spacing: 0.08em;
                color: var(--cyan);
                background: rgba(56, 189, 248, 0.10);
                border: 1px solid rgba(56, 189, 248, 0.25);
                padding: 0.35rem 0.75rem;
                border-radius: 999px;
            }

            .terminal-id {
                font-family: 'JetBrains Mono', monospace;
                font-size: 0.75rem;
                color: var(--text-muted);
            }

            .fare-block {
                padding: 1.25rem 1.35rem;
                border-radius: 16px;
                background: linear-gradient(180deg, rgba(17, 31, 56, 0.9), rgba(10, 20, 38, 0.95));
                border: 1px solid var(--border-subtle);
                display: flex;
                flex-direction: column;
                gap: 0.55rem;
            }

            .fare-label {
                font-size: 0.78rem;
                font-weight: 500;
                color: var(--text-secondary);
            }

            .fare-row {
                display: flex;
                align-items: baseline;
                justify-content: space-between;
                gap: 1rem;
                flex-wrap: wrap;
            }

            .fare-amount {
                font-size: clamp(2.15rem, 6vw, 2.75rem);
                font-weight: 800;
                letter-spacing: -0.04em;
                line-height: 1;
                color: var(--text-primary);
            }

            .fare-currency {
                font-size: 1rem;
                font-weight: 600;
                color: var(--text-secondary);
                margin-left: 0.25rem;
                letter-spacing: 0.02em;
            }

            .banxico-tag {
                font-family: 'JetBrains Mono', monospace;
                font-size: 0.70rem;
                font-weight: 500;
                letter-spacing: 0.04em;
                color: var(--mint);
                background: rgba(20, 211, 154, 0.09);
                border: 1px solid rgba(20, 211, 154, 0.22);
                padding: 0.34rem 0.65rem;
                border-radius: 8px;
            }

            /* Gate Status Indicator */
            .gate-status {
                display: flex;
                align-items: center;
                justify-content: space-between;
                gap: 0.75rem;
                padding: 0.9rem 1.1rem;
                border-radius: 14px;
                border: 1px solid var(--amber-border);
                background: var(--amber-soft);
                transition: all 0.25s ease;
            }

            .gate-status.qr-ready {
                border-color: rgba(56, 189, 248, 0.35);
                background: rgba(56, 189, 248, 0.12);
            }

            .gate-status.granted {
                border-color: var(--mint-border);
                background: var(--mint-soft);
            }

            .gate-status.error {
                border-color: var(--rose-border);
                background: var(--rose-soft);
            }

            .gate-status-left {
                display: flex;
                align-items: center;
                gap: 0.65rem;
            }

            .gate-dot {
                width: 10px;
                height: 10px;
                border-radius: 50%;
                background: var(--amber);
                box-shadow: 0 0 12px rgba(245, 158, 11, 0.7);
                flex-shrink: 0;
                transition: all 0.25s ease;
            }

            .gate-status.qr-ready .gate-dot {
                background: var(--cyan);
                box-shadow: 0 0 12px rgba(56, 189, 248, 0.8);
            }

            .gate-status.granted .gate-dot {
                background: var(--mint);
                box-shadow: 0 0 14px rgba(20, 211, 154, 0.85);
            }

            .gate-status.error .gate-dot {
                background: var(--rose);
                box-shadow: 0 0 12px rgba(251, 113, 133, 0.75);
            }

            .gate-title {
                font-family: 'JetBrains Mono', monospace;
                font-size: 0.78rem;
                font-weight: 600;
                letter-spacing: 0.05em;
                color: var(--amber);
                transition: color 0.25s ease;
            }

            .gate-status.qr-ready .gate-title {
                color: var(--cyan);
            }

            .gate-status.granted .gate-title {
                color: var(--mint);
            }

            .gate-status.error .gate-title {
                color: var(--rose);
            }

            .gate-sub {
                font-size: 0.74rem;
                color: var(--text-secondary);
            }

            /* Action Buttons */
            .actions {
                display: flex;
                flex-direction: column;
                gap: 0.75rem;
            }

            .btn {
                width: 100%;
                display: inline-flex;
                align-items: center;
                justify-content: center;
                gap: 0.6rem;
                padding: 0.95rem 1.25rem;
                border-radius: 13px;
                font-family: 'Plus Jakarta Sans', sans-serif;
                font-size: 0.96rem;
                font-weight: 700;
                letter-spacing: -0.01em;
                cursor: pointer;
                transition: transform 0.12s ease, background-color 0.18s ease, border-color 0.18s ease, opacity 0.18s ease;
            }

            .btn:active:not(:disabled) {
                transform: translateY(1px);
            }

            .btn:disabled {
                opacity: 0.6;
                cursor: not-allowed;
            }

            .btn-primary {
                background: var(--mint);
                color: #081120;
                border: 1px solid transparent;
                box-shadow: 0 10px 26px -10px rgba(20, 211, 154, 0.6);
            }

            .btn-primary:hover:not(:disabled) {
                background: var(--mint-hover);
            }

            .btn-secondary {
                background: rgba(17, 31, 56, 0.65);
                color: var(--text-primary);
                border: 1px solid var(--border-strong);
            }

            .btn-secondary:hover:not(:disabled) {
                background: rgba(30, 48, 82, 0.75);
                border-color: rgba(148, 163, 184, 0.42);
            }

            /* Telemetry Panel */
            .telemetry-card {
                background: var(--bg-surface);
                border: 1px solid var(--border-subtle);
                border-radius: 18px;
                overflow: hidden;
            }

            .telemetry-summary {
                list-style: none;
                cursor: pointer;
                padding: 1rem 1.35rem;
                display: flex;
                align-items: center;
                justify-content: space-between;
                gap: 0.75rem;
                user-select: none;
            }

            .telemetry-summary::-webkit-details-marker {
                display: none;
            }

            .telemetry-title {
                display: inline-flex;
                align-items: center;
                gap: 0.5rem;
                font-size: 0.82rem;
                font-weight: 600;
                color: var(--text-secondary);
                letter-spacing: 0.02em;
            }

            .telemetry-toggle {
                font-family: 'JetBrains Mono', monospace;
                font-size: 0.72rem;
                color: var(--text-muted);
            }

            .telemetry-body {
                padding: 0 1.35rem 1.35rem;
                display: flex;
                flex-direction: column;
                gap: 0.85rem;
            }

            .metrics-grid {
                display: grid;
                grid-template-columns: repeat(3, minmax(0, 1fr));
                gap: 0.65rem;
            }

            .metric-box {
                background: var(--bg-base);
                border: 1px solid var(--border-subtle);
                border-radius: 10px;
                padding: 0.65rem 0.8rem;
                display: flex;
                flex-direction: column;
                gap: 0.25rem;
            }

            .metric-label {
                font-family: 'JetBrains Mono', monospace;
                font-size: 0.66rem;
                color: var(--text-muted);
                text-transform: uppercase;
                letter-spacing: 0.05em;
            }

            .metric-value {
                font-family: 'JetBrains Mono', monospace;
                font-size: 0.86rem;
                font-weight: 600;
                color: var(--text-primary);
            }

            pre#log {
                background: #040914;
                border: 1px solid var(--border-subtle);
                border-radius: 12px;
                padding: 1rem;
                font-family: 'JetBrains Mono', monospace;
                font-size: 0.76rem;
                line-height: 1.55;
                color: #cbd5e1;
                text-align: left;
                overflow-x: auto;
                max-height: 320px;
                white-space: pre-wrap;
                word-break: break-word;
            }

            /* Footer */
            .footer {
                display: flex;
                align-items: center;
                justify-content: center;
                padding: 0.25rem 0.5rem;
                font-size: 0.75rem;
                color: var(--text-muted);
            }

            /* Operator PIN */
            .pin-field {
                display: flex;
                align-items: center;
                justify-content: space-between;
                gap: 0.75rem;
                padding: 0.55rem 0.6rem 0.55rem 1rem;
                border-radius: 12px;
                background: var(--bg-base);
                border: 1px solid var(--border-subtle);
            }

            .pin-field label {
                font-family: 'JetBrains Mono', monospace;
                font-size: 0.70rem;
                font-weight: 500;
                letter-spacing: 0.06em;
                color: var(--text-muted);
            }

            .pin-field input {
                width: 150px;
                background: transparent;
                border: 1px solid var(--border-strong);
                border-radius: 8px;
                padding: 0.45rem 0.65rem;
                color: var(--text-primary);
                font-family: 'JetBrains Mono', monospace;
                font-size: 0.85rem;
                letter-spacing: 0.2em;
                text-align: center;
                outline: none;
                transition: border-color 0.15s ease, box-shadow 0.15s ease;
            }

            .pin-field input:focus {
                border-color: var(--mint-border);
                box-shadow: 0 0 0 3px var(--mint-soft);
            }

            @media (max-width: 560px) {
                .topbar {
                    flex-direction: column;
                    align-items: flex-start;
                }
                .terminal-card {
                    padding: 1.35rem;
                }
                .metrics-grid {
                    grid-template-columns: 1fr;
                }
            }
        </style>
    </head>
    <body>
        <main class="shell">
            <header class="topbar">
                <img src="/static/logo-full-dark.svg" alt="peypass" class="brand-logo">
                <div class="mqtt-badge" id="mqtt-badge">
                    <span class="pulse-dot"></span>
                    <span>MQTT ONLINE · ESP32 TORNIQUETE 01</span>
                </div>
            </header>

            <section class="terminal-card">
                <div class="card-meta">
                    <span class="pass-pill">PASE EXPRESS · CODI</span>
                    <span class="terminal-id">ID: TORNIQUETE-01</span>
                </div>

                <div class="fare-block">
                    <span class="fare-label">Tarifa de acceso activo</span>
                    <div class="fare-row">
                        <div class="fare-amount">$0.01<span class="fare-currency">MXN</span></div>
                        <span class="banxico-tag">0% COMISIÓN · LIQUIDACIÓN BANXICO</span>
                    </div>
                </div>

                <div class="gate-status" id="gate-status" role="status" aria-live="polite">
                    <div class="gate-status-left">
                        <span class="gate-dot"></span>
                        <span class="gate-title" id="gate-title">ESPERANDO PAGO</span>
                    </div>
                    <span class="gate-sub" id="gate-sub">Listo en terminal TFT</span>
                </div>

                <div class="pin-field">
                    <label for="admin-pin">PIN OPERADOR</label>
                    <input type="password" id="admin-pin" inputmode="numeric" autocomplete="off" maxlength="32" placeholder="••••" aria-label="PIN de operador">
                </div>

                <div class="actions">
                    <button class="btn btn-primary" id="btn-generar" onclick="generarCobro()">
                        <span id="btn-generar-label">Generar Cobro CoDi en TFT</span>
                    </button>
                    <button class="btn btn-secondary" id="btn-simular" onclick="simularWebhook()">
                        <span>Simular Webhook de Pago</span>
                    </button>
                </div>
            </section>

            <details class="telemetry-card" open>
                <summary class="telemetry-summary">
                    <span class="telemetry-title">Consola de Telemetría · Pey &amp; MQTT</span>
                    <span class="telemetry-toggle">JSON / DIAGNÓSTICO</span>
                </summary>
                <div class="telemetry-body">
                    <div class="metrics-grid">
                        <div class="metric-box">
                            <span class="metric-label">numRef</span>
                            <span class="metric-value" id="metric-ref">—</span>
                        </div>
                        <div class="metric-box">
                            <span class="metric-label">qr_length</span>
                            <span class="metric-value" id="metric-qr">0</span>
                        </div>
                        <div class="metric-box">
                            <span class="metric-label">mqtt_rc</span>
                            <span class="metric-value" id="metric-rc">—</span>
                        </div>
                    </div>
                    <pre id="log">Listo para operar. Esperando instrucción...</pre>
                </div>
            </details>

            <footer class="footer">
                <span>peypass · Terminal de acceso CoDi</span>
            </footer>
        </main>

        <script>
            const logEl = document.getElementById('log');
            const gateEl = document.getElementById('gate-status');
            const gateTitleEl = document.getElementById('gate-title');
            const gateSubEl = document.getElementById('gate-sub');
            const metricRefEl = document.getElementById('metric-ref');
            const metricQrEl = document.getElementById('metric-qr');
            const metricRcEl = document.getElementById('metric-rc');
            const btnGenerar = document.getElementById('btn-generar');
            const btnGenerarLabel = document.getElementById('btn-generar-label');
            const btnSimular = document.getElementById('btn-simular');
            const pinInput = document.getElementById('admin-pin');

            const PIN_STORAGE_KEY = 'peypass_admin_pin';
            const BTN_GENERAR_TEXTO = 'Generar Cobro CoDi en TFT';
            let peticionEnCurso = false;
            let ultimoNumRef = '';

            try {
                pinInput.value = localStorage.getItem(PIN_STORAGE_KEY) || '';
            } catch (e) { /* localStorage no disponible */ }

            pinInput.addEventListener('input', () => {
                try {
                    localStorage.setItem(PIN_STORAGE_KEY, pinInput.value.trim());
                } catch (e) { /* localStorage no disponible */ }
            });

            function buildHeaders(extra) {
                const headers = Object.assign({}, extra || {});
                const pin = pinInput.value.trim();
                if (pin) headers['X-Admin-Pin'] = pin;
                return headers;
            }

            async function leerJson(res) {
                try {
                    return await res.json();
                } catch (e) {
                    return { detail: 'Respuesta no JSON (HTTP ' + res.status + ')' };
                }
            }

            function setButtonsDisabled(disabled) {
                btnGenerar.disabled = disabled;
                btnSimular.disabled = disabled;
            }

            function setGateState(state, title, subtitle) {
                gateEl.classList.remove('qr-ready', 'granted', 'error');
                if (state === 'qr-ready') gateEl.classList.add('qr-ready');
                if (state === 'granted') gateEl.classList.add('granted');
                if (state === 'error') gateEl.classList.add('error');
                gateTitleEl.textContent = title;
                gateSubEl.textContent = subtitle;
            }

            function updateMetrics(data) {
                const ref = data.numRef || (data.pey_response && data.pey_response.numRef) || data.transactionId || '—';
                metricRefEl.textContent = String(ref);
                metricQrEl.textContent = data.qr_length !== undefined && data.qr_length !== null ? String(data.qr_length) : '0';
                metricRcEl.textContent = data.mqtt_rc !== undefined && data.mqtt_rc !== null ? String(data.mqtt_rc) : '—';
            }

            function mostrarError(res, data, contexto) {
                if (res.status === 401) {
                    setGateState('error', 'PIN DE OPERADOR INVÁLIDO', 'Verifica el PIN e intenta de nuevo');
                } else if (res.status === 429) {
                    setGateState('error', 'ESPERA UNOS SEGUNDOS', 'Límite de 1 QR cada 3 segundos');
                } else if (res.status === 403) {
                    setGateState('error', 'SIMULACIÓN DESHABILITADA', 'Configura ADMIN_PIN en el servidor');
                } else {
                    setGateState('error', 'ERROR EN ' + contexto, 'HTTP ' + res.status);
                }
            }

            async function generarCobro() {
                if (peticionEnCurso) return;
                peticionEnCurso = true;
                setButtonsDisabled(true);
                btnGenerarLabel.textContent = 'Generando QR...';
                setGateState('waiting', 'SOLICITANDO COBRO CODI...', 'Consultando api.pey.mx');
                logEl.textContent = 'Solicitando QR CoDi a api.pey.mx...';
                try {
                    const res = await fetch('/api/generar-cobro', { method: 'POST', headers: buildHeaders() });
                    const data = await leerJson(res);
                    logEl.textContent = JSON.stringify(data, null, 2);
                    updateMetrics(data);
                    if (res.ok && data.numRef) ultimoNumRef = String(data.numRef);

                    if (res.ok && data.status === 'qr_enviado_a_tft' && data.mqtt_rc === 0) {
                        setGateState('qr-ready', 'ESPERANDO PAGO · QR EN PANTALLA', 'QR CoDi enviado al TFT del ESP32');
                    } else if (res.ok) {
                        setGateState('waiting', 'ESPERANDO PAGO', data.aviso || 'Respuesta recibida sin envío MQTT');
                    } else {
                        mostrarError(res, data, 'COBRO CODI');
                    }
                } catch (err) {
                    logEl.textContent = 'Error de red: ' + err.message;
                    setGateState('error', 'ERROR DE CONEXIÓN', 'No se pudo contactar el backend');
                } finally {
                    btnGenerarLabel.textContent = BTN_GENERAR_TEXTO;
                    setButtonsDisabled(false);
                    peticionEnCurso = false;
                }
            }

            async function simularWebhook() {
                if (peticionEnCurso) return;
                peticionEnCurso = true;
                setButtonsDisabled(true);
                const txId = 'SIM-' + Math.floor(Math.random() * 100000);
                setGateState('waiting', 'ENVIANDO PAGO SIMULADO...', 'Transacción ' + txId);
                try {
                    const res = await fetch('/api/simular-pago', {
                        method: 'POST',
                        headers: buildHeaders({ 'Content-Type': 'application/json' }),
                        body: JSON.stringify({
                            amount: 0.01,
                            transactionId: txId,
                            numRef: ultimoNumRef
                        })
                    });
                    const data = await leerJson(res);
                    logEl.textContent = JSON.stringify(data, null, 2);
                    updateMetrics(data);

                    if (res.ok && data.accion === 'torniquete_abierto') {
                        setGateState('granted', 'ACCESO CONCEDIDO · BARRERA ABIERTA', 'Orden ABRIR enviada · ' + txId);
                    } else if (res.ok) {
                        setGateState('waiting', 'ESPERANDO PAGO', data.accion || 'Evento procesado');
                    } else {
                        mostrarError(res, data, 'WEBHOOK');
                    }
                } catch (err) {
                    logEl.textContent = 'Error de red: ' + err.message;
                    setGateState('error', 'ERROR DE CONEXIÓN', 'No se pudo contactar el backend');
                } finally {
                    setButtonsDisabled(false);
                    peticionEnCurso = false;
                }
            }
        </script>
    </body>
    </html>
    """


# ================= CREAR COBRO CODI EN PEY =================
@app.post("/api/generar-cobro")
async def generar_cobro(request: Request):
    global _ultimo_cobro_ts

    _exigir_admin_pin(request)

    if not PEY_API_KEY:
        raise HTTPException(
            status_code=500,
            detail="Falta configurar la variable de entorno PEY_API_KEY",
        )

    # Rate limit simple en memoria: mínimo RATE_LIMIT_SEGUNDOS entre generaciones de QR
    with _estado_lock:
        ahora_mono = time.monotonic()
        if _ultimo_cobro_ts is not None:
            espera = RATE_LIMIT_SEGUNDOS - (ahora_mono - _ultimo_cobro_ts)
            if espera > 0:
                raise HTTPException(
                    status_code=429,
                    detail=f"Demasiadas solicitudes. Espera {espera:.1f} s antes de generar otro QR.",
                    headers={"Retry-After": str(math.ceil(espera))},
                )
        _ultimo_cobro_ts = ahora_mono

    num_ref = str(random.randint(10000, 99999))
    payload_pey = {
        "amount": COBRO_MONTO,
        "concept": f"Pase PeyPass #{num_ref}",
        "expiration": 600,
        "numRef": num_ref,
    }

    headers = {
        "Authorization": f"Bearer {PEY_API_KEY}",
        "Content-Type": "application/json",
    }

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(PEY_QR_URL, json=payload_pey, headers=headers)
    except httpx.HTTPError as exc:
        print(f"[PEY] Error de red consultando {PEY_QR_URL}: {exc!r}")
        raise HTTPException(status_code=502, detail="No se pudo contactar la API de Pey")

    try:
        data = resp.json()
    except Exception:
        data = {"raw_text": resp.text}

    if resp.status_code >= 400:
        print(f"[PEY ERROR {resp.status_code}] {json.dumps(data, ensure_ascii=False)}")
        # 502 para no confundir un 401 de Pey con un PIN de operador inválido
        raise HTTPException(
            status_code=502,
            detail={"mensaje": "Pey rechazó la solicitud de cobro", "pey_status": resp.status_code, "pey_response": data},
        )

    print(f"[PEY RESPONSE] {json.dumps(data, ensure_ascii=False)}")

    with _estado_lock:
        ahora = time.time()
        _limpiar_cobros_expirados(ahora)
        cobros_activos[num_ref] = {
            "numRef": num_ref,
            "amount": COBRO_MONTO,
            "created_at": ahora,
            "status": "COBRO_GENERADO",
        }

    qr_string = extraer_cadena_qr(data)

    if not qr_string:
        resultado = {
            "status": "qr_no_encontrado",
            "aviso": "Pey respondió OK, pero no se encontró una cadena de texto de QR CoDi válida (se ignoran imágenes data:image/)",
            "numRef": num_ref,
            "cobro_status": "COBRO_GENERADO",
            "mqtt_connected": mqtt_client.is_connected(),
            "mqtt_rc": None,
            "qr_length": 0,
            "pey_response": data,
        }
        print(f"[DIAGNOSTICO /api/generar-cobro] {json.dumps(resultado, ensure_ascii=False)}")
        return resultado

    # Actualiza el código QR dinámico en la pantalla TFT del ESP32 (en threadpool para no bloquear el event loop)
    diag = await run_in_threadpool(enviar_comando_esp32, {"accion": "NUEVO_QR", "qr_data": qr_string})

    resultado = {
        "status": "qr_enviado_a_tft",
        "numRef": num_ref,
        "cobro_status": "COBRO_GENERADO",
        "cmd_id": diag["cmd_id"],
        "mqtt_connected": diag["mqtt_connected"],
        "mqtt_rc": diag["mqtt_rc"],
        "qr_length": len(qr_string),
        "pey_response": data,
    }
    print(f"[DIAGNOSTICO /api/generar-cobro] {json.dumps(resultado, ensure_ascii=False)}")
    return resultado


# ================= PROCESAMIENTO COMÚN DE PAGOS CONFIRMADOS =================
async def _procesar_evento_pago(body: dict[str, Any], origen: str):
    print(f"[WEBHOOK PEY RECIBIDO:{origen}] {json.dumps(body, ensure_ascii=False)}")

    tipo_evento = body.get("type", "")
    if tipo_evento != EVENTO_PAGO_CODI:
        # 200 para que Pey no reintente eventos que no nos interesan
        resultado = {
            "recibido": True,
            "accion": "evento_ignorado",
            "type": tipo_evento,
            "mqtt_connected": mqtt_client.is_connected(),
            "mqtt_rc": None,
            "qr_length": 0,
            "pey_response": body,
        }
        print(f"[DIAGNOSTICO /webhook/pey] {json.dumps(resultado, ensure_ascii=False)}")
        return resultado

    monto = _parsear_monto(body.get("amount"))
    if monto is None or monto < COBRO_MONTO - 1e-9:
        raise HTTPException(status_code=422, detail="amount inválido: debe ser numérico y >= 0.01")

    tx_id = str(body.get("transactionId") or "").strip()
    if not tx_id:
        raise HTTPException(status_code=422, detail="transactionId es obligatorio")

    num_ref = str(body.get("numRef") or "").strip()

    if not _registrar_pago(tx_id):
        resultado = {
            "recibido": True,
            "accion": "duplicado_ignorado",
            "transactionId": tx_id,
            "mqtt_connected": mqtt_client.is_connected(),
            "mqtt_rc": None,
            "qr_length": 0,
            "pey_response": body,
        }
        print(f"[DIAGNOSTICO /webhook/pey] {json.dumps(resultado, ensure_ascii=False)}")
        return resultado

    with _estado_lock:
        _limpiar_cobros_expirados(time.time())
        cobro = cobros_activos.get(num_ref) if num_ref else None
        if cobro:
            cobro.update(status="PAGO_CONFIRMADO", transactionId=tx_id, paid_at=time.time())

    # Dispara la apertura física del torniquete, pantalla verde y buzzer
    try:
        diag = await run_in_threadpool(enviar_comando_esp32, {
            "accion": "ABRIR",
            "tx_id": tx_id,
            "monto": monto,
        })
    except Exception as exc:
        print(f"[MQTT] Error publicando ABRIR para {tx_id}: {exc!r}")
        diag = {"mqtt_connected": mqtt_client.is_connected(), "mqtt_rc": -1, "cmd_id": None}

    apertura_ok = diag["mqtt_rc"] == mqtt.MQTT_ERR_SUCCESS
    with _estado_lock:
        if cobro and apertura_ok:
            cobro["status"] = "APERTURA_SOLICITADA"
        cobro_status = cobro["status"] if cobro else None

    resultado = {
        "recibido": True,
        "accion": "torniquete_abierto" if apertura_ok else "apertura_fallida",
        "transactionId": tx_id,
        "numRef": num_ref or None,
        "cobro_status": cobro_status,
        "cmd_id": diag["cmd_id"],
        "mqtt_connected": diag["mqtt_connected"],
        "mqtt_rc": diag["mqtt_rc"],
        "qr_length": 0,
        "pey_response": body,
    }
    print(f"[DIAGNOSTICO /webhook/pey] {json.dumps(resultado, ensure_ascii=False)}")

    if not apertura_ok:
        # Se libera el transactionId para que el reintento de Pey pueda abrir el torniquete
        _liberar_pago(tx_id)
        return JSONResponse(status_code=503, content=resultado)
    return resultado


# ================= WEBHOOK DE CONFIRMACIÓN DE PAGO =================
@app.post("/webhook/pey")
async def recibir_webhook_pey(request: Request):
    raw_body = await request.body()

    if PEY_WEBHOOK_SECRET:
        nombre_header, valor_firma = _extraer_header_firma(request)
        webhook_id = request.headers.get("webhook-id") or request.headers.get("svix-id")
        webhook_ts = request.headers.get("webhook-timestamp") or request.headers.get("svix-timestamp")
        firma_ok = _verificar_standard_webhooks(raw_body, webhook_id, webhook_ts, valor_firma) or (
            _verificar_firma_webhook(raw_body, valor_firma)
        )
        if not firma_ok:
            nombres_headers = [k.lower() for k in request.headers.keys()]
            header_detectado = nombre_header.lower() if nombre_header else "ninguno"
            firma_limpia = (valor_firma or "").strip()
            firma_len = len(firma_limpia)
            firma_prefix = firma_limpia[:4] if firma_len > 4 else ("*" * firma_len)
            print(
                f"[WEBHOOK PEY 401] Firma ausente o inválida | "
                f"headers={nombres_headers} | "
                f"header_firma={header_detectado} | "
                f"len={firma_len} | "
                f"prefix={firma_prefix!r}"
            )
            raise HTTPException(status_code=401, detail="Firma de webhook inválida")

    try:
        body = json.loads(raw_body)
    except (ValueError, UnicodeDecodeError):
        raise HTTPException(status_code=400, detail="JSON inválido")
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="JSON inválido")

    return await _procesar_evento_pago(body, origen="webhook")


# ================= SIMULACIÓN DE PAGO DESDE EL PANEL (protegida por ADMIN_PIN) =================
@app.post("/api/simular-pago")
async def simular_pago(request: Request):
    # El navegador no puede firmar con PEY_WEBHOOK_SECRET; con firma activa solo se permite simular con ADMIN_PIN.
    if PEY_WEBHOOK_SECRET and not ADMIN_PIN:
        raise HTTPException(
            status_code=403,
            detail="Simulación deshabilitada: configura ADMIN_PIN para simular pagos con PEY_WEBHOOK_SECRET activo",
        )
    _exigir_admin_pin(request)

    try:
        datos = await request.json()
    except Exception:
        datos = {}
    if not isinstance(datos, dict):
        datos = {}

    evento = {
        "type": EVENTO_PAGO_CODI,
        "amount": datos.get("amount", COBRO_MONTO),
        "transactionId": str(datos.get("transactionId") or f"SIM-{uuid.uuid4().hex[:8]}"),
        "numRef": str(datos.get("numRef") or ""),
        "simulado": True,
    }
    return await _procesar_evento_pago(evento, origen="simulacion")
