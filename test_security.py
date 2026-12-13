"""Pruebas de seguridad P0/P1 para main.py (sin red real ni broker MQTT)."""
import base64
import hashlib
import hmac
import io
import json
import os
import subprocess
import sys
import time
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

sys.dont_write_bytecode = True
PEY_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(PEY_DIR))

from fastapi.testclient import TestClient  # noqa: E402
import main  # noqa: E402

CLAVE_RAW = b"peypass_standard_webhooks_key_32"
WHSEC = "whsec_" + base64.b64encode(CLAVE_RAW).decode("ascii")
PIN = "REEMPLAZA_CON_TU_PIN_SEGURO"
TOKEN_MQTT = "token_mqtt_de_prueba"

CLABE_SENSIBLE = "012180000000000000"
BANKCODE_SENSIBLE = "40012"
METADATA_SENSIBLE = "valor_metadata_sensible_xyz"

published: list[dict] = []
_contador_qr = {"n": 0}
_contador_msg = {"n": 0}


def fake_publish(topic, payload, qos=0, retain=False):
    published.append({"topic": topic, "payload": json.loads(payload), "qos": qos, "retain": retain})
    info = MagicMock()
    info.rc = 0
    return info


def pey_mock():
    _contador_qr["n"] += 1
    resp = MagicMock()
    resp.status_code = 200
    resp.json.return_value = {
        "data": {
            "codiQrId": f"qr_test_{_contador_qr['n']}",
            "qr": "data:image/png;base64,AAAAAAAAAAAAAAA",
            "qrData": '{"TYP":20,"v":{"DEV":"ABC"},"AMO":0.01}',
            "clabe": CLABE_SENSIBLE,
            "bankCode": BANKCODE_SENSIBLE,
            "metadata": {"nota": METADATA_SENSIBLE},
        }
    }
    client = MagicMock()
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=False)
    client.post = AsyncMock(return_value=resp)
    return client


def firmar(body: bytes, msg_id: str, ts: str, clave: bytes = CLAVE_RAW) -> str:
    contenido = f"{msg_id}.{ts}.".encode("utf-8") + body
    return "v1," + base64.b64encode(hmac.new(clave, contenido, hashlib.sha256).digest()).decode("ascii")


def nuevo_msg_id() -> str:
    _contador_msg["n"] += 1
    return f"msg_test_{_contador_msg['n']:06d}"


def cabeceras_std(body: bytes, msg_id: str | None = None, ts: str | None = None, **omitir) -> dict:
    msg_id = msg_id or nuevo_msg_id()
    ts = ts if ts is not None else str(int(time.time()))
    h = {
        "Content-Type": "application/json",
        "webhook-id": msg_id,
        "webhook-timestamp": ts,
        "webhook-signature": firmar(body, msg_id, ts),
    }
    for nombre in omitir:
        h.pop(nombre.replace("_", "-"), None)
    return h


def evento_json(tx="TX-1", num_ref=None, qr_id=None, amount=0.01, extra=None) -> bytes:
    d = {"type": "codi.qr.payment_received", "amount": amount, "transactionId": tx}
    if num_ref is not None:
        d["numRef"] = num_ref
    if qr_id is not None:
        d["codiQrId"] = qr_id
    if extra:
        d.update(extra)
    return json.dumps(d).encode()


def nuevo_cobro(c) -> tuple[str, str | None]:
    main._ultimo_cobro_ts = None
    r = c.post("/api/generar-cobro", headers={"X-Admin-Pin": PIN})
    assert r.status_code == 200, r.text
    num_ref = r.json()["numRef"]
    return num_ref, main.cobros_activos[num_ref]["codiQrId"]


def mqtt_parcheado():
    return [
        patch.object(main.mqtt_client, "connect"),
        patch.object(main.mqtt_client, "loop_start"),
        patch.object(main.mqtt_client, "loop_stop"),
        patch.object(main.mqtt_client, "disconnect"),
        patch.object(main.mqtt_client, "is_connected", return_value=True),
        patch.object(main.mqtt_client, "publish", side_effect=fake_publish),
    ]


def correr_main_en_subproceso(env_extra: dict, codigo: str = "import main") -> subprocess.CompletedProcess:
    env = {k: v for k, v in os.environ.items()
           if k not in ("ENV", "RENDER", "PEY_WEBHOOK_SECRET", "ADMIN_PIN", "MQTT_SECRET_TOKEN", "ENABLE_SIMULATION")}
    env.update({"PYTHONDONTWRITEBYTECODE": "1"})
    env.update(env_extra)
    return subprocess.run([sys.executable, "-B", "-c", codigo], cwd=str(PEY_DIR), env=env,
                          capture_output=True, text=True, timeout=60)


def run_all() -> int:
    results: list[tuple[str, bool]] = []

    def check(name, cond, extra=""):
        results.append((name, bool(cond)))
        print(("PASS " if cond else "FAIL ") + name + (f"  -> {extra}" if (extra and not cond) else ""))

    patches = mqtt_parcheado() + [
        patch.object(main, "PEY_API_KEY", "sk_test_dummy"),
        patch.object(main, "PEY_WEBHOOK_SECRET", WHSEC),
        patch.object(main, "ADMIN_PIN", PIN),
        patch.object(main, "MQTT_SECRET_TOKEN", TOKEN_MQTT),
        patch.object(main, "ENABLE_SIMULATION", True),
        patch.object(main.httpx, "AsyncClient", side_effect=lambda *a, **k: pey_mock()),
    ]
    for p in patches:
        p.start()
    main._mqtt_connected_event.set()

    try:
        with TestClient(main.app) as c:
            # ================= básicos =================
            r = c.get("/health")
            check("health 200 + payload exacto", r.status_code == 200 and r.json() == {
                "status": "ok", "service": "peypass-api", "mqtt_connected": True}, r.text)

            r = c.get("/")
            check("panel con campo PIN, X-Admin-Pin y botón de simulación (habilitada)",
                  r.status_code == 200 and 'id="admin-pin"' in r.text and "X-Admin-Pin" in r.text
                  and 'id="btn-simular"' in r.text and "Generando QR..." in r.text)
            check("panel no guarda el PIN en localStorage",
                  "localStorage.getItem" not in r.text and "localStorage.setItem" not in r.text)

            # ================= ADMIN_PIN, rate limit y registro de cobros =================
            main.pin_fallos.clear()
            r = c.post("/api/generar-cobro")
            check("cobro sin PIN -> 401", r.status_code == 401 and r.json() == {"detail": "No autorizado"}, r.text)
            r = c.post("/api/generar-cobro", headers={"X-Admin-Pin": "000000"})
            check("cobro PIN inválido -> 401", r.status_code == 401, r.text)

            published.clear()
            main._ultimo_cobro_ts = None
            buf = io.StringIO()
            with redirect_stdout(buf):
                r = c.post("/api/generar-cobro", headers={"X-Admin-Pin": PIN})
            data = r.json()
            num_ref = data.get("numRef")
            check("cobro PIN válido -> 200 qr_enviado_a_tft", r.status_code == 200 and data["status"] == "qr_enviado_a_tft", r.text)
            cobro = main.cobros_activos.get(num_ref, {})
            check("cobro registrado: numRef, codiQrId, monto Decimal y estado COBRO_GENERADO",
                  cobro.get("status") == "COBRO_GENERADO" and cobro.get("codiQrId", "").startswith("qr_test_")
                  and cobro.get("amount") == main.COBRO_MONTO_DECIMAL and data["codiQrId_detectado"] is True, cobro)
            p = published[-1]
            check("MQTT NUEVO_QR con cmd_id(12), qos=1, retain=False y token de entorno",
                  p["qos"] == 1 and p["retain"] is False and len(p["payload"]["cmd_id"]) == 12
                  and p["payload"]["token"] == TOKEN_MQTT and not p["payload"]["qr_data"].startswith("data:image/"), p)
            sensibles = (CLABE_SENSIBLE, BANKCODE_SENSIBLE, METADATA_SENSIBLE)
            check("respuesta de /api/generar-cobro no expone clabe/bankCode/metadata",
                  not any(s in r.text for s in sensibles), r.text)
            check("logs de /api/generar-cobro no imprimen clabe/bankCode/metadata ni token MQTT",
                  not any(s in buf.getvalue() for s in sensibles) and TOKEN_MQTT not in buf.getvalue())

            r = c.post("/api/generar-cobro", headers={"X-Admin-Pin": PIN})
            check("rate limit -> 429 con Retry-After", r.status_code == 429 and "retry-after" in r.headers, r.text)
            main._ultimo_cobro_ts = time.monotonic() - 3.1
            r = c.post("/api/generar-cobro", headers={"X-Admin-Pin": PIN})
            check("tras 3 s vuelve a permitir -> 200", r.status_code == 200, r.text)

            main.cobros_activos["OLD01"] = {"numRef": "OLD01", "codiQrId": "qr_old", "amount": main.COBRO_MONTO_DECIMAL,
                                            "created_at": time.time() - 16 * 60, "status": "COBRO_GENERADO"}
            main.cobros_por_qr["qr_old"] = "OLD01"
            main._ultimo_cobro_ts = None
            c.post("/api/generar-cobro", headers={"X-Admin-Pin": PIN})
            check("cobros > 15 min se purgan (incluido su índice codiQrId)",
                  "OLD01" not in main.cobros_activos and "qr_old" not in main.cobros_por_qr)

            # ================= bloqueo por intentos fallidos de ADMIN_PIN =================
            main.pin_fallos.clear()
            codigos = []
            for _ in range(main.PIN_MAX_FALLOS):
                codigos.append(c.post("/api/generar-cobro", headers={"X-Admin-Pin": "incorrecto"}).status_code)
            main._ultimo_cobro_ts = None
            r = c.post("/api/generar-cobro", headers={"X-Admin-Pin": PIN})
            check("5 PIN fallidos -> 401 x5 y luego bloqueo 429 incluso con PIN correcto",
                  codigos == [401] * 5 and r.status_code == 429 and "retry-after" in r.headers, (codigos, r.status_code, r.text))
            for registro in main.pin_fallos.values():
                registro["bloqueado_hasta"] = time.time() - 1
            main._ultimo_cobro_ts = None
            r = c.post("/api/generar-cobro", headers={"X-Admin-Pin": PIN})
            check("expirado el bloqueo, el PIN correcto vuelve a funcionar", r.status_code == 200, r.text)
            main.pin_fallos.clear()

            # ================= Standard Webhooks estricto (7 comprobaciones) =================
            num_ref, qr_id = nuevo_cobro(c)
            body = evento_json("TX-STD-1", num_ref=num_ref, qr_id=qr_id)

            for omitido in ("webhook_id", "webhook_timestamp", "webhook_signature"):
                published.clear()
                r = c.post("/webhook/pey", content=body, headers=cabeceras_std(body, **{omitido: True}))
                check(f"[SW 1-3] falta {omitido.replace('_', '-')} -> 401 sin MQTT", r.status_code == 401 and not published, r.text)

            published.clear()
            alterado = evento_json("TX-STD-1", num_ref=num_ref, qr_id=qr_id, amount=999)
            r = c.post("/webhook/pey", content=alterado, headers=cabeceras_std(body))
            check("[SW 4] bytes alterados -> 401 sin MQTT", r.status_code == 401 and not published, r.text)

            published.clear()
            msg_ok = nuevo_msg_id()
            r = c.post("/webhook/pey", content=body, headers=cabeceras_std(body, msg_id=msg_ok))
            d = r.json()
            check("webhook Standard válido + cobro pendiente -> 200 orden_enviada_esp32",
                  r.status_code == 200 and d["accion"] == "orden_enviada_esp32" and len(published) == 1, r.text)
            check("estado del cobro -> APERTURA_SOLICITADA (y respuesta sin torniquete_abierto)",
                  main.cobros_activos[num_ref]["status"] == "APERTURA_SOLICITADA"
                  and d["cobro_status"] == "APERTURA_SOLICITADA" and "torniquete_abierto" not in r.text)
            pa = published[-1]["payload"]
            check("MQTT ABRIR: estructura ESP32 + cmd_id + token de entorno + qos1/retain False",
                  pa["accion"] == "ABRIR" and pa["tx_id"] == "TX-STD-1" and pa["monto"] == 0.01 and len(pa["cmd_id"]) == 12
                  and pa["token"] == TOKEN_MQTT and published[-1]["qos"] == 1 and published[-1]["retain"] is False)

            published.clear()
            r = c.post("/webhook/pey", content=body, headers=cabeceras_std(body, msg_id=msg_ok))
            check("[SW 5] duplicado exacto (mismo webhook-id) -> 200 sin MQTT",
                  r.status_code == 200 and r.json()["accion"] == "duplicado_ignorado" and not published, r.text)

            published.clear()
            r = c.post("/webhook/pey", content=body, headers=cabeceras_std(body, msg_id=nuevo_msg_id()))
            check("[SW 6] mismo pago con distinto webhook-id -> 200 sin MQTT",
                  r.status_code == 200 and r.json()["accion"] == "duplicado_ignorado" and not published, r.text)

            published.clear()
            r = c.post("/api/simular-pago", json={"numRef": num_ref}, headers={"X-Admin-Pin": "pin_incorrecto"})
            check("[SW 7] simulación con PIN inválido -> 401 sin MQTT", r.status_code in (401, 403) and not published, r.text)
            main.pin_fallos.clear()

            # ================= timestamp Standard =================
            num_ref2, qr2 = nuevo_cobro(c)
            body2 = evento_json("TX-TS-BAD", num_ref=num_ref2, qr_id=qr2)
            ahora = int(time.time())
            casos_ts = {
                "vencido (-600 s)": str(ahora - 600),
                "futuro (+600 s)": str(ahora + 600),
                "no numérico": "abc",
                "decimal 1.5e9": "1.5e9",
                "con signo": f"+{ahora}",
            }
            for nombre, ts in casos_ts.items():
                published.clear()
                r = c.post("/webhook/pey", content=body2, headers=cabeceras_std(body2, ts=ts))
                check(f"timestamp {nombre} -> 401 sin MQTT", r.status_code == 401 and not published, r.text)
            r = c.post("/webhook/pey", content=body2, headers=cabeceras_std(body2, ts=str(ahora - 200)))
            check("timestamp dentro de ±300 s -> 200", r.status_code == 200 and r.json()["accion"] == "orden_enviada_esp32", r.text)

            # ================= firma inválida: log seguro sin prefijo =================
            body3 = evento_json("TX-SIG-BAD")
            firma_mala = "v1," + base64.b64encode(b"x" * 32).decode("ascii")
            h = cabeceras_std(body3)
            h["webhook-signature"] = firma_mala
            buf = io.StringIO()
            with redirect_stdout(buf):
                r = c.post("/webhook/pey", content=body3, headers=h)
            salida = buf.getvalue()
            check("firma inválida -> 401 y log sin prefijo/firma/secreto",
                  r.status_code == 401 and "motivo=firma_invalida" in salida and "prefix" not in salida
                  and firma_mala not in salida and firma_mala[:8] not in salida
                  and WHSEC not in salida and CLAVE_RAW.decode() not in salida and "headers=" in salida, salida)
            h2 = cabeceras_std(body3, msg_id=nuevo_msg_id())
            h2["webhook-signature"] = firmar(body3, h2["webhook-id"], h2["webhook-timestamp"], clave=b"otra_clave_distinta_de_32_bytes!")
            r = c.post("/webhook/pey", content=body3, headers=h2)
            check("firma con otra llave -> 401", r.status_code == 401, r.text)
            h3 = cabeceras_std(body3)
            hex_legacy = hmac.new(CLAVE_RAW, body3, hashlib.sha256).hexdigest()
            h3["webhook-signature"] = hex_legacy
            r = c.post("/webhook/pey", content=body3, headers=h3)
            check("firma hex legada ya no se acepta con secreto configurado -> 401", r.status_code == 401, r.text)

            # ================= límite de tamaño =================
            grande = evento_json("TX-BIG", extra={"relleno": "A" * (70 * 1024)})
            r = c.post("/webhook/pey", content=grande, headers=cabeceras_std(grande))
            check("body > 64 KB -> 413", r.status_code == 413, r.status_code)

            # ================= validación Pydantic (firma válida) =================
            num_ref3, qr3 = nuevo_cobro(c)
            for nombre, payload in [
                ("amount < 0.01", {"type": "codi.qr.payment_received", "amount": 0.001, "transactionId": "TX-A", "numRef": num_ref3}),
                ("amount no numérico", {"type": "codi.qr.payment_received", "amount": "abc", "transactionId": "TX-B", "numRef": num_ref3}),
                ("amount booleano", {"type": "codi.qr.payment_received", "amount": True, "transactionId": "TX-C", "numRef": num_ref3}),
                ("amount ausente", {"type": "codi.qr.payment_received", "transactionId": "TX-D", "numRef": num_ref3}),
                ("sin transactionId", {"type": "codi.qr.payment_received", "amount": 0.01, "numRef": num_ref3}),
            ]:
                published.clear()
                b = json.dumps(payload).encode()
                r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b))
                check(f"{nombre} -> 422 sin MQTT y sin reflejar el input",
                      r.status_code == 422 and not published and "abc" not in r.text, r.text)
            b = json.dumps({"type": "otro.evento", "amount": "no-es-numero"}).encode()
            r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b))
            check("otro type -> 200 evento_ignorado (sin validar el resto)", r.status_code == 200 and r.json()["accion"] == "evento_ignorado", r.text)
            b = b"{no es json"
            r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b))
            check("JSON inválido con firma válida -> 400", r.status_code == 400, r.text)

            # ================= vínculo atómico con el cobro =================
            published.clear()
            b = evento_json("TX-NOREF-1", num_ref="00000")
            r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b))
            check("pago con numRef inexistente -> 409 sin MQTT", r.status_code == 409 and r.json()["motivo"] == "cobro_no_encontrado" and not published, r.text)

            b = evento_json("TX-NOREF-2", qr_id="qr_desconocido")
            r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b))
            check("pago con codiQrId desconocido -> 409 sin MQTT", r.status_code == 409 and not published, r.text)

            b = evento_json("TX-NOREF-3")
            r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b))
            check("pago sin numRef ni codiQrId -> 409 sin MQTT", r.status_code == 409 and not published, r.text)

            b = evento_json("TX-MISMATCH", num_ref=num_ref3, qr_id="qr_de_otro_cobro")
            r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b))
            check("numRef correcto pero codiQrId de otro cobro -> 409 sin MQTT", r.status_code == 409 and not published, r.text)

            b = evento_json("TX-AMOUNT", num_ref=num_ref3, qr_id=qr3, amount=0.02)
            r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b))
            check("monto distinto al esperado -> 409 sin MQTT y el cobro sigue pendiente",
                  r.status_code == 409 and r.json()["motivo"] == "monto_no_coincide" and not published
                  and main.cobros_activos[num_ref3]["status"] == "COBRO_GENERADO", r.text)

            b = evento_json("TX-QRONLY", qr_id=qr3)
            r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b))
            check("vínculo solo por codiQrId -> 200 orden_enviada_esp32",
                  r.status_code == 200 and r.json()["accion"] == "orden_enviada_esp32" and len(published) == 1, r.text)

            published.clear()
            b = evento_json("TX-REUSE", num_ref=num_ref3, qr_id=qr3)
            r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b))
            check("QR ya consumido con otro transactionId -> 409 cobro_consumido sin MQTT",
                  r.status_code == 409 and r.json()["motivo"] == "cobro_consumido" and not published, r.text)

            num_ref4, qr4 = nuevo_cobro(c)
            main.cobros_activos[num_ref4]["created_at"] = time.time() - 16 * 60
            published.clear()
            b = evento_json("TX-EXPIRED", num_ref=num_ref4, qr_id=qr4)
            r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b))
            check("cobro vencido (> 15 min) -> 409 sin MQTT", r.status_code == 409 and not published, r.text)

            # ---- no se devuelven ni imprimen datos sensibles del webhook
            num_ref5, qr5 = nuevo_cobro(c)
            b = evento_json("TX-SENS", num_ref=num_ref5, qr_id=qr5,
                            extra={"clabe": CLABE_SENSIBLE, "bankCode": BANKCODE_SENSIBLE, "metadata": {"nota": METADATA_SENSIBLE}})
            buf = io.StringIO()
            with redirect_stdout(buf):
                r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b))
            check("webhook: respuesta y logs sin clabe/bankCode/metadata",
                  r.status_code == 200 and not any(s in r.text for s in sensibles)
                  and not any(s in buf.getvalue() for s in sensibles), r.text)

            # ---- fallo MQTT revierte la reserva y permite el reintento con el mismo webhook-id
            num_ref6, qr6 = nuevo_cobro(c)
            b = evento_json("TX-FAIL", num_ref=num_ref6, qr_id=qr6)
            msg_retry = nuevo_msg_id()

            def publish_fallido(*a, **k):
                info = MagicMock()
                info.rc = 4
                return info
            with patch.object(main.mqtt_client, "publish", side_effect=publish_fallido):
                r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b, msg_id=msg_retry))
            check("MQTT caído -> 503, cobro vuelve a COBRO_GENERADO y se liberan transactionId/webhook-id",
                  r.status_code == 503 and main.cobros_activos[num_ref6]["status"] == "COBRO_GENERADO"
                  and "TX-FAIL" not in main.pagos_procesados and msg_retry not in main.webhooks_procesados, r.text)
            published.clear()
            r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b, msg_id=msg_retry))
            check("reintento de Pey tras el fallo -> 200 orden_enviada_esp32", r.status_code == 200 and len(published) == 1, r.text)

            # ---- idempotencia acotada a 500
            for i in range(600):
                main.pagos_procesados[f"BULK-{i}"] = 0.0
                main.webhooks_procesados[f"WH-{i}"] = 0.0
            main._acotar(main.pagos_procesados)
            main._acotar(main.webhooks_procesados)
            check("pagos_procesados y webhooks_procesados acotados a 500",
                  len(main.pagos_procesados) == 500 and len(main.webhooks_procesados) == 500
                  and "BULK-0" not in main.pagos_procesados)

            # ================= simulación =================
            main.pin_fallos.clear()
            num_ref7, qr7 = nuevo_cobro(c)
            r = c.post("/api/simular-pago", json={"transactionId": "SIM-NOPIN"})
            check("simular sin PIN -> 401", r.status_code == 401, r.text)
            published.clear()
            r = c.post("/api/simular-pago", json={"transactionId": "SIM-NOCOBRO", "numRef": "00000"}, headers={"X-Admin-Pin": PIN})
            check("simular sin cobro pendiente -> 409 sin MQTT", r.status_code == 409 and not published, r.text)
            r = c.post("/api/simular-pago", json={"transactionId": "SIM-1", "numRef": num_ref7}, headers={"X-Admin-Pin": PIN})
            check("simular con PIN y cobro pendiente -> orden_enviada_esp32",
                  r.status_code == 200 and r.json()["accion"] == "orden_enviada_esp32", r.text)

            # ---- ENABLE_SIMULATION=false -> 404 y botón oculto
            with patch.object(main, "ENABLE_SIMULATION", False):
                published.clear()
                r = c.post("/api/simular-pago", json={"transactionId": "SIM-OFF"}, headers={"X-Admin-Pin": PIN})
                check("ENABLE_SIMULATION=false -> /api/simular-pago 404 sin MQTT", r.status_code == 404 and not published, r.text)
                r = c.get("/")
                check("ENABLE_SIMULATION=false -> el panel no incluye el botón de simulación",
                      r.status_code == 200 and 'id="btn-simular"' not in r.text and "__SIM_BUTTON__" not in r.text)

            # ---- simulación bloqueada si hay firma pero no ADMIN_PIN
            with patch.object(main, "ADMIN_PIN", ""):
                r = c.post("/api/simular-pago", json={})
                check("simular con firma activa y sin ADMIN_PIN -> 403", r.status_code == 403, r.text)

            # ---- secreto con formato inválido (sin whsec_) falla cerrado
            with patch.object(main, "PEY_WEBHOOK_SECRET", "secreto_sin_prefijo"):
                b = evento_json("TX-BADSECRET")
                r = c.post("/webhook/pey", content=b, headers=cabeceras_std(b))
                check("secreto sin prefijo whsec_ -> 401 (falla cerrado)", r.status_code == 401, r.text)

        # ================= modo local: sin PIN ni secreto =================
        with patch.object(main, "PEY_WEBHOOK_SECRET", ""), patch.object(main, "ADMIN_PIN", ""):
            with TestClient(main.app) as c:
                num_ref_l, qr_l = nuevo_cobro(c)
                published.clear()
                b = evento_json("TX-LOCAL", num_ref=num_ref_l)
                r = c.post("/webhook/pey", content=b, headers={"Content-Type": "application/json"})
                check("modo local sin secreto: webhook sin firma con cobro pendiente -> 200",
                      r.status_code == 200 and r.json()["accion"] == "orden_enviada_esp32", r.text)
                b = evento_json("TX-LOCAL-2", num_ref="00000")
                r = c.post("/webhook/pey", content=b, headers={"Content-Type": "application/json"})
                check("modo local: incluso sin firma se exige cobro pendiente -> 409", r.status_code == 409, r.text)
    finally:
        for p in reversed(patches):
            p.stop()

    # ================= código fuente y arranque seguro =================
    src = Path(main.__file__).read_text(encoding="utf-8")
    check("log de publish redacta el token MQTT", '"token": "***"' in src)
    check("el token MQTT legado ya no está en el código", "PEY_HACK_9842_SECURE" not in src)
    check("PEY_API_KEY, PEY_WEBHOOK_SECRET, ADMIN_PIN y MQTT_SECRET_TOKEN solo vía os.getenv",
          all(f'os.getenv("{n}"' in src for n in ("PEY_API_KEY", "PEY_WEBHOOK_SECRET", "ADMIN_PIN", "MQTT_SECRET_TOKEN")))

    todas = {"PEY_WEBHOOK_SECRET": WHSEC, "ADMIN_PIN": PIN, "MQTT_SECRET_TOKEN": TOKEN_MQTT}
    for clave_entorno in ("ENV", "RENDER"):
        valor = "production" if clave_entorno == "ENV" else "true"
        r = correr_main_en_subproceso({clave_entorno: valor})
        check(f"{clave_entorno}={valor} sin secretos -> el arranque falla y nombra las variables faltantes",
              r.returncode != 0 and "PEY_WEBHOOK_SECRET" in r.stderr and "ADMIN_PIN" in r.stderr and "MQTT_SECRET_TOKEN" in r.stderr, r.stderr[-300:])
    for faltante in todas:
        parcial = {k: v for k, v in todas.items() if k != faltante}
        r = correr_main_en_subproceso({"ENV": "production", **parcial})
        check(f"producción sin {faltante} -> el arranque falla", r.returncode != 0 and faltante in r.stderr, r.stderr[-300:])
    r = correr_main_en_subproceso({"ENV": "production", **todas}, "import main; print('SIM=' + str(main.ENABLE_SIMULATION))")
    check("producción con los 3 secretos arranca y ENABLE_SIMULATION es False por defecto",
          r.returncode == 0 and "SIM=False" in r.stdout, r.stderr[-300:] + r.stdout[-200:])
    r = correr_main_en_subproceso({"ENV": "production", "ENABLE_SIMULATION": "true", **todas}, "import main; print('SIM=' + str(main.ENABLE_SIMULATION))")
    check("producción con ENABLE_SIMULATION=true la habilita explícitamente", r.returncode == 0 and "SIM=True" in r.stdout, r.stderr[-300:])
    r = correr_main_en_subproceso({}, "import main; print('SIM=' + str(main.ENABLE_SIMULATION))")
    check("local (sin ENV) arranca sin secretos y ENABLE_SIMULATION es True por defecto", r.returncode == 0 and "SIM=True" in r.stdout, r.stderr[-300:])

    fallidas = [n for n, ok in results if not ok]
    print(f"\n{len(results) - len(fallidas)}/{len(results)} pruebas OK")
    if fallidas:
        print("FALLIDAS:", *fallidas, sep="\n  - ")
    return 1 if fallidas else 0


if __name__ == "__main__":
    sys.exit(run_all())
