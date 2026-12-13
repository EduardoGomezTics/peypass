"""Pruebas rápidas de seguridad P0/P1 para main.py (sin red real ni broker MQTT)."""
import base64
import hashlib
import hmac
import io
import json
import sys
import time
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))

from fastapi.testclient import TestClient  # noqa: E402
import main  # noqa: E402

SECRET = "whsec_test_secret"
PIN = "482913"

published = []


def fake_publish(topic, payload, qos=0, retain=False):
    published.append({"topic": topic, "payload": json.loads(payload), "qos": qos, "retain": retain})
    info = MagicMock()
    info.rc = 0
    return info


def pey_mock(qr='{"TYP":20,"v":{"DEV":"ABC"},"AMO":0.01}'):
    resp = MagicMock()
    resp.status_code = 200
    resp.json.return_value = {"data": {"qr": "data:image/png;base64,AAAAAAAAAAAAAAA", "qrData": qr}}
    client = MagicMock()
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=False)
    client.post = AsyncMock(return_value=resp)
    return client


def sign(body: bytes, ts: str | None = None, key: str = SECRET) -> str:
    msg = (ts.encode() + b"." + body) if ts else body
    return hmac.new(key.encode(), msg, hashlib.sha256).hexdigest()


def webhook_body(tx="TX-1", amount=0.01, num_ref=""):
    return json.dumps({
        "type": "codi.qr.payment_received",
        "amount": amount,
        "transactionId": tx,
        "numRef": num_ref,
    }).encode()


def run_all() -> int:
    results = []

    def check(name, cond, extra=""):
        results.append((name, bool(cond)))
        print(("PASS " if cond else "FAIL ") + name + (f"  -> {extra}" if (extra and not cond) else ""))

    with patch.object(main.mqtt_client, "connect"), \
         patch.object(main.mqtt_client, "loop_start"), \
         patch.object(main.mqtt_client, "loop_stop"), \
         patch.object(main.mqtt_client, "disconnect"), \
         patch.object(main.mqtt_client, "is_connected", return_value=True), \
         patch.object(main.mqtt_client, "publish", side_effect=fake_publish), \
         patch.object(main, "PEY_API_KEY", "sk_test_dummy"), \
         patch.object(main, "PEY_WEBHOOK_SECRET", SECRET), \
         patch.object(main, "ADMIN_PIN", PIN), \
         patch.object(main.httpx, "AsyncClient", side_effect=lambda *a, **k: pey_mock()):
        main._mqtt_connected_event.set()
        with TestClient(main.app) as c:
            # ---- /health
            r = c.get("/health")
            check("health 200 + payload exacto", r.status_code == 200 and r.json() == {
                "status": "ok", "service": "peypass-api", "mqtt_connected": True}, r.text)

            # ---- panel
            r = c.get("/")
            check("panel incluye campo PIN y X-Admin-Pin", r.status_code == 200 and 'id="admin-pin"' in r.text
                  and "X-Admin-Pin" in r.text and "Generando QR..." in r.text)

            # ---- generar-cobro: PIN
            r = c.post("/api/generar-cobro")
            check("cobro sin PIN -> 401", r.status_code == 401 and r.json() == {"detail": "No autorizado"}, r.text)
            r = c.post("/api/generar-cobro", headers={"X-Admin-Pin": "000000"})
            check("cobro PIN inválido -> 401", r.status_code == 401, r.text)

            main._ultimo_cobro_ts = None
            published.clear()
            r = c.post("/api/generar-cobro", headers={"X-Admin-Pin": PIN})
            data = r.json()
            num_ref = data.get("numRef")
            check("cobro PIN válido -> 200 qr_enviado_a_tft", r.status_code == 200 and data["status"] == "qr_enviado_a_tft", r.text)
            check("cobro registrado en cobros_activos", main.cobros_activos.get(num_ref, {}).get("status") == "COBRO_GENERADO")
            p = published[-1]
            check("MQTT NUEVO_QR con cmd_id(12), qos=1, retain=False, token",
                  p["qos"] == 1 and p["retain"] is False and len(p["payload"]["cmd_id"]) == 12
                  and p["payload"]["token"] == main.MQTT_SECRET_TOKEN and not p["payload"]["qr_data"].startswith("data:image/"), p)

            # ---- rate limit
            r = c.post("/api/generar-cobro", headers={"X-Admin-Pin": PIN})
            check("rate limit -> 429 con Retry-After", r.status_code == 429 and "retry-after" in r.headers, r.text)
            main._ultimo_cobro_ts = time.monotonic() - 3.1
            r = c.post("/api/generar-cobro", headers={"X-Admin-Pin": PIN})
            check("tras 3 s vuelve a permitir -> 200", r.status_code == 200, r.text)

            # ---- limpieza de cobros > 30 min
            main.cobros_activos["OLD01"] = {"numRef": "OLD01", "amount": 0.01, "created_at": time.time() - 31 * 60, "status": "COBRO_GENERADO"}
            main._ultimo_cobro_ts = None
            c.post("/api/generar-cobro", headers={"X-Admin-Pin": PIN})
            check("cobros > 30 min se purgan", "OLD01" not in main.cobros_activos)

            # ---- webhook firma
            body = webhook_body("TX-SIG-1", num_ref=num_ref)
            r = c.post("/webhook/pey", content=body, headers={"Content-Type": "application/json"})
            check("webhook sin firma -> 401", r.status_code == 401, r.text)
            r = c.post("/webhook/pey", content=body, headers={"webhook-signature": "v1=" + "0" * 64})
            check("webhook firma inválida -> 401", r.status_code == 401, r.text)
            tampered = webhook_body("TX-SIG-1", amount=999, num_ref=num_ref)
            r = c.post("/webhook/pey", content=tampered, headers={"webhook-signature": sign(body)})
            check("webhook cuerpo alterado -> 401", r.status_code == 401, r.text)

            published.clear()
            r = c.post("/webhook/pey", content=body, headers={"webhook-signature": "v1=" + sign(body)})
            d = r.json()
            check("webhook firma v1=<hex> válida -> torniquete_abierto", r.status_code == 200 and d["accion"] == "torniquete_abierto", r.text)
            check("estado numRef -> APERTURA_SOLICITADA", main.cobros_activos[num_ref]["status"] == "APERTURA_SOLICITADA"
                  and d["cobro_status"] == "APERTURA_SOLICITADA")
            pa = published[-1]["payload"]
            check("MQTT ABRIR mantiene estructura ESP32 + cmd_id",
                  pa["accion"] == "ABRIR" and pa["tx_id"] == "TX-SIG-1" and pa["monto"] == 0.01 and len(pa["cmd_id"]) == 12)

            # ---- duplicado
            published.clear()
            r = c.post("/webhook/pey", content=body, headers={"webhook-signature": sign(body)})
            check("webhook duplicado (firma <hex>) -> duplicado_ignorado sin publicar",
                  r.status_code == 200 and r.json()["accion"] == "duplicado_ignorado" and not published, r.text)

            # ---- formato t=<ts>,v1=<hex>
            body2 = webhook_body("TX-TS-1")
            ts = str(int(time.time()))
            r = c.post("/webhook/pey", content=body2, headers={"webhook-signature": f"t={ts},v1={sign(body2, ts)}"})
            check("webhook t=<ts>,v1=<hex> válido -> 200", r.status_code == 200 and r.json()["accion"] == "torniquete_abierto", r.text)
            old_ts = str(int(time.time()) - 3600)
            body3 = webhook_body("TX-TS-OLD")
            r = c.post("/webhook/pey", content=body3, headers={"webhook-signature": f"t={old_ts},v1={sign(body3, old_ts)}"})
            check("webhook timestamp vencido -> 401", r.status_code == 401, r.text)

            # ---- variantes de formato y headers (v1,<hex>, t=<ts>,v1,<hex>, sha256=<hex>, x-pey-signature, etc.)
            body_v1c = webhook_body("TX-V1-COMMA")
            r = c.post("/webhook/pey", content=body_v1c, headers={"X-Pey-Signature": f"v1,{sign(body_v1c)}"})
            check("webhook X-Pey-Signature con formato v1,<hex> -> 200",
                  r.status_code == 200 and r.json()["accion"] == "torniquete_abierto", r.text)

            body_tsv1c = webhook_body("TX-TS-V1-COMMA")
            r = c.post("/webhook/pey", content=body_tsv1c, headers={"x-webhook-signature": f"t={ts},v1,{sign(body_tsv1c, ts)}"})
            check("webhook x-webhook-signature con formato t=<ts>,v1,<hex> -> 200",
                  r.status_code == 200 and r.json()["accion"] == "torniquete_abierto", r.text)

            body_sha = webhook_body("TX-SHA256")
            r = c.post("/webhook/pey", content=body_sha, headers={"pey-signature": f"sha256={sign(body_sha)}"})
            check("webhook pey-signature con formato sha256=<hex> -> 200",
                  r.status_code == 200 and r.json()["accion"] == "torniquete_abierto", r.text)

            # ---- secreto con prefijo whsec_ firmado con la cadena sin prefijo
            raw_secret_no_prefix = SECRET.removeprefix("whsec_")
            body_whsec = webhook_body("TX-WHSEC-NOPREFIX")
            r = c.post("/webhook/pey", content=body_whsec,
                       headers={"x-pey-signature": f"v1,{sign(body_whsec, key=raw_secret_no_prefix)}"})
            check("webhook firmado con secreto sin prefijo whsec_ -> 200",
                  r.status_code == 200 and r.json()["accion"] == "torniquete_abierto", r.text)

            # ---- Standard Webhooks oficial (webhook-id, webhook-timestamp, whsec_<base64>, v1,<base64_44_chars>)
            raw_key_bytes = b"peypass_standard_webhooks_key_32"
            std_whsec = "whsec_" + base64.b64encode(raw_key_bytes).decode("ascii")
            msg_id = "msg_2p9Z8StandardWebhook01"
            msg_ts = str(int(time.time()))
            body_std = webhook_body("TX-STD-WEBHOOK-1")
            signed_content = f"{msg_id}.{msg_ts}.".encode("utf-8") + body_std
            sig_b64 = base64.b64encode(
                hmac.new(raw_key_bytes, signed_content, hashlib.sha256).digest()
            ).decode("utf-8")
            std_sig_header = f"v1,{sig_b64}"
            check("Standard Webhooks genera firma v1,<base64> de longitud 47", len(std_sig_header) == 47, len(std_sig_header))

            with patch.object(main, "PEY_WEBHOOK_SECRET", std_whsec):
                r_std = c.post(
                    "/webhook/pey",
                    content=body_std,
                    headers={
                        "Content-Type": "application/json",
                        "Webhook-Id": msg_id,
                        "Webhook-Timestamp": msg_ts,
                        "Webhook-Signature": f"v1,{"A" * 43}= {std_sig_header}",
                    },
                )
                check("Standard Webhooks (whsec_<b64> + webhook-id + webhook-timestamp + v1,<b64>) -> 200",
                      r_std.status_code == 200 and r_std.json()["accion"] == "torniquete_abierto", r_std.text)

                r_std_bad = c.post(
                    "/webhook/pey",
                    content=body_std,
                    headers={
                        "Content-Type": "application/json",
                        "webhook-id": msg_id,
                        "webhook-timestamp": msg_ts,
                        "webhook-signature": f"v1,{"B" * 43}=",
                    },
                )
                check("Standard Webhooks con firma Base64 inválida -> 401", r_std_bad.status_code == 401, r_std_bad.text)

            # ---- diagnóstico seguro en 401 (no expone secreto ni firma completa)
            bad_sig = "v1,deadbeef" + "a" * 56
            buf = io.StringIO()
            with redirect_stdout(buf):
                r_bad = c.post("/webhook/pey", content=body_whsec, headers={"X-Pey-Signature": bad_sig})
            diag_out = buf.getvalue()
            check("diagnóstico 401 registra header, len y prefijo sin exponer firma ni secreto",
                  r_bad.status_code == 401
                  and "header_firma=x-pey-signature" in diag_out
                  and f"len={len(bad_sig)}" in diag_out
                  and "prefix='v1,d'" in diag_out
                  and bad_sig not in diag_out
                  and SECRET not in diag_out
                  and raw_secret_no_prefix not in diag_out, diag_out)

            # ---- validaciones de payload
            for name, payload, code in [
                ("amount < 0.01 -> 422", {"type": "codi.qr.payment_received", "amount": 0.001, "transactionId": "TX-A"}, 422),
                ("amount no numérico -> 422", {"type": "codi.qr.payment_received", "amount": "abc", "transactionId": "TX-B"}, 422),
                ("amount booleano -> 422", {"type": "codi.qr.payment_received", "amount": True, "transactionId": "TX-C"}, 422),
                ("sin transactionId -> 422", {"type": "codi.qr.payment_received", "amount": 0.01}, 422),
            ]:
                b = json.dumps(payload).encode()
                r = c.post("/webhook/pey", content=b, headers={"webhook-signature": sign(b)})
                check(name, r.status_code == code, r.text)
            b = json.dumps({"type": "otro.evento"}).encode()
            r = c.post("/webhook/pey", content=b, headers={"webhook-signature": sign(b)})
            check("otro type -> 200 evento_ignorado", r.status_code == 200 and r.json()["accion"] == "evento_ignorado", r.text)

            # ---- idempotencia acotada a 500
            for i in range(600):
                main._registrar_pago(f"BULK-{i}")
            check("pagos_procesados acotado a 500", len(main.pagos_procesados) == 500 and "BULK-0" not in main.pagos_procesados)

            # ---- fallo MQTT libera el transactionId para reintento
            def failing_publish(*a, **k):
                info = MagicMock()
                info.rc = 4
                return info
            with patch.object(main.mqtt_client, "publish", side_effect=failing_publish):
                b = webhook_body("TX-FAIL")
                r = c.post("/webhook/pey", content=b, headers={"webhook-signature": sign(b)})
            check("MQTT caído -> 503 y transactionId liberado", r.status_code == 503 and "TX-FAIL" not in main.pagos_procesados, r.text)

            # ---- simulación desde panel
            r = c.post("/api/simular-pago", json={"transactionId": "SIM-1"})
            check("simular sin PIN -> 401", r.status_code == 401, r.text)
            r = c.post("/api/simular-pago", json={"transactionId": "SIM-1"}, headers={"X-Admin-Pin": PIN})
            check("simular con PIN -> torniquete_abierto", r.status_code == 200 and r.json()["accion"] == "torniquete_abierto", r.text)

        # ---- simulación bloqueada si hay firma pero no PIN
        with patch.object(main, "ADMIN_PIN", ""):
            with TestClient(main.app) as c:
                r = c.post("/api/simular-pago", json={})
                check("simular con firma activa y sin ADMIN_PIN -> 403", r.status_code == 403, r.text)

    # ---- modo local: sin PIN ni secreto
    with patch.object(main.mqtt_client, "connect"), \
         patch.object(main.mqtt_client, "loop_start"), \
         patch.object(main.mqtt_client, "loop_stop"), \
         patch.object(main.mqtt_client, "disconnect"), \
         patch.object(main.mqtt_client, "is_connected", return_value=True), \
         patch.object(main.mqtt_client, "publish", side_effect=fake_publish), \
         patch.object(main, "PEY_WEBHOOK_SECRET", ""), \
         patch.object(main, "ADMIN_PIN", ""):
        with TestClient(main.app) as c:
            b = webhook_body("TX-LOCAL")
            r = c.post("/webhook/pey", content=b, headers={"Content-Type": "application/json"})
            check("modo local sin secreto: webhook sin firma -> 200", r.status_code == 200, r.text)

    # ---- logs no exponen el token MQTT
    src = Path(main.__file__).read_text(encoding="utf-8")
    check("log de publish redacta token", '"token": "***"' in src)

    failed = [n for n, ok in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} pruebas OK")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(run_all())
