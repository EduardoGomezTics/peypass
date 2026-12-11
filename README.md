# peypass · Acceso Físico Automatizado Pay-to-Enter con CoDi y Pey

<p align="center">
  <img src="static/logo-full-light.svg" alt="peypass" width="280">
</p>

**PeyPass** es una plataforma IoT + Fintech de acceso físico automatizado (*Pay-to-Enter*) desarrollada para el **Hackatón México 2026**. Permite cobrar tarifas de acceso sin comisiones (**0% comisión · liquidación inmediata vía CoDi / Banxico**) integrando la API y Webhooks de **Pey** con un torniquete físico gobernado por un **ESP32** (pantalla TFT con QR dinámico, servomotor de barrera y alerta sonora buzzer) a través de **MQTT**.

---

## Arquitectura del Sistema

```mermaid
sequenceDiagram
    actor Usuario
    participant Panel as Panel Web / Terminal
    participant API as FastAPI (peypass-api)
    participant Pey as API & Webhooks Pey (CoDi)
    participant MQTT as Broker MQTT (QoS 1)
    participant ESP32 as ESP32 (TFT + Servo + Buzzer)

    Panel->>API: POST /api/generar-cobro
    API->>Pey: POST https://api.pey.mx/codi/qr ($0.01 MXN)
    Pey-->>API: JSON con cadena CoDi QR
    API->>MQTT: Publish NUEVO_QR (qr_data)
    MQTT-->>ESP32: Renderiza QR dinámico en pantalla TFT
    Usuario->>ESP32: Escanea QR CoDi con su app bancaria
    Pey->>API: POST /webhook/pey (codi.qr.payment_received)
    API->>MQTT: Publish ABRIR (tx_id, monto)
    MQTT-->>ESP32: Pantalla verde + Buzzer + Apertura de Servo
```

### Componentes principales
- **Backend & Panel Web (`main.py`):** Servicio asíncrono en **FastAPI** con gestión moderna de ciclo de vida (`lifespan`), reconexión automática MQTT, extracción recursiva de payloads CoDi (filtrando imágenes `data:image/` Base64 para proteger el buffer del microcontrolador), protección por `ADMIN_PIN` (`X-Admin-Pin`), rate limiting, validación criptográfica HMAC-SHA256 de webhooks (`webhook-signature`), control de idempotencia acotado y panel de control con telemetría en tiempo real.
- **Identidad Visual (`static/`):** Activos vectoriales SVG optimizados (`favicon.svg`, `logo-full-dark.svg`, `logo-full-light.svg`) servidos desde `/static`.
- **Hardware IoT (ESP32):** Suscrito al tópico MQTT con QoS 1 para renderizar el código QR CoDi en pantalla TFT y accionar el servomotor y buzzer al confirmar la liquidación.

---

## Estructura del Proyecto

```text
pey/
├── static/
│   ├── favicon.svg          # Isotipo vectorial (squircle oscuro)
│   ├── logo-full-dark.svg   # Imagotipo horizontal para interfaz oscura
│   └── logo-full-light.svg  # Imagotipo horizontal para fondo claro / docs
├── .env.example             # Plantilla segura de variables de entorno
├── .gitignore               # Reglas de exclusión para Git
├── main.py                  # Aplicación FastAPI + Cliente MQTT + UI Web
├── Procfile                 # Comando de arranque para Render / Railway
├── README.md                # Documentación del proyecto
├── requirements.txt         # Dependencias de producción
└── test_security.py         # Suite de pruebas unitarias de seguridad P0/P1
```

---

## Variables de Entorno

Copia `.env.example` o exporta las siguientes variables en tu entorno local o panel de Render/Railway (nunca subas llaves reales al repositorio):

| Variable | Requerida | Descripción |
| :--- | :---: | :--- |
| `PEY_API_KEY` | Sí | Llave secreta de API de Pey (`Bearer`) para generar cobros CoDi en `https://api.pey.mx/codi/qr`. |
| `PEY_WEBHOOK_SECRET` | Recomendada (Prod) | Secreto para validar la firma HMAC-SHA256 (`webhook-signature`) en `POST /webhook/pey`. |
| `ADMIN_PIN` | Recomendada (Prod) | PIN de operador exigido en el header `X-Admin-Pin` para `POST /api/generar-cobro` y `POST /api/simular-pago` (vacío en local = sin PIN). |
| `MQTT_SECRET_TOKEN` | Recomendada (Prod) | Token compartido incluido en cada comando JSON hacia el firmware del ESP32 por MQTT. |

---

## Ejecución Local

1. **Crear y activar entorno virtual:**

   ```powershell
   # Windows (PowerShell)
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   ```

   ```bash
   # Linux / macOS
   python3 -m venv .venv
   source .venv/bin/activate
   ```

2. **Instalar dependencias:**

   ```bash
   pip install -r requirements.txt
   ```

3. **Configurar credenciales en la sesión:**

   ```powershell
   # Windows (PowerShell)
   $env:PEY_API_KEY="sk_live_tu_llave_aqui"
   $env:PEY_WEBHOOK_SECRET="whsec_tu_secreto_aqui"
   $env:ADMIN_PIN="482913"
   $env:MQTT_SECRET_TOKEN="tu_token_mqtt_esp32"
   ```

   ```bash
   # Linux / macOS
   export PEY_API_KEY="sk_live_tu_llave_aqui"
   export PEY_WEBHOOK_SECRET="whsec_tu_secreto_aqui"
   export ADMIN_PIN="482913"
   export MQTT_SECRET_TOKEN="tu_token_mqtt_esp32"
   ```

4. **Iniciar el servidor:**

   ```bash
   uvicorn main:app --host 0.0.0.0 --port 8000 --reload
   ```

5. Abrir `http://localhost:8000` en el navegador para operar la terminal y monitorear la telemetría JSON.

---

## Endpoints Disponibles

| Método | Ruta | Descripción |
| :--- | :--- | :--- |
| `GET` | `/` | Panel web interactivo de terminal **peypass** (con soporte de `ADMIN_PIN` en `localStorage`) y consola de telemetría. |
| `GET` | `/health` | Health check ligero para Render / Railway (`status`, `service`, `mqtt_connected`). |
| `POST` | `/api/generar-cobro` | Protegido por `X-Admin-Pin` (si `ADMIN_PIN` está activo) y rate limit (3 s). Genera un cobro CoDi en Pey (`$0.01 MXN`) y publica la cadena QR al TFT del ESP32 por MQTT (`qos=1`, `retain=False`, `cmd_id`). |
| `POST` | `/webhook/pey` | Valida firma HMAC-SHA256 (`webhook-signature`), verifica monto e idempotencia (`codi.qr.payment_received`) y acciona la apertura física del torniquete. |
| `POST` | `/api/simular-pago` | Endpoint de prueba desde el panel protegido por `X-Admin-Pin` para simular un evento de pago confirmado y disparar la orden `ABRIR` sin exponer `PEY_WEBHOOK_SECRET` en el navegador. |

---

## Despliegue en Render / Railway

- **Build Command:** `pip install -r requirements.txt`
- **Start Command:** `uvicorn main:app --host 0.0.0.0 --port ${PORT:-8000}` (incluido automáticamente en `Procfile`)
- **Health Check Path:** `/health`
- **Environment Variables:** Configurar `PEY_API_KEY`, `PEY_WEBHOOK_SECRET`, `ADMIN_PIN` y `MQTT_SECRET_TOKEN` en el panel del proveedor cloud.
