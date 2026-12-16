# peypass · Acceso Físico Automatizado Pay-to-Enter con CoDi y Pey

<p align="center">
  <img src="static/logo-full-light.svg" alt="peypass" width="280">
</p>

<p align="center">
  <strong>Hackatón México 2026</strong> · Infraestructura Fintech + IoT para microcobros presenciales sin comisión<br>
  <a href="https://youtu.be/lcoNMv_6Wts">Video Demo (01:59)</a> ·
  <a href="https://peypass.onrender.com">Panel en Producción</a> ·
  <a href="firmware/README.md">Documentación de Firmware ESP32</a>
</p>

**PeyPass** es una plataforma IoT + Fintech de acceso físico automatizado (*Pay-to-Enter*) desarrollada para el **Hackatón México 2026**. Permite cobrar tarifas de acceso y microtransacciones presenciales sin comisiones (**0% comisión · liquidación inmediata 24/7 vía CoDi / Banxico**) integrando la API y Webhooks firmados de **Pey** con un torniquete físico gobernado por un **ESP32-32U** (pantalla TFT con QR dinámico, servomotor de barrera y alerta sonora buzzer) a través de **MQTT**.

* **Problema que resuelve:** En accesos de bajo monto (sanitarios públicos, estacionamientos, transporte local, torniquetes de recintos), las terminales bancarias tradicionales cobran comisiones fijas + porcentaje que absorben gran parte del ingreso, mientras que el manejo de efectivo genera fugas, costos de recolección y fricción por falta de cambio.
* **Propuesta de valor:** Sustituir monederos mecánicos y TPV costosas por un nodo IoT de bajo costo conectado a **Pey + CoDi**, donde cada acceso genera un QR único en pantalla TFT y libera la barrera física en segundos tras validar criptográficamente la liquidación interbancaria.
* **Hardware de referencia:** módulo **ESP32-32U** (ESP32-WROOM-32U, antena externa, pantalla TFT SPI 3.5" ILI9488, servomotor SG90 y buzzer activo — ver pinout y sketch en [`firmware/README.md`](firmware/README.md)).

---

## Demostración en Producción

[![Ver Demo de PeyPass en Producción](./assets/peypass-demo.jpg)](https://youtu.be/lcoNMv_6Wts)

> **Video Demo (01:59 min):** [Ver demostración completa de extremo a extremo en YouTube](https://youtu.be/lcoNMv_6Wts) — Incluye problemática, arquitectura, generación de QR CoDi desde el panel web, pago real de `$0.01 MXN` desde app bancaria, validación criptográfica `HMAC-SHA256` (`200 OK`) en Render y apertura física del torniquete.

* **Aplicación en producción:** [https://peypass.onrender.com](https://peypass.onrender.com)
* **Nota para evaluación del Jurado:** La emisión de cobros en el panel web está protegida con `ADMIN_PIN` de operador para evitar la generación no autorizada de códigos QR productivos. El flujo completo de extremo a extremo con pago real está documentado en el video demo.

---

## Arquitectura del Sistema

```mermaid
sequenceDiagram
    autonumber
    participant Web as Panel Web (PIN)
    participant API as FastAPI Backend
    participant Pey as API Pey / CoDi
    participant MQTT as Broker MQTT (QoS 1)
    participant IoT as ESP32-32U (TFT + Servo)

    rect rgba(56, 189, 248, 0.12)
        Note over Web,IoT: Fase 1 · Generación de Cobro CoDi
        Web->>API: POST /api/generar-cobro (X-Admin-Pin)
        API->>Pey: POST /codi/qr ($0.01 MXN)
        Pey-->>API: JSON (qrString + numRef + codiQrId)
        API->>API: Registra cobro pendiente (TTL 15 min)
        API->>MQTT: Publish NUEVO_QR (qr_data + token)
        MQTT->>IoT: Entrega mensaje QoS 1
        IoT->>IoT: Renderiza QR nativo en TFT + 1 pitido
    end

    rect rgba(0, 200, 117, 0.12)
        Note over Web,IoT: Fase 2 · Pago Bancario y Apertura Física
        Note over IoT: Cliente escanea QR en TFT<br/>y paga en su App Bancaria
        Pey->>API: POST /webhook/pey (Standard Webhooks HMAC-SHA256)
        API->>API: Valida firma, ventana ±300s y consume numRef
        API->>MQTT: Publish ABRIR (tx_id, monto, cmd_id)
        MQTT->>IoT: Entrega orden autenticada
        IoT->>IoT: Pantalla verde + Buzzer + Servo 90° (4s)
    end
```

### Componentes principales
- **Backend & Panel Web (`main.py`):** Servicio asíncrono en **FastAPI** con `lifespan`, reconexión automática MQTT y extracción recursiva del payload CoDi (filtrando imágenes `data:image/` Base64 para proteger el buffer del microcontrolador).
- **Seguridad:** arranque seguro en producción, `ADMIN_PIN` con bloqueo por intentos fallidos, rate limit de 3 s, webhooks **Standard Webhooks** estrictos (`HMAC-SHA256`), validación con **Pydantic** (`Decimal`), límite de 64 KB, vínculo atómico *un pago = un QR* y logs/respuestas sanitizados (sin `clabe`, `bankCode` ni `metadata`).
- **Identidad Visual (`static/` y `assets/`):** Activos vectoriales SVG (`favicon.svg`, `logo-full-dark.svg`, `logo-full-light.svg`) servidos desde `/static` y miniatura oficial del demo en `assets/peypass-demo.jpg`.
- **Hardware IoT (`firmware/` · ESP32-32U):** Suscrito al tópico MQTT con QoS 1, validación de token compartido e idempotencia por `cmd_id` / `tx_id` para renderizar el QR CoDi de forma nativa en pantalla TFT y accionar el servomotor y buzzer al recibir la orden `ABRIR`.

---

## Estructura del Proyecto

```text
pey/
├── assets/
│   └── peypass-demo.jpg     # Miniatura oficial del video demo en producción
├── firmware/
│   ├── peypass_esp32.ino    # Sketch C++ para ESP32-WROOM-32U (TFT + Servo + Buzzer)
│   ├── secrets.example.h    # Plantilla sin credenciales reales (copiar a secrets.h)
│   └── README.md            # Pinout, librerías y configuración de TFT_eSPI
├── static/
│   ├── favicon.svg          # Isotipo vectorial (squircle oscuro)
│   ├── logo-full-dark.svg   # Imagotipo horizontal para interfaz oscura
│   └── logo-full-light.svg  # Imagotipo horizontal para fondo claro / docs
├── .env.example             # Plantilla segura de variables de entorno
├── .gitignore               # Reglas de exclusión para Git
├── main.py                  # Aplicación FastAPI + Cliente MQTT + UI Web
├── Procfile                 # Comando de arranque (Railway / Heroku-style)
├── README.md                # Documentación principal del proyecto
├── requirements.txt         # Dependencias de producción
└── test_security.py         # Suite de pruebas de seguridad (74 verificaciones)
```

---

## Variables de Entorno

Copia `.env.example` o exporta estas variables en tu entorno local o en el panel de Render/Railway (**nunca subas llaves reales al repositorio**):

| Variable | Producción | Descripción |
| :--- | :---: | :--- |
| `ENV` | Recomendada | `production` activa el arranque estricto. En Render, `RENDER=true` ya lo activa automáticamente. |
| `PEY_API_KEY` | Sí | Llave secreta de API de Pey (`Bearer`) para generar cobros en `https://api.pey.mx/codi/qr`. |
| `PEY_WEBHOOK_SECRET` | **Obligatoria** | Secreto Standard Webhooks de Pey (`whsec_<base64>`). Valida `webhook-id`, `webhook-timestamp` (±300 s) y `webhook-signature` (`v1,<base64>`). |
| `ADMIN_PIN` | **Obligatoria** | PIN de operador exigido en `X-Admin-Pin`. Tras 5 fallos por IP se bloquea temporalmente (HTTP 429). Vacío solo se tolera en local. |
| `MQTT_SECRET_TOKEN` | **Obligatoria** | Token compartido con el firmware del ESP32. **No tiene valor por defecto**; debe coincidir con el del firmware. |
| `ENABLE_SIMULATION` | Opcional | Habilita `POST /api/simular-pago` y su botón. Por defecto `true` en local y `false` en producción (la ruta responde `404`). |

> Si `ENV=production` (o `RENDER=true`) y falta `PEY_WEBHOOK_SECRET`, `ADMIN_PIN` o `MQTT_SECRET_TOKEN`, **la aplicación no arranca**.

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
   $env:PEY_WEBHOOK_SECRET="whsec_tu_secreto_base64_aqui"
   $env:ADMIN_PIN="REEMPLAZA_CON_TU_PIN_SEGURO"
   $env:MQTT_SECRET_TOKEN="REEMPLAZA_CON_UN_TOKEN_LARGO_Y_ALEATORIO"
   ```

   ```bash
   # Linux / macOS
   export PEY_API_KEY="sk_live_tu_llave_aqui"
   export PEY_WEBHOOK_SECRET="whsec_tu_secreto_base64_aqui"
   export ADMIN_PIN="REEMPLAZA_CON_TU_PIN_SEGURO"
   export MQTT_SECRET_TOKEN="REEMPLAZA_CON_UN_TOKEN_LARGO_Y_ALEATORIO"
   ```

4. **Iniciar el servidor:**

   ```bash
   uvicorn main:app --host 0.0.0.0 --port 8000 --reload
   ```

5. Abrir `http://localhost:8000`, escribir el PIN de operador (solo se conserva en memoria de la pestaña) y operar la terminal.

6. **Ejecutar la suite de pruebas de seguridad (74 comprobaciones):**

   ```bash
   python -B test_security.py
   ```

---

## Endpoints Disponibles

| Método | Ruta | Descripción |
| :--- | :--- | :--- |
| `GET` | `/` | Panel web de la terminal **peypass** y consola de telemetría. |
| `GET` | `/health` | Health check ligero (`status`, `service`, `mqtt_connected`). |
| `POST` | `/api/generar-cobro` | Requiere `X-Admin-Pin` (si hay `ADMIN_PIN`) y respeta un rate limit de 3 s. Crea el cobro en Pey (`$0.01 MXN`), lo registra como pendiente (TTL 15 min) y publica el QR al TFT por MQTT (`qos=1`, `retain=False`, `cmd_id`). |
| `POST` | `/webhook/pey` | Con `PEY_WEBHOOK_SECRET`, exige Standard Webhooks (`webhook-id`, `webhook-timestamp` entero ±300 s, `webhook-signature` `v1,<base64>`). Valida el JSON con Pydantic (máx. 64 KB), exige un cobro pendiente vigente (`codiQrId`/`numRef` + monto), lo consume de forma atómica y deduplica por `transactionId` y `webhook-id`. |
| `POST` | `/api/simular-pago` | Solo si `ENABLE_SIMULATION=true` (si no, `404`). Requiere `X-Admin-Pin` y un cobro pendiente; sigue la misma ruta de procesamiento que el webhook real. |

Las respuestas de pago devuelven `orden_enviada_esp32`: significa que **la orden se publicó en el broker MQTT**, no que la barrera se haya abierto (ver *Alcance de la telemetría*).

---

## Alcance de la telemetría

El panel y las respuestas JSON distinguen dos cosas que hoy **no** son equivalentes:

| Dato | Qué confirma | Qué NO confirma |
| :--- | :--- | :--- |
| `mqtt_rc = 0` / `accion = orden_enviada_esp32` | El broker MQTT aceptó la orden (PUBACK de QoS 1). | Que el ESP32 la haya recibido, validado su token ni movido el servo. |
| Acuse físico (ACK) | — | **No está implementado todavía**: el firmware no responde por MQTT. |

Mientras no exista el tópico de acuse, el estado verde del panel significa *"pago confirmado y orden enviada"*, no *"barrera abierta"*.

---

## Despliegue en Render

- **URL productiva:** [https://peypass.onrender.com](https://peypass.onrender.com)
- **Build Command:** `pip install -r requirements.txt`
- **Start Command (real en Render):** `uvicorn main:app --host 0.0.0.0 --port $PORT`
  (Render define `PORT` automáticamente; el `Procfile` con `${PORT:-8000}` aplica a Railway y plataformas estilo Heroku, Render usa el *Start Command* del panel.)
- **Health Check Path:** `/health`
- **Environment Variables:** `PEY_API_KEY`, `PEY_WEBHOOK_SECRET`, `ADMIN_PIN`, `MQTT_SECRET_TOKEN` (y opcionalmente `ENV=production`; `RENDER=true` ya existe). Deja `ENABLE_SIMULATION` sin definir o en `false`.
- **Webhook en Pey:** `https://peypass.onrender.com/webhook/pey` configurado en el dashboard de Pey.

> El estado de cobros y pagos vive en memoria: ejecuta **una sola instancia/worker** y ten en cuenta que un reinicio descarta los cobros pendientes.

---

## Roadmap a Producción

- [ ] **MQTT con TLS (puerto 8883):** migrar del broker público `broker.hivemq.com:1883` (sin cifrado) a un broker privado con TLS y credenciales por dispositivo; el ESP32 deberá validar el certificado del broker.
- [ ] **Persistencia en PostgreSQL / Redis:** guardar cobros pendientes, `transactionId` y `webhook-id` procesados para sobrevivir reinicios y permitir varias instancias (hoy son estructuras en memoria).
- [ ] **Tópico de acuse (ACK) del ESP32:** que el firmware publique p. ej. `.../torniquete_01/ack` con el `cmd_id` recibido y el resultado del servo, para distinguir *orden enviada* de *barrera abierta* y reintentar órdenes sin acuse.
- [ ] **Rotación de secretos:** rotar `MQTT_SECRET_TOKEN` y actualizar el firmware (`secrets.h`, ignorado por Git) sin recompilar el código del backend.
- [ ] **Identificación de cliente tras proxy:** el bloqueo de `ADMIN_PIN` usa la IP vista por la aplicación; detrás del proxy de Render conviene validar la cabecera `X-Forwarded-For` de forma segura.
