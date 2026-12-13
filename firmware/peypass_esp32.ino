#include <WiFi.h>
#include <PubSubClient.h>
#include <SPI.h>
#include <TFT_eSPI.h>
#include <ESP32Servo.h>
#include <qrcode.h>
#include "secrets.h"

// ================= PINES DEL PROTOTIPO =================
#define TFT_BL_PIN 21   // Backlight TFT (derecha)
#define SERVO_PIN  13   // Señal PWM servo SG90 (izquierda)
#define BUZZER_PIN 14   // Buzzer activo (izquierda)

// ================= PALETA DE MARCA PEYPASS (RGB565) =================
#define COLOR_BG_DARK   0x0863  // Fondo oscuro marino
#define COLOR_HEADER    0x08A5  // Barra superior
#define COLOR_MINT      0x0733  // Verde menta PeyPass
#define COLOR_CYAN_TECH 0x06BF  // Acento cian tecnológico

TFT_eSPI tft = TFT_eSPI();
Servo torniqueteServo;
WiFiClient espClient;
PubSubClient client(espClient);

// Estado operativo y control anti-duplicados (idempotencia)
String qrActual = "https://hackatonmexico.com";
String ultimoCmdId = "";
String ultimoTxId = "";
bool barreraAbierta = false;

void sonarBuzzer(int repeticiones, int duracionMs) {
  for (int i = 0; i < repeticiones; i++) {
    digitalWrite(BUZZER_PIN, HIGH);
    delay(duracionMs);
    digitalWrite(BUZZER_PIN, LOW);
    if (i < repeticiones - 1) {
      delay(80);
    }
  }
}

// Callback nativo de ESP32 para renderizar el QR en la pantalla TFT
void callbackDibujarQR(esp_qrcode_handle_t qrcode) {
  int modulos = esp_qrcode_get_size(qrcode);
  int cajaX = 25;
  int cajaY = 68;
  int cajaLado = 184;

  // Fondo blanco con margen de lectura (Quiet Zone)
  tft.fillRoundRect(cajaX, cajaY, cajaLado, cajaLado, 8, TFT_WHITE);

  // Escala automática para centrar versiones de QR densas dentro de 164x164 px
  int escala = 164 / modulos;
  if (escala < 2) escala = 2;

  int tamanoTotal = modulos * escala;
  int offsetX = cajaX + (cajaLado - tamanoTotal) / 2;
  int offsetY = cajaY + (cajaLado - tamanoTotal) / 2;

  for (int fila = 0; fila < modulos; fila++) {
    for (int col = 0; col < modulos; col++) {
      if (esp_qrcode_get_module(qrcode, col, fila)) {
        tft.fillRect(offsetX + (col * escala), offsetY + (fila * escala), escala, escala, TFT_BLACK);
      }
    }
  }
}

void dibujarQRReal(const char* texto) {
  esp_qrcode_config_t cfg = ESP_QRCODE_CONFIG_DEFAULT();
  cfg.display_func = callbackDibujarQR;
  cfg.max_qrcode_version = 15;
  cfg.qrcode_ecc_level = ESP_QRCODE_ECC_LOW;
  esp_qrcode_generate(&cfg, texto);
}

void mostrarPantallaCobro() {
  tft.fillScreen(COLOR_BG_DARK);

  // Encabezado institucional
  tft.fillRect(0, 0, tft.width(), 48, COLOR_HEADER);
  tft.drawFastHLine(0, 48, tft.width(), COLOR_MINT);
  tft.setTextDatum(MC_DATUM);
  tft.setTextColor(TFT_WHITE, COLOR_HEADER);
  tft.drawString("peypass  |  Acceso Express CoDi", tft.width() / 2, 24, 4);

  // Código QR escaneable a la izquierda
  dibujarQRReal(qrActual.c_str());

  // Panel de tarifa a la derecha
  int panelX = 345;
  tft.setTextColor(COLOR_CYAN_TECH, COLOR_BG_DARK);
  tft.drawString("PASE EXPRESS", panelX, 95, 4);

  tft.setTextColor(COLOR_MINT, COLOR_BG_DARK);
  tft.setTextSize(2);
  tft.drawString("$0.01", panelX, 150, 4);
  tft.setTextSize(1);

  tft.setTextColor(TFT_WHITE, COLOR_BG_DARK);
  tft.drawString("MXN - 0% Comision", panelX, 195, 2);

  tft.fillRoundRect(235, 222, 220, 38, 8, COLOR_MINT);
  tft.setTextColor(COLOR_BG_DARK, COLOR_MINT);
  tft.drawString("ESCANEA CON TU BANCO", panelX, 241, 2);

  tft.setTextColor(TFT_LIGHTGREY, COLOR_BG_DARK);
  tft.drawString("Sistema en linea - Esperando pago...", tft.width() / 2, 298, 2);
}

void ejecutarApertura() {
  barreraAbierta = true;

  // 1. Pantalla verde de acceso concedido
  tft.fillScreen(0x03E0);
  tft.drawRoundRect(12, 12, tft.width() - 24, tft.height() - 24, 16, TFT_WHITE);
  tft.setTextDatum(MC_DATUM);
  tft.setTextColor(TFT_WHITE, 0x03E0);
  tft.setTextSize(2);
  tft.drawString("PAGO RECIBIDO", tft.width() / 2, 110, 4);
  tft.drawString("PASE ADELANTE", tft.width() / 2, 180, 4);
  tft.setTextSize(1);
  tft.drawString("Cerrando barrera en 4 segundos...", tft.width() / 2, 255, 2);

  // 2. Confirmación sonora y apertura de barrera
  sonarBuzzer(2, 120);
  torniqueteServo.write(90);

  // 3. Espera de 4 segundos manteniendo activa la sesión MQTT
  unsigned long inicio = millis();
  while (millis() - inicio < 4000) {
    client.loop();
    delay(20);
  }

  // 4. Cierre de barrera y regreso a pantalla de cobro
  torniqueteServo.write(0);
  barreraAbierta = false;
  sonarBuzzer(1, 80);
  mostrarPantallaCobro();
}

// Extrae cualquier valor string de un JSON plano o con comillas internas escapadas (\")
String extraerCampoJson(const String& msg, const String& clave) {
  String patron = "\"" + clave + "\"";
  int keyIdx = msg.indexOf(patron);
  if (keyIdx == -1) return "";

  int colonIdx = msg.indexOf(':', keyIdx + patron.length());
  if (colonIdx == -1) return "";

  unsigned int pos = colonIdx + 1;
  while (pos < msg.length() && (msg.charAt(pos) == ' ' || msg.charAt(pos) == '\t')) {
    pos++;
  }
  if (pos >= msg.length() || msg.charAt(pos) != '"') return "";

  String result = "";
  result.reserve(msg.length() - pos);

  for (unsigned int i = pos + 1; i < msg.length(); i++) {
    char c = msg.charAt(i);
    if (c == '\\' && i + 1 < msg.length()) {
      char next = msg.charAt(i + 1);
      if (next == '"' || next == '\\' || next == '/') {
        result += next;
        i++;
        continue;
      }
    }
    if (c == '"') {
      break;
    }
    result += c;
  }
  return result;
}

void callback(char* topic, byte* payload, unsigned int length) {
  String mensaje = "";
  mensaje.reserve(length + 1);
  for (unsigned int i = 0; i < length; i++) {
    mensaje += (char)payload[i];
  }
  Serial.println("MQTT recibido (" + String(length) + " B): " + mensaje);

  // 1. Validación estricta del token de seguridad
  String tokenRecibido = extraerCampoJson(mensaje, "token");
  if (tokenRecibido.length() == 0 || tokenRecibido != String(SECRET_TOKEN)) {
    Serial.println("[SEGURIDAD] Token invalido o ausente: comando rechazado.");
    return;
  }

  // 2. Prevención contra repetición (replay / QoS 1 duplicado) por cmd_id
  String cmdId = extraerCampoJson(mensaje, "cmd_id");
  if (cmdId.length() > 0 && cmdId == ultimoCmdId) {
    Serial.println("[IDEMPOTENCIA] Comando duplicado ignorado: " + cmdId);
    return;
  }
  if (cmdId.length() > 0) {
    ultimoCmdId = cmdId;
  }

  // 3. Despacho de acción
  String accion = extraerCampoJson(mensaje, "accion");

  if (accion == "ABRIR") {
    String txId = extraerCampoJson(mensaje, "tx_id");
    if (txId.length() > 0 && txId == ultimoTxId) {
      Serial.println("[IDEMPOTENCIA] Transaccion duplicada ignorada: " + txId);
      return;
    }
    if (barreraAbierta) {
      Serial.println("[AVISO] Barrera ya en ciclo de apertura.");
      return;
    }

    if (txId.length() > 0) {
      ultimoTxId = txId;
    }
    Serial.println(">>> PAGO VALIDADO (" + txId + "): ABRIENDO ACCESO <<<");
    ejecutarApertura();
  } 
  else if (accion == "NUEVO_QR") {
    String nuevoQr = extraerCampoJson(mensaje, "qr_data");
    if (nuevoQr.length() > 10) {
      qrActual = nuevoQr;
      Serial.println("Nuevo QR cargado (" + String(qrActual.length()) + " chars): " + qrActual);
      mostrarPantallaCobro();
      sonarBuzzer(1, 60);
    } else {
      Serial.println("[ERROR] qr_data vacio o demasiado corto.");
    }
  }
}

void reconectarMQTT() {
  while (!client.connected()) {
    Serial.print("Conectando a MQTT...");
    String clientId = "ESP32-PeyPass-" + String(random(0xffff), HEX);
    if (client.connect(clientId.c_str())) {
      Serial.println("Conectado!");
      client.subscribe(MQTT_TOPIC, 1);
    } else {
      Serial.print("Error rc=");
      Serial.println(client.state());
      delay(2000);
    }
  }
}

void setup() {
  Serial.begin(115200);

  // Configurar buzzer en apagado
  pinMode(BUZZER_PIN, OUTPUT);
  digitalWrite(BUZZER_PIN, LOW);

  // Asegurar servomotor SG90 en posición cerrada (0°) desde el arranque
  ESP32PWM::allocateTimer(0);
  torniqueteServo.setPeriodHertz(50);
  torniqueteServo.attach(SERVO_PIN, 500, 2400);
  torniqueteServo.write(0);
  barreraAbierta = false;

  // Encender retroiluminación e inicializar pantalla TFT
  pinMode(TFT_BL_PIN, OUTPUT);
  digitalWrite(TFT_BL_PIN, HIGH);
  tft.init();
  tft.setRotation(1); // Horizontal 480x320

  tft.fillScreen(COLOR_BG_DARK);
  tft.setTextDatum(MC_DATUM);
  tft.setTextColor(COLOR_MINT, COLOR_BG_DARK);
  tft.drawString("Conectando Wi-Fi...", tft.width() / 2, tft.height() / 2, 4);

  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  WiFi.setSleep(false);

  while (WiFi.status() != WL_CONNECTED) {
    delay(400);
    Serial.print(".");
  }
  Serial.println("\nWi-Fi OK. IP: " + WiFi.localIP().toString());

  client.setServer(MQTT_SERVER, MQTT_PORT);
  client.setCallback(callback);
  client.setBufferSize(2048);
  client.setKeepAlive(30);
  reconectarMQTT();

  sonarBuzzer(2, 70);
  mostrarPantallaCobro();
}

void loop() {
  if (!client.connected()) {
    reconectarMQTT();
  }
  client.loop();
}