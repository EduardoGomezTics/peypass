# Firmware ESP32-WROOM-32U — PeyPass

Firmware en C++ (Arduino IDE) para el nodo físico de cobro y control de acceso de PeyPass. Recibe códigos QR CoDi y órdenes de apertura vía MQTT, renderiza el QR de forma nativa en una pantalla TFT SPI de 3.5" y acciona la barrera electromecánica.

## Hardware utilizado
- **Microcontrolador:** ESP32-WROOM-32U (38 pines)
- **Pantalla:** TFT SPI 3.5" controlador ILI9488 (480x320)
- **Actuadores:** Servomotor SG90 (barrera) y buzzer activo (confirmación sonora)
- **Alimentación:** Bus de 5V para `TFT VCC` y `Servo VCC`; lógica SPI, backlight y buzzer a 3.3V

## Mapa de conexiones

| Componente / Pin | Pin en ESP32-32U | Función |
| :--- | :--- | :--- |
| TFT `VCC` | `5V / VIN` | Alimentación de pantalla (5V) |
| TFT `GND` | `GND` | Tierra común |
| TFT `CS` | `GPIO 5` | SPI Chip Select |
| TFT `RESET` | `GPIO 16` | Reset de pantalla |
| TFT `DC/RS` | `GPIO 17` | Data / Command |
| TFT `SDI (MOSI)` | `GPIO 23` | Datos SPI |
| TFT `SCK` | `GPIO 18` | Reloj SPI |
| TFT `LED (BL)` | `GPIO 21` | Control de retroiluminación |
| Servo SG90 (`VCC` / `GND` / `Señal`) | `5V` / `GND` / `GPIO 13` | Señal PWM 50 Hz (0° cerrado, 90° abierto) |
| Buzzer activo (`+` / `-`) | `GPIO 14` / `GND` | Confirmación auditiva |

## Dependencias y configuración
1. Placa en Arduino IDE: `esp32` by Espressif Systems (v3.x).
2. Librerías requeridas: `PubSubClient`, `TFT_eSPI`, `ESP32Servo` y librería nativa `qrcode.h` del core ESP32.
3. Copia `secrets.example.h` como `secrets.h` y llena tus credenciales locales.
4. En `Arduino/libraries/TFT_eSPI/User_Setup.h`, deja activos estos parámetros:

```cpp
#define ILI9488_DRIVER
#define TFT_MOSI       23
#define TFT_SCLK       18
#define TFT_CS          5
#define TFT_DC         17
#define TFT_RST        16
#define SPI_FREQUENCY  27000000
```
