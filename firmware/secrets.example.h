#pragma once

// Credenciales de red Wi-Fi (2.4 GHz)
#define WIFI_SSID     "TU_RED_WIFI"
#define WIFI_PASSWORD "TU_CONTRASEÑA_WIFI"

// Broker MQTT y tópico asignado al torniquete
#define MQTT_SERVER   "broker.hivemq.com"
#define MQTT_PORT     1883
#define MQTT_TOPIC    "peypass/torniquete/01"

// Token compartido con la variable MQTT_SECRET_TOKEN del backend en Render
#define SECRET_TOKEN  "REEMPLAZA_CON_TU_MQTT_SECRET_TOKEN"