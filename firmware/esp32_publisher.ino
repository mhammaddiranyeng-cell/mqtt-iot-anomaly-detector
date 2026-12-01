// Minimal ESP32 publisher matching the topic/payload contract of
// iot_anomaly: factory/<device>/<metric>  {"ts": <s>, "value": <x>, "unit": "C"}
// Libraries: PubSubClient (Nick O'Leary). Replace the analog read with your sensor.
#include <WiFi.h>
#include <PubSubClient.h>

const char* WIFI_SSID   = "YOUR_SSID";
const char* WIFI_PASS   = "YOUR_PASSWORD";
const char* MQTT_HOST   = "192.168.1.10";   // Raspberry Pi running Mosquitto
const int   MQTT_PORT   = 1883;
const char* DEVICE_ID   = "pump-01";
const int   SENSOR_PIN  = 34;               // e.g. NTC divider / 4-20 mA shunt
const unsigned long PERIOD_MS = 1000;       // 1 Hz, same as the simulator

WiFiClient net;
PubSubClient mqtt(net);

void ensureConnected() {
  while (WiFi.status() != WL_CONNECTED) { delay(500); }
  while (!mqtt.connected()) {
    if (!mqtt.connect(DEVICE_ID)) delay(2000);
  }
}

float readTemperatureC() {
  int raw = analogRead(SENSOR_PIN);        // 0..4095
  return 20.0f + (raw / 4095.0f) * 80.0f;  // placeholder linear calibration
}

void setup() {
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  mqtt.setServer(MQTT_HOST, MQTT_PORT);
}

void loop() {
  static unsigned long last = 0;
  ensureConnected();
  mqtt.loop();
  if (millis() - last < PERIOD_MS) return;
  last = millis();

  char topic[64], payload[96];
  snprintf(topic, sizeof(topic), "factory/%s/temperature", DEVICE_ID);
  snprintf(payload, sizeof(payload), "{\"ts\": %lu, \"value\": %.3f, \"unit\": \"C\"}",
           last / 1000, readTemperatureC());
  mqtt.publish(topic, payload);
}
