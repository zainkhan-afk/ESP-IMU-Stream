// NodeMCU (ESP8266) + MPU6050 -> UDP stream to the Raspberry Pi.
//
// Wiring (NodeMCU -> MPU6050):
//   3V3 -> VCC, GND -> GND, D1 (GPIO5) -> SCL, D2 (GPIO4) -> SDA, AD0 -> GND (address 0x68)
//
// Samples accel + gyro at 100 Hz through the MPU6050 FIFO and sends one UDP packet
// per 10 samples. Packet layout (little-endian):
//   uint32 seq | uint8 count | count x { uint64 time_ms (UTC epoch) | int16 ax, ay, az, gx, gy, gz }
// Raw units: accel 16384 LSB/g (+-2 g), gyro 131 LSB/(deg/s) (+-250 deg/s).

#include <ESP8266WiFi.h>
#include <WiFiUdp.h>
#include <Wire.h>
#include <time.h>
#include <sys/time.h>

// ---- WiFi credentials ----
const char *WIFI_SSID = "YOUR_WIFI_SSID";
const char *WIFI_PASSWORD = "YOUR_WIFI_PASSWORD";

// ---- Raspberry Pi receiver ----
const IPAddress PI_IP(192, 168, 1, 100);  // the Pi's LAN IP address
const uint16_t PI_PORT = 5005;            // must match UDP_PORT in server/stream_to_influx.py

// ---- MPU6050 registers ----
const uint8_t MPU_ADDR = 0x68;
const uint8_t REG_SMPLRT_DIV = 0x19;
const uint8_t REG_CONFIG = 0x1A;
const uint8_t REG_GYRO_CONFIG = 0x1B;
const uint8_t REG_ACCEL_CONFIG = 0x1C;
const uint8_t REG_FIFO_EN = 0x23;
const uint8_t REG_USER_CTRL = 0x6A;
const uint8_t REG_PWR_MGMT_1 = 0x6B;
const uint8_t REG_FIFO_COUNTH = 0x72;
const uint8_t REG_FIFO_R_W = 0x74;
const uint8_t REG_WHO_AM_I = 0x75;

const uint8_t SAMPLE_PERIOD_MS = 10;  // 100 Hz
const uint8_t SAMPLE_BYTES = 12;      // accel xyz + gyro xyz, int16 each
const uint16_t FIFO_SIZE = 1024;

// ---- Packet ----
const uint8_t SAMPLES_PER_PACKET = 10;
const uint8_t HEADER_BYTES = 5;   // seq + count
const uint8_t RECORD_BYTES = 20;  // time_ms + 6 x int16

WiFiUDP udp;
uint8_t packet[HEADER_BYTES + SAMPLES_PER_PACKET * RECORD_BYTES];
uint8_t packetCount = 0;
uint32_t seq = 0;
uint64_t lastSampleMs = 0;

void writeReg(uint8_t reg, uint8_t value) {
  Wire.beginTransmission(MPU_ADDR);
  Wire.write(reg);
  Wire.write(value);
  Wire.endTransmission();
}

void readRegs(uint8_t reg, uint8_t *buf, uint8_t len) {
  Wire.beginTransmission(MPU_ADDR);
  Wire.write(reg);
  Wire.endTransmission(false);
  Wire.requestFrom(MPU_ADDR, len);
  for (uint8_t i = 0; i < len; i++) buf[i] = Wire.read();
}

void resetFifo() {
  writeReg(REG_USER_CTRL, 0x00);  // disable FIFO
  writeReg(REG_USER_CTRL, 0x04);  // clear FIFO
  writeReg(REG_USER_CTRL, 0x40);  // enable FIFO
}

void setupMpu() {
  writeReg(REG_PWR_MGMT_1, 0x80);  // device reset
  delay(100);
  writeReg(REG_PWR_MGMT_1, 0x01);  // wake up, clock from X gyro PLL
  delay(10);

  uint8_t who;
  readRegs(REG_WHO_AM_I, &who, 1);
  Serial.printf("MPU6050 WHO_AM_I = 0x%02X\n", who);

  writeReg(REG_CONFIG, 0x04);        // 21 Hz low-pass filter, 1 kHz internal rate
  writeReg(REG_SMPLRT_DIV, 9);       // 1 kHz / (1 + 9) = 100 Hz
  writeReg(REG_GYRO_CONFIG, 0x00);   // +-250 deg/s
  writeReg(REG_ACCEL_CONFIG, 0x00);  // +-2 g
  writeReg(REG_FIFO_EN, 0x78);       // accel + gyro x/y/z into FIFO
  resetFifo();
}

uint64_t nowMs() {
  struct timeval tv;
  gettimeofday(&tv, nullptr);
  return (uint64_t)tv.tv_sec * 1000 + tv.tv_usec / 1000;
}

void sendPacket() {
  memcpy(packet, &seq, 4);
  packet[4] = packetCount;
  udp.beginPacket(PI_IP, PI_PORT);
  udp.write(packet, HEADER_BYTES + packetCount * RECORD_BYTES);
  udp.endPacket();
  seq++;
  packetCount = 0;
}

void setup() {
  Serial.begin(115200);
  Wire.begin(D2, D1);  // SDA, SCL
  Wire.setClock(400000);
  setupMpu();

  WiFi.mode(WIFI_STA);
  WiFi.setSleepMode(WIFI_NONE_SLEEP);  // lower, steadier latency
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  Serial.print("Connecting to WiFi");
  while (WiFi.status() != WL_CONNECTED) {
    delay(250);
    Serial.print(".");
  }
  Serial.printf("\nIP: %s\n", WiFi.localIP().toString().c_str());

  configTime(0, 0, "pool.ntp.org", "time.google.com");
  Serial.print("Waiting for NTP");
  while (time(nullptr) < 1700000000) {
    delay(250);
    Serial.print(".");
  }
  Serial.println(" synced");

  resetFifo();  // drop samples that piled up during setup
}

void loop() {
  uint8_t c[2];
  readRegs(REG_FIFO_COUNTH, c, 2);
  uint16_t count = (c[0] << 8) | c[1];

  if (count >= FIFO_SIZE) {  // overflowed: contents are no longer aligned to samples
    Serial.println("FIFO overflow, resetting");
    resetFifo();
    return;
  }

  uint16_t n = count / SAMPLE_BYTES;
  if (n == 0) {
    delay(1);
    return;
  }

  // The newest sample in the FIFO was taken ~now; older ones are one period apart.
  uint64_t now = nowMs();
  for (uint16_t i = 0; i < n; i++) {
    uint8_t raw[SAMPLE_BYTES];
    readRegs(REG_FIFO_R_W, raw, SAMPLE_BYTES);

    uint64_t t = now - (uint64_t)(n - 1 - i) * SAMPLE_PERIOD_MS;
    if (t <= lastSampleMs) t = lastSampleMs + 1;  // keep timestamps strictly increasing
    lastSampleMs = t;

    uint8_t *rec = packet + HEADER_BYTES + packetCount * RECORD_BYTES;
    memcpy(rec, &t, 8);
    for (uint8_t k = 0; k < 6; k++) {
      int16_t v = (int16_t)((raw[2 * k] << 8) | raw[2 * k + 1]);  // MPU6050 is big-endian
      memcpy(rec + 8 + 2 * k, &v, 2);
    }
    if (++packetCount == SAMPLES_PER_PACKET) sendPacket();
  }
}
