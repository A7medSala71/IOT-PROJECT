// =====================================================================
//  AGRITWIN SMART FIELD BOX - FreeRTOS firmware (ESP32)
// =====================================================================
//  Task layout
//  ┌──────────────────┬──────┬──────┬──────────────────────────────────────────┐
//  │ Task             │ Core │ Prio │ Job                                      │
//  ├──────────────────┼──────┼──────┼──────────────────────────────────────────┤
//  │ valveSafetyTask  │  1   │  5   │ 200 ms: run-time cutoff + control-stall  │
//  │                  │      │      │ failsafe. Closes the valve on its own.   │
//  │ controlTask      │  1   │  4   │ Waits for sensor data, runs irrigation   │
//  │                  │      │      │ logic, makes the 15-min cloud record.    │
//  │ sensorTask       │  1   │  3   │ Every 30 s: ADC, BMP180, DHT, NPK.       │
//  │ cloudTask        │  0   │  2   │ Wi-Fi, NTP, Firebase upload, offline     │
//  │                  │      │      │ backlog. Runs next to the Wi-Fi stack.   │
//  │ statusLampTask   │  1   │  1   │ Red lamp from the fault event group.     │
//  └──────────────────┴──────┴──────┴──────────────────────────────────────────┘
//  Communication
//    sensorQueue  (mailbox, len 1)  sensorTask  -> controlTask
//    latestQueue  (mailbox, len 1)  controlTask -> cloudTask   (dashboard "latest")
//    logQueue     (FIFO, len 96)    controlTask -> cloudTask   (24 h offline buffer)
//    faultEvents  (event group)     every task sets/clears its own fault bits
//    valveMutex   guards the valve and irrigation state
//    printMutex   keeps Serial lines from different tasks from mixing
//  Every task is registered with the hardware task watchdog: if any task
//  hangs for 60 s the ESP32 reboots and the valve is forced closed at boot.
// =====================================================================

#include <Wire.h>
#include <Adafruit_BMP085.h>
#include <ModbusMaster.h>
#include <WiFi.h>
#include <Firebase_ESP_Client.h>
#include <time.h>
#include <stdarg.h>
#include <esp_task_wdt.h>
#include <esp_system.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/queue.h"
#include "freertos/semphr.h"
#include "freertos/event_groups.h"
#include "DHT.h"

#include "addons/RTDBHelper.h"

// ==========================================
// 1. NETWORK, TIME & FIREBASE CREDENTIALS
// ==========================================
// Credentials live in secrets.h (git-ignored). Template: secrets.example.h
#include "secrets.h"

#define FIREBASE_LATEST_PATH  "/fields/field_1/latest"
#define FIREBASE_LOGS_PATH    "/fields/field_1/logs"
#define FIREBASE_BENCH_PATH   "/fields/field_1/latency_benchmark"

// NTP Time Config. Egypt: UTC+2 (EET), summer time UTC+3 (EEST) from the
// last Friday of April 00:00 to the last Thursday of October 24:00.
// The POSIX TZ rule switches automatically; timestamps carry the right offset.
const char* NTP_SERVER_1    = "pool.ntp.org";
const char* NTP_SERVER_2    = "time.google.com";
const char* TZ_EGYPT        = "EET-2EEST,M4.5.5/0,M10.5.4/24";

// ==========================================
// 2. PIN ASSIGNMENTS
// ==========================================
#define RAIN_PIN         34
#define SOIL_PIN         35
#define DHTPIN           4
#define DHTTYPE          DHT11  // Change to DHT22 if using a white sensor

#define RX2_PIN          16     // MAX485 RO -> ESP32 GPIO 16
#define TX2_PIN          17     // MAX485 DI -> ESP32 GPIO 17
#define MAX485_DE_RE     32     // MAX485 DE & RE (shorted together) -> ESP32 GPIO 32

#define I2C_SDA          21     // BMP180 SDA
#define I2C_SCL          22     // BMP180 SCL

#define RELAY_VALVE      25     // 2-Relay IN1 -> 12V Solenoid Valve
#define RELAY_AUX        26     // 2-Relay IN2 -> Spare Auxiliary Relay
#define LAMP_GREEN       27     // SSR #1 CH1  -> 220V Green Lamp (Always ON)
#define LAMP_RED         14     // SSR #2 CH1  -> 220V Red Lamp (Fault Alert)

// Low-Level Trigger Constants (LOW = ON, HIGH = OFF)
#define RELAY_ON         LOW
#define RELAY_OFF        HIGH

// ==========================================
// 3. TIMING & FILTERING SETTINGS
// ==========================================
const unsigned long SENSOR_CHECK_INTERVAL = 30000UL;   // Read sensors every 30 seconds
const unsigned long CLOUD_SYNC_INTERVAL   = 900000UL;  // One cloud record every 15 minutes
const int FILTER_SAMPLES = 5;                          // Take 5 samples, drop min/max, average middle 3

const unsigned long VALVE_SAFETY_PERIOD_MS = 200UL;    // valveSafetyTask period
const unsigned long CLOUD_TASK_PERIOD_MS   = 2000UL;   // cloudTask period
const unsigned long LAMP_TASK_PERIOD_MS    = 1000UL;   // statusLampTask period
const unsigned long CONTROL_STALE_MS       = 20000UL;  // control silent this long -> close valve
const unsigned long SENSOR_STALE_MS        = 90000UL;  // no sensor data this long -> close valve

// ==========================================
// 4. CALIBRATION & IRRIGATION THRESHOLDS
// ==========================================
// NPK probe (RS485, registers 0x1E-0x20) already reports mg/kg
// (0-1999 mg/kg, 1 mg/kg resolution), so the common practice is to use the
// register values directly: offset 0, scale 1.
// >>> Re-check against a lab soil test each season (G1 plan) and set
//     mg/kg = (raw - OFFSET) * SCALE from the two reference points. <<<
const uint16_t N_OFFSET = 0, P_OFFSET = 0, K_OFFSET = 0;
const float N_SCALE = 1.0, P_SCALE = 1.0, K_SCALE = 1.0;

// Soil probe calibration (raw ADC counts), resistive probe on ESP32 12-bit ADC.
// Common ESP32 values for this probe: dry ~4095, wet ~1000-1400. The bench
// test read 959 in wet dummy soil, so the wet endpoint is set just below it.
// The dry endpoint must stay BELOW ADC_RAIL_HIGH (4090): a reading of 4095
// is what an unplugged probe gives, so it is treated as a sensor fault.
// >>> Re-check on site: raw value in dry greenhouse soil and right after a
//     full watering, then update these two numbers. <<<
const int   SOIL_RAW_DRY            = 4000;  // dry soil (kept under the 4090 open-wire limit)
const int   SOIL_RAW_WET            = 950;   // saturated soil (bench: 959 in wet dummy soil)

// Thresholds in % of the calibrated range (0% = dry endpoint, 100% = wet).
// Zucchini need steady root-zone moisture: drought stress raises
// cucurbitacin (toxic squash) risk, so the logic avoids long dry periods.
const int   SOIL_DRY_THRESHOLD      = 35;   // Irrigate if soil moisture < 35%
const int   SOIL_WET_LIMIT          = 75;   // Stop/block irrigation if soil moisture >= 75%
const float TEMP_HEATWAVE_BOOST     = 35.0; // Raise dry threshold during extreme heat

// Greenhouse: rain does not reach the crop, so the LM393 is used only as a
// water-ingress / leak alert (roof leak, burst pipe, flooding), never to
// block irrigation.
const int   WATER_INGRESS_THRESHOLD = 35;   // wetness >= 35% -> ingress alert

// NPK: low nutrients need fertiliser, not water (extra water leaches them).
// Low values raise a dashboard alert only.
const uint16_t N_MIN_THRESHOLD      = 30;
const uint16_t P_MIN_THRESHOLD      = 15;
const uint16_t K_MIN_THRESHOLD      = 60;

// Powdery-mildew risk (rule-based placeholder until the G3 edge-ML model).
// Powdery mildew does not need wet leaves; warm air with high humidity
// favours it. Humidity no longer blocks drip irrigation (that caused
// drought stress); it feeds this disease warning instead.
// Note: DHT11 is only +/-5 %RH; a DHT22/SHT31 is recommended for this model.
const float MILDEW_RH_MIN           = 85.0;  // %RH favourable for infection
const float MILDEW_TEMP_MIN         = 20.0;  // deg C favourable range
const float MILDEW_TEMP_MAX         = 30.0;
const float MILDEW_MEDIUM_HOURS     = 3.0;   // favourable hours in the window -> MEDIUM
const float MILDEW_HIGH_HOURS       = 6.0;   // favourable hours in the window -> HIGH
const float MILDEW_WINDOW_HOURS     = 24.0;  // rolling window (exponential decay)

const unsigned long VALVE_RUN_DURATION_MS = 180000UL;  // 3 min per cycle
const unsigned long VALVE_COOLDOWN_MS     = 1800000UL; // 30 min soak between cycles

// Daily water limit, worked out from the drip line instead of a bare count.
// >>> SET FROM SITE: measure the dripper flow and choose the max water per
//     plant per day for the crop stage / season. <<<
const float DRIPPER_FLOW_LPH            = 2.0;  // litres per hour per dripper (placeholder)
const float DRIPPERS_PER_PLANT          = 1.0;  // placeholder
const float MAX_LITERS_PER_PLANT_PER_DAY = 3.0; // placeholder upper safety limit
const float LITERS_PER_PLANT_PER_CYCLE  =
    DRIPPER_FLOW_LPH * DRIPPERS_PER_PLANT * (VALVE_RUN_DURATION_MS / 3600000.0f);

// Greenhouse watering windows. Morning and evening as before; the midday
// window opens only on hot days, when plants need water most.
const int MORNING_START_HOUR = 5,  MORNING_END_HOUR = 10; // 05:00 - 10:00
const int MIDDAY_START_HOUR  = 10, MIDDAY_END_HOUR  = 17; // 10:00 - 17:00 (hot days only)
const int EVENING_START_HOUR = 17, EVENING_END_HOUR = 22; // 17:00 - 22:00
const float MIDDAY_MIN_TEMP_C = 30.0;                     // open midday window at >= 30 C

// ==========================================
// 4b. FAULT-HANDLING SETTINGS
// ==========================================
const uint32_t WDT_TIMEOUT_MS = 60000;                 // any task silent 60 s -> reboot
const unsigned long WIFI_RETRY_INTERVAL_MS = 30000UL;

const int ADC_RAIL_LOW   = 20;    // pinned at 0 V   -> shorted / unpowered sensor
const int ADC_RAIL_HIGH  = 4090;  // pinned at 3.3 V -> open wire / unplugged probe
const int ADC_MAX_SPREAD = 400;   // 5 samples spread wider than this -> floating input
static_assert(SOIL_RAW_DRY < ADC_RAIL_HIGH,
              "SOIL_RAW_DRY must be below ADC_RAIL_HIGH, or dry soil reads as an open wire");

const int SOIL_CRITICAL_DRY = 20; // below this, water despite humidity/rain/time window

const int           MIN_MOISTURE_RISE             = 3;          // % expected rise after a cycle
const unsigned long RESPONSE_CHECK_DELAY_MS       = 600000UL;   // judge 10 min after closing
const unsigned long MIN_RUN_FOR_RESPONSE_CHECK_MS = 60000UL;    // ignore cycles shorter than 1 min
const int           MAX_NO_RESPONSE_CYCLES        = 3;          // then lock irrigation out
const unsigned long LOCKOUT_RETRY_MS              = 21600000UL; // one test cycle after 6 h

// Whole cycles that fit in the daily water limit (rounded down, never over)
const uint32_t      MAX_CYCLES_PER_DAY =
    (uint32_t)(MAX_LITERS_PER_PLANT_PER_DAY / LITERS_PER_PLANT_PER_CYCLE + 0.001f);
const unsigned long DAY_MS             = 86400000UL;

const int LOG_BUFFER_SIZE = 96;   // 24 h of 15-min records while offline
const int FLUSH_PER_PASS  = 4;    // backlog records uploaded per cloudTask pass

const unsigned long RESET_ALERT_MS = 1800000UL; // red lamp for 30 min after a crash reset

// ==========================================
// 5. RTOS OBJECTS
// ==========================================
// Fault bits: each task owns and updates its own bits. Red lamp = any bit set.
#define FAULT_WIFI       (1UL << 0)
#define FAULT_CLOUD      (1UL << 1)
#define FAULT_BMP        (1UL << 2)
#define FAULT_DHT        (1UL << 3)
#define FAULT_NPK        (1UL << 4)
#define FAULT_SOIL       (1UL << 5)
#define FAULT_RAIN       (1UL << 6)
#define FAULT_LOCKOUT    (1UL << 7)
#define FAULT_DAILY_CAP  (1UL << 8)
#define FAULT_RESET      (1UL << 9)
#define FAULT_STALE      (1UL << 10)   // control or sensor task stopped delivering

EventGroupHandle_t faultEvents;
SemaphoreHandle_t  valveMutex;
SemaphoreHandle_t  printMutex;
SemaphoreHandle_t  logQueueMutex;
QueueHandle_t      sensorQueue;
QueueHandle_t      latestQueue;
QueueHandle_t      logQueue;

TaskHandle_t hValveSafety, hControl, hSensor, hCloud, hLamp;

// ==========================================
// 6. DATA TYPES
// ==========================================
struct SensorSnapshot {
  uint32_t takenAtMs;
  int      rainRaw, rainPercent;  bool rainOk;
  int      soilRaw, soilPercent;  bool soilOk;
  float    tempC;                 bool tempOk;
  float    hum;                   bool dhtOk;
  float    pressHpa;              bool bmpOk;
  uint16_t n, p, k;               bool npkOk;
  uint16_t nRaw, pRaw, kRaw;      // probe registers before calibration
};

#define FLAG_VALVE_OPEN  0x01
#define FLAG_DHT_OK      0x02
#define FLAG_BMP_OK      0x04
#define FLAG_NPK_OK      0x08
#define FLAG_SOIL_OK     0x10
#define FLAG_RAIN_OK     0x20
#define FLAG_LOCKOUT     0x40
#define FLAG_ERROR       0x80

struct LogRecord {
  uint32_t seq;              // increasing id, used to remove the right record after upload
  uint64_t epochMs;          // 0 when the clock was not synced
  uint32_t uptimeS;
  float    tempC;            // NAN when unavailable
  float    humPct;
  float    pressHpa;
  int16_t  rainPct;          // -1 when the sensor is faulty
  int16_t  soilPct;          // -1 when the sensor is faulty
  uint16_t n, p, k;
  uint8_t  flags;
  uint8_t  alerts;           // ALERT_* bits
  float    mildewHours;      // decayed favourable hours (risk score)
  float    waterLitersToday; // per plant
  uint16_t cyclesToday;
  uint32_t localValveLatUs;
  char     valveReason[72];
};

// ==========================================
// 7. SHARED STATE
// ==========================================
// --- Owned by sensorTask ---
ModbusMaster node;
DHT dht(DHTPIN, DHTTYPE);
Adafruit_BMP085 bmp;

// --- Owned by cloudTask ---
FirebaseData fbdo;
FirebaseAuth auth;
FirebaseConfig config;
unsigned long bootCloudLatencyMs = 0;
unsigned long lastCloudLatencyMs = 0;
long          clockSkewMs        = 0;

// --- Guarded by valveMutex ---
bool          valveOpen          = false;
unsigned long valveOpenedAt      = 0;
unsigned long valveClosedAt      = 0;
String        valveReason        = "Startup Standby";
int           lastSoilPercent    = -1;
int           moistureAtOpen     = 0;
bool          cycleDryTriggered  = false;
bool          responsePending    = false;

// --- Written by one task, read by others (32-bit, atomic on ESP32) ---
volatile uint32_t controlHeartbeatMs  = 0;
volatile uint32_t lastLocalValveLatUs = 0;
volatile uint32_t logDropped          = 0;

// --- Reset diagnostics (set in setup, read-only afterwards) ---
esp_reset_reason_t resetReason       = ESP_RST_UNKNOWN;
bool               abnormalReset     = false;
bool               valveWasOpenAtReset = false;

// Survive watchdog / panic / brownout resets (cleared on power-on), so a
// reboot loop cannot reset the daily irrigation counter. Guarded by valveMutex.
#define RTC_STATE_MAGIC 0xA6717A11UL
RTC_NOINIT_ATTR uint32_t rtcMagic;
RTC_NOINIT_ATTR uint32_t rtcCyclesToday;
RTC_NOINIT_ATTR int32_t  rtcDayKey;
RTC_NOINIT_ATTR uint32_t rtcValveOpen;

// ==========================================
// 8. GENERAL HELPERS
// ==========================================
// Thread-safe printf to Serial (one whole line at a time)
void logf(const char* fmt, ...) {
  char buf[256];
  va_list ap;
  va_start(ap, fmt);
  vsnprintf(buf, sizeof(buf), fmt, ap);
  va_end(ap);
  xSemaphoreTake(printMutex, portMAX_DELAY);
  Serial.print(buf);
  xSemaphoreGive(printMutex);
}

inline void setFault(EventBits_t bits, bool active) {
  if (active) xEventGroupSetBits(faultEvents, bits);
  else        xEventGroupClearBits(faultEvents, bits);
}

inline bool anyFault() {
  return xEventGroupGetBits(faultEvents) != 0;
}

void preTransmission()  { digitalWrite(MAX485_DE_RE, HIGH); }
void postTransmission() { digitalWrite(MAX485_DE_RE, LOW);  }

// Sorts arr in place (ascending) and returns the mean without min and max.
float trimmedMean(float* arr, int count) {
  for (int i = 0; i < count - 1; i++) {
    for (int j = i + 1; j < count; j++) {
      if (arr[j] < arr[i]) {
        float tmp = arr[i];
        arr[i] = arr[j];
        arr[j] = tmp;
      }
    }
  }
  float sum = 0;
  int validCount = 0;
  for (int i = 1; i < count - 1; i++) {
    sum += arr[i];
    validCount++;
  }
  return (validCount > 0) ? (sum / validCount) : arr[0];
}

// Call after trimmedMean() (needs the sorted array). Rejects an unplugged
// (pinned high), shorted/unpowered (pinned low) or floating (noisy) input.
bool adcBatchValid(const float* sorted, int count, bool highRailIsFault) {
  float median = sorted[count / 2];
  float spread = sorted[count - 1] - sorted[0];
  if (median <= ADC_RAIL_LOW) return false;
  if (highRailIsFault && median >= ADC_RAIL_HIGH) return false;
  if (spread > ADC_MAX_SPREAD) return false;
  return true;
}

// True once SNTP has set a real date (anything after 2025-01-01)
bool clockValid() {
  return time(nullptr) > 1735689600;
}

uint64_t getEpochMillis() {
  struct timeval tv;
  gettimeofday(&tv, NULL);
  return (uint64_t)tv.tv_sec * 1000ULL + (uint64_t)(tv.tv_usec / 1000ULL);
}

// ISO-8601 local timestamp, e.g. "2026-11-30T21:00:00+02:00" (winter)
// or "2026-07-01T21:00:00+03:00" (summer time)
String isoFromEpochMs(uint64_t epochMs) {
  if (epochMs == 0) {
    return "1970-01-01T00:00:00+00:00";
  }
  time_t t = (time_t)(epochMs / 1000ULL);
  struct tm timeinfo;
  localtime_r(&t, &timeinfo);
  char buf[32];
  size_t len = strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%S%z", &timeinfo);  // ...+0300
  if (len >= 5 && len + 1 < sizeof(buf)) {   // ISO-8601 wants +03:00
    buf[len + 1] = '\0';
    buf[len]     = buf[len - 1];
    buf[len - 1] = buf[len - 2];
    buf[len - 2] = ':';
  }
  return String(buf);
}

String getIsoTimestamp() {
  return clockValid() ? isoFromEpochMs(getEpochMillis()) : String("clock not synced");
}

bool localTimeNow(struct tm* out) {
  if (!clockValid()) return false;
  time_t t = time(nullptr);
  localtime_r(&t, out);
  return true;
}

const char* resetReasonText(esp_reset_reason_t r) {
  switch (r) {
    case ESP_RST_POWERON:   return "power_on";
    case ESP_RST_EXT:       return "external_pin";
    case ESP_RST_SW:        return "software";
    case ESP_RST_PANIC:     return "crash_panic";
    case ESP_RST_INT_WDT:   return "interrupt_watchdog";
    case ESP_RST_TASK_WDT:  return "task_watchdog";
    case ESP_RST_WDT:       return "other_watchdog";
    case ESP_RST_BROWNOUT:  return "brownout";
    case ESP_RST_DEEPSLEEP: return "deep_sleep";
    default:                return "unknown";
  }
}

bool isAbnormalReset(esp_reset_reason_t r) {
  return r == ESP_RST_PANIC || r == ESP_RST_INT_WDT || r == ESP_RST_TASK_WDT ||
         r == ESP_RST_WDT   || r == ESP_RST_BROWNOUT;
}

// Sets the watchdog timeout. Each task then registers itself with esp_task_wdt_add().
void setupWatchdog() {
#if defined(ESP_ARDUINO_VERSION_MAJOR) && ESP_ARDUINO_VERSION_MAJOR >= 3
  esp_task_wdt_config_t wdtConfig = {
    .timeout_ms     = WDT_TIMEOUT_MS,
    .idle_core_mask = (1 << 0),   // keep the core's default idle-task check on CPU0
    .trigger_panic  = true
  };
  if (esp_task_wdt_reconfigure(&wdtConfig) != ESP_OK) {   // normally already started by the core
    esp_task_wdt_init(&wdtConfig);
  }
#else
  esp_task_wdt_init(WDT_TIMEOUT_MS / 1000, true);
#endif
}

// ==========================================
// 9. VALVE HELPERS (caller must hold valveMutex)
// ==========================================
void openValveLocked(const String& reason, uint32_t decisionStartUs, bool dryTriggered) {
  if (!valveOpen) {
    valveOpen = true;
    valveOpenedAt = millis();
    digitalWrite(RELAY_VALVE, RELAY_ON);
    lastLocalValveLatUs = micros() - decisionStartUs;

    rtcCyclesToday++;
    rtcValveOpen      = 1;
    moistureAtOpen    = lastSoilPercent;
    cycleDryTriggered = dryTriggered;
    responsePending   = false;
  }
  valveReason = reason;
}

void closeValveLocked(const String& reason, uint32_t decisionStartUs) {
  if (valveOpen) {
    valveOpen = false;
    valveClosedAt = millis();
    digitalWrite(RELAY_VALVE, RELAY_OFF);
    lastLocalValveLatUs = micros() - decisionStartUs;
    rtcValveOpen = 0;

    // A dry-triggered cycle of at least 1 min must later show a moisture rise
    if (cycleDryTriggered && (valveClosedAt - valveOpenedAt >= MIN_RUN_FOR_RESPONSE_CHECK_MS)) {
      responsePending = true;
    }
  }
  valveReason = reason;
}

bool isWithinWateringHours(bool hotDay) {
  struct tm timeinfo;
  if (!localTimeNow(&timeinfo)) {
    return true;   // no clock (offline farm): do not block irrigation on schedule alone
  }
  int hr = timeinfo.tm_hour;
  bool morningWindow = (hr >= MORNING_START_HOUR && hr < MORNING_END_HOUR);
  bool middayWindow  = hotDay && (hr >= MIDDAY_START_HOUR && hr < MIDDAY_END_HOUR);
  bool eveningWindow = (hr >= EVENING_START_HOUR && hr < EVENING_END_HOUR);
  return (morningWindow || middayWindow || eveningWindow);
}

// =====================================================================
// 10. TASK: VALVE SAFETY (highest priority)
// =====================================================================
// Independent of the control logic: enforces the 3-min run limit within
// 200 ms, and closes the valve if the control task or the sensor data stops.
void valveSafetyTask(void* pv) {
  esp_task_wdt_add(NULL);
  TickType_t lastWake = xTaskGetTickCount();

  for (;;) {
    esp_task_wdt_reset();
    uint32_t heartbeat = controlHeartbeatMs;   // read before millis() so now >= heartbeat
    const char* closedBecause = nullptr;

    xSemaphoreTake(valveMutex, portMAX_DELAY);
    uint32_t now = millis();
    bool controlStale = (now - heartbeat > CONTROL_STALE_MS);
    if (valveOpen && (now - valveOpenedAt >= VALVE_RUN_DURATION_MS)) {
      closeValveLocked("Timer Complete (3-min cycle finished)", micros());
      closedBecause = "3-min timer done";
    } else if (valveOpen && controlStale) {
      closeValveLocked("Failsafe: control task stalled", micros());
      closedBecause = "control task stalled";
    }
    xSemaphoreGive(valveMutex);

    if (controlStale) {
      setFault(FAULT_STALE, true);   // cleared by controlTask when it runs again
    }
    if (closedBecause) {
      logf("Solenoid Valve  : CLOSED -> %s (Local Latency: %lu us)\n",
           closedBecause, (unsigned long)lastLocalValveLatUs);
    }
    vTaskDelayUntil(&lastWake, pdMS_TO_TICKS(VALVE_SAFETY_PERIOD_MS));
  }
}

// =====================================================================
// 11. TASK: SENSOR ACQUISITION
// =====================================================================
void readAllSensors(SensorSnapshot& s, bool& bmpConnected) {
  float rainSamples[FILTER_SAMPLES];
  float soilSamples[FILTER_SAMPLES];
  float bmpTempSamples[FILTER_SAMPLES];
  float bmpPressSamples[FILTER_SAMPLES];

  if (!bmpConnected) {
    bmpConnected = bmp.begin();
  }

  for (int i = 0; i < FILTER_SAMPLES; i++) {
    rainSamples[i] = analogRead(RAIN_PIN);
    soilSamples[i] = analogRead(SOIL_PIN);
    if (bmpConnected) {
      bmpTempSamples[i]  = bmp.readTemperature();
      bmpPressSamples[i] = bmp.readPressure() / 100.0F;
    }
    vTaskDelay(pdMS_TO_TICKS(40));
  }

  s.takenAtMs   = millis();
  s.rainRaw     = (int)trimmedMean(rainSamples, FILTER_SAMPLES);
  s.rainOk      = adcBatchValid(rainSamples, FILTER_SAMPLES, false);  // dry LM393 reads 4095
  s.rainPercent = constrain(map(s.rainRaw, 4095, 0, 0, 100), 0, 100);

  s.soilRaw     = (int)trimmedMean(soilSamples, FILTER_SAMPLES);
  s.soilOk      = adcBatchValid(soilSamples, FILTER_SAMPLES, true);
  s.soilPercent = constrain(map(s.soilRaw, SOIL_RAW_DRY, SOIL_RAW_WET, 0, 100), 0, 100);

  s.bmpOk    = bmpConnected;
  float bmpTemp = NAN;
  s.pressHpa = NAN;
  if (bmpConnected) {
    bmpTemp    = trimmedMean(bmpTempSamples, FILTER_SAMPLES);
    s.pressHpa = trimmedMean(bmpPressSamples, FILTER_SAMPLES);
  }

  s.hum = dht.readHumidity();
  float dhtTemp = dht.readTemperature();
  s.dhtOk = (!isnan(s.hum) && s.hum >= 0.0 && s.hum <= 100.0);
  if (!s.dhtOk) {
    s.hum = NAN;
  }

  // Never pass NaN/implausible temperature into decisions or JSON
  s.tempC  = bmpConnected ? bmpTemp : dhtTemp;
  s.tempOk = (!isnan(s.tempC) && s.tempC > -10.0 && s.tempC < 70.0);
  if (!s.tempOk) {
    s.tempC = NAN;
  }

  s.n = s.p = s.k = 0;
  s.nRaw = s.pRaw = s.kRaw = 0;
  s.npkOk = false;
  for (int attempt = 0; attempt < 3; attempt++) {
    uint8_t res = node.readHoldingRegisters(0x001E, 3);
    if (res == node.ku8MBSuccess) {
      uint16_t raw_n = node.getResponseBuffer(0);
      uint16_t raw_p = node.getResponseBuffer(1);
      uint16_t raw_k = node.getResponseBuffer(2);
      s.nRaw = raw_n; s.pRaw = raw_p; s.kRaw = raw_k;
      s.n = (raw_n > N_OFFSET) ? ((raw_n - N_OFFSET) * N_SCALE) : 0;
      s.p = (raw_p > P_OFFSET) ? ((raw_p - P_OFFSET) * P_SCALE) : 0;
      s.k = (raw_k > K_OFFSET) ? ((raw_k - K_OFFSET) * K_SCALE) : 0;
      s.npkOk = true;
      break;
    }
    vTaskDelay(pdMS_TO_TICKS(100));
  }
}

void sensorTask(void* pv) {
  esp_task_wdt_add(NULL);

  // Sensor hardware is initialised here so only this task touches it
  pinMode(MAX485_DE_RE, OUTPUT);
  digitalWrite(MAX485_DE_RE, LOW);
  Serial2.begin(9600, SERIAL_8N1, RX2_PIN, TX2_PIN);
  node.begin(1, Serial2);
  node.preTransmission(preTransmission);
  node.postTransmission(postTransmission);

  dht.begin();
  vTaskDelay(pdMS_TO_TICKS(1500));
  Wire.begin(I2C_SDA, I2C_SCL);

  bool bmpConnected = false;
  for (int retries = 0; retries < 5 && !bmpConnected; retries++) {
    bmpConnected = bmp.begin();
    if (!bmpConnected) vTaskDelay(pdMS_TO_TICKS(500));
  }

  TickType_t lastWake = xTaskGetTickCount();
  for (;;) {
    esp_task_wdt_reset();
    SensorSnapshot s;
    readAllSensors(s, bmpConnected);

    setFault(FAULT_BMP,  !s.bmpOk);
    setFault(FAULT_DHT,  !s.dhtOk);
    setFault(FAULT_NPK,  !s.npkOk);
    setFault(FAULT_SOIL, !s.soilOk);
    setFault(FAULT_RAIN, !s.rainOk);

    xQueueOverwrite(sensorQueue, &s);   // mailbox: control always gets the newest reading
    esp_task_wdt_reset();
    vTaskDelayUntil(&lastWake, pdMS_TO_TICKS(SENSOR_CHECK_INTERVAL));
  }
}

// =====================================================================
// 12. TASK: CONTROL (irrigation decisions)
// =====================================================================
// Control-task private state
int           noResponseCount   = 0;
bool          irrigationLockout = false;
unsigned long lockoutAt         = 0;
int           moistureAtLockout = 0;
unsigned long capWindowStart    = 0;
uint32_t      recordSeq         = 0;

// Alerts for the farmer (dashboard + Serial). Separate from the red lamp,
// which shows equipment faults.
#define ALERT_NPK_LOW        0x01
#define ALERT_WATER_INGRESS  0x02
#define ALERT_MILDEW_MEDIUM  0x04
#define ALERT_MILDEW_HIGH    0x08

float         mildewFavourableHours = 0;   // decayed hours of favourable climate
unsigned long lastMildewUpdateMs    = 0;
uint8_t       activeAlerts          = 0;

const char* mildewRiskText(uint8_t alerts) {
  if (alerts & ALERT_MILDEW_HIGH)   return "HIGH";
  if (alerts & ALERT_MILDEW_MEDIUM) return "MEDIUM";
  return "LOW";
}

// Rule-based powdery-mildew risk plus nutrient and water-ingress alerts.
void updateAlerts(const SensorSnapshot& s, uint32_t now) {
  float dtHours = (lastMildewUpdateMs == 0) ? 0.0f : (now - lastMildewUpdateMs) / 3600000.0f;
  lastMildewUpdateMs = now;
  bool favourable = s.dhtOk && s.tempOk && s.hum >= MILDEW_RH_MIN &&
                    s.tempC >= MILDEW_TEMP_MIN && s.tempC <= MILDEW_TEMP_MAX;
  // Exponential decay keeps roughly the last MILDEW_WINDOW_HOURS of history
  mildewFavourableHours = mildewFavourableHours * expf(-dtHours / MILDEW_WINDOW_HOURS) +
                          (favourable ? dtHours : 0.0f);

  uint8_t a = 0;
  if (mildewFavourableHours >= MILDEW_HIGH_HOURS)        a |= ALERT_MILDEW_HIGH;
  else if (mildewFavourableHours >= MILDEW_MEDIUM_HOURS) a |= ALERT_MILDEW_MEDIUM;
  if (s.npkOk && (s.n < N_MIN_THRESHOLD || s.p < P_MIN_THRESHOLD || s.k < K_MIN_THRESHOLD)) a |= ALERT_NPK_LOW;
  if (s.rainOk && s.rainPercent >= WATER_INGRESS_THRESHOLD) a |= ALERT_WATER_INGRESS;
  activeAlerts = a;
}

// Reset the daily cycle counter at local midnight, or every 24 h of uptime
// when the clock has never synced. Caller holds valveMutex.
void updateDailyCounterLocked(unsigned long now) {
  struct tm timeinfo;
  if (localTimeNow(&timeinfo)) {
    int32_t dayKey = (int32_t)(timeinfo.tm_year + 1900) * 1000 + timeinfo.tm_yday;
    if (dayKey != rtcDayKey) {
      rtcDayKey = dayKey;
      rtcCyclesToday = 0;
    }
  } else if (now - capWindowStart >= DAY_MS) {
    capWindowStart = now;
    rtcCyclesToday = 0;
  }
}

// Queue a record for the cloud. When the 24 h buffer is full, the oldest is dropped.
void enqueueCloudRecord(const LogRecord& rec) {
  xSemaphoreTake(logQueueMutex, portMAX_DELAY);
  if (uxQueueSpacesAvailable(logQueue) == 0) {
    LogRecord dropped;
    xQueueReceive(logQueue, &dropped, 0);
    logDropped = logDropped + 1;
  }
  xQueueSend(logQueue, &rec, 0);
  xSemaphoreGive(logQueueMutex);
  xQueueOverwrite(latestQueue, &rec);
}

void runIrrigationLogic(const SensorSnapshot& s, uint32_t now) {
  int effectiveDryThreshold = (s.tempOk && s.tempC >= TEMP_HEATWAVE_BOOST)
                                ? (SOIL_DRY_THRESHOLD + 5)
                                : SOIL_DRY_THRESHOLD;
  const char* responseMsg = nullptr;
  int msgFrom = 0, msgTo = 0;
  bool lockoutCleared = false;

  xSemaphoreTake(valveMutex, portMAX_DELAY);
  if (s.soilOk) {
    lastSoilPercent = s.soilPercent;
  }
  updateDailyCounterLocked(now);

  // Did the last dry-triggered cycle actually raise the soil moisture?
  if (responsePending && !valveOpen && s.soilOk &&
      (now - valveClosedAt >= RESPONSE_CHECK_DELAY_MS)) {
    responsePending = false;
    int rise = s.soilPercent - moistureAtOpen;
    if (rise >= MIN_MOISTURE_RISE || s.soilPercent >= effectiveDryThreshold) {
      noResponseCount = 0;
    } else {
      noResponseCount++;
      responseMsg = "no moisture response";
      msgFrom = moistureAtOpen;
      msgTo = s.soilPercent;
      if (noResponseCount >= MAX_NO_RESPONSE_CYCLES && !irrigationLockout) {
        irrigationLockout = true;
        lockoutAt = now;
        moistureAtLockout = s.soilPercent;
      }
    }
  }

  // Leave the lockout if moisture recovers by itself, or retry once after 6 h
  if (irrigationLockout && s.soilOk &&
      (s.soilPercent >= moistureAtLockout + MIN_MOISTURE_RISE || now - lockoutAt >= LOCKOUT_RETRY_MS)) {
    irrigationLockout = false;
    noResponseCount = MAX_NO_RESPONSE_CYCLES - 1;   // one more failed cycle re-locks
    lockoutCleared = true;
  }

  bool dailyCapReached = (rtcCyclesToday >= MAX_CYCLES_PER_DAY);

  uint32_t decisionStartUs = micros();
  // Rain/ingress, humidity and NPK no longer drive the valve in the
  // greenhouse: they become alerts (see updateAlerts). Irrigation follows
  // root-zone moisture, with safety limits.
  bool isSoilSaturated = (s.soilOk && s.soilPercent >= SOIL_WET_LIMIT);
  bool isSoilDry       = (s.soilOk && s.soilPercent < effectiveDryThreshold);
  bool isCriticalDry   = (s.soilOk && s.soilPercent < SOIL_CRITICAL_DRY);
  bool hotDay          = (s.tempOk && s.tempC >= MIDDAY_MIN_TEMP_C);

  if (!s.soilOk) {
    // Fail safe: with no trustworthy moisture reading, never water automatically
    closeValveLocked("Blocked: Soil sensor fault (check probe wiring)", decisionStartUs);
  } else if (isSoilSaturated) {
    closeValveLocked("Blocked: Soil moisture sufficient", decisionStartUs);
  } else if (irrigationLockout) {
    closeValveLocked("Blocked: No moisture response (check water supply / pipe / probe position)", decisionStartUs);
  } else if (valveOpen) {
    // The run-time cutoff itself is enforced by valveSafetyTask
    unsigned long elapsed = now - valveOpenedAt;
    unsigned long remainingSec = (elapsed < VALVE_RUN_DURATION_MS) ? (VALVE_RUN_DURATION_MS - elapsed) / 1000 : 0;
    valveReason = "Irrigating (" + String(remainingSec) + "s remaining)";
  } else {
    bool inCooldown  = (valveClosedAt > 0) && (now - valveClosedAt < VALVE_COOLDOWN_MS);
    bool allowedTime = isWithinWateringHours(hotDay);

    if (inCooldown) {
      unsigned long waitMin = (VALVE_COOLDOWN_MS - (now - valveClosedAt)) / 60000;
      valveReason = "Standby (Soak cooldown: " + String(waitMin) + "m left)";
    } else if (dailyCapReached) {
      valveReason = "Standby (Daily water limit " + String(MAX_LITERS_PER_PLANT_PER_DAY, 1) + " L/plant reached)";
    } else if (isCriticalDry) {
      openValveLocked("Active: CRITICAL dry soil (<" + String(SOIL_CRITICAL_DRY) + "%) - drought protection",
                      decisionStartUs, true);
    } else if (!allowedTime) {
      valveReason = "Standby (Outside scheduled watering window)";
    } else if (isSoilDry) {
      openValveLocked("Active: Low soil moisture (<" + String(effectiveDryThreshold) + "%)", decisionStartUs, true);
    } else {
      valveReason = "Standby (Conditions optimal)";
    }
  }

  uint32_t evalLatencyUs = micros() - decisionStartUs;
  if (lastLocalValveLatUs == 0) {
    lastLocalValveLatUs = evalLatencyUs;
  }
  bool   isOpenNow   = valveOpen;
  String reasonNow   = valveReason;
  uint32_t cycles    = rtcCyclesToday;
  xSemaphoreGive(valveMutex);

  setFault(FAULT_LOCKOUT,   irrigationLockout);
  setFault(FAULT_DAILY_CAP, rtcCyclesToday >= MAX_CYCLES_PER_DAY);
  setFault(FAULT_RESET,     abnormalReset && now < RESET_ALERT_MS);

  // ---- Report (outside the mutex: Serial is slow) ----
  logf("\n==================================================\n");
  logf("Time            : %s | Wi-Fi: %s\n", getIsoTimestamp().c_str(),
       (WiFi.status() == WL_CONNECTED) ? "connected" : "DISCONNECTED");
  if (s.bmpOk) logf("BMP180 Filtered : Temp=%.2f C | Pressure=%.2f hPa\n", s.tempC, s.pressHpa);
  else         logf("BMP180 Sensor   : ERROR (Not responding)\n");
  if (s.dhtOk) logf("DHT Filtered    : Temp=%.2f C | Humidity=%.1f %%\n", s.tempC, s.hum);
  else         logf("DHT Sensor      : ERROR (Read failed)\n");
  if (s.npkOk) logf("NPK Filtered    : N=%u mg/kg | P=%u mg/kg | K=%u mg/kg (Raw %u/%u/%u)\n",
                    s.n, s.p, s.k, s.nRaw, s.pRaw, s.kRaw);
  else         logf("NPK Sensor      : ERROR (RS485 Timeout)\n");
  logf("Rain & Soil     : Rain=%d%% (Raw %d)%s | Soil=%d%% (Raw %d)%s\n",
       s.rainPercent, s.rainRaw, s.rainOk ? "" : " FAULT",
       s.soilPercent, s.soilRaw, s.soilOk ? "" : " FAULT");
  if (!s.soilOk) logf("Soil Sensor     : ERROR (open wire / short / floating) -> auto irrigation blocked\n");
  if (!s.rainOk) logf("Rain Sensor     : ERROR (short / floating) -> water-ingress alert unavailable\n");
  if (responseMsg) {
    logf("Irrigation Check: %s (%d%% -> %d%%), strike %d/%d\n",
         responseMsg, msgFrom, msgTo, noResponseCount, MAX_NO_RESPONSE_CYCLES);
  }
  if (lockoutCleared) logf("Irrigation Check: lockout cleared, allowing one test cycle\n");
  logf("Solenoid Valve  : %s -> %s\n", isOpenNow ? "OPEN" : "CLOSED", reasonNow.c_str());
  logf("Irrigation Today: %lu/%lu cycles (%.2f / %.1f L per plant) | Lockout: %s\n",
       (unsigned long)cycles, (unsigned long)MAX_CYCLES_PER_DAY,
       cycles * LITERS_PER_PLANT_PER_CYCLE, MAX_LITERS_PER_PLANT_PER_DAY,
       irrigationLockout ? "YES" : "no");
  logf("Mildew Risk     : %s (%.1f favourable h, ~%.0f h window)%s%s\n",
       mildewRiskText(activeAlerts), mildewFavourableHours, MILDEW_WINDOW_HOURS,
       (activeAlerts & ALERT_NPK_LOW) ? " | ALERT: low NPK -> apply fertiliser" : "",
       (activeAlerts & ALERT_WATER_INGRESS) ? " | ALERT: water ingress / leak" : "");
  logf("Local Latency   : MCU Logic->GPIO = %lu us (Eval: %lu us)\n",
       (unsigned long)lastLocalValveLatUs, (unsigned long)evalLatencyUs);
  logf("Indicator Lamps : GREEN = ON | RED = %s (faults 0x%03lx)\n",
       anyFault() ? "ON" : "OFF", (unsigned long)xEventGroupGetBits(faultEvents));
}

LogRecord makeRecord(const SensorSnapshot& s, uint32_t now) {
  LogRecord rec;
  rec.seq      = ++recordSeq;
  rec.epochMs  = clockValid() ? getEpochMillis() : 0;
  rec.uptimeS  = now / 1000UL;
  rec.tempC    = s.tempC;
  rec.humPct   = s.hum;
  rec.pressHpa = s.pressHpa;
  rec.rainPct  = s.rainOk ? s.rainPercent : -1;
  rec.soilPct  = s.soilOk ? s.soilPercent : -1;
  rec.n = s.n; rec.p = s.p; rec.k = s.k;
  rec.localValveLatUs = lastLocalValveLatUs;

  xSemaphoreTake(valveMutex, portMAX_DELAY);
  bool open = valveOpen;
  rec.cyclesToday = (uint16_t)rtcCyclesToday;
  strncpy(rec.valveReason, valveReason.c_str(), sizeof(rec.valveReason) - 1);
  xSemaphoreGive(valveMutex);
  rec.valveReason[sizeof(rec.valveReason) - 1] = '\0';

  rec.alerts = activeAlerts;
  rec.mildewHours = mildewFavourableHours;
  rec.waterLitersToday = rec.cyclesToday * LITERS_PER_PLANT_PER_CYCLE;
  rec.flags = (open ? FLAG_VALVE_OPEN : 0) | (s.dhtOk ? FLAG_DHT_OK : 0) |
              (s.bmpOk ? FLAG_BMP_OK : 0) | (s.npkOk ? FLAG_NPK_OK : 0) |
              (s.soilOk ? FLAG_SOIL_OK : 0) | (s.rainOk ? FLAG_RAIN_OK : 0) |
              (irrigationLockout ? FLAG_LOCKOUT : 0) | (anyFault() ? FLAG_ERROR : 0);
  return rec;
}

void controlTask(void* pv) {
  esp_task_wdt_add(NULL);
  capWindowStart = millis();
  uint32_t lastSnapshotMs = millis();
  uint32_t lastRecordMs   = millis() - CLOUD_SYNC_INTERVAL;   // first record right away

  for (;;) {
    esp_task_wdt_reset();
    controlHeartbeatMs = millis();
    setFault(FAULT_STALE, false);

    SensorSnapshot s;
    if (xQueueReceive(sensorQueue, &s, pdMS_TO_TICKS(5000)) != pdTRUE) {
      // No new reading. If the sensor task has gone quiet, do not keep watering blind.
      uint32_t now = millis();
      if (now - lastSnapshotMs > SENSOR_STALE_MS) {
        setFault(FAULT_STALE, true);
        bool closed = false;
        xSemaphoreTake(valveMutex, portMAX_DELAY);
        if (valveOpen) {
          closeValveLocked("Failsafe: no sensor data", micros());
          closed = true;
        }
        xSemaphoreGive(valveMutex);
        if (closed) logf("Solenoid Valve  : CLOSED -> no sensor data for %lu s\n",
                         (unsigned long)((now - lastSnapshotMs) / 1000));
      }
      continue;
    }

    uint32_t now = millis();
    lastSnapshotMs = now;
    updateAlerts(s, now);
    runIrrigationLogic(s, now);

    if (now - lastRecordMs >= CLOUD_SYNC_INTERVAL) {
      lastRecordMs = now;
      LogRecord rec = makeRecord(s, now);
      enqueueCloudRecord(rec);
      logf("Cloud Queue     : record #%lu queued (%u waiting, %lu dropped)\n",
           (unsigned long)rec.seq, (unsigned)uxQueueMessagesWaiting(logQueue), (unsigned long)logDropped);
      logf("Stack Free (B)  : safety=%u control=%u sensor=%u cloud=%u lamp=%u\n",
           (unsigned)uxTaskGetStackHighWaterMark(hValveSafety), (unsigned)uxTaskGetStackHighWaterMark(hControl),
           (unsigned)uxTaskGetStackHighWaterMark(hSensor), (unsigned)uxTaskGetStackHighWaterMark(hCloud),
           (unsigned)uxTaskGetStackHighWaterMark(hLamp));
    }
  }
}

// =====================================================================
// 13. TASK: CLOUD (Wi-Fi, NTP, Firebase) - core 0
// =====================================================================
// Writes a number, or null (field removed in RTDB) when the value is missing
void setNumberOrNull(FirebaseJson& json, const char* path, float value, float scale) {
  if (isnan(value)) {
    json.set(path);
  } else {
    json.set(path, round(value * scale) / scale);
  }
}

void buildRecordJson(const LogRecord& r, FirebaseJson& json) {
  json.set("timestamp_iso", isoFromEpochMs(r.epochMs));
  json.set("timestamp_epoch_ms", (double)r.epochMs);
  json.set("uptime_s", (int)r.uptimeS);
  json.set("record_seq", (int)r.seq);
  json.set("server_timestamp/.sv", "timestamp"); // time Firebase received it
  json.set("buffered", (millis() / 1000UL) > r.uptimeS + 60UL);

  setNumberOrNull(json, "environment/temperature_c", r.tempC, 100.0f);
  setNumberOrNull(json, "environment/humidity_percent", r.humPct, 10.0f);
  setNumberOrNull(json, "environment/pressure_hpa", r.pressHpa, 100.0f);
  if (r.rainPct >= 0) json.set("environment/rain_percent", (int)r.rainPct);
  else                json.set("environment/rain_percent");

  if (r.soilPct >= 0) json.set("soil/moisture_percent", (int)r.soilPct);
  else                json.set("soil/moisture_percent");
  if (r.flags & FLAG_NPK_OK) {
    json.set("soil/nitrogen_mgkg", (int)r.n);
    json.set("soil/phosphorus_mgkg", (int)r.p);
    json.set("soil/potassium_mgkg", (int)r.k);
  } else {
    json.set("soil/nitrogen_mgkg");
    json.set("soil/phosphorus_mgkg");
    json.set("soil/potassium_mgkg");
  }

  json.set("valve/is_open", (bool)(r.flags & FLAG_VALVE_OPEN));
  json.set("valve/status_reason", String(r.valveReason));
  json.set("valve/irrigation_lockout", (bool)(r.flags & FLAG_LOCKOUT));
  json.set("valve/cycles_today", (int)r.cyclesToday);

  json.set("latency/boot_cloud_rtt_ms", (int)bootCloudLatencyMs);
  json.set("latency/last_cloud_rtt_ms", (int)lastCloudLatencyMs);
  json.set("latency/local_mcu_to_valve_us", (int)r.localValveLatUs);

  json.set("irrigation/water_today_l_per_plant", round(r.waterLitersToday * 100.0f) / 100.0f);
  json.set("irrigation/daily_limit_l_per_plant", MAX_LITERS_PER_PLANT_PER_DAY);

  json.set("disease/mildew_risk", mildewRiskText(r.alerts));
  json.set("disease/favourable_hours", round(r.mildewHours * 10.0f) / 10.0f);
  json.set("disease/model", "rule-based placeholder (G3: edge ML)");

  json.set("alerts/npk_low", (bool)(r.alerts & ALERT_NPK_LOW));
  json.set("alerts/water_ingress", (bool)(r.alerts & ALERT_WATER_INGRESS));

  json.set("health/green_lamp", "ON");
  json.set("health/red_lamp", (r.flags & FLAG_ERROR) ? "ON" : "OFF");
  json.set("health/wifi_ok", WiFi.status() == WL_CONNECTED);
  json.set("health/bmp180_ok", (bool)(r.flags & FLAG_BMP_OK));
  json.set("health/dht_ok", (bool)(r.flags & FLAG_DHT_OK));
  json.set("health/npk_ok", (bool)(r.flags & FLAG_NPK_OK));
  json.set("health/soil_sensor_ok", (bool)(r.flags & FLAG_SOIL_OK));
  json.set("health/rain_sensor_ok", (bool)(r.flags & FLAG_RAIN_OK));
  json.set("health/reset_reason", resetReasonText(resetReason));
  json.set("health/valve_open_at_reset", valveWasOpenAtReset);
  json.set("health/buffered_records", (int)uxQueueMessagesWaiting(logQueue));
  json.set("health/dropped_records", (int)logDropped);
}

// Measures initial boot latency using NTP timestamp vs Firebase server timestamp
void measureInitialCloudLatency() {
  uint64_t mcuSendEpochMs = getEpochMillis();
  unsigned long tStartMs = millis();

  if (Firebase.RTDB.setTimestamp(&fbdo, FIREBASE_BENCH_PATH)) {
    bootCloudLatencyMs = millis() - tStartMs;
    lastCloudLatencyMs = bootCloudLatencyMs;

    uint64_t firebaseServerEpochMs = fbdo.to<uint64_t>();
    long oneWayEstMs = (long)(bootCloudLatencyMs / 2);
    clockSkewMs = (long)((int64_t)firebaseServerEpochMs - (int64_t)(mcuSendEpochMs + oneWayEstMs));

    logf("\n--- BOOT CLOUD LATENCY BENCHMARK ---\n");
    logf("MCU Send Timestamp    : %llu ms (%s)\n", mcuSendEpochMs, getIsoTimestamp().c_str());
    logf("Firebase Server Stamp : %llu ms\n", firebaseServerEpochMs);
    logf("Cloud Round-Trip (RTT): %lu ms (Est. One-Way: %ld ms)\n", bootCloudLatencyMs, oneWayEstMs);
    logf("NTP vs Server Offset  : %ld ms\n", clockSkewMs);
  } else {
    logf("Boot Latency Check Failed: %s\n", fbdo.errorReason().c_str());
  }
}

// Uploads up to maxRecords from the backlog, oldest first. Returns false on an upload error.
bool flushLogQueue(int maxRecords) {
  for (int sent = 0; sent < maxRecords; sent++) {
    LogRecord r;
    if (xQueuePeek(logQueue, &r, 0) != pdTRUE) {
      return true;   // backlog empty
    }
    esp_task_wdt_reset();
    FirebaseJson json;
    buildRecordJson(r, json);
    if (!Firebase.RTDB.pushJSON(&fbdo, FIREBASE_LOGS_PATH, &json)) {
      logf("Firebase Logs   : upload failed (%s), %u records kept\n",
           fbdo.errorReason().c_str(), (unsigned)uxQueueMessagesWaiting(logQueue));
      return false;
    }
    // Remove it only if it is still at the front (controlTask may have dropped it meanwhile)
    xSemaphoreTake(logQueueMutex, portMAX_DELAY);
    LogRecord front;
    if (xQueuePeek(logQueue, &front, 0) == pdTRUE && front.seq == r.seq) {
      xQueueReceive(logQueue, &front, 0);
    }
    xSemaphoreGive(logQueueMutex);
  }
  return true;
}

void cloudTask(void* pv) {
  esp_task_wdt_add(NULL);

  logf("Connecting to Wi-Fi '%s'...\n", WIFI_SSID);
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  // SNTP keeps retrying and re-syncing in the background once Wi-Fi is up
  configTzTime(TZ_EGYPT, NTP_SERVER_1, NTP_SERVER_2);

  config.database_url = DATABASE_URL;
  config.signer.tokens.legacy_token = DATABASE_SECRET;
  config.timeout.socketConnection = 10 * 1000;   // bound how long one cloud call can block
  config.timeout.serverResponse   = 10 * 1000;
  Firebase.begin(&config, &auth);
  Firebase.reconnectWiFi(true);

  bool bootBenchmarkDone = false;
  bool wasConnected      = false;
  bool latestPending     = false;
  LogRecord latestRec;
  uint32_t lastWifiRetryMs = millis();
  TickType_t lastWake = xTaskGetTickCount();

  for (;;) {
    esp_task_wdt_reset();
    uint32_t now = millis();
    bool connected = (WiFi.status() == WL_CONNECTED);
    setFault(FAULT_WIFI, !connected);

    if (connected != wasConnected) {
      logf("Wi-Fi           : %s\n", connected ? "connected" : "DISCONNECTED");
      wasConnected = connected;
    }
    if (!connected && now - lastWifiRetryMs >= WIFI_RETRY_INTERVAL_MS) {
      lastWifiRetryMs = now;
      WiFi.reconnect();
    }

    if (xQueueReceive(latestQueue, &latestRec, 0) == pdTRUE) {
      latestPending = true;
    }

    bool online = connected && Firebase.ready();
    if (online) {
      if (!bootBenchmarkDone && clockValid()) {
        measureInitialCloudLatency();
        bootBenchmarkDone = true;
      }

      bool ok = true;
      if (latestPending) {
        esp_task_wdt_reset();
        FirebaseJson latest;
        buildRecordJson(latestRec, latest);
        unsigned long t0 = millis();
        if (Firebase.RTDB.setJSON(&fbdo, FIREBASE_LATEST_PATH, &latest)) {
          lastCloudLatencyMs = millis() - t0;
          latestPending = false;
          logf("Firebase Cloud  : latest #%lu saved at %s (Sync Latency: %lu ms)\n",
               (unsigned long)latestRec.seq, isoFromEpochMs(latestRec.epochMs).c_str(), lastCloudLatencyMs);
        } else {
          ok = false;
          logf("Firebase Cloud  : ERROR - %s\n", fbdo.errorReason().c_str());
        }
      }
      ok = flushLogQueue(FLUSH_PER_PASS) && ok;
      setFault(FAULT_CLOUD, !ok);
    } else {
      // Offline: records wait in logQueue (up to 24 h)
      setFault(FAULT_CLOUD, latestPending || uxQueueMessagesWaiting(logQueue) > 0);
    }

    vTaskDelayUntil(&lastWake, pdMS_TO_TICKS(CLOUD_TASK_PERIOD_MS));
  }
}

// =====================================================================
// 14. TASK: STATUS LAMPS
// =====================================================================
void statusLampTask(void* pv) {
  esp_task_wdt_add(NULL);
  for (;;) {
    esp_task_wdt_reset();
    digitalWrite(LAMP_GREEN, RELAY_ON);
    digitalWrite(LAMP_RED, anyFault() ? RELAY_ON : RELAY_OFF);
    vTaskDelay(pdMS_TO_TICKS(LAMP_TASK_PERIOD_MS));
  }
}

// ==========================================
// 15. SETUP: safe outputs, RTOS objects, tasks
// ==========================================
void setup() {
  // Safe Boot: Valve OFF, Green Lamp ON immediately, Red Lamp OFF
  pinMode(RELAY_VALVE, OUTPUT); digitalWrite(RELAY_VALVE, RELAY_OFF);
  pinMode(RELAY_AUX, OUTPUT);   digitalWrite(RELAY_AUX, RELAY_OFF);
  pinMode(LAMP_GREEN, OUTPUT);  digitalWrite(LAMP_GREEN, RELAY_ON);
  pinMode(LAMP_RED, OUTPUT);    digitalWrite(LAMP_RED, RELAY_OFF);

  Serial.begin(115200);

  // RTOS objects first (logf needs printMutex)
  faultEvents   = xEventGroupCreate();
  valveMutex    = xSemaphoreCreateMutex();
  printMutex    = xSemaphoreCreateMutex();
  logQueueMutex = xSemaphoreCreateMutex();
  sensorQueue   = xQueueCreate(1, sizeof(SensorSnapshot));
  latestQueue   = xQueueCreate(1, sizeof(LogRecord));
  logQueue      = xQueueCreate(LOG_BUFFER_SIZE, sizeof(LogRecord));
  if (!faultEvents || !valveMutex || !printMutex || !logQueueMutex ||
      !sensorQueue || !latestQueue || !logQueue) {
    Serial.println("FATAL: could not allocate RTOS objects, restarting");
    delay(1000);
    ESP.restart();
  }

  setupWatchdog();

  // Why did we boot? A watchdog/crash/brownout reset means the valve may have
  // been switched mid-cycle (brownout often = solenoid inrush current).
  resetReason = esp_reset_reason();
  if (rtcMagic != RTC_STATE_MAGIC || resetReason == ESP_RST_POWERON) {
    rtcMagic       = RTC_STATE_MAGIC;
    rtcCyclesToday = 0;
    rtcDayKey      = -1;
    rtcValveOpen   = 0;
  }
  valveWasOpenAtReset = (rtcValveOpen == 1);
  rtcValveOpen = 0;
  abnormalReset = isAbnormalReset(resetReason);
  logf("\nReset reason    : %s%s\n", resetReasonText(resetReason),
       valveWasOpenAtReset ? " (valve was OPEN at reset)" : "");

  // After an abnormal reset, start with a soak cooldown so a reboot loop
  // cannot keep re-opening the valve every few seconds.
  if (abnormalReset) {
    valveClosedAt = millis();
    valveReason = "Standby (Restart hold after abnormal reset)";
    setFault(FAULT_RESET, true);
  }
  controlHeartbeatMs = millis();

  //                       function          name        stack  arg   prio  handle         core
  xTaskCreatePinnedToCore(valveSafetyTask, "valveSafety", 3072,  NULL, 5, &hValveSafety, 1);
  xTaskCreatePinnedToCore(controlTask,     "control",     6144,  NULL, 4, &hControl,     1);
  xTaskCreatePinnedToCore(sensorTask,      "sensor",      4096,  NULL, 3, &hSensor,      1);
  xTaskCreatePinnedToCore(cloudTask,       "cloud",       16384, NULL, 2, &hCloud,       0);
  xTaskCreatePinnedToCore(statusLampTask,  "lamps",       2048,  NULL, 1, &hLamp,        1);

  logf("\n--- AGRI-TWIN IRRIGATION NODE ONLINE (FreeRTOS, 5 tasks) ---\n");
}

// The Arduino loop task is not needed: all work runs in the tasks above.
void loop() {
  vTaskDelete(NULL);
}
