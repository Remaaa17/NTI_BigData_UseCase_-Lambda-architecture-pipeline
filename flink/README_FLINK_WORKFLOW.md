# 📊 Flink Folder - Complete Workflow Documentation

## 📁 المجلد: `C:\Users\Cairo Lap\OneDrive\Desktop\big_data\BigDataP\flink`

---

## 📋 جدول المحتويات
1. [نظرة عامة](#نظرة-عامة)
2. [الملفات والوظائف](#الملفات-والوظائف)
3. [تدفق البيانات (Data Flow)](#تدفق-البيانات)
4. [الوظائف التفصيلية](#الوظائف-التفصيلية)
5. [البيانات المُخزنة](#البيانات-المخزنة)
6. [كيفية التشغيل](#كيفية-التشغيل)

---

## 🎯 نظرة عامة

هذا المجلد يحتوي على **Speed Layer (Real-Time Processing)** في Lambda Architecture:

```
Kafka (Real-Time Trades)
    ↓
Flink Processing Jobs
    ↓
Kafka Topics (Results) OR InfluxDB (Direct)
    ↓
InfluxDB (Time-Series Database)
    ↓
Grafana (Visualization)
```

---

## 📂 الملفات والوظائف

### 1. **Dockerfile** (516 bytes)
**الوظيفة**: بناء صورة Docker لـ Flink مع PyFlink

**المحتوى**:
```dockerfile
FROM flink:1.20.3-scala_2.12-java11
- تثبيت Python 3
- تثبيت apache-flink==1.20.0
- تنزيل Kafka Connector JAR (3.3.0-1.20)
```

**الاستخدام**:
```bash
docker build -t flink-pyflink:1.20.3 -f Dockerfile .
```

---

### 2. **pyflink_jobs.py** (9,400 bytes) ⭐
**الوظيفة**: وظيفتين PyFlink رئيسيتين - Spread & Alerts

#### **Job 1: Spread** (التنفيذ الافتراضي)
**الأمر**:
```bash
flink run -d -pyclientexec python3 -py pyflink_jobs.py spread
```

**الوظائف**:
1. **metrics_10s()**: احصائيات لكل عملة كل 10 ثواني
   - Input: Kafka `crypto-trades-bybit` + `crypto-trades-kraken`
   - Output: Kafka topic `flink-metrics-10s`
   - البيانات:
     - `trade_count`: عدد الصفقات
     - `usd_volume`: القيمة بالدولار
     - `avg_price`: متوسط السعر (volume-weighted)
     - `min_price`, `max_price`: أقل وأعلى سعر
     - `buy_ratio`: نسبة أوامر الشراء

2. **spread_1m()**: فرق السعر بين Kraken و Bybit كل دقيقة
   - Output: Kafka topic `flink-spread-1m`
   - البيانات:
     - `kraken_price`: السعر في Kraken (volume-weighted)
     - `bybit_price`: السعر في Bybit (volume-weighted)
     - `spread_usd`: الفرق بالدولار
     - `spread_bps`: الفرق بالنقاط الأساسية (basis points)

#### **Job 2: Alerts** (التنبيهات)
**الأمر**:
```bash
flink run -d -pyclientexec python3 -py pyflink_jobs.py alerts
```

**الوظائف**:
1. **large_trades()**: تنبيه للصفقات الكبيرة
   - Bybit: صفقات ≥ $4,898 (top 1%)
   - Kraken: صفقات ≥ $23,698 (top 1%)
   - Output: Kafka topic `flink-alerts`

2. **price_moves()**: تنبيه لتحركات السعر الحادة
   - تحرك السعر ≥ 20 basis points (0.20%) خلال دقيقة واحدة
   - Output: Kafka topic `flink-alerts`

3. **gap_alerts()**: تنبيه لفرق غير طبيعي بين المنصتين
   - فرق ≥ 20 basis points (الطبيعي ~8 bps)
   - Output: Kafka topic `flink-alerts`

4. **gap_average()**: متوسط الفرق آخر 5 دقائق
   - Output: Kafka topic `flink-gap-avg`

---

### 3. **submit_spread_job.sql** (2,978 bytes)
**الوظيفة**: نسخة Flink SQL من وظيفة Spread

**الأمر**:
```bash
flink run -d -s sql -f submit_spread_job.sql
```

**المميزات**:
- SQL بدل Python - أسهل في القراءة والصيانة
- نفس الوظائف: metrics_10s + spread_1m
- Parallelism: 2
- Checkpointing: كل 30 ثانية

**Data Flow**:
```
Kafka: crypto-trades-bybit;crypto-trades-kraken
    ↓
Flink SQL Processing (10s & 1min windows)
    ↓
Kafka Output Topics:
  - flink-metrics-10s
  - flink-spread-1m
```

---

### 4. **submit_alerts_job.sql** (3,005 bytes)
**الوظيفة**: نسخة Flink SQL من وظيفة Alerts

**الأمر**:
```bash
flink run -d -s sql -f submit_alerts_job.sql
```

**التنبيهات**:
1. **Large Trade**: صفقة كبيرة
2. **Price Move**: تحرك سعر حاد
3. **Price Gap**: فرق غير طبيعي بين المنصتين

**Output**: Kafka topics `flink-alerts` + `flink-gap-avg`

---

### 5. **flink_influx_writer.py** (7,287 bytes) ⭐⭐
**الوظيفة**: نسخ نتائج Flink من Kafka إلى InfluxDB

**Data Flow**:
```
Kafka Topics (Flink Results)
    ↓
flink_influx_writer.py (Consumer)
    ↓
InfluxDB (Time-Series Database)
    ↓
Grafana (Dashboards)
```

**Kafka Topics المُراقبة**:
- `flink-metrics-10s` → Measurement: `flink_metrics`
- `flink-spread-1m` → Measurement: `flink_spread`
- `flink-alerts` → Measurement: `flink_alerts`
- `flink-gap-avg` → Measurement: `flink_gap_avg`

**التشغيل**:
```python
docker-compose up -d flink-influx-writer
```

**المميزات**:
- يعمل باستمرار (Kafka Consumer Loop)
- يكتب في InfluxDB بشكل دفعي (Batch Write)
- يتعامل مع Batch Results من Spark أيضاً
- Safe to Restart: نفس الـ window بنفس الوقت = overwrite

---

### 6. **pyflink_direct.py** (5,092 bytes)
**الوظيفة**: بديل - Flink يكتب مباشرة في InfluxDB (بدون Kafka في المنتصف)

**Data Flow**:
```
Kafka (Trades)
    ↓
Flink Processing
    ↓
InfluxDB (Direct HTTP Write)
    ↓
Grafana
```

**الفرق عن الطريقة العادية**:
| العادي | Direct |
|--------|--------|
| Flink → Kafka → Writer → InfluxDB | Flink → InfluxDB |
| 3 مراحل | مرحلتين |
| أكثر مرونة | أسرع |

**التشغيل**:
```bash
flink run -d -pyclientexec python3 -py pyflink_direct.py
```

**ملاحظة**: يستخدم `InfluxWriter` class كـ Scalar UDF يكتب كل صف مباشرة

---

### 7. **verify.flux** (340 bytes)
**الوظيفة**: استعلام Flux للتحقق من البيانات في InfluxDB

**الاستخدام**:
```bash
influx query -f verify.flux
```

**الوظيفة**:
- يجلب آخر سجل من كل measurement
- يستخدم في `finish_project.ps1 -Step verify`
- للتأكد أن البيانات بتوصل لـ InfluxDB

**Measurements المُراقبة**:
- `flink_metrics`
- `flink_spread`
- `flink_alerts`
- `flink_gap_avg`
- `batch_*` (من Spark)

---

## 🔄 تدفق البيانات الكامل (Complete Data Flow)

### **الطريقة 1: عبر Kafka (الافتراضية)**

```
┌─────────────────────────────────────────────────────────┐
│  Producers (WebSocket)                                  │
│  - producer_bybit_kafka.py                             │
│  - producer_kraken_kafka.py                            │
└──────────────────────┬──────────────────────────────────┘
                       ↓
┌─────────────────────────────────────────────────────────┐
│  Kafka Topics                                           │
│  - crypto-trades-bybit                                  │
│  - crypto-trades-kraken                                 │
└──────────────────────┬──────────────────────────────────┘
                       ↓
┌─────────────────────────────────────────────────────────┐
│  Flink Jobs (Speed Layer)                               │
│  ┌─────────────────────────────────────────────────┐   │
│  │ Job 1: Spread & Metrics                         │   │
│  │  - metrics_10s() → flink-metrics-10s            │   │
│  │  - spread_1m() → flink-spread-1m                │   │
│  └─────────────────────────────────────────────────┘   │
│  ┌─────────────────────────────────────────────────┐   │
│  │ Job 2: Alerts                                    │   │
│  │  - large_trades() → flink-alerts                │   │
│  │  - price_moves() → flink-alerts                 │   │
│  │  - gap_alerts() → flink-alerts                  │   │
│  │  - gap_average() → flink-gap-avg                │   │
│  └─────────────────────────────────────────────────┘   │
└──────────────────────┬──────────────────────────────────┘
                       ↓
┌─────────────────────────────────────────────────────────┐
│  Kafka Topics (Results)                                 │
│  - flink-metrics-10s                                    │
│  - flink-spread-1m                                      │
│  - flink-alerts                                         │
│  - flink-gap-avg                                        │
└──────────────────────┬──────────────────────────────────┘
                       ↓
┌─────────────────────────────────────────────────────────┐
│  flink_influx_writer.py                                 │
│  (Kafka Consumer → InfluxDB Writer)                     │
└──────────────────────┬──────────────────────────────────┘
                       ↓
┌─────────────────────────────────────────────────────────┐
│  InfluxDB (Time-Series Database)                        │
│  Bucket: crypto-realtime                                │
│  Measurements:                                          │
│  - flink_metrics                                        │
│  - flink_spread                                         │
│  - flink_alerts                                         │
│  - flink_gap_avg                                        │
└──────────────────────┬──────────────────────────────────┘
                       ↓
┌─────────────────────────────────────────────────────────┐
│  Grafana Dashboards                                     │
│  - Real-Time Metrics                                    │
│  - Price Spread Analysis                                │
│  - Alerts & Notifications                               │
└─────────────────────────────────────────────────────────┘
```

### **الطريقة 2: مباشرة (pyflink_direct.py)**

```
Kafka (Trades)
    ↓
Flink Processing (pyflink_direct.py)
    ↓ (HTTP POST - InfluxDB Line Protocol)
InfluxDB
    ↓
Grafana
```

---

## 📊 البيانات المُخزنة في InfluxDB

### **1. Measurement: `flink_metrics`**
**المصدر**: `flink-metrics-10s` topic  
**التكرار**: كل 10 ثواني لكل (source, base)

```python
{
    # Tags (للفلترة)
    "source": "bybit" / "kraken",
    "base": "BTCUSD" / "ETHUSD" / "XRPUSD" / etc,
    
    # Fields (القيم المُقاسة)
    "trade_count": 150,          # عدد الصفقات
    "usd_volume": 125000.50,     # الحجم بالدولار
    "avg_price": 45678.50,       # متوسط السعر (volume-weighted)
    "min_price": 45650.00,       # أقل سعر
    "max_price": 45700.00,       # أعلى سعر
    "buy_ratio": 0.65,           # نسبة أوامر الشراء (0-1)
    
    # Time
    "window_end": "2026-12-15T14:30:10Z"
}
```

**Grafana Query**:
```flux
from(bucket: "crypto-realtime")
  |> range(start: -1h)
  |> filter(fn: (r) => r._measurement == "flink_metrics")
  |> filter(fn: (r) => r.source == "bybit")
  |> filter(fn: (r) => r.base == "BTCUSD")
```

---

### **2. Measurement: `flink_spread`**
**المصدر**: `flink-spread-1m` topic  
**التكرار**: كل دقيقة لكل base

```python
{
    # Tags
    "base": "BTCUSD",
    
    # Fields
    "kraken_price": 45680.00,    # السعر في Kraken (volume-weighted)
    "bybit_price": 45678.50,     # السعر في Bybit (volume-weighted)
    "spread_usd": 1.50,          # الفرق بالدولار (kraken - bybit)
    "spread_bps": 3.28,          # الفرق بالنقاط الأساسية
    
    # Time
    "window_end": "2026-12-15T14:30:00Z"
}
```

**ملاحظة**: `spread_bps` = `((kraken / bybit) - 1) * 10000`

---

### **3. Measurement: `flink_alerts`**
**المصدر**: `flink-alerts` topic  
**التكرار**: عند حدوث تنبيه

#### **Alert Type 1: Large Trade**
```python
{
    # Tags
    "kind": "large_trade",
    "source": "bybit" / "kraken",
    "base": "BTCUSD",
    "side": "Buy" / "Sell",
    
    # Fields
    "amount": 150000.00,         # قيمة الصفقة بالدولار
    "message": "Large buy: $150,000",
    
    # Time
    "window_end": "2026-12-15T14:30:05Z"
}
```

#### **Alert Type 2: Price Move**
```python
{
    # Tags
    "kind": "price_move",
    "source": "kraken",
    "base": "ETHUSD",
    
    # Fields
    "amount": 25.0,              # التغير × 100 (0.25% = 25)
    "message": "Moved 0.25% within a minute",
    
    # Time
    "window_end": "2026-12-15T14:31:00Z"
}
```

#### **Alert Type 3: Price Gap**
```python
{
    # Tags
    "kind": "price_gap",
    "source": "both",            # دائماً both
    "base": "BTCUSD",
    
    # Fields
    "amount": -50.0,             # الفرق بالنقاط الأساسية (سالب = Kraken أرخص)
    "message": "Kraken 0.50% cheaper than Bybit",
    
    # Time
    "window_end": "2026-12-15T14:32:00Z"
}
```

---

### **4. Measurement: `flink_gap_avg`**
**المصدر**: `flink-gap-avg` topic  
**التكرار**: كل دقيقة

```python
{
    # Tags
    "base": "BTCUSD",
    
    # Fields
    "spread_bps_avg5": 7.5,      # متوسط آخر 5 دقائق
    
    # Time
    "window_end": "2026-12-15T14:33:00Z"
}
```

---

## 🚀 كيفية التشغيل

### **الطريقة 1: Flink SQL Jobs (الحالية)**

```bash
# 1. تشغيل Flink Cluster
docker-compose up -d flink-jobmanager flink-taskmanager

# 2. انتظار Flink cluster
sleep 30

# 3. تشغيل Spread Job
docker exec flink-jobmanager bash -c "/opt/flink/bin/sql-client.sh -f /opt/flink/jobs/submit_spread_job.sql"

# 4. تشغيل Alerts Job
docker exec flink-jobmanager bash -c "/opt/flink/bin/sql-client.sh -f /opt/flink/jobs/submit_alerts_job.sql"

# 5. تشغيل InfluxDB Writer
docker-compose up -d flink-influx-writer
```

### **الطريقة 2: PyFlink Jobs**

```bash
# 1. تشغيل Flink Cluster
docker-compose up -d flink-jobmanager flink-taskmanager

# 2. تشغيل Spread Job
docker exec flink-jobmanager flink run -d \
  -pyclientexec python3 \
  -py /opt/flink/jobs/pyflink_jobs.py spread

# 3. تشغيل Alerts Job
docker exec flink-jobmanager flink run -d \
  -pyclientexec python3 \
  -py /opt/flink/jobs/pyflink_jobs.py alerts

# 4. تشغيل InfluxDB Writer
docker-compose up -d flink-influx-writer
```

### **الطريقة 3: Direct to InfluxDB**

```bash
# تشغيل Direct Job (لا يحتاج flink_influx_writer)
docker exec flink-jobmanager flink run -d \
  -pyclientexec python3 \
  -py /opt/flink/jobs/pyflink_direct.py
```

---

## 🔍 التحقق من التشغيل

### **1. Flink Web UI**
```
http://localhost:8082
```
- يجب أن تشاهد الـ jobs شغالة (RUNNING)
- التحقق من عدد الـ tasks
- مشاهدة الـ DAG

### **2. Kafka Topics**
```bash
# التحقق من Topics
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list

# التحقق من Messages
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic flink-metrics-10s \
  --from-beginning --max-messages 5
```

### **3. InfluxDB**
```bash
# التحقق من Measurements
docker exec influxdb influx query -f /opt/flink/jobs/verify.flux

# عد السجلات
docker exec influxdb influx query '
from(bucket: "crypto-realtime")
  |> range(start: -1h)
  |> filter(fn: (r) => r._measurement == "flink_metrics")
  |> count()
'
```

### **4. Grafana**
```
http://localhost:3000
Username: admin
Password: (GF_SECURITY_ADMIN_PASSWORD in your .env)
```
- افتح Dashboard
- تحقق من البيانات الحديثة
- تحقق من الـ Alerts

---

## 📝 ملاحظات مهمة

### **الوضع الحالي (ديسمبر 2026)**:

✅ **شغال**:
- Flink Cluster (JobManager + TaskManager)
- Flink SQL Jobs في Web UI (Bybit + Kraken)
- Kafka Producers
- InfluxDB
- Grafana

❌ **مش شغال**:
- Flink SQL Jobs بتكتب Print فقط (مش Kafka)
- flink_influx_writer مش شغال (محتاج Kafka topics من Flink)
- الـ data بتوصل InfluxDB من Standalone Processors مش من Flink

### **الحل لربط Flink بـ InfluxDB**:

**الخيار 1**: تعديل الـ SQL Jobs لتكتب في Kafka بدل Print
```sql
-- بدل
WITH ('connector' = 'print')

-- استخدم
WITH ('connector' = 'kafka', 'topic' = 'flink-metrics-10s', ...)
```

**الخيار 2**: استخدام `submit_spread_job.sql` و `submit_alerts_job.sql` بدل الحاليين

**الخيار 3**: استخدام `pyflink_direct.py` للكتابة المباشرة

---

## 🎯 الخلاصة

| الملف | الوظيفة | Input | Output | Status |
|-------|---------|-------|--------|--------|
| `pyflink_jobs.py` | PyFlink Jobs (Spread + Alerts) | Kafka trades | Kafka topics | ⏸️ Not Active |
| `submit_spread_job.sql` | Flink SQL (Metrics + Spread) | Kafka trades | Kafka topics | ⏸️ Not Active |
| `submit_alerts_job.sql` | Flink SQL (Alerts) | Kafka trades | Kafka topics | ⏸️ Not Active |
| `flink_influx_writer.py` | Kafka → InfluxDB | Kafka topics | InfluxDB | ⏸️ Waiting for Kafka topics |
| `pyflink_direct.py` | Direct Write | Kafka trades | InfluxDB | ⏸️ Not Active |
| `Dockerfile` | Build Flink+PyFlink Image | - | Docker Image | ✅ Used |
| `verify.flux` | Verify InfluxDB Data | - | - | ✅ Available |

**الملفات الحالية الشغالة**: SQL jobs بس بيطبعوا (Print Sink)  
**الملفات المفروض تشتغل**: `submit_spread_job.sql` + `submit_alerts_job.sql` + `flink_influx_writer.py`

---

## 📧 المراجع والمصادر

- **Flink Documentation**: https://flink.apache.org/
- **PyFlink Guide**: https://nightlies.apache.org/flink/flink-docs-master/docs/dev/python/
- **InfluxDB Line Protocol**: https://docs.influxdata.com/influxdb/v2/reference/syntax/line-protocol/
- **Kafka Connector**: https://nightlies.apache.org/flink/flink-docs-master/docs/connectors/table/kafka/

---

**آخر تحديث**: 16 ديسمبر 2026  
**الحالة**: Speed Layer شغال مع Print Sink، محتاج ربط بـ InfluxDB
