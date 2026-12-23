# شرح تفصيلي: Flink → InfluxDB Data Flow

## 📁 الملفات الموجودة:

### 1. **flink_influx_writer.py** ✅ (شغال)
**الوظيفة**: يقرأ نتائج Flink من Kafka ويكتبها في InfluxDB

**Data Flow**:
```
Flink Jobs → Kafka Topics → flink_influx_writer.py → InfluxDB → Grafana
```

**Kafka Topics المستخدمة**:
- `flink-metrics-10s` → Measurement: `flink_metrics`
- `flink-spread-1m` → Measurement: `flink_spread`
- `flink-alerts` → Measurement: `flink_alerts`
- `flink-gap-avg` → Measurement: `flink_gap_avg`

**البيانات المُخزنة في InfluxDB**:

#### A. `flink_metrics` (كل 10 ثواني لكل symbol):
```python
{
    "source": "bybit" / "kraken",
    "base": "BTCUSD" / "ETHUSD" / etc,
    "trade_count": 150,          # عدد الصفقات
    "volume": 25.5,              # الحجم المتداول
    "avg_price": 45678.50,       # متوسط السعر
    "min_price": 45650.00,       # أقل سعر
    "max_price": 45700.00,       # أعلى سعر
    "spread": 50.00,             # الفرق بين أعلى وأقل سعر
    "buy_ratio": 0.65,           # نسبة أوامر الشراء
    "window_end": "2026-12-15T14:30:00Z"
}
```

#### B. `flink_spread` (كل دقيقة):
```python
{
    "base": "BTCUSD",
    "bybit_price": 45678.50,
    "kraken_price": 45680.00,
    "spread_bps": 3.28,          # الفرق بالنقاط الأساسية
    "window_end": "2026-12-15T14:30:00Z"
}
```

#### C. `flink_alerts` (التنبيهات):
```python
# 1. Large Trade Alert
{
    "kind": "large_trade",
    "source": "bybit",
    "base": "BTCUSD",
    "side": "Buy",
    "amount": 150000.00,         # قيمة الصفقة بالدولار
    "message": "Large buy: $150,000",
    "window_end": "2026-12-15T14:30:00Z"
}

# 2. Price Move Alert
{
    "kind": "price_move",
    "source": "kraken",
    "base": "ETHUSD",
    "amount": 2.5,               # التغير بالنسبة المئوية × 100
    "message": "Moved 2.50% within a minute",
    "window_end": "2026-12-15T14:30:00Z"
}

# 3. Price Gap Alert
{
    "kind": "price_gap",
    "base": "BTCUSD",
    "amount": -5.0,              # الفرق بين المنصتين
    "message": "Kraken 5.00% cheaper than Bybit",
    "window_end": "2026-12-15T14:30:00Z"
}
```

#### D. `flink_gap_avg` (متوسط الفرق):
```python
{
    "base": "BTCUSD",
    "avg_spread_bps": 3.5,       # متوسط الفرق آخر 5 دقائق
    "window_end": "2026-12-15T14:30:00Z"
}
```

---

### 2. **pyflink_direct.py** (بديل - كتابة مباشرة)
**الوظيفة**: Flink يكتب مباشرة في InfluxDB بدون Kafka في المنتصف

**Data Flow**:
```
Kafka (Trades) → Flink Job → InfluxDB → Grafana
                (بدون Kafka في المنتصف)
```

**الفرق**: 
- `flink_influx_writer.py` يقرأ من Kafka topics (Flink → Kafka → Writer → InfluxDB)
- `pyflink_direct.py` يكتب مباشرة (Flink → InfluxDB)

---

### 3. **pyflink_jobs.py** (SQL Jobs Definitions)
يحتوي على تعريفات الـ Flink jobs:
- `metrics_10s()` - احصائيات كل 10 ثواني
- `spread_1m()` - فرق السعر كل دقيقة
- `large_trades()` - تنبيه للصفقات الكبيرة
- `price_moves()` - تنبيه لتحركات السعر
- `gap_alerts()` - تنبيه للفرق بين المنصات

---

## 🔄 الوضع الحالي (ما الشغال فعلاً):

### ✅ شغال:
1. **Flink SQL Jobs** (في Web UI):
   - `Bybit Crypto Trading Analytics`
   - `Kraken Crypto Trading Analytics`
   - **Output**: Print فقط (logs) - **مش بيكتب في InfluxDB**

2. **flink_influx_writer.py**:
   - **مفروض** يقرأ من Kafka topics: `flink-metrics-10s`, `flink-spread-1m`, إلخ
   - **المشكلة**: الـ SQL jobs بتكتب في Print sink مش في Kafka!

### ❌ المشكلة:
**Flink SQL jobs → Print Sink (Console)**  
**❌ NOT → Kafka Topics → InfluxDB**

---

## 🎯 الحل لربط Flink بـ InfluxDB:

### الخيار 1: تعديل الـ SQL Jobs لتكتب في Kafka
بدل `'connector' = 'print'` نستخدم `'connector' = 'kafka'`

### الخيار 2: استخدام pyflink_direct.py
تشغيل `pyflink_direct.py` بدل الـ SQL jobs

### الخيار 3: تشغيل الـ Standalone Processors (الموجودة حالياً)
الـ containers: `pyflink-bybit-fixed` و `pyflink-kraken-new` بيكتبوا في InfluxDB مباشرة

---

## 📊 Data في InfluxDB (من Standalone Processors):

**Measurements المتوقعة**:
- `crypto_trades` - بيانات الصفقات المجمعة
- Tags: `source` (bybit/kraken), `symbol` (BTCUSD/ETHUSD)
- Fields: `trade_count`, `volume`, `avg_price`, `min_price`, `max_price`, `spread`, `buy_ratio`

---

## 📝 الملخص:

| Component | Status | Output |
|-----------|--------|--------|
| Flink SQL Jobs (Web UI) | ✅ شغال | Print only (logs) |
| Standalone Processors | ✅ شغال | InfluxDB ✓ |
| flink_influx_writer.py | ⏸️ مش شغال | يحتاج Kafka topics من Flink |
| pyflink_direct.py | ⏸️ مش مُفعّل | بديل للكتابة المباشرة |
| Grafana Dashboards | ✅ شغال | يقرأ من InfluxDB ✓ |

**الخلاصة**: الـ data بتوصل لـ InfluxDB من الـ **Standalone Processors** مش من الـ **Flink SQL Jobs**.
