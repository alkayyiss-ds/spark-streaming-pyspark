# ⚡ PySpark Streaming — Real-time Data Processing

<div align="center">

![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.11+-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Streaming](https://img.shields.io/badge/Streaming-Real--time-FF6B35?style=for-the-badge)

**Real-time data stream processing with PySpark Structured Streaming**

</div>

---

## 📌 Overview

Implementasi **PySpark Structured Streaming** untuk memproses data stream secara real-time. Project ini mencakup 3 aktivitas utama: stream simulation, watermarking untuk late data handling, dan windowed aggregation.

## 📂 Project Structure

```
spark-streaming-pyspark/
├── aktivitas_simulator.py    # Aktivitas 1: Stream data generator/simulator
├── aktivitas_watermark.py    # Aktivitas 2: Watermarking untuk late data
├── aktivitas_windowing.py    # Aktivitas 3: Windowed aggregation
└── stream_input_directory/   # Direktori input stream (data di-generate runtime)
```

## 🔬 Aktivitas

### Aktivitas 1 — Stream Simulator
```python
# Generate data stream secara real-time ke direktori input
python aktivitas_simulator.py
```
Membuat data stream simulasi yang secara terus-menerus menulis file ke direktori input.

### Aktivitas 2 — Watermarking
```python
# Proses stream dengan watermark untuk handle late-arriving data
python aktivitas_watermark.py
```
Menggunakan `withWatermark()` untuk menangani data yang terlambat datang (late data).

### Aktivitas 3 — Windowed Aggregation
```python
# Sliding/tumbling window aggregation
python aktivitas_windowing.py
```
Melakukan agregasi berbasis window waktu (tumbling/sliding window).

## 🚀 Cara Menjalankan

### Prerequisites
```bash
# Install PySpark
pip install pyspark

# Windows: Set HADOOP_HOME
set HADOOP_HOME=C:\hadoop
set PATH=%HADOOP_HOME%\bin;%PATH%
```

### Jalankan Pipeline

**Terminal 1** — Mulai stream generator:
```bash
python aktivitas_simulator.py
```

**Terminal 2** — Proses dengan watermark:
```bash
python aktivitas_watermark.py
```

**Terminal 3** — Window aggregation:
```bash
python aktivitas_windowing.py
```

## 📚 Konsep yang Diimplementasikan

| Konsep | Implementasi |
|--------|-------------|
| **Structured Streaming** | `spark.readStream.format("csv")` |
| **Watermarking** | `.withWatermark("timestamp", "10 minutes")` |
| **Window Functions** | `.groupBy(window("timestamp", "5 minutes"))` |
| **Output Modes** | `append`, `complete`, `update` |

---

<div align="center">
By <a href="https://github.com/alkayyiss-ds">alkayyiss-ds</a> | Big Data Processing — EEPIS
</div>
