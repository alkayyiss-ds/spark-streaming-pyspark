"""
AKTIVITAS 2 — Windowing Audit (Tanpa Watermark)
Jalankan file ini di terminal KEDUA sementara aktivitas1 masih berjalan.

Cara jalankan:
    python aktivitas2_windowing.py

Script ini akan:
1. Membaca stream dari stream_input_directory/
2. Menerapkan Tumbling Window 10 menit
3. Menampilkan hasil setiap 15 detik selama 3 menit
   (agar terlihat late data masuk ke window lama)
"""
import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, to_timestamp

# ─────────────────────────────────────────
# Inisialisasi Spark Session
# ─────────────────────────────────────────
spark = SparkSession.builder \
    .appName("PENS_Stream_Audit") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("=" * 55)
print("  AKTIVITAS 2 — Tumbling Window (Tanpa Watermark)")
print("=" * 55)

# ─────────────────────────────────────────
# Step 1: Baca stream dari landing zone
# ─────────────────────────────────────────
LANDING_DIR = "stream_input_directory"
input_schema = "event_time STRING, ip_address STRING, status STRING"

streaming_df = spark.readStream \
    .schema(input_schema) \
    .csv(LANDING_DIR)

# ─────────────────────────────────────────
# Step 2: Konversi STRING → TIMESTAMP + Windowing
# ─────────────────────────────────────────
timestamped_df = streaming_df.withColumn(
    "event_time",
    to_timestamp(col("event_time"), "yyyy-MM-dd HH:mm:ss")
)

windowed_count = timestamped_df \
    .groupBy(
        window(col("event_time"), "10 minutes"),
        col("status")
    ).count()

# ─────────────────────────────────────────
# Step 3: Sink ke memori (outputMode complete)
# ─────────────────────────────────────────
query_window = windowed_count.writeStream \
    .format("memory") \
    .queryName("window_audit_table") \
    .outputMode("complete") \
    .start()

print("[INFO] Stream berjalan... Menampilkan hasil setiap 15 detik.")
print("[INFO] Perhatikan: late data (25 menit lalu) tetap masuk ke window lama!\n")

# ─────────────────────────────────────────
# Step 4: Query berulang untuk observasi
# ─────────────────────────────────────────
try:
    iteration = 1
    while True:
        time.sleep(15)
        print(f"\n{'─' * 55}")
        print(f"  Snapshot #{iteration} — {time.strftime('%H:%M:%S')}")
        print(f"{'─' * 55}")

        spark.sql("""
            SELECT
                window.start AS window_start,
                window.end   AS window_end,
                status,
                count
            FROM window_audit_table
            ORDER BY window.start DESC
        """).show(truncate=False)

        print("  [ANALISIS] Cek apakah ada 2 window berbeda?")
        print("  [ANALISIS] Window lama = late data 25 menit lalu masih terhitung!\n")

        iteration += 1

except KeyboardInterrupt:
    print("\n[STOP] Observasi dihentikan.")
    query_window.stop()
    print("[INFO] Query stream dihentikan.")