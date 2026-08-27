"""
AKTIVITAS 3 — Watermarking & Memory Purging
Jalankan file ini di terminal KETIGA (simulator masih berjalan).

Cara jalankan:
    python aktivitas3_watermark.py

Script ini akan:
1. Menjalankan stream dengan watermark 10 menit
2. Secara otomatis mensimulasikan dua skenario stress test:
   - Fase A: late data 5 menit  (dalam toleransi → DITERIMA)
   - Fase B: late data 25 menit (luar toleransi  → DI-DROP)
3. Menampilkan perbandingan hasil Aktivitas 2 vs Aktivitas 3
"""
import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

import time
from datetime import datetime, timedelta
import random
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
print("=" * 60)
print("  AKTIVITAS 3 — Watermarking & Memory Purging")
print("=" * 60)

LANDING_DIR = "stream_input_directory"

# ─────────────────────────────────────────
# Setup stream dengan WATERMARK
# ─────────────────────────────────────────
input_schema = "event_time STRING, ip_address STRING, status STRING"

streaming_df = spark.readStream \
    .schema(input_schema) \
    .csv(LANDING_DIR)

timestamped_df = streaming_df.withColumn(
    "event_time",
    to_timestamp(col("event_time"), "yyyy-MM-dd HH:mm:ss")
)

# Perbedaan utama dari Aktivitas 2: .withWatermark() di sini
watermarked_count = timestamped_df \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "10 minutes"),
        col("status")
    ).count()

query_watermark = watermarked_count.writeStream \
    .format("memory") \
    .queryName("watermark_audit_table") \
    .outputMode("update") \
    .start()

print("[INFO] Watermarked stream berjalan (toleransi: 10 menit)\n")


# ─────────────────────────────────────────
# Helper: tulis file CSV manual untuk stress test
# ─────────────────────────────────────────
def write_stress_file(late_minutes: int, file_suffix: str):
    """Tulis 1 file CSV dengan late data sebesar late_minutes."""
    current_time = datetime.now()
    normal_str   = current_time.strftime("%Y-%m-%d %H:%M:%S")
    late_time    = current_time - timedelta(minutes=late_minutes)
    late_str     = late_time.strftime("%Y-%m-%d %H:%M:%S")

    content  = f"{normal_str},192.168.1.1,SUCCESS\n"
    content += f"{late_str},10.0.0.99,ATTACK_DETECTED\n"

    filename = f"{LANDING_DIR}/stress_{file_suffix}.csv"
    with open(filename, "w") as f:
        f.write(content)
    print(f"  → File {filename} ditulis (late: {late_minutes} menit)")
    return filename


# ─────────────────────────────────────────
# Helper: tampilkan tabel hasil
# ─────────────────────────────────────────
def show_watermark_table(label: str):
    print(f"\n{'─' * 60}")
    print(f"  {label}")
    print(f"{'─' * 60}")
    spark.sql("""
        SELECT
            window.start AS window_start,
            window.end   AS window_end,
            status,
            count
        FROM watermark_audit_table
        ORDER BY window.start DESC
    """).show(truncate=False)


def show_comparison():
    """Tampilkan kedua tabel berdampingan untuk laporan."""
    print(f"\n{'=' * 60}")
    print("  PERBANDINGAN AKTIVITAS 2 vs AKTIVITAS 3")
    print(f"{'=' * 60}")

    print("\n[A2] window_audit_table — TANPA WATERMARK:")
    print("     (late data 25 menit masih masuk!)")
    try:
        spark.sql("""
            SELECT window.start AS w_start, window.end AS w_end,
                   status, count
            FROM window_audit_table
            ORDER BY window.start DESC
        """).show(truncate=False)
    except Exception:
        print("  [INFO] Tabel A2 tidak tersedia di sesi ini.")
        print("  [INFO] Jalankan aktivitas2_windowing.py terlebih dahulu,")
        print("         lalu screenshot tabelnya untuk laporan.\n")

    print("\n[A3] watermark_audit_table — DENGAN WATERMARK 10 menit:")
    print("     (late data 25 menit di-DROP!)")
    spark.sql("""
        SELECT window.start AS w_start, window.end AS w_end,
               status, count
        FROM watermark_audit_table
        ORDER BY window.start DESC
    """).show(truncate=False)


# ─────────────────────────────────────────
# SKENARIO STRESS TEST
# ─────────────────────────────────────────
try:
    # -- Fase awal: tunggu stream stabil --
    print("[FASE 0] Menunggu stream stabil (20 detik)...")
    time.sleep(20)

    # ── UJI COBA 1: Late 5 menit (dalam toleransi) ──────────────
    print("\n" + "═" * 60)
    print("  UJI COBA 1 — Late Data 5 Menit (dalam toleransi 10m)")
    print("═" * 60)
    write_stress_file(late_minutes=5, file_suffix="late5a")
    write_stress_file(late_minutes=5, file_suffix="late5b")
    print("  Menunggu Spark memproses (20 detik)...")
    time.sleep(20)
    show_watermark_table("Hasil Uji 1 — Late 5 menit (SEHARUSNYA MASUK)")
    print("\n  [ANALISIS] Data terlambat 5 menit < watermark 10 menit")
    print("  [ANALISIS] → Spark MENERIMA dan menghitung data ini ✓")

    # ── UJI COBA 2: Late 25 menit (melewati batas toleransi) ────
    print("\n" + "═" * 60)
    print("  UJI COBA 2 — Late Data 25 Menit (melewati toleransi 10m)")
    print("═" * 60)
    write_stress_file(late_minutes=25, file_suffix="late25a")
    write_stress_file(late_minutes=25, file_suffix="late25b")
    print("  Menunggu Spark memproses (20 detik)...")
    time.sleep(20)
    show_watermark_table("Hasil Uji 2 — Late 25 menit (SEHARUSNYA DI-DROP)")
    print("\n  [ANALISIS] Data terlambat 25 menit > watermark 10 menit")
    print("  [ANALISIS] → Spark MEN-DROP data ini, tidak muncul di tabel ✓")

    # ── Perbandingan akhir ───────────────────────────────────────
    print("\n  Menunggu 10 detik sebelum tampilkan perbandingan...")
    time.sleep(10)
    show_comparison()

    print("\n" + "=" * 60)
    print("  KESIMPULAN AKTIVITAS 3")
    print("=" * 60)
    print("  • Watermark = batas toleransi keterlambatan data")
    print("  • Late ≤ 10 menit  → diterima, masuk ke window lama")
    print("  • Late > 10 menit  → di-drop, state window lama dihapus dari RAM")
    print("  • Trade-off: watermark besar = RAM besar, toleransi lebih luwes")
    print("  • Watermark kecil  = RAM hemat, tapi data telat banyak terbuang")
    print()

    input("  [Tekan Enter untuk keluar...]\n")

except KeyboardInterrupt:
    print("\n[STOP] Dihentikan oleh user.")

finally:
    query_watermark.stop()
    print("[INFO] Query stream dihentikan. Selesai.")