"""
AKTIVITAS 1 — Stream Simulator Generator
Jalankan file ini di terminal PERTAMA dan biarkan terus berjalan.
Tekan Ctrl+C untuk menghentikan.

Cara jalankan:
    python aktivitas1_simulator.py
"""
import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

import time
from datetime import datetime, timedelta
import random

from pyspark.sql import SparkSession

# ─────────────────────────────────────────
# Inisialisasi Spark Session
# ─────────────────────────────────────────
spark = SparkSession.builder \
    .appName("PENS_Stream_Audit") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("=" * 50)
print("  Spark Session siap.")
print("=" * 50)

# ─────────────────────────────────────────
# Persiapan Direktori Landing Zone
# ─────────────────────────────────────────
LANDING_DIR = "stream_input_directory"
os.makedirs(LANDING_DIR, exist_ok=True)
print(f"[INFO] Landing zone: '{LANDING_DIR}/' siap.")
print("[INFO] Memulai simulator log... (Ctrl+C untuk stop)\n")

# ─────────────────────────────────────────
# Loop Generator
# ─────────────────────────────────────────
file_index = 1
try:
    while True:
        current_time = datetime.now()

        # --- Data Normal (waktu sekarang) ---
        normal_time_str = current_time.strftime("%Y-%m-%d %H:%M:%S")
        ip_normal       = f"192.168.1.{random.randint(1, 100)}"
        status_normal   = random.choice(["SUCCESS", "FAILED", "SUCCESS"])

        # --- Late Data (mundur 25 menit) ---
        late_time     = current_time - timedelta(minutes=25)
        late_time_str = late_time.strftime("%Y-%m-%d %H:%M:%S")
        ip_late       = "10.0.0.99"
        status_late   = "ATTACK_DETECTED"

        # --- Tulis CSV (tanpa header) ---
        csv_content  = f"{normal_time_str},{ip_normal},{status_normal}\n"
        csv_content += f"{late_time_str},{ip_late},{status_late}\n"

        filename = f"{LANDING_DIR}/log_{file_index}.csv"
        with open(filename, "w") as f:
            f.write(csv_content)

        print(f"[{current_time.strftime('%H:%M:%S')}] File log_{file_index}.csv terbuat")
        print(f"  NORMAL : {normal_time_str} | {ip_normal} | {status_normal}")
        print(f"  LATE   : {late_time_str} | {ip_late} | {status_late}")
        print(f"  Selisih: 25 menit (late data)\n")

        file_index += 1
        time.sleep(10)

except KeyboardInterrupt:
    print("\n[STOP] Simulator dihentikan oleh user.")
    print(f"[INFO] Total file terbuat: {file_index - 1}")