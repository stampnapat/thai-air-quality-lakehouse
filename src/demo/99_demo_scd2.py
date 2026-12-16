# Databricks notebook source
# MAGIC %run ../notebooks/05_silver_dim_station $run_stream="false"

# COMMAND ----------

# run_stream="false": ได้แค่ฟังก์ชันจาก 05 ไม่รัน stream จริง ไม่เลื่อน checkpoint ของ job
spark.sql(f"USE CATALOG {CATALOG}")  # catalog เดียวกับ 05 (widget) ไม่ hardcode
DEMO_TABLE = f"{CATALOG}.silver.dim_station_demo"
spark.sql(f"CREATE OR REPLACE TABLE {DEMO_TABLE} SHALLOW CLONE {DIM_TABLE}")
real_o64_rows = spark.table(DIM_TABLE).filter("station_id = 'o64'").count()
print("สร้างสำเนาแล้ว:", spark.table(DEMO_TABLE).count(), "แถว")

# COMMAND ----------

from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F

# เวลาปัจจุบัน (ไทย) ใหม่กว่าเวอร์ชันปัจจุบันเสมอ MERGE จึงสร้างเวอร์ชันใหม่ ไม่เงียบเฉย
now_bkk = datetime.now(timezone(timedelta(hours=7))).replace(tzinfo=None)

moved = (
    spark.table(DEMO_TABLE)
    .filter("station_id = 'o64' AND is_current")
    .select("station_id", "name_th", "name_en", "station_type")
    .withColumn("area_th", F.lit("ต.ศรีภูมิ อ.เมือง, เชียงใหม่"))
    .withColumn("area_en", F.lit("Si Phum, Mueang, Chiang Mai"))
    .withColumn("province_th", F.lit("เชียงใหม่"))
    .withColumn("lat", F.lit(18.7883))
    .withColumn("lon", F.lit(98.9853))
    .withColumn("valid_from", F.expr(f"TIMESTAMP_NTZ '{now_bkk:%Y-%m-%d %H:%M:%S}'"))
    .withColumn("attr_hash", F.sha2(F.to_json(F.struct(*TRACKED_COLS)), 256))
)

scd2_merge(moved, DEMO_TABLE)   # ฟังก์ชันตัวเดียวกับที่ pipeline จริงใช้

display(spark.table(DEMO_TABLE)
        .filter("station_id = 'o64'")
        .select("station_sk", "station_id", "province_th", "lat", "lon",
                "valid_from", "valid_to", "is_current")
        .orderBy("valid_from"))
after = spark.table(DIM_TABLE).filter("station_id = 'o64'").count()
print(f"ตารางจริงมี o64: {after} แถว (ก่อน demo {real_o64_rows}: ต้องเท่ากัน)")


# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY silver.dim_station_demo

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT station_sk, station_id, province_th, valid_to, is_current
# MAGIC FROM silver.dim_station_demo VERSION AS OF 0
# MAGIC WHERE station_id = 'o64'

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {DEMO_TABLE}")
print("ลบสำเนาแล้ว")


# COMMAND ----------

# MAGIC %md
# MAGIC