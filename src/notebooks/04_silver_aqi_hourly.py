# Databricks notebook source

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "air_quality")  # job parameter; dev target uses air_quality_dev
CATALOG = dbutils.widgets.get("catalog")
BRONZE_TABLE = f"{CATALOG}.bronze.air4thai_aqi"
SILVER_TABLE = f"{CATALOG}.silver.aqi_hourly"
CHECKPOINT = f"/Volumes/{CATALOG}/silver/checkpoints/aqi_hourly"
STALE_MINUTES = 180  # ค่าที่เก่าเกิน 3 ชม. ตอนดึงมา = สถานีค้าง


# 1) กฎทำความสะอาด ---------------------------------------------------------
def to_number(col_name, dtype="double"):
    """แปลงข้อความเป็นตัวเลข ถ้าติดลบ (เช่น -1) หรือแปลงไม่ได้ ให้เป็น NULL

    ใช้ try_cast เพราะ Spark 4 / serverless เปิด ANSI: cast ธรรมดาเจอ "N/A" แล้ว error ทั้ง batch
    """
    v = F.expr(f"try_cast({col_name} AS {dtype})")
    return F.when(v >= 0, v)


def to_ntz(expr, fmt):
    """ข้อความ -> TIMESTAMP_NTZ (เวลาไทย) ถ้ารูปแบบผิดให้เป็น NULL แทนการ error"""
    return F.expr(f"CAST(try_to_timestamp({expr}, '{fmt}') AS TIMESTAMP_NTZ)")


def clean_bronze(df):
    """Bronze (ข้อความดิบ) -> แถวที่สะอาด 1 แถวต่อ 1 การวัด"""
    return (
        df.select(
            F.col("stationID").alias("station_id"),
            to_ntz("concat(AQILast.date, ' ', AQILast.time)", "yyyy-MM-dd HH:mm").alias("measured_at"),
            to_number("AQILast.PM25.value").alias("pm25"),
            to_number("AQILast.PM25.aqi", "int").alias("pm25_aqi"),
            to_number("AQILast.PM10.value").alias("pm10"),
            to_number("AQILast.O3.value").alias("o3"),
            to_number("AQILast.CO.value").alias("co"),
            to_number("AQILast.NO2.value").alias("no2"),
            to_number("AQILast.SO2.value").alias("so2"),
            to_number("AQILast.AQI.aqi", "int").alias("aqi"),
            F.col("AQILast.AQI.param").alias("aqi_param"),
            F.regexp_extract("_source_file", r"(\d{8}_\d{6})", 1).alias("fetched_str"),
            "_source_file",
        )
        .withColumn("measured_date", F.to_date("measured_at"))
        .withColumn("fetched_at", to_ntz("fetched_str", "yyyyMMdd_HHmmss"))
        .withColumn("fetch_lag_minutes", F.expr("CAST(timestampdiff(MINUTE, measured_at, fetched_at) AS INT)"))
        .withColumn("is_stale", F.col("fetch_lag_minutes") > STALE_MINUTES)
        .withColumn("row_hash", F.sha2(F.to_json(F.struct(
            "pm25", "pm25_aqi", "pm10", "o3", "co", "no2", "so2", "aqi", "aqi_param")), 256))
        .filter(F.col("station_id").isNotNull() & F.col("measured_at").isNotNull())
        .drop("fetched_str")
    )


def dedup(df):
    """เก็บ 1 แถวต่อ (สถานี, เวลาที่วัด) เลือกครั้งแรกที่ดึงมาได้"""
    w = Window.partitionBy("station_id", "measured_at").orderBy(F.col("fetched_at").asc())
    return df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")


# 2) เขียนลง Silver แบบ MERGE (ทำทุกรอบที่มีข้อมูลใหม่จาก Bronze) -----------
def merge_first_fetch(updates, target_table):
    """MERGE แบบ "ครั้งแรกที่ดึงได้ชนะ" ทั้งในรอบเดียวกันและข้ามรอบ

    แทนที่เฉพาะเมื่อแถวใหม่ถูกดึงมาก่อนแถวที่มีอยู่ (ไฟล์เก่าที่มาช้า) ค่าที่ดึงมาทีหลัง
    จึงไม่ทับค่าแรก และ is_stale ไม่ถูกคำนวณใหม่จากการดึงรอบหลัง ผลจึงเหมือนกันไม่ว่าไฟล์
    จะถูกประมวลผลทีละไฟล์ (รายชั่วโมง) หรือทีเดียวทั้งก้อน (backfill / reset checkpoint)
    """
    dedup(updates).createOrReplaceTempView("silver_updates")
    updates.sparkSession.sql(f"""
        MERGE INTO {target_table} AS t
        USING silver_updates AS s
        ON t.station_id = s.station_id AND t.measured_at = s.measured_at
        WHEN MATCHED AND s.fetched_at < t.fetched_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def upsert_to_silver(batch_df, batch_id):
    merge_first_fetch(batch_df.withColumn("_updated_at", F.current_timestamp()), SILVER_TABLE)


# 3) สร้างตาราง + รัน ------------------------------------------------------
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.silver.checkpoints")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
  station_id        STRING NOT NULL,
  measured_at       TIMESTAMP_NTZ NOT NULL COMMENT 'เวลาที่วัด (เวลาไทย)',
  measured_date     DATE,
  pm25              DOUBLE COMMENT 'ug/m3, NULL = ไม่มีค่า',
  pm25_aqi          INT,
  pm10              DOUBLE,
  o3                DOUBLE,
  co                DOUBLE,
  no2               DOUBLE,
  so2               DOUBLE,
  aqi               INT,
  aqi_param         STRING,
  _source_file      STRING,
  fetched_at        TIMESTAMP_NTZ COMMENT 'เวลาที่ดึงมาได้ครั้งแรก (เวลาไทย) ค่าที่ดึงทีหลังไม่ทับ',
  fetch_lag_minutes INT,
  is_stale          BOOLEAN COMMENT 'TRUE = ค่าเก่าเกิน 3 ชม. ตอนดึงมา',
  row_hash          STRING,
  _updated_at       TIMESTAMP
)
""")

query = (
    spark.readStream.table(BRONZE_TABLE)
    .transform(clean_bronze)
    .writeStream
    .foreachBatch(upsert_to_silver)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()
print("เสร็จแล้ว เขียนลง", SILVER_TABLE)

# COMMAND ----------

from pyspark.sql import functions as F

bronze_n = spark.table(BRONZE_TABLE).count()
silver = spark.table(SILVER_TABLE)
silver_n = silver.count()
print(f"Bronze: {bronze_n:,} แถว  →  Silver: {silver_n:,} แถว  (ลบซ้ำไป {bronze_n - silver_n:,} แถว)")

dups = silver.groupBy("station_id", "measured_at").count().filter("count > 1").count()
print("ข้อมูลซ้ำใน Silver:", dups, "(ต้องเป็น 0)")
print("สถานีที่ค่าค้าง:", silver.filter("is_stale").select("station_id").distinct().count())

display(silver.orderBy(F.desc("measured_at"), "station_id")
        .select("station_id", "measured_at", "pm25", "pm10", "aqi", "aqi_param",
                "fetched_at", "fetch_lag_minutes", "is_stale")
        .limit(20))
