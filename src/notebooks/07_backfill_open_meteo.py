# Databricks notebook source
# MAGIC %md
# MAGIC # Backfill: PM2.5 ย้อนหลังจาก Open-Meteo (ค่าจากแบบจำลอง)
# MAGIC
# MAGIC Air4Thai ให้แค่ค่าล่าสุด ประวัติจึงเริ่มตั้งแต่วันที่เราเริ่มเก็บ notebook นี้เติมประวัติย้อนหลัง
# MAGIC จาก Open-Meteo Air Quality API (แบบจำลอง CAMS ความละเอียดประมาณ 0.4° หรือ ~45 กม.)
# MAGIC
# MAGIC **ข้อควรระวัง:** ค่านี้เป็น *ค่าประมาณจากแบบจำลอง* ไม่ใช่ค่าที่สถานีวัดได้จริง
# MAGIC จึงเก็บแยกตาราง (`pm25_model_hourly`) ไม่ปนกับข้อมูล Air4Thai
# MAGIC
# MAGIC รันครั้งแรกดึงตั้งแต่ FIRST_DATE จากนั้น job รันทุกวันเพื่อต่อข้อมูลเฉพาะวันล่าสุด
# MAGIC
# MAGIC Flow: สถานีปัจจุบันจาก `dim_station` → เรียก API ทีละ 50 สถานี → เก็บ JSON ดิบลง Volume
# MAGIC → MERGE ลง Silver → สร้าง Gold รายจังหวัด + ตารางเทียบค่าจริงกับแบบจำลอง

# COMMAND ----------

import json
import time
from datetime import date, datetime, timedelta, timezone

import pandas as pd
import requests

dbutils.widgets.text("catalog", "air_quality")
dbutils.widgets.text("start_date", "")  # ว่าง = แต่ละสถานีต่อจากวันล่าสุดของตัวเอง (ดึงซ้ำ 2 วัน) หรือ FIRST_DATE ถ้ายังไม่มีข้อมูล
dbutils.widgets.text("end_date", "")  # ว่าง = เมื่อวาน (เวลาไทย) และไม่เกินเมื่อวานเสมอ

CATALOG = dbutils.widgets.get("catalog")
BKK = timezone(timedelta(hours=7))
API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
BATCH_SIZE = 50  # Open-Meteo รับหลายพิกัดในคำขอเดียว
RAW_DIR = f"/Volumes/{CATALOG}/raw/landing/open_meteo"
MODEL_TABLE = f"{CATALOG}.silver.pm25_model_hourly"
FIRST_DATE = "2025-11-01"  # จุดเริ่มประวัติย้อนหลังรอบแรก
OVERLAP_DAYS = 2           # ดึงซ้ำ 2 วันล่าสุดที่มีอยู่แล้ว เผื่อแบบจำลองปรับค่า (MERGE กันซ้ำ)


def chunks(items, size):
    """แบ่ง list เป็นก้อนละ size ตัว"""
    for i in range(0, len(items), size):
        yield items[i:i + size]


def fetch_batch(stations, start, end, attempts=3):
    """เรียก API ครั้งเดียวสำหรับหลายสถานี คืน list ของผลลัพธ์ เรียงตามลำดับพิกัดที่ส่งไป"""
    params = {
        "latitude": ",".join(f"{s['lat']:.4f}" for s in stations),
        "longitude": ",".join(f"{s['lon']:.4f}" for s in stations),
        "hourly": "pm2_5",
        "start_date": start,
        "end_date": end,
        "timezone": "Asia/Bangkok",
    }
    for i in range(1, attempts + 1):
        try:
            r = requests.get(API_URL, params=params, timeout=120)
            r.raise_for_status()
            data = r.json()
            return data if isinstance(data, list) else [data]  # 1 พิกัด = คืนเป็น object
        except requests.RequestException:
            if i == attempts:
                raise
            time.sleep(10 * i)


def clamp_end_date(requested, today):
    """วันสุดท้ายที่ดึงได้คือเมื่อวาน: วันนี้/อนาคต API ให้ค่าพยากรณ์ ไม่ใช่ประวัติ"""
    yesterday = today - timedelta(days=1)
    if not requested:
        return yesterday
    return min(date.fromisoformat(requested), yesterday)


def plan_fetch_ranges(stations, end, first_date=FIRST_DATE, overlap_days=OVERLAP_DAYS,
                      start_override=""):
    """จัดกลุ่มสถานีตามวันเริ่มดึง {start_date: [station, ...]}

    แต่ละสถานีต่อจากวันล่าสุดของตัวเอง (last_date) ไม่ใช่วันล่าสุดของทั้งตาราง สถานีที่เพิ่ง
    เข้ามาใหม่ (last_date = None) จึงได้ประวัติตั้งแต่ first_date สถานีที่ไม่มีอะไรต้องดึง
    (วันเริ่ม > end) ถูกข้าม
    """
    plan = {}
    for st in stations:
        if start_override:
            start = date.fromisoformat(start_override)
        elif st.get("last_date"):
            start = st["last_date"] - timedelta(days=overlap_days - 1)
        else:
            start = date.fromisoformat(first_date)
        if start > end:
            continue
        plan.setdefault(start.isoformat(), []).append(st)
    return plan


def to_rows(stations, results):
    """แปลงผลลัพธ์ API เป็นแถว (station_id, measured_at, pm25)"""
    rows = []
    for st, res in zip(stations, results):
        hourly = res["hourly"]
        for t, v in zip(hourly["time"], hourly["pm2_5"]):
            if v is not None:
                rows.append((st["station_id"], t, float(v)))
    return rows


# COMMAND ----------

end_date = clamp_end_date(dbutils.widgets.get("end_date"), datetime.now(BKK).date())

# วันล่าสุดที่มีของแต่ละสถานี (สถานีใหม่ = NULL -> ดึงตั้งแต่ FIRST_DATE)
last_dates = (f"""LEFT JOIN (SELECT station_id, MAX(measured_date) AS last_date
                             FROM {MODEL_TABLE} GROUP BY station_id) m USING (station_id)"""
              if spark.catalog.tableExists(MODEL_TABLE) else "")
stations = [r.asDict() for r in spark.sql(f"""
    SELECT station_id, lat, lon, {"m.last_date" if last_dates else "CAST(NULL AS DATE) AS last_date"}
    FROM {CATALOG}.silver.dim_station {last_dates}
    WHERE is_current AND lat IS NOT NULL AND lon IS NOT NULL
""").collect()]
plan = plan_fetch_ranges(stations, end_date, start_override=dbutils.widgets.get("start_date"))
print(f"สถานี {len(stations)} แห่ง ถึง {end_date}:",
      {start: len(group) for start, group in sorted(plan.items())} or "ไม่มีอะไรใหม่")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.raw.landing")
run_dir = f"{RAW_DIR}/run={datetime.now(BKK):%Y%m%d_%H%M%S}"
dbutils.fs.mkdirs(run_dir)

all_rows = []
n = 0
for start, group in sorted(plan.items()):
    for batch in chunks(group, BATCH_SIZE):
        n += 1
        api_batch = [{k: st[k] for k in ("station_id", "lat", "lon")} for st in batch]
        results = fetch_batch(api_batch, start, end_date.isoformat())
        # Bronze: เก็บคำตอบดิบไว้ก่อนแปลง (ย้อนตรวจ/รันใหม่ได้)
        dbutils.fs.put(f"{run_dir}/batch_{n:02d}.json",
                       json.dumps({"stations": api_batch, "start_date": start,
                                   "end_date": end_date.isoformat(), "results": results}),
                       overwrite=True)
        all_rows.extend(to_rows(api_batch, results))
        print(f"batch {n}: {len(batch)} สถานี ตั้งแต่ {start}")
        time.sleep(1)  # สุภาพกับ API ฟรี

print(f"ได้ {len(all_rows):,} แถว")

# COMMAND ----------

# Silver: MERGE ลงตาราง (รันซ้ำได้ ไม่ซ้ำ)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {MODEL_TABLE} (
  station_id   STRING NOT NULL,
  measured_at  TIMESTAMP_NTZ NOT NULL COMMENT 'ชั่วโมง (เวลาไทย)',
  measured_date DATE,
  pm25_model   DOUBLE COMMENT 'ug/m3 จากแบบจำลอง CAMS ผ่าน Open-Meteo (ไม่ใช่ค่าวัดจริง)',
  source       STRING,
  _loaded_at   TIMESTAMP
)
CLUSTER BY (measured_date)
COMMENT 'PM2.5 รายชั่วโมงย้อนหลังจากแบบจำลอง ใช้เติมประวัติก่อนเริ่มเก็บ Air4Thai'
""")

pdf = pd.DataFrame(all_rows, columns=["station_id", "measured_at_str", "pm25_model"])
updates = (
    # schema ชัดเจน: รอบที่ไม่มีอะไรใหม่ (DataFrame ว่าง) ก็ยัง MERGE และสร้าง Gold ต่อได้
    spark.createDataFrame(pdf, "station_id STRING, measured_at_str STRING, pm25_model DOUBLE")
    .selectExpr("station_id",
                "to_timestamp_ntz(measured_at_str, \"yyyy-MM-dd'T'HH:mm\") AS measured_at",
                "pm25_model")
    .selectExpr("*", "to_date(measured_at) AS measured_date",
                "'open-meteo/cams' AS source", "current_timestamp() AS _loaded_at")
)
updates.createOrReplaceTempView("model_updates")
spark.sql(f"""
MERGE INTO {MODEL_TABLE} t
USING model_updates s
ON t.station_id = s.station_id AND t.measured_at = s.measured_at
WHEN MATCHED AND t.pm25_model <> s.pm25_model THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
print("Silver:", spark.table(MODEL_TABLE).count(), "แถว")

# COMMAND ----------

# Gold: รายจังหวัดรายวัน (แบบจำลอง) + ตารางเทียบกับค่าที่วัดจริง
spark.sql(f"USE CATALOG {CATALOG}")

spark.sql("""
CREATE OR REPLACE TABLE gold.pm25_model_province_daily
CLUSTER BY (measured_date, province_th)
COMMENT 'PM2.5 รายวันต่อจังหวัดจากแบบจำลอง Open-Meteo (ประวัติย้อนหลัง)'
AS
WITH dim AS (
  -- same as-of rule as 06_gold_pm25: the first version counts as valid from the start
  SELECT *,
         CASE WHEN valid_from = MIN(valid_from) OVER (PARTITION BY station_id)
              THEN TIMESTAMP_NTZ '1900-01-01 00:00:00'
              ELSE valid_from END AS effective_from
  FROM silver.dim_station
)
SELECT d.province_th, m.measured_date,
       CAST(date_format(m.measured_date, 'yyyyMMdd') AS INT) AS date_key,  -- FK -> silver.dim_date
       ROUND(AVG(m.pm25_model), 1)    AS pm25_model_avg,
       ROUND(MAX(m.pm25_model), 1)    AS pm25_model_max_hourly,
       COUNT(DISTINCT m.station_id)   AS n_stations,
       AVG(m.pm25_model) > 37.5       AS exceeds_standard
FROM silver.pm25_model_hourly m
-- as-of join: the station version valid at that hour (a mobile station that moved
-- counts in the province it was in at the time), not the current version
JOIN dim d
  ON  m.station_id = d.station_id
  AND m.measured_at >= d.effective_from
  AND (d.valid_to IS NULL OR m.measured_at < d.valid_to)
GROUP BY ALL
""")

spark.sql("""
CREATE OR REPLACE TABLE gold.pm25_model_province_season
CLUSTER BY (province_th)
COMMENT 'PM2.5 จากแบบจำลอง รายจังหวัด แยกตามฤดู (ร้อน/ฝน/หนาว) และฤดูหมอกควัน จาก silver.dim_date'
AS
SELECT p.province_th, d.season_year, d.season_th, d.is_haze_season,
       COUNT(*)                                   AS days,
       ROUND(AVG(p.pm25_model_avg), 1)            AS pm25_model_avg,
       ROUND(MAX(p.pm25_model_avg), 1)            AS pm25_model_worst_day,
       COUNT_IF(p.exceeds_standard)               AS days_over_standard
FROM gold.pm25_model_province_daily p
JOIN silver.dim_date d ON d.date_key = p.date_key
GROUP BY ALL
""")

spark.sql("""
CREATE OR REPLACE TABLE gold.pm25_measured_vs_model
COMMENT 'เทียบค่าเฉลี่ยรายวันที่สถานีวัดได้ (Air4Thai) กับแบบจำลอง ในวันที่มีทั้งสองแหล่ง'
AS
SELECT s.station_id, s.name_th, s.province_th, s.measured_date,
       s.pm25_avg                          AS pm25_measured,
       ROUND(AVG(m.pm25_model), 1)         AS pm25_model,
       ROUND(AVG(m.pm25_model) - s.pm25_avg, 1) AS model_minus_measured
FROM gold.pm25_station_daily s
JOIN silver.pm25_model_hourly m
  ON m.station_id = s.station_id AND m.measured_date = s.measured_date
WHERE s.is_complete_day
GROUP BY ALL
""")

display(spark.sql("""
SELECT COUNT(*) AS station_days,
       ROUND(AVG(model_minus_measured), 1)        AS mean_bias,
       ROUND(AVG(ABS(model_minus_measured)), 1)   AS mean_abs_error,
       ROUND(CORR(pm25_measured, pm25_model), 2)  AS correlation
FROM gold.pm25_measured_vs_model
"""))
