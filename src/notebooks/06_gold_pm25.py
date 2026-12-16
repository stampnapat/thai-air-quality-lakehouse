# Databricks notebook source
dbutils.widgets.text("catalog", "air_quality")  # job parameter; dev target uses air_quality_dev
CATALOG = dbutils.widgets.get("catalog")
spark.sql(f"USE CATALOG {CATALOG}")  # SQL cells below use schema.table names
print("catalog:", CATALOG)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold.pm25_station_daily
# MAGIC CLUSTER BY (measured_date, province_th)
# MAGIC COMMENT 'ค่า PM2.5 รายวันต่อสถานี (เฉลี่ยจากค่ารายชั่วโมง)'
# MAGIC AS
# MAGIC WITH dim AS (
# MAGIC   -- เวอร์ชันแรกของแต่ละสถานี ให้ถือว่าใช้มาตั้งแต่ต้น
# MAGIC   -- (เพราะเราเริ่มเก็บประวัติสถานีทีหลังค่าที่วัดชุดแรก)
# MAGIC   SELECT *,
# MAGIC          CASE WHEN valid_from = MIN(valid_from) OVER (PARTITION BY station_id)
# MAGIC               THEN TIMESTAMP_NTZ '1900-01-01 00:00:00'
# MAGIC               ELSE valid_from END AS effective_from
# MAGIC   FROM silver.dim_station
# MAGIC ),
# MAGIC hourly AS (
# MAGIC   -- จับคู่ค่าที่วัด กับข้อมูลสถานี "เวอร์ชันที่ใช้อยู่ตอนที่ดึงค่านั้นมา" (as-of join)
# MAGIC   -- เทียบด้วย fetched_at เพราะ valid_from ของ dim_station คือเวลาที่ดึงไฟล์ที่เห็นการเปลี่ยน
# MAGIC   -- ค่าที่มากับไฟล์เดียวกันจึงได้เวอร์ชันเดียวกัน (measured_at เร็วกว่า ~15 นาที จะได้เวอร์ชันเก่า)
# MAGIC   SELECT s.station_id, d.station_sk, d.name_th, d.province_th, d.station_type,
# MAGIC          d.lat, d.lon, s.measured_at, s.measured_date, s.pm25
# MAGIC   FROM silver.aqi_hourly s
# MAGIC   JOIN dim d
# MAGIC     ON  s.station_id = d.station_id
# MAGIC     AND s.fetched_at >= d.effective_from
# MAGIC     AND (d.valid_to IS NULL OR s.fetched_at < d.valid_to)
# MAGIC   WHERE s.pm25 IS NOT NULL
# MAGIC     AND NOT s.is_stale
# MAGIC )
# MAGIC -- 1 แถวต่อ (สถานี, วัน) เสมอ: ค่าเฉลี่ยและความครบของวันคิดจากทุกชั่วโมงของสถานี
# MAGIC -- ถ้าสถานีเปลี่ยนข้อมูลกลางวัน (รถเคลื่อนที่ย้ายที่) ใช้เวอร์ชันของค่าล่าสุดของวันนั้น
# MAGIC SELECT station_id,
# MAGIC        MAX_BY(station_sk, measured_at)   AS station_sk,
# MAGIC        MAX_BY(name_th, measured_at)      AS name_th,
# MAGIC        MAX_BY(province_th, measured_at)  AS province_th,
# MAGIC        MAX_BY(station_type, measured_at) AS station_type,
# MAGIC        MAX_BY(lat, measured_at)          AS lat,
# MAGIC        MAX_BY(lon, measured_at)          AS lon,
# MAGIC        measured_date,
# MAGIC        CAST(date_format(measured_date, 'yyyyMMdd') AS INT) AS date_key,  -- FK -> silver.dim_date
# MAGIC        ROUND(AVG(pm25), 1) AS pm25_avg,
# MAGIC        MAX(pm25)           AS pm25_max,
# MAGIC        COUNT(*)            AS hours_with_data,
# MAGIC        COUNT(*) >= 18      AS is_complete_day,
# MAGIC        -- เทียบค่าที่ปัดแล้ว ให้ตรงกับ pm25_avg ที่แสดง, alert และ dashboard
# MAGIC        ROUND(AVG(pm25), 1) > 37.5 AS exceeds_standard
# MAGIC FROM hourly
# MAGIC GROUP BY station_id, measured_date

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold.pm25_province_daily
# MAGIC CLUSTER BY (measured_date, province_th)
# MAGIC COMMENT 'ค่า PM2.5 รายวันต่อจังหวัด'
# MAGIC AS
# MAGIC SELECT province_th, measured_date, date_key,
# MAGIC        ROUND(AVG(pm25_avg), 1)     AS pm25_avg,
# MAGIC        MAX(pm25_max)               AS pm25_max_hourly,
# MAGIC        COUNT(*)                    AS n_stations,
# MAGIC        COUNT_IF(exceeds_standard)  AS n_stations_exceed,
# MAGIC        MAX_BY(name_th, pm25_avg)   AS worst_station,
# MAGIC        BOOL_AND(is_complete_day)   AS is_complete_day
# MAGIC FROM gold.pm25_station_daily
# MAGIC GROUP BY province_th, measured_date, date_key

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold.pm25_latest
# MAGIC COMMENT 'ค่า PM2.5 ล่าสุดของแต่ละสถานี สำหรับแผนที่'
# MAGIC AS
# MAGIC SELECT s.station_id, d.name_th, d.province_th, d.station_type, d.lat, d.lon,
# MAGIC        s.measured_at, s.pm25,
# MAGIC        CASE WHEN s.pm25 <= 15   THEN '1 ดีมาก'
# MAGIC             WHEN s.pm25 <= 25   THEN '2 ดี'
# MAGIC             WHEN s.pm25 <= 37.5 THEN '3 ปานกลาง'
# MAGIC             WHEN s.pm25 <= 75   THEN '4 เริ่มมีผลกระทบต่อสุขภาพ'
# MAGIC             ELSE                     '5 มีผลกระทบต่อสุขภาพ'
# MAGIC        END AS pm25_level
# MAGIC FROM silver.aqi_hourly s
# MAGIC JOIN silver.dim_station d
# MAGIC   ON s.station_id = d.station_id AND d.is_current
# MAGIC WHERE s.pm25 IS NOT NULL
# MAGIC   AND NOT s.is_stale
# MAGIC   -- แสดงเฉพาะค่าที่ยังสด: สถานีที่เซนเซอร์ดับไปแล้วไม่ควรค้างบนแผนที่เป็น "ค่าล่าสุด"
# MAGIC   -- (ใช้เวอร์ชันปัจจุบันของสถานีได้ เพราะค่าอายุไม่เกิน 3 ชม.)
# MAGIC   AND s.measured_at >= convert_timezone('Asia/Bangkok', current_timestamp())
# MAGIC                        - INTERVAL 3 HOURS
# MAGIC QUALIFY ROW_NUMBER() OVER (PARTITION BY s.station_id ORDER BY s.measured_at DESC) = 1
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT province_th, measured_date, pm25_avg, n_stations,
# MAGIC        n_stations_exceed, worst_station, is_complete_day
# MAGIC FROM gold.pm25_province_daily
# MAGIC WHERE measured_date = (SELECT MAX(measured_date) FROM gold.pm25_province_daily)
# MAGIC ORDER BY pm25_avg DESC
# MAGIC LIMIT 10