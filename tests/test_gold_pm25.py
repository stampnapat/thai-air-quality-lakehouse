"""Run the real SQL cells of 06_gold_pm25 on small Delta tables."""
from datetime import datetime, timedelta

import pytest

from notebook_loader import sql_cells

STATION_DAILY, PROVINCE_DAILY = sql_cells("06_gold_pm25")[:2]

DIM_SCHEMA = ("station_sk BIGINT, station_id STRING, name_th STRING, province_th STRING, "
              "station_type STRING, lat DOUBLE, lon DOUBLE, valid_from TIMESTAMP_NTZ, "
              "valid_to TIMESTAMP_NTZ, is_current BOOLEAN")
HOURLY_SCHEMA = ("station_id STRING, measured_at TIMESTAMP_NTZ, measured_date DATE, pm25 DOUBLE, "
                 "fetched_at TIMESTAMP_NTZ, is_stale BOOLEAN")

DAY = datetime(2026, 11, 23)
MOVE = DAY + timedelta(hours=12, minutes=15)  # m1: file fetched at 12:15 shows the new location
LATE_MOVE = DAY + timedelta(hours=23, minutes=15)  # m3: the 23:00 reading arrives in that file


def hours(station, values, start=0):
    return [(station, DAY + timedelta(hours=h), DAY.date(), v, DAY + timedelta(hours=h, minutes=15), False)
            for h, v in zip(range(start, start + len(values)), values)]


@pytest.fixture(scope="module")
def gold(spark):
    for db in ("silver", "gold"):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    dim = [
        (1, "m1", "รถ 1", "ลำปาง", "MOBILE", 18.1, 99.5, DAY - timedelta(days=30), MOVE, False),
        (2, "m1", "รถ 1", "ลำปาง", "MOBILE", 18.3, 99.6, MOVE, None, True),
        (3, "s2", "สถานี 2", "ลำพูน", "GROUND", 18.5, 99.0, DAY - timedelta(days=30), None, True),
        (4, "m3", "รถ 3", "แพร่", "MOBILE", 18.1, 100.1, DAY - timedelta(days=30), LATE_MOVE, False),
        (5, "m3", "รถ 3", "น่าน", "MOBILE", 18.8, 100.8, LATE_MOVE, None, True),
    ]
    hourly = (hours("m1", [30.0] * 24)                  # moves at 12:15, all 24 hours
              + hours("s2", [37.5] * 12 + [37.58] * 12)  # avg 37.54 -> shown as 37.5 (rounded)
              + hours("m3", [20.0] * 24))
    spark.createDataFrame(dim, DIM_SCHEMA).write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable("silver.dim_station")
    spark.createDataFrame(hourly, HOURLY_SCHEMA).write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable("silver.aqi_hourly")
    spark.sql(STATION_DAILY)
    spark.sql(PROVINCE_DAILY)
    return {r.station_id: r for r in spark.table("gold.pm25_station_daily").collect()}, \
        {r.province_th: r for r in spark.table("gold.pm25_province_daily").collect()}


def test_station_that_moves_mid_day_is_one_complete_row(gold):
    station, _ = gold
    m1 = station["m1"]
    assert (m1.hours_with_data, m1.is_complete_day) == (24, True)
    assert m1.station_sk == 2  # version of the last reading of the day


def test_reading_in_the_file_that_shows_the_move_uses_the_new_version(gold):
    # m3's 23:00 reading was fetched at 23:15, in the file that first shows it in น่าน.
    station, _ = gold
    assert (station["m3"].station_sk, station["m3"].province_th) == (5, "น่าน")


def test_province_counts_each_station_once(gold):
    _, province = gold
    assert province["ลำปาง"].n_stations == 1


def test_exceeds_standard_matches_the_rounded_average(gold):
    station, province = gold
    s2 = station["s2"]
    assert s2.pm25_avg == 37.5 and s2.exceeds_standard is False
    assert province["ลำพูน"].n_stations_exceed == 0


def test_latest_map_hides_stations_whose_sensor_went_quiet(spark, gold):
    from datetime import timezone

    latest_sql = sql_cells("06_gold_pm25")[2]
    now = datetime.now(timezone(timedelta(hours=7))).replace(tzinfo=None, minute=0, second=0,
                                                              microsecond=0)
    rows = [("s2", now - timedelta(hours=1), now.date(), 25.0, now, False),          # fresh
            ("m1", now - timedelta(days=14), (now - timedelta(days=14)).date(), 88.0,  # dead sensor
             now - timedelta(days=14), False)]
    spark.createDataFrame(rows, HOURLY_SCHEMA).write.format("delta").mode("append") \
        .saveAsTable("silver.aqi_hourly")
    spark.sql(latest_sql)
    got = {r.station_id: r.pm25 for r in spark.table("gold.pm25_latest").collect()}
    assert got == {"s2": 25.0}
