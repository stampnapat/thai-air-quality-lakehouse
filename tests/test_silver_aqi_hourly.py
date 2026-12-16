from datetime import datetime

import pytest
from pyspark.sql import functions as F

from notebook_loader import load_definitions

nb = load_definitions("04_silver_aqi_hourly")

BRONZE_SCHEMA = """
    stationID STRING,
    AQILast STRUCT<
        date: STRING, time: STRING,
        PM25: STRUCT<value: STRING, aqi: STRING>,
        PM10: STRUCT<value: STRING>, O3: STRUCT<value: STRING>,
        CO: STRUCT<value: STRING>, NO2: STRUCT<value: STRING>,
        SO2: STRUCT<value: STRING>,
        AQI: STRUCT<aqi: STRING, param: STRING>>,
    _source_file STRING
"""


def bronze_row(station, date, time, pm25, fetched, pm10="-1"):
    src = f"/Volumes/air_quality/raw/landing/air4thai/ingest_date=x/air4thai_{fetched}.json"
    aqi_last = (date, time, (pm25, "40"), (pm10,), ("-1",), ("-1",), ("-1",), ("-1",),
                ("40", "PM25"))
    return (station, aqi_last, src)


def clean(spark, rows):
    return nb["clean_bronze"](spark.createDataFrame(rows, BRONZE_SCHEMA))


def test_clean_bronze_parses_types_and_nulls_missing_values(spark):
    row = clean(spark, [bronze_row("02t", "2026-11-23", "14:00", "35.6", "20261123_141500")]).first()
    assert row.station_id == "02t"
    assert row.measured_at == datetime(2026, 11, 23, 14, 0)
    assert row.pm25 == 35.6
    assert row.pm10 is None  # Air4Thai sends -1 for "no data"
    assert row.fetched_at == datetime(2026, 11, 23, 14, 15)
    assert row.fetch_lag_minutes == 15
    assert row.is_stale is False


def test_clean_bronze_flags_stale_station(spark):
    # Reading is from weeks ago but was fetched today -> the station is stuck.
    row = clean(spark, [bronze_row("99t", "2026-10-09", "08:00", "20", "20261123_141500")]).first()
    assert row.is_stale is True


def test_clean_bronze_drops_rows_without_station(spark):
    assert clean(spark, [bronze_row(None, "2026-11-23", "14:00", "20", "20261123_141500")]).count() == 0


def test_dedup_keeps_first_fetch_per_station_hour(spark):
    rows = [
        bronze_row("02t", "2026-11-23", "14:00", "35.6", "20261123_141500"),
        bronze_row("02t", "2026-11-23", "14:00", "35.6", "20261123_151500"),  # same reading again
        bronze_row("02t", "2026-11-23", "15:00", "30.1", "20261123_151500"),
    ]
    out = nb["dedup"](clean(spark, rows))
    got = sorted((r.measured_at.hour, r.fetched_at.hour) for r in out.collect())
    assert got == [(14, 14), (15, 15)]


def test_row_hash_changes_only_when_values_change(spark):
    rows = [
        bronze_row("a", "2026-11-23", "14:00", "35.6", "20261123_141500"),
        bronze_row("b", "2026-11-23", "14:00", "35.6", "20261123_151500"),
        bronze_row("c", "2026-11-23", "14:00", "36.0", "20261123_141500"),
    ]
    h = {r.station_id: r.row_hash for r in clean(spark, rows).collect()}
    assert h["a"] == h["b"] != h["c"]


# --- MERGE into silver: the first fetch wins, whatever order files arrive in ---------

def _run_batches(spark, table, batches):
    """Apply each list of bronze rows as one micro-batch, in order, and return the table."""
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    first = clean(spark, batches[0]).withColumn("_updated_at", F.current_timestamp())
    first.limit(0).write.format("delta").saveAsTable(table)
    for rows in batches:
        nb["merge_first_fetch"](
            clean(spark, rows).withColumn("_updated_at", F.current_timestamp()), table)
    return {(r.station_id, r.measured_at.hour): r for r in spark.table(table).collect()}


A = bronze_row("02t", "2026-11-23", "14:00", "35.6", "20261123_141500")  # first fetch
B = bronze_row("02t", "2026-11-23", "14:00", "40.0", "20261123_151500")  # revised an hour later
LATE = bronze_row("02t", "2026-11-23", "14:00", "41.0", "20261123_181500")  # revised > 3 h later


@pytest.mark.parametrize("batches", [[[A, B]], [[A], [B]], [[B], [A]]],
                         ids=["one batch", "hourly", "out of order"])
def test_merge_keeps_first_fetch_regardless_of_batching(spark, batches):
    row = _run_batches(spark, "merge_order", batches)[("02t", 14)]
    assert (row.pm25, row.fetched_at.hour) == (35.6, 14)


def test_late_revision_does_not_mark_fresh_reading_stale(spark):
    row = _run_batches(spark, "merge_late", [[A], [LATE]])[("02t", 14)]
    assert row.pm25 == 35.6 and row.is_stale is False


def test_merge_inserts_new_hours(spark):
    later_hour = bronze_row("02t", "2026-11-23", "15:00", "30.1", "20261123_151500")
    out = _run_batches(spark, "merge_new", [[A], [later_hour]])
    assert set(out) == {("02t", 14), ("02t", 15)}


def test_unparseable_values_become_null_instead_of_failing_the_batch(spark):
    # Spark 4 and serverless run with ANSI on: a plain CAST('N/A' AS DOUBLE) raises.
    rows = [bronze_row("a", "2026-11-23", "14:00", "N/A", "20261123_141500", pm10=""),
            bronze_row("b", "2026-13-45", "14:00", "20", "20261123_141500"),   # broken date
            bronze_row("c", "2026-11-23", "14:00", "20", "not_a_timestamp")]
    out = {r.station_id: r for r in clean(spark, rows).collect()}
    assert out["a"].pm25 is None and out["a"].pm10 is None
    assert "b" not in out                      # no measured_at -> dropped, batch survives
    assert out["c"].fetched_at is None and out["c"].is_stale is None
