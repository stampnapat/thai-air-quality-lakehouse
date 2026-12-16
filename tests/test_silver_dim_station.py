import pytest
from pyspark.sql import functions as F

from notebook_loader import load_definitions

nb = load_definitions("05_silver_dim_station")

STATION_SCHEMA = ("stationID STRING, nameTH STRING, nameEN STRING, areaTH STRING, areaEN STRING, "
                  "stationType STRING, lat STRING, long STRING, _source_file STRING")


@pytest.mark.parametrize("area_th, station_type, expected", [
    ("สวนลุมพินี เขตปทุมวัน", "BKK", "กรุงเทพฯ"),  # Bangkok stations have no province
    ("ต.ช้างเผือก อ.เมือง, เชียงใหม่", "GROUND", "เชียงใหม่"),
    ("ต.บ้านเหนือ อ.เมือง, จ.กาญจนบุรี", "GROUND", "กาญจนบุรี"),  # strip the "จ." prefix
    ("แขวงดินแดง เขตดินแดง, กรุงเทพมหานคร", "GROUND", "กรุงเทพฯ"),
])
def test_province_from_area(spark, area_th, station_type, expected):
    df = spark.createDataFrame([(area_th, station_type)], "area STRING, type STRING")
    got = df.select(nb["province_from_area"](F.col("area"), F.col("type")).alias("p")).first().p
    assert got == expected


def station(sid, lat, fetched):
    return (sid, "ชื่อ", "Name", "ต.ก อ.ข, ลำปาง", "Lampang", "MOBILE", lat, "99.5",
            f"/Volumes/x/air4thai_{fetched}.json")


def prepare(spark, rows):
    return nb["prepare_stations"](spark.createDataFrame(rows, STATION_SCHEMA))


def test_prepare_stations_keeps_every_version_in_a_batch(spark):
    rows = [station("o64", "18.1", "20261123_141500"), station("o64", "18.1", "20261124_141500"),
            station("o64", "18.9", "20261125_091500")]
    out = sorted(prepare(spark, rows).collect(), key=lambda r: r.run_no)
    # the repeat on 11-24 is the same version, so only 2 runs; each starts at its first fetch
    assert [(r.run_no, r.lat, r.valid_from.day) for r in out] == [(1, 18.1, 23), (2, 18.9, 25)]


def test_attr_hash_changes_when_station_moves(spark):
    rows = [station("a", "18.1", "20261123_141500"), station("b", "18.9", "20261123_141500"),
            station("c", "18.1", "20261124_141500")]
    h = {r.station_id: r.attr_hash for r in prepare(spark, rows).collect()}
    assert h["a"] == h["c"]  # same attributes, different fetch time -> same hash
    assert h["a"] != h["b"]  # the station moved -> new SCD2 version


# --- SCD2 MERGE: same history whether files arrive one per batch or all at once ------

DIM_DDL = """
CREATE TABLE {name} (
  station_sk BIGINT GENERATED ALWAYS AS IDENTITY, station_id STRING NOT NULL,
  name_th STRING, name_en STRING, area_th STRING, area_en STRING, province_th STRING,
  station_type STRING, lat DOUBLE, lon DOUBLE, attr_hash STRING,
  valid_from TIMESTAMP_NTZ NOT NULL, valid_to TIMESTAMP_NTZ, is_current BOOLEAN NOT NULL
) USING delta
"""

MOVES = [station("o64", "18.1", "20261123_101500"), station("o64", "18.5", "20261123_111500"),
         station("o64", "18.5", "20261123_121500"), station("o64", "18.9", "20261123_131500")]


def _history(spark, name, batches):
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    spark.sql(DIM_DDL.format(name=name))
    for rows in batches:
        nb["upsert_dim_station"](spark.createDataFrame(rows, STATION_SCHEMA), 0, target_table=name)
    return [(r.lat, r.valid_from.hour, r.valid_to.hour if r.valid_to else None, r.is_current)
            for r in spark.table(name).orderBy("valid_from").collect()]


EXPECTED = [(18.1, 10, 11, False), (18.5, 11, 13, False), (18.9, 13, None, True)]


def test_scd2_one_file_per_batch(spark):
    assert _history(spark, "dim_hourly", [[r] for r in MOVES]) == EXPECTED


def test_scd2_all_files_in_one_batch_keeps_every_move(spark):
    assert _history(spark, "dim_backlog", [MOVES]) == EXPECTED


def test_scd2_replay_is_idempotent(spark):
    assert _history(spark, "dim_replay", [MOVES, MOVES, MOVES[1:3]]) == EXPECTED


def test_bad_coordinates_become_null(spark):
    out = prepare(spark, [station("x", "N/A", "20261123_141500")]).first()
    assert out.lat is None and out.lon == 99.5
