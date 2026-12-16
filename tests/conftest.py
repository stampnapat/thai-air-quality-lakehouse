import os
import sys
import tempfile

import pytest

sys.path.insert(0, os.path.dirname(__file__))


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    # Use the same Python for the Spark driver and workers (needed on Windows).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from delta import configure_spark_with_delta_pip

    # Delta Lake lets the tests run the notebooks' real MERGE statements and SQL cells.
    builder = (
        SparkSession.builder.master("local[1]")
        .appName("pm25-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "Asia/Bangkok")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.sources.default", "delta")  # as on Databricks
        .config("spark.sql.warehouse.dir", tempfile.mkdtemp(prefix="pm25-warehouse-"))
        .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={tempfile.mkdtemp()}")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()
