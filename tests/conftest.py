import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():

    existing_session = SparkSession.getActiveSession()

    if existing_session is not None:
        yield existing_session
        return

    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("retail-data-platform-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    yield session

    session.stop()