import pytest

from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """
    Reuse the Spark session provided by Databricks.

    Do not stop this session because it belongs to
    the Databricks notebook environment.
    """

    session = SparkSession.getActiveSession()

    if session is None:
        session = SparkSession.builder.getOrCreate()

    return session