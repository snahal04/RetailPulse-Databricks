from decimal import Decimal

import pytest

from pyspark.sql.types import DecimalType, StringType, StructField, StructType

from retail_pipeline.transformations.orders import clean_orders


@pytest.fixture
def orders_schema():

    return StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("order_amount", StringType(), True)
    ])


@pytest.fixture
def orders_data():

    return [
        (" O-100 ", " C-10 ", " placed ", "125.50"),
        (" O-200 ", " C-20 ", " shipped ", "250.00"),
        ("   ", " C-30 ", " cancelled ", "50.00"),
        (None, " C-40 ", " placed ", "100.00"),
        ("O-300", "C-30", "paid", "invalid")
    ]


@pytest.fixture
def source_orders(spark, orders_schema, orders_data):

    return spark.createDataFrame(
        orders_data,
        schema=orders_schema
    )


def test_removes_null_and_blank_order_ids(source_orders):

    result = clean_orders(source_orders)

    assert result.count() == 3


def test_trims_string_columns(source_orders):

    result = clean_orders(source_orders)

    record = (
        result.filter("order_id = 'O-100'")
        .first()
    )

    assert record["customer_id"] == "C-10"


def test_standardizes_order_status(source_orders):

    result = clean_orders(source_orders)

    record = (
        result.filter("order_id = 'O-100'")
        .first()
    )

    assert record["order_status"] == "PLACED"


def test_casts_amount_to_decimal(source_orders):

    result = clean_orders(source_orders)

    record = (
        result.filter("order_id = 'O-100'")
        .first()
    )

    assert record["order_amount"] == Decimal("125.50")

    assert isinstance(
        result.schema["order_amount"].dataType,
        DecimalType
    )

    assert result.schema["order_amount"].dataType == DecimalType(18, 2)


def test_invalid_amount_becomes_null(source_orders):

    result = clean_orders(source_orders)

    record = (
        result.filter("order_id = 'O-300'")
        .first()
    )

    assert record["order_amount"] is None


def test_missing_required_column_raises_error(spark):

    df = spark.createDataFrame(
        [("O-100", "C-10", "PLACED")],
        ["order_id", "customer_id", "order_status"]
    )

    with pytest.raises(ValueError, match="order_amount"):
        clean_orders(df)


def test_output_contains_expected_columns(source_orders):

    result = clean_orders(source_orders)

    assert result.columns == [
        "order_id",
        "customer_id",
        "order_status",
        "order_amount"
    ]