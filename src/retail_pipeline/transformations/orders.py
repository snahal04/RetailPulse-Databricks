from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from retail_pipeline.quality.checks import require_columns


def clean_orders(df: DataFrame) -> DataFrame:
    """
    Standardize retail order records.

    Rules:
    1. Validate required columns.
    2. Trim string columns.
    3. Convert order status to uppercase.
    4. Cast order amount to Decimal(18,2).
    5. Remove null and blank order IDs.

    Invalid numeric amounts become NULL and should be
    handled by downstream data-quality validation.
    """
    required_columns = [
        "order_id",
        "customer_id",
        "order_status",
        "order_amount"
    ]

    require_columns(df, required_columns)

    cleaned_df = df.select(
        F.trim(F.col("order_id").cast("string")).alias("order_id"),

        F.trim(F.col("customer_id").cast("string")).alias("customer_id"),

        F.upper(
            F.trim(F.col("order_status").cast("string"))
        ).alias("order_status"),

        F.expr(
            "try_cast(`order_amount` AS DECIMAL(18,2))"
        ).alias("order_amount")
    )

    return cleaned_df.filter(
        F.col("order_id").isNotNull()
        & (F.length(F.col("order_id")) > 0) # to filter out empty string
    )