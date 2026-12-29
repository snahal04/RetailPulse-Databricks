from collections.abc import Sequence

from pyspark.sql import DataFrame


def require_columns(
    df: DataFrame,
    required_columns: Sequence[str]
) -> None:

    missing_columns = sorted(
        set(required_columns) - set(df.columns)
    )

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )