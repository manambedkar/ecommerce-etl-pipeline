from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

RAW_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("user_id", StringType()),
    StructField("category", StringType()),
    StructField("amount", StringType()),
    StructField("timestamp", StringType()),
])

REQUIRED = ["order_id", "user_id", "category", "amount", "timestamp"]


def parse_and_validate(df: DataFrame) -> DataFrame:
    parsed = df.withColumn("p", F.from_json("value", RAW_SCHEMA))

    typed = (
        parsed
        .withColumn("order_id", F.col("p.order_id"))
        .withColumn("user_id", F.col("p.user_id"))
        .withColumn("category", F.col("p.category"))
        .withColumn("amount", F.col("p.amount").cast("double"))
        .withColumn("event_time", F.col("p.timestamp").cast("timestamp"))
    )

    missing = F.lit(False)
    all_null = F.lit(True)
    for name in REQUIRED:
        missing = missing | F.col(f"p.{name}").isNull()
        all_null = all_null & F.col(f"p.{name}").isNull()

    reason = (
        F.when(F.col("p").isNull() | all_null, "parse_error")
        .when(missing, "missing_field")
        .when(F.col("amount").isNull() | (F.col("amount") <= 0), "bad_amount")
        .when(F.col("event_time").isNull(), "bad_timestamp")
    )

    return (
        typed.withColumn("reason", reason)
        .withColumn("order_date", F.to_date("event_time"))
        .drop("p")
    )
