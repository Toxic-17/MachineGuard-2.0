from pathlib import Path
from pyspark.sql import SparkSession

PROJECT_ROOT = Path("/workspace")

SILVER_PATH = PROJECT_ROOT / "data" / "silver" / "ai4i2020"
EXPORT_PATH = PROJECT_ROOT / "data" / "staging" / "silver_mysql_export"

spark = (
    SparkSession.builder
    .appName("MachineGuard20-Silver-MySQL-Export")
    .master("local[2]")
    .getOrCreate()
)

try:
    print("Reading Silver Parquet data...")

    df = spark.read.parquet(str(SILVER_PATH))

    selected_df = df.select(
        "type",
        "air_temperature",
        "process_temperature",
        "rotational_speed",
        "torque",
        "tool_wear",
        "machine_failure"
    )

    EXPORT_PATH.parent.mkdir(parents=True, exist_ok=True)

    print("Exporting records to CSV...")

    (
        selected_df
        .coalesce(1)
        .write
        .mode("overwrite")
        .option("header", True)
        .csv(str(EXPORT_PATH))
    )

    print("EXPORT SUCCESSFUL")
    print("Records exported:", selected_df.count())
    print("Export location:", EXPORT_PATH)

finally:
    spark.stop()