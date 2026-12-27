
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as spark_sum

ROOT = Path(__file__).resolve().parents[1]

SILVER_PATH = ROOT / "data" / "silver" / "ai4i2020"
GOLD_FAILURE_PATH = ROOT / "data" / "gold" / "failure_by_type"
GOLD_MODES_PATH = ROOT / "data" / "gold" / "failure_mode_summary"


def main():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("MachineGuard20-Gold-Verification")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        silver = spark.read.parquet(str(SILVER_PATH))
        failure = spark.read.parquet(str(GOLD_FAILURE_PATH))
        modes = spark.read.parquet(str(GOLD_MODES_PATH))

        silver_count = silver.count()
        gold_count = failure.agg(
            spark_sum("total_machines")
        ).first()[0]

        silver_failures = silver.agg(
            spark_sum("machine_failure")
        ).first()[0]

        gold_failures = failure.agg(
            spark_sum("total_failures")
        ).first()[0]

        assert gold_count == silver_count, "Machine totals do not match"
        assert gold_failures == silver_failures, "Failure totals do not match"
        assert failure.count() > 0, "Failure analytics is empty"
        assert modes.count() == 1, "Failure mode summary is invalid"

        print("\n========== GOLD VERIFICATION ==========")
        print("Silver records:", silver_count)
        print("Gold machine total:", gold_count)
        print("Silver failures:", silver_failures)
        print("Gold failures:", gold_failures)
        print("Machine type groups:", failure.count())
        print("Failure mode summary rows:", modes.count())
        print("\nSUCCESS: Gold layer verified!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
