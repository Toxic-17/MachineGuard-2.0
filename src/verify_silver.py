
from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]

BRONZE_PATH = ROOT / "data" / "bronze" / "ai4i2020"
SILVER_PATH = ROOT / "data" / "silver" / "ai4i2020"
QUARANTINE_PATH = ROOT / "data" / "quarantine" / "ai4i2020"


def main():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("MachineGuard20-Silver-Verification")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        bronze = spark.read.parquet(str(BRONZE_PATH))
        silver = spark.read.parquet(str(SILVER_PATH))
        quarantine = spark.read.parquet(str(QUARANTINE_PATH))

        bronze_count = bronze.count()
        silver_count = silver.count()
        quarantine_count = quarantine.count()

        print("\n========== SILVER VERIFICATION ==========")
        print("Bronze records:", bronze_count)
        print("Silver records:", silver_count)
        print("Quarantined records:", quarantine_count)
        print("Silver columns:", len(silver.columns))

        assert bronze_count == silver_count + quarantine_count, (
            "Record reconciliation failed"
        )
        assert "processing_timestamp" in silver.columns
        assert "air_temperature" in silver.columns

        print("\nSUCCESS: Silver data verified!")
        print("Bronze-to-Silver record reconciliation passed.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
