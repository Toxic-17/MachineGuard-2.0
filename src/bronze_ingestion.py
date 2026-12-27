
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name


# Project paths
ROOT = Path(__file__).resolve().parents[1]

RAW_PATH = ROOT / "data" / "raw" / "ai4i2020.csv"
BRONZE_PATH = ROOT / "data" / "bronze" / "ai4i2020"


def main():

    if not RAW_PATH.exists():
        raise FileNotFoundError(
            f"Raw dataset not found: {RAW_PATH}"
        )

    # Start Spark
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("MachineGuard20-Bronze-Ingestion")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("\n===================================")
    print(" MACHINEGUARD 2.0 - BRONZE INGESTION")
    print("===================================\n")

    try:
        # Read historical CSV data
        print("Reading raw CSV dataset...")

        df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .csv(str(RAW_PATH))
        )

        # Add ingestion metadata
        bronze_df = (
            df
            .withColumn(
                "ingestion_timestamp",
                current_timestamp()
            )
            .withColumn(
                "source_file",
                input_file_name()
            )
        )

        # Count records
        record_count = bronze_df.count()

        print(f"\nRecords ingested: {record_count}")
        print(f"Columns: {len(bronze_df.columns)}")

        # Display sample records
        print("\nSample Bronze records:")
        bronze_df.show(5, truncate=False)

        # Display schema
        print("\nBronze schema:")
        bronze_df.printSchema()

        # Save as Parquet
        print("\nWriting Bronze Parquet data...")

        (
            bronze_df.write
            .mode("overwrite")
            .parquet(str(BRONZE_PATH))
        )

        print("\n===================================")
        print(" BRONZE INGESTION SUCCESSFUL")
        print("===================================")
        print(f"Output: {BRONZE_PATH}")
        print(f"Total records: {record_count}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
