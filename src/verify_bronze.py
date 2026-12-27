from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
BRONZE_PATH = ROOT / "data" / "bronze" / "ai4i2020"


def main():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("MachineGuard20-Bronze-Verification")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("\n===== BRONZE DATA VERIFICATION =====")

        df = spark.read.parquet(str(BRONZE_PATH))

        print("Total records:", df.count())
        print("Total columns:", len(df.columns))
        print("\nSaved Parquet data:")
        df.show(5, truncate=False)

        print("\nVerification successful!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()