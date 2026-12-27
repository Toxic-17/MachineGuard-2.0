
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, current_timestamp, trim, upper
)

ROOT = Path(__file__).resolve().parents[1]

BRONZE_PATH = ROOT / "data" / "bronze" / "ai4i2020"
SILVER_PATH = ROOT / "data" / "silver" / "ai4i2020"
QUARANTINE_PATH = ROOT / "data" / "quarantine" / "ai4i2020"


def main():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("MachineGuard20-Silver-Transformation")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("\n====================================")
        print(" MACHINEGUARD 2.0 - SILVER LAYER")
        print("====================================")

        # 1. Read Bronze data
        df = spark.read.parquet(str(BRONZE_PATH))
        bronze_count = df.count()

        print(f"Bronze records: {bronze_count}")

        # 2. Standardize column names
        for old_name in df.columns:
            new_name = (
                old_name.strip()
                .lower()
                .replace(" ", "_")
                .replace("[", "")
                .replace("]", "")
            )

            if old_name != new_name:
                df = df.withColumnRenamed(old_name, new_name)

        # 3. Standardize categorical values
        df = df.withColumn("type", upper(trim(col("type"))))

        # 4. Remove duplicate records
        distinct_df = df.dropDuplicates()
        distinct_count = distinct_df.count()
        duplicate_count = bronze_count - distinct_count

        # 5. Data quality validation
        invalid_condition = (
            col("type").isNull()
            | (~col("type").isin("L", "M", "H"))
            | col("air_temperature").isNull()
            | col("process_temperature").isNull()
            | (col("air_temperature") <= 0)
            | (col("process_temperature") <= col("air_temperature"))
            | col("rotational_speed").isNull()
            | (col("rotational_speed") <= 0)
            | col("torque").isNull()
            | (col("torque") < 0)
            | col("tool_wear").isNull()
            | (col("tool_wear") < 0)
            | col("machine_failure").isNull()
            | (~col("machine_failure").isin(0, 1))
            | col("twf").isNull()
            | (~col("twf").isin(0, 1))
            | col("hdf").isNull()
            | (~col("hdf").isin(0, 1))
            | col("pwf").isNull()
            | (~col("pwf").isin(0, 1))
            | col("osf").isNull()
            | (~col("osf").isin(0, 1))
            | col("rnf").isNull()
            | (~col("rnf").isin(0, 1))
        )

        # 6. Separate valid and invalid records
        quarantine_df = distinct_df.filter(invalid_condition)
        silver_df = distinct_df.filter(~invalid_condition)

        quarantine_count = quarantine_df.count()
        silver_count = silver_df.count()

        # 7. Add processing metadata
        silver_df = silver_df.withColumn(
            "processing_timestamp",
            current_timestamp()
        )

        # 8. Save datasets
        silver_df.write.mode("overwrite").parquet(str(SILVER_PATH))

        quarantine_df.write.mode("overwrite").parquet(
            str(QUARANTINE_PATH)
        )

        # 9. Quality report
        print("\n========== DATA QUALITY REPORT ==========")
        print("Bronze records:", bronze_count)
        print("Unique records:", distinct_count)
        print("Duplicates removed:", duplicate_count)
        print("Quarantined records:", quarantine_count)
        print("Clean Silver records:", silver_count)
        print("Silver columns:", len(silver_df.columns))

        print("\nSilver sample:")
        silver_df.show(5, truncate=False)

        # 10. Reconciliation
        if bronze_count != duplicate_count + quarantine_count + silver_count:
            raise RuntimeError("Record reconciliation failed.")

        print("\nSILVER TRANSFORMATION SUCCESSFUL")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
