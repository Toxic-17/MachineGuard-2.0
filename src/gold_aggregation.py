
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum as spark_sum, avg, round as spark_round
)

ROOT = Path(__file__).resolve().parents[1]

SILVER_PATH = ROOT / "data" / "silver" / "ai4i2020"
GOLD_FAILURE_PATH = ROOT / "data" / "gold" / "failure_by_type"
GOLD_MODES_PATH = ROOT / "data" / "gold" / "failure_mode_summary"


def main():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("MachineGuard20-Gold-Aggregation")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("\n====================================")
        print(" MACHINEGUARD 2.0 - GOLD LAYER")
        print("====================================")

        df = spark.read.parquet(str(SILVER_PATH))

        # Analytics 1: Machine failure metrics by product type
        failure_by_type = (
            df.groupBy("type")
            .agg(
                count("*").alias("total_machines"),
                spark_sum("machine_failure").alias("total_failures"),
                spark_round(avg("air_temperature"), 2)
                .alias("avg_air_temperature"),
                spark_round(avg("process_temperature"), 2)
                .alias("avg_process_temperature"),
                spark_round(avg("rotational_speed"), 2)
                .alias("avg_rotational_speed"),
                spark_round(avg("torque"), 2).alias("avg_torque")
            )
            .withColumn(
                "failure_rate_percent",
                spark_round(
                    col("total_failures") / col("total_machines") * 100,
                    2
                )
            )
            .orderBy("type")
        )

        # Analytics 2: Failure mode counts
        failure_modes = (
            df.agg(
                spark_sum("twf").alias("tool_wear_failures"),
                spark_sum("hdf").alias("heat_dissipation_failures"),
                spark_sum("pwf").alias("power_failures"),
                spark_sum("osf").alias("overstrain_failures"),
                spark_sum("rnf").alias("random_failures")
            )
        )

        # Save Gold datasets
        failure_by_type.write.mode("overwrite").parquet(
            str(GOLD_FAILURE_PATH)
        )

        failure_modes.write.mode("overwrite").parquet(
            str(GOLD_MODES_PATH)
        )

        print("\nFailure analytics by machine type:")
        failure_by_type.show(truncate=False)

        print("\nFailure mode summary:")
        failure_modes.show(truncate=False)

        print("\nGold output locations:")
        print(GOLD_FAILURE_PATH)
        print(GOLD_MODES_PATH)

        print("\nGOLD AGGREGATION SUCCESSFUL")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
