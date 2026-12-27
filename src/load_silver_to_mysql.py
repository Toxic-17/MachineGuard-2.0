import os
import csv
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

ROOT = Path(__file__).resolve().parents[1]
EXPORT_PATH = ROOT / "data" / "staging" / "silver_mysql_export"

load_dotenv(ROOT / ".env")

connection_url = URL.create(
    drivername="mysql+pymysql",
    username=os.getenv("MYSQL_USER"),
    password=os.getenv("MYSQL_PASSWORD"),
    host=os.getenv("MYSQL_HOST"),
    port=int(os.getenv("MYSQL_PORT")),
    database=os.getenv("MYSQL_DATABASE"),
)

engine = create_engine(connection_url)

try:
    csv_files = list(EXPORT_PATH.glob("part-*.csv"))

    if not csv_files:
        raise FileNotFoundError(
            f"No exported CSV file found in: {EXPORT_PATH}"
        )

    csv_file = csv_files[0]
    print("Reading exported Silver data...")

    records = []

    with csv_file.open("r", newline="", encoding="utf-8") as file:
        reader = csv.DictReader(file)

        for row in reader:
            records.append({
                "machine_type": row["type"],
                "air_temperature": float(row["air_temperature"]),
                "process_temperature": float(row["process_temperature"]),
                "rotational_speed": int(row["rotational_speed"]),
                "torque": float(row["torque"]),
                "tool_wear": int(row["tool_wear"]),
                "machine_failure": int(row["machine_failure"]),
            })

    if not records:
        raise ValueError("The exported CSV contains no records.")

    insert_query = text("""
        INSERT INTO machines (
            machine_type,
            air_temperature,
            process_temperature,
            rotational_speed,
            torque,
            tool_wear,
            machine_failure
        )
        VALUES (
            :machine_type,
            :air_temperature,
            :process_temperature,
            :rotational_speed,
            :torque,
            :tool_wear,
            :machine_failure
        )
    """)

    print("Loading records into MySQL...")

    with engine.begin() as connection:
        connection.execute(text("DELETE FROM machines"))
        connection.execute(insert_query, records)

    with engine.connect() as connection:
        total = connection.execute(
            text("SELECT COUNT(*) FROM machines")
        ).scalar_one()

    print("MYSQL LOAD SUCCESSFUL")
    print("Records loaded:", len(records))
    print("Records in MySQL:", total)

finally:
    engine.dispose()