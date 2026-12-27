
import os
from pathlib import Path

import pytest
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")


@pytest.fixture(scope="module")
def db_engine():

    url = URL.create(
        drivername="mysql+pymysql",
        username=os.getenv("MYSQL_USER"),
        password=os.getenv("MYSQL_PASSWORD"),
        host=os.getenv("MYSQL_HOST", "127.0.0.1"),
        port=int(os.getenv("MYSQL_PORT", "3307")),
        database=os.getenv("MYSQL_DATABASE")
    )

    engine = create_engine(url, pool_pre_ping=True)

    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
    except Exception as error:
        engine.dispose()
        pytest.skip(f"MySQL is unavailable: {error}")

    yield engine

    engine.dispose()


def test_mysql_machines_table_has_10000_records(db_engine):

    with db_engine.connect() as connection:
        count = connection.execute(
            text("SELECT COUNT(*) FROM machines")
        ).scalar_one()

    assert count == 10000


def test_mysql_machine_failure_view(db_engine):

    with db_engine.connect() as connection:
        result = connection.execute(
            text("SELECT SUM(total_machines) FROM machine_failure_summary")
        ).scalar_one()

    assert result == 10000


def test_mysql_streaming_table_exists(db_engine):

    with db_engine.connect() as connection:
        result = connection.execute(
            text("SELECT COUNT(*) FROM machine_sensor_events")
        ).scalar_one()

    assert result >= 0
