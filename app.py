from pathlib import Path

import pandas as pd
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# --------------------------------------------------
# 1. PROJECT CONFIGURATION
# --------------------------------------------------

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"

load_dotenv(ROOT / ".env")

st.set_page_config(
    page_title="MachineGuard 2.0",
    page_icon="⚙️",
    layout="wide"
)

st.title("⚙️ MachineGuard 2.0")
st.subheader("Industrial Data Engineering & Predictive Maintenance Platform")

st.caption(
    "Batch processing | Real-time streaming | Data warehousing | Pipeline analytics"
)

# --------------------------------------------------
# 2. DATABASE CONNECTION
# --------------------------------------------------

@st.cache_resource
def get_database_engine():

    url = URL.create(
        drivername="mysql+pymysql",
        username=__import__("os").getenv("MYSQL_USER"),
        password=__import__("os").getenv("MYSQL_PASSWORD"),
        host=__import__("os").getenv("MYSQL_HOST", "127.0.0.1"),
        port=int(__import__("os").getenv("MYSQL_PORT", "3307")),
        database=__import__("os").getenv("MYSQL_DATABASE")
    )

    return create_engine(url, pool_pre_ping=True)


@st.cache_data(ttl=30)
def read_database(query):

    engine = get_database_engine()

    with engine.connect() as connection:
        return pd.read_sql_query(text(query), connection)


# --------------------------------------------------
# 3. PARQUET DATA LAYER
# --------------------------------------------------

def get_parquet_count(folder):

    try:
        if not folder.exists():
            return 0

        files = list(folder.rglob("*.parquet"))

        if not files:
            return 0

        return len(pd.read_parquet(folder))

    except Exception:
        return 0


def load_gold_data(folder):

    try:
        if not folder.exists():
            return pd.DataFrame()

        return pd.read_parquet(folder)

    except Exception:
        return pd.DataFrame()


# --------------------------------------------------
# 4. SIDEBAR
# --------------------------------------------------

st.sidebar.title("MachineGuard 2.0")

st.sidebar.info(
    "Data Engineering Platform\n\n"
    "Apache Airflow + Kafka + PySpark + MySQL + Parquet"
)

if st.sidebar.button("Refresh dashboard"):
    st.cache_data.clear()
    st.rerun()

st.sidebar.markdown("---")
st.sidebar.markdown("### Pipeline monitoring")
st.sidebar.markdown("[Open Airflow UI](http://localhost:8080)")

# --------------------------------------------------
# 5. DATABASE CONNECTION STATUS
# --------------------------------------------------

try:

    database_status = read_database("SELECT 1 AS connection_status")

    st.success("MySQL database connected successfully.")

except Exception as error:

    st.error("MySQL connection failed.")
    st.code(str(error))
    st.stop()


# --------------------------------------------------
# 6. LOAD BATCH ANALYTICS
# --------------------------------------------------

failure_by_type = load_gold_data(
    DATA_DIR / "gold" / "failure_by_type"
)

failure_modes = load_gold_data(
    DATA_DIR / "gold" / "failure_mode_summary"
)

bronze_count = get_parquet_count(
    DATA_DIR / "bronze" / "ai4i2020"
)

silver_count = get_parquet_count(
    DATA_DIR / "silver" / "ai4i2020"
)

gold_count = (
    int(failure_by_type["total_machines"].sum())
    if not failure_by_type.empty
    and "total_machines" in failure_by_type.columns
    else 0
)

# --------------------------------------------------
# 7. DATABASE ANALYTICS
# --------------------------------------------------

machine_summary = read_database(
    "SELECT * FROM machine_failure_summary"
)

total_machines = (
    int(machine_summary["total_machines"].sum())
    if "total_machines" in machine_summary.columns
    else 0
)

total_failures = (
    int(machine_summary["total_failures"].sum())
    if "total_failures" in machine_summary.columns
    else 0
)

failure_rate = (
    total_failures / total_machines * 100
    if total_machines > 0
    else 0
)

streaming_count_df = read_database(
    "SELECT COUNT(*) AS total_events FROM machine_sensor_events"
)

total_events = int(streaming_count_df.iloc[0]["total_events"])

# --------------------------------------------------
# 8. MAIN DASHBOARD METRICS
# --------------------------------------------------

st.markdown("## Platform Overview")

col1, col2, col3, col4 = st.columns(4)

col1.metric("Total Machines", f"{total_machines:,}")
col2.metric("Total Failures", f"{total_failures:,}")
col3.metric("Failure Rate", f"{failure_rate:.2f}%")
col4.metric("Streaming Events", f"{total_events:,}")

st.divider()

# --------------------------------------------------
# 9. DATA ENGINEERING PIPELINE
# --------------------------------------------------

st.markdown("## Batch Data Pipeline")

col1, col2, col3 = st.columns(3)

col1.metric("Bronze Records", f"{bronze_count:,}")
col2.metric("Silver Records", f"{silver_count:,}")
col3.metric("Gold Records", f"{gold_count:,}")

st.caption(
    "Bronze: Raw ingested data | "
    "Silver: Cleaned and validated data | "
    "Gold: Aggregated analytics data"
)

st.divider()

# --------------------------------------------------
# 10. ANALYTICS TABS
# --------------------------------------------------

tab1, tab2, tab3, tab4 = st.tabs(
    [
        "Machine Analytics",
        "Failure Analysis",
        "Streaming Analytics",
        "Database Details"
    ]
)

# --------------------------------------------------
# TAB 1: MACHINE ANALYTICS
# --------------------------------------------------

with tab1:

    st.subheader("Machine Failure Summary")

    if not machine_summary.empty:

        st.dataframe(
            machine_summary,
            use_container_width=True,
            hide_index=True
        )

        if (
            "machine_type" in machine_summary.columns
            and "failure_rate_percent" in machine_summary.columns
        ):

            chart_data = machine_summary.set_index("machine_type")[
                ["failure_rate_percent"]
            ]

            st.markdown("### Failure Rate by Machine Type")
            st.bar_chart(chart_data)

    else:
        st.info("No machine analytics available.")


# --------------------------------------------------
# TAB 2: FAILURE ANALYSIS
# --------------------------------------------------

with tab2:

    st.subheader("Failure Analysis by Machine Type")

    if not failure_by_type.empty:

        st.dataframe(
            failure_by_type,
            use_container_width=True,
            hide_index=True
        )

        if (
            "type" in failure_by_type.columns
            and "failure_rate_percent" in failure_by_type.columns
        ):

            chart_data = failure_by_type.set_index("type")[
                ["failure_rate_percent"]
            ]

            st.markdown("### Machine Type Failure Rate")
            st.bar_chart(chart_data)

    else:
        st.warning("Gold failure-by-type dataset not found.")

    st.divider()

    st.subheader("Failure Mode Summary")

    if not failure_modes.empty:

        st.dataframe(
            failure_modes,
            use_container_width=True,
            hide_index=True
        )

    else:
        st.warning("Gold failure-mode dataset not found.")


# --------------------------------------------------
# TAB 3: STREAMING ANALYTICS
# --------------------------------------------------

with tab3:

    st.subheader("Kafka Streaming Events")

    st.metric("Total Events Stored", f"{total_events:,}")

    st.caption(
        "These events are generated by the Kafka producer "
        "and stored in MySQL through the Python consumer."
    )

    try:

        streaming_summary = read_database(
            "SELECT * FROM streaming_machine_summary"
        )

        st.markdown("### Streaming Summary")

        st.dataframe(
            streaming_summary,
            use_container_width=True,
            hide_index=True
        )

    except Exception as error:

        st.warning("Streaming summary could not be loaded.")
        st.caption(str(error))

    try:

        streaming_events = read_database(
            "SELECT * FROM machine_sensor_events LIMIT 100"
        )

        st.markdown("### Recent Stored Events")

        st.dataframe(
            streaming_events,
            use_container_width=True,
            hide_index=True
        )

    except Exception as error:

        st.warning("Streaming events could not be loaded.")
        st.caption(str(error))


# --------------------------------------------------
# TAB 4: DATABASE DETAILS
# --------------------------------------------------

with tab4:

    st.subheader("MySQL Data Warehouse")

    st.write("Database: machineguard20")
    st.write("Main batch table: machines")
    st.write("Streaming table: machine_sensor_events")
    st.write("Analytics view: machine_failure_summary")
    st.write("Streaming view: streaming_machine_summary")

    st.markdown("### Machine Records")

    machine_records = read_database(
        "SELECT * FROM machines LIMIT 100"
    )

    st.dataframe(
        machine_records,
        use_container_width=True,
        hide_index=True
    )


# --------------------------------------------------
# 11. FOOTER
# --------------------------------------------------

st.divider()

st.caption(
    "MachineGuard 2.0 | Data Engineering Portfolio Project | "
    "Built with Python, Apache Spark, Kafka, Airflow, MySQL and Streamlit."
)
