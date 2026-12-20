import streamlit as st
import pandas as pd
from pymongo import MongoClient
from datetime import datetime, timezone

# -----------------------------
# Page configuration
# -----------------------------
st.set_page_config(
    page_title="SmartVision Dashboard",
    page_icon="👁️",
    layout="wide"
)

st.title("👁️ SmartVision Dashboard")
st.caption("Real-Time Object Alerts Monitoring System")

# -----------------------------
# MongoDB connection
# -----------------------------
@st.cache_resource
def get_database():
    client = MongoClient(
        "mongodb://localhost:27017",
        serverSelectionTimeoutMS=5000
    )
    client.admin.command("ping")
    return client["smartvision"]

db = get_database()

alerts_collection = db["alerts"]
windows_collection = db["window_counts"]
config_collection = db["system_config"]

# -----------------------------
# Producer rate control
# -----------------------------
config = config_collection.find_one({"_id": "producer_control"})
saved_rate = int(config.get("rate", 50)) if config else 50

if "rate_slider" not in st.session_state:
    st.session_state.rate_slider = saved_rate

def save_rate():
    new_rate = int(st.session_state.rate_slider)

    config_collection.update_one(
        {"_id": "producer_control"},
        {"$set": {
            "rate": new_rate,
            "updated_at": datetime.now(timezone.utc)
        }},
        upsert=True
    )

st.subheader("⚙️ Producer Control")

st.slider(
    "Publishing rate (events per second)",
    min_value=1,
    max_value=200,
    step=1,
    key="rate_slider",
    on_change=save_rate
)

st.write(
    f"Current configured rate: **{st.session_state.rate_slider} events/second**"
)

st.caption(
    "Changing this value updates MongoDB. "
    "The Kafka Producer reads the new rate while running."
)

st.divider()

# -----------------------------
# Refresh control
# -----------------------------
col_refresh, col_time = st.columns([1, 3])

with col_refresh:
    if st.button("🔄 Refresh Dashboard"):
        st.rerun()

with col_time:
    st.caption(
        f"Last dashboard refresh: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
    )

# -----------------------------
# Read MongoDB data
# -----------------------------
alerts = list(
    alerts_collection.find(
        {},
        {
            "_id": 0,
            "device_id": 1,
            "clip_id": 1,
            "loop_id": 1,
            "tracking_id": 1,
            "object_class": 1,
            "confidence": 1,
            "event_timestamp": 1,
            "produced_at": 1,
            "processed_at": 1
        }
    ).sort("processed_at", -1).limit(500)
)

windows = list(
    windows_collection.find(
        {},
        {
            "_id": 0,
            "window_start": 1,
            "window_end": 1,
            "object_class": 1,
            "count": 1
        }
    ).sort("window_start", -1).limit(500)
)

# -----------------------------
# Main metrics
# -----------------------------
st.subheader("📊 System Overview")

total_alerts = alerts_collection.count_documents({})
total_windows = windows_collection.count_documents({})

unique_result = list(alerts_collection.aggregate([
    {
        "$group": {
            "_id": {
                "device_id": "$device_id",
                "clip_id": "$clip_id",
                "loop_id": "$loop_id",
                "tracking_id": "$tracking_id"
            }
        }
    },
    {"$count": "total"}
]))

unique_objects = unique_result[0]["total"] if unique_result else 0

confidence_result = list(alerts_collection.aggregate([
    {
        "$group": {
            "_id": None,
            "average": {"$avg": "$confidence"}
        }
    }
]))

avg_confidence = confidence_result[0]["average"] if confidence_result else 0

m1, m2, m3, m4 = st.columns(4)

m1.metric("Total Alerts", f"{total_alerts:,}")
m2.metric("Unique Objects", f"{unique_objects:,}")
m3.metric("Time Windows", f"{total_windows:,}")
m4.metric("Average Confidence", f"{avg_confidence:.2%}")

st.divider()
# -----------------------------
# Alerts by object class
# -----------------------------
left, right = st.columns(2)

with left:
    st.subheader("Alerts by Object Class")

    if alerts:
        alerts_df = pd.DataFrame(alerts)

        class_counts = (
            alerts_df["object_class"]
            .fillna("unknown")
            .value_counts()
            .rename_axis("Object Class")
            .reset_index(name="Alerts")
        )

        st.bar_chart(
            class_counts.set_index("Object Class")
        )
    else:
        st.info("No alerts have been stored yet.")

# -----------------------------
# Window counts
# -----------------------------
with right:
    st.subheader("Window Aggregation")

    if windows:
        windows_df = pd.DataFrame(windows)

        if "window_start" in windows_df.columns:
            windows_df["window_start"] = pd.to_datetime(
                windows_df["window_start"]
            )

            chart_df = windows_df[
                ["window_start", "object_class", "count"]
            ].copy()

            chart_df["window_start"] = (
                chart_df["window_start"].astype(str)
            )

            chart_df = chart_df.pivot_table(
                index="window_start",
                columns="object_class",
                values="count",
                aggfunc="sum"
            ).fillna(0)

            st.bar_chart(chart_df)
        else:
            st.info("Window timestamps are not available.")
    else:
        st.info("No window data has been stored yet.")

st.divider()

# -----------------------------
# Latest alerts
# -----------------------------
st.subheader("🔔 Latest Object Alerts")

if alerts:
    latest_df = pd.DataFrame(alerts)

    columns_to_show = [
        "object_class",
        "tracking_id",
        "confidence",
        "event_timestamp",
        "processed_at"
    ]

    available_columns = [
        col for col in columns_to_show
        if col in latest_df.columns
    ]

    st.dataframe(
        latest_df[available_columns].head(20),
        width="stretch",
        hide_index=True
    )
else:
    st.info("No alerts available.")

# -----------------------------
# Window records
# -----------------------------
st.subheader("⏱️ Stored Window Records")

if windows:
    window_df = pd.DataFrame(windows)
    st.dataframe(
        window_df,
        width="stretch",
        hide_index=True
    )
else:
    st.info("No window records available.")
