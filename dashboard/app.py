import os

import pandas as pd
import psycopg2
import streamlit as st

from dotenv import load_dotenv

load_dotenv()

st.set_page_config(
    page_title="India Weather Analytics",
    page_icon="🌦️",
    layout="wide"
)

st.title("🌦️ Real-Time Weather Analytics")

st.caption(
    "Streaming weather analytics powered by "
    "Python, Kafka, Spark and PostgreSQL"
)

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "127.0.0.1"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "weather"),
    "user": os.getenv("POSTGRES_USER", "weather"),
    "password": os.getenv(
        "POSTGRES_PASSWORD",
        "weather_dev_only"
    ),
    "gssencmode": "disable"
}

@st.cache_data(ttl=30)
def load_weather_data():

    query = """
        SELECT
            city,
            observed_at,
            ingested_at,
            temperature_c,
            humidity_pct,
            wind_speed_kmh,
            weather_code,
            temperature_category
        FROM weather_observations
        ORDER BY observed_at DESC
        LIMIT 5000
    """

    with psycopg2.connect(**DB_CONFIG) as connection:

        df = pd.read_sql_query(
            query,
            connection
        )

    return df

@st.fragment(run_every="30s")
def display_dashboard(df):

    # Convert timestamp columns
    df["observed_at"] = pd.to_datetime(
        df["observed_at"],
        utc=True
    )

    df["ingested_at"] = pd.to_datetime(
        df["ingested_at"],
        utc=True
    )

    # Convert UTC to Indian Standard Time
    df["observed_at_ist"] = (
        df["observed_at"]
        .dt.tz_convert("Asia/Kolkata")
    )

    # City filter
    cities = sorted(df["city"].unique())

    selected_cities = st.multiselect(
        "Select Cities",
        options=cities,
        default=cities
    )

    filtered_df = df[
        df["city"].isin(selected_cities)
    ].copy()

    if filtered_df.empty:
        st.info("Please select at least one city.")
        return

    # Latest observation for each city
    latest_df = (
        filtered_df
        .sort_values("observed_at")
        .drop_duplicates("city", keep="last")
    )

    # Summary metrics
    st.subheader("Weather Overview")

    col1, col2, col3 = st.columns(3)

    with col1:
        st.metric(
            "Cities Monitored",
            latest_df["city"].nunique()
        )

    with col2:
        st.metric(
            "Average Temperature",
            f"{latest_df['temperature_c'].mean():.1f} °C"
        )

    with col3:
        st.metric(
            "Average Humidity",
            f"{latest_df['humidity_pct'].mean():.1f}%"
        )

    # Latest weather table
    st.subheader("Latest Weather Conditions")

    st.dataframe(
        latest_df[
            [
                "city",
                "observed_at_ist",
                "temperature_c",
                "humidity_pct",
                "wind_speed_kmh",
                "temperature_category"
            ]
        ],
        use_container_width=True
    )

    # Temperature trends
    st.subheader("Temperature Trends")

    temperature_chart = filtered_df.pivot_table(
        index="observed_at_ist",
        columns="city",
        values="temperature_c",
        aggfunc="mean"
    )

    st.line_chart(
        temperature_chart.sort_index()
    )

    # Average temperature
    st.subheader("Average Temperature by City")

    avg_temperature = (
        filtered_df
        .groupby("city")["temperature_c"]
        .mean()
        .sort_values(ascending=False)
    )

    st.bar_chart(avg_temperature)

    # Humidity comparison
    st.subheader("Average Humidity by City")

    avg_humidity = (
        filtered_df
        .groupby("city")["humidity_pct"]
        .mean()
    )

    st.bar_chart(avg_humidity)

    # Wind speed comparison
    st.subheader("Average Wind Speed by City")

    avg_wind = (
        filtered_df
        .groupby("city")["wind_speed_kmh"]
        .mean()
    )

    st.bar_chart(avg_wind)

    # Temperature alerts
    st.subheader("Temperature Alerts")

    threshold = st.slider(
        "High Temperature Threshold (°C)",
        min_value=25,
        max_value=45,
        value=35
    )

    hot_cities = latest_df[
        latest_df["temperature_c"] > threshold
    ]

    if hot_cities.empty:

        st.success(
            f"No latest city observations exceed {threshold}°C."
        )

    else:

        st.warning(
            f"{len(hot_cities)} cities have temperatures "
            f"above {threshold}°C."
        )

        st.dataframe(
            hot_cities[
                [
                    "city",
                    "temperature_c",
                    "observed_at_ist"
                ]
            ],
            use_container_width=True
        )
def weather_dashboard():

    if st.button("🔄 Refresh Now"):
        load_weather_data.clear()

    try:
        df = load_weather_data()

    except Exception as error:
        st.error(f"Database connection failed: {error}")
        return

    if df.empty:
        st.warning("No weather data available yet.")
        return

    display_dashboard(df)

weather_dashboard()

