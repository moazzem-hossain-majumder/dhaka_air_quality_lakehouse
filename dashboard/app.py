"""Streamlit dashboard on top of the warehouse. Colors avoid blue on purpose."""
import os

import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

PALETTE = ["#2E7D32", "#EF6C00", "#7B1F1F", "#F9A825", "#6D4C41", "#9E9D24", "#BF360C", "#455A3F"]
CATEGORY_COLORS = {
    "Good": "#2E7D32", "Moderate": "#F9A825", "Unhealthy for Sensitive Groups": "#EF6C00",
    "Unhealthy": "#C62828", "Very Unhealthy": "#7B1F1F", "Hazardous": "#3E1010",
}

st.set_page_config(page_title="Dhaka Air Quality Lakehouse", layout="wide")


@st.cache_data(ttl=600)
def query(sql: str) -> pd.DataFrame:
    conn = psycopg2.connect(
        host=os.getenv("PGHOST", "localhost"), port=os.getenv("PGPORT", "5432"),
        user=os.getenv("PGUSER", "lakehouse"), password=os.getenv("PGPASSWORD", "lakehouse"),
        dbname=os.getenv("PGDATABASE", "lakehouse"),
    )
    try:
        return pd.read_sql_query(sql, conn)
    finally:
        conn.close()


st.title("Dhaka Air Quality")
st.caption("Ground station PM2.5 from OpenAQ, weather from Open Meteo, context from the World Bank.")

daily = query("SELECT * FROM dw.mv_daily_station_aqi ORDER BY full_date")
if daily.empty:
    st.info("The warehouse is empty. Run the Airflow DAG dhaka_aq_batch first.")
    st.stop()

stations = sorted(daily["station_name"].unique())
chosen = st.multiselect("Stations", stations, default=stations[:4])
view = daily[daily["station_name"].isin(chosen)]

latest = view.sort_values("full_date").groupby("station_name").tail(1)
cols = st.columns(max(len(latest), 1))
for col, (_, r) in zip(cols, latest.iterrows()):
    col.metric(r["station_name"], f"{r['pm25_avg']:.0f} µg/m³", help=f"Daily mean on {r['full_date']}")

st.subheader("Daily mean PM2.5")
fig = px.line(view, x="full_date", y="pm25_avg", color="station_name", color_discrete_sequence=PALETTE)
fig.add_hline(y=35.4, line_dash="dot", line_color="#EF6C00", annotation_text="Moderate limit")
st.plotly_chart(fig, use_container_width=True)

left, right = st.columns(2)
with left:
    st.subheader("Hour of day pattern")
    hourly = query("SELECT hour_local, avg(pm25) AS pm25 FROM dw.fact_air_quality_hourly GROUP BY 1 ORDER BY 1")
    st.plotly_chart(px.bar(hourly, x="hour_local", y="pm25", color_discrete_sequence=["#2E7D32"]),
                    use_container_width=True)
with right:
    st.subheader("Share of unhealthy hours by season")
    seasonal = view.groupby("season").agg(h=("hours_unhealthy", "sum"), n=("hours_observed", "sum")).reset_index()
    seasonal["pct_unhealthy"] = 100 * seasonal["h"] / seasonal["n"].clip(lower=1)
    st.plotly_chart(px.bar(seasonal, x="season", y="pct_unhealthy", color_discrete_sequence=["#EF6C00"]),
                    use_container_width=True)

st.subheader("Sensor readings against the World Bank national estimate")
wb = query("""
    SELECT d.year, round(avg(f.pm25)::numeric, 1) AS sensor_mean_pm25, max(ci.value) AS worldbank_pm25
    FROM dw.fact_air_quality_hourly f
    JOIN dw.dim_date d ON d.date_key = f.date_key
    LEFT JOIN dw.fact_country_indicator ci ON ci.year = d.year AND ci.indicator_code = 'EN.ATM.PM25.MC.M3'
    WHERE f.pm25 IS NOT NULL GROUP BY d.year ORDER BY d.year""")
st.plotly_chart(px.bar(wb.melt("year"), x="year", y="value", color="variable", barmode="group",
                       color_discrete_sequence=["#2E7D32", "#EF6C00"]), use_container_width=True)

st.subheader("Pipeline health")
runs = query("SELECT task, status, started_at, duration_sec, rows_processed FROM ops.pipeline_run_log ORDER BY run_id DESC LIMIT 15")
st.dataframe(runs, use_container_width=True)
