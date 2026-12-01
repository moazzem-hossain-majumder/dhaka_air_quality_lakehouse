"""Generate docs/architecture.png and docs/star_schema.png. Warm palette, no blue."""
from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

OUT = Path(__file__).resolve().parents[1] / "docs"
BG, INK = "#FAF8F3", "#1F2A1F"
GREEN, AMBER, ORANGE, MAROON, BROWN, SAGE = "#2E7D32", "#F9A825", "#EF6C00", "#7B1F1F", "#6D4C41", "#C5D5B5"


def box(ax, x, y, w, h, text, fc, tc="white", size=9):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08", fc=fc, ec="none"))
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", color=tc, fontsize=size, fontweight="bold", wrap=True)


def arrow(ax, x1, y1, x2, y2, color=INK):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1), arrowprops=dict(arrowstyle="->", color=color, lw=1.6))


def architecture():
    fig, ax = plt.subplots(figsize=(15, 8.2), facecolor=BG)
    ax.set_xlim(0, 15); ax.set_ylim(0, 8.2); ax.axis("off"); ax.set_facecolor(BG)
    ax.text(7.5, 7.8, "Dhaka Air Quality Lakehouse", ha="center", fontsize=18, fontweight="bold", color=INK)

    # sources
    for i, (t, c) in enumerate([("Open Meteo\nERA5 weather", GREEN), ("World Bank\nindicators", GREEN), ("OpenAQ\nstation readings", GREEN)]):
        box(ax, 0.2, 5.6 - i * 1.5, 2.0, 1.0, t, c)
    ax.text(1.2, 7.0, "REAL SOURCES", ha="center", fontsize=9, color=BROWN, fontweight="bold")

    box(ax, 3.0, 5.0, 2.0, 1.1, "Python batch\ningestion\n(watermarks)", ORANGE)
    box(ax, 3.0, 2.5, 2.0, 1.1, "Kafka producer\nthen topic", ORANGE)
    box(ax, 3.0, 0.9, 2.0, 1.0, "Spark Structured\nStreaming", ORANGE)
    arrow(ax, 2.2, 6.1, 3.0, 5.8); arrow(ax, 2.2, 4.6, 3.0, 5.4); arrow(ax, 2.2, 3.4, 3.0, 5.0); arrow(ax, 2.2, 3.0, 3.0, 3.0)
    arrow(ax, 4.0, 2.5, 4.0, 1.9)

    # lake
    ax.add_patch(FancyBboxPatch((5.9, 0.7), 4.0, 6.0, boxstyle="round,pad=0.02,rounding_size=0.1", fc="#EFEBDD", ec=BROWN, lw=1.5))
    ax.text(7.9, 6.4, "DELTA LAKEHOUSE", ha="center", fontsize=10, color=BROWN, fontweight="bold")
    box(ax, 6.2, 4.9, 3.4, 0.9, "Bronze\nraw, append only", BROWN)
    box(ax, 6.2, 3.3, 3.4, 0.9, "Silver\ncleaned, deduped, AQI", AMBER, tc=INK)
    box(ax, 6.2, 1.7, 3.4, 0.9, "Gold\nfacts and aggregates", GREEN)
    arrow(ax, 7.9, 4.9, 7.9, 4.2); arrow(ax, 7.9, 3.3, 7.9, 2.6)
    ax.text(8.9, 4.55, "PySpark", fontsize=8, color=INK); ax.text(8.9, 2.95, "PySpark", fontsize=8, color=INK)
    arrow(ax, 5.0, 5.55, 6.2, 5.4); arrow(ax, 5.0, 1.4, 6.2, 4.9)

    # warehouse and BI
    box(ax, 10.7, 4.6, 2.2, 1.4, "Postgres warehouse\nstar schema\nSCD Type 1 and 2", MAROON)
    box(ax, 10.7, 2.6, 2.2, 1.0, "OLTP station\nregistry", BROWN)
    box(ax, 10.7, 0.9, 2.2, 1.0, "BigQuery\n(optional GCP)", SAGE, tc=INK)
    box(ax, 13.3, 4.6, 1.5, 1.4, "Streamlit\ndashboard", GREEN)
    arrow(ax, 9.6, 2.15, 10.7, 5.0); arrow(ax, 12.9, 5.3, 13.3, 5.3); arrow(ax, 11.8, 3.6, 11.8, 4.6)
    arrow(ax, 9.6, 1.9, 10.7, 1.4)

    # cross cutting bars
    box(ax, 0.2, 0.1, 14.6, 0.4, "Airflow: schedule, retries, run log     |     Quality checks and Telegram alerts     |     GitHub Actions CI/CD, Docker", SAGE, tc=INK, size=9)
    fig.savefig(OUT / "architecture.png", dpi=160, facecolor=BG, bbox_inches="tight")


def star():
    fig, ax = plt.subplots(figsize=(12, 7), facecolor=BG)
    ax.set_xlim(0, 12); ax.set_ylim(0, 7); ax.axis("off")
    ax.text(6, 6.6, "Warehouse star schema", ha="center", fontsize=17, fontweight="bold", color=INK)
    box(ax, 4.3, 2.4, 3.4, 2.3, "fact_air_quality_hourly\n\nstation_key, date_key, category_key\nobserved_at_utc, hour_local\npm25, pm10, no2, o3, so2, co\ntemperature, humidity, wind\npressure, precipitation, aqi", GREEN, size=9)
    box(ax, 0.4, 4.6, 3.0, 1.5, "dim_station\nSCD Type 2\nvalid_from, valid_to, is_current", MAROON, size=9)
    box(ax, 8.6, 4.6, 3.0, 1.5, "dim_date\nseason, is_weekend\n(Friday and Saturday)", ORANGE, size=9)
    box(ax, 4.5, 0.4, 3.0, 1.3, "dim_aqi_category\nSCD Type 1\nEPA 2024 breakpoints", AMBER, tc=INK, size=9)
    box(ax, 8.6, 1.2, 3.0, 1.3, "fact_country_indicator\nWorld Bank by year", BROWN, size=9)
    arrow(ax, 3.4, 5.0, 4.5, 4.3); arrow(ax, 8.6, 5.0, 7.5, 4.3); arrow(ax, 6.0, 1.7, 6.0, 2.4)
    fig.savefig(OUT / "star_schema.png", dpi=160, facecolor=BG, bbox_inches="tight")


if __name__ == "__main__":
    architecture(); star(); print("diagrams written to", OUT)
