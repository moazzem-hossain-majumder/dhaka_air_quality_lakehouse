"""Central configuration, read from environment variables."""
from __future__ import annotations

import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

# Lake layout: <LAKE_URI>/<layer>/<table>. Local path by default.
LAKE_URI = os.getenv("LAKE_URI", "/opt/lake").rstrip("/")
SQL_DIR = Path(os.getenv("SQL_DIR", REPO_ROOT / "sql"))

# Sources
OPENAQ_API_KEY = os.getenv("OPENAQ_API_KEY", "")
OPENAQ_BASE = "https://api.openaq.org/v3"
OPEN_METEO_ARCHIVE = "https://archive-api.open-meteo.com/v1/archive"
WORLD_BANK_BASE = "https://api.worldbank.org/v2"
DHAKA_CENTER = (23.7806, 90.4070)  # latitude, longitude
SEARCH_RADIUS_M = int(os.getenv("SEARCH_RADIUS_M", "25000"))  # OpenAQ caps this at 25 km
HISTORY_START = os.getenv("HISTORY_START", "2024-01-01")
WEATHER_LAG_DAYS = 6  # ERA5 archive trails real time by about five days
PARAMETERS = tuple(os.getenv("OPENAQ_PARAMETERS", "pm25,pm10,no2,o3").split(","))
WORLD_BANK_INDICATORS = {
    "SP.POP.TOTL": "Population, total",
    "SP.URB.TOTL.IN.ZS": "Urban population (% of total)",
    "EN.ATM.PM25.MC.M3": "PM2.5 mean annual exposure (micrograms per cubic metre)",
    "NY.GDP.PCAP.CD": "GDP per capita (current US$)",
}

# Postgres (OLTP source and warehouse)
PG = {
    "host": os.getenv("PGHOST", "localhost"),
    "port": int(os.getenv("PGPORT", "5432")),
    "user": os.getenv("PGUSER", "lakehouse"),
    "password": os.getenv("PGPASSWORD", "lakehouse"),
    "dbname": os.getenv("PGDATABASE", "lakehouse"),
}

# Kafka
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "aq.readings")
STREAM_POLL_SECONDS = int(os.getenv("STREAM_POLL_SECONDS", "600"))

# Operations
FRESHNESS_HOURS = int(os.getenv("FRESHNESS_HOURS", "96"))
LOAD_LOOKBACK_DAYS = int(os.getenv("LOAD_LOOKBACK_DAYS", "14"))
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")


def lake_path(layer: str, table: str) -> str:
    return f"{LAKE_URI}/{layer}/{table}"
