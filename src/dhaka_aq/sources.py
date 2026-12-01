"""API clients and parsers for the three real data sources.

OpenAQ v3      ground station air quality readings (free API key required)
Open Meteo     ERA5 historical weather, no key
World Bank     country level indicators for Bangladesh, no key

Parsers are separate from the HTTP calls so they can be unit tested.
"""
from __future__ import annotations

import time
from datetime import datetime

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from . import config
from .logging_setup import get_logger

log = get_logger("sources")


def _session() -> requests.Session:
    s = requests.Session()
    retry = Retry(
        total=6, backoff_factor=2, status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",), respect_retry_after_header=True,
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    return s


_SESSION = _session()


def _get(url: str, params: dict | None = None, headers: dict | None = None) -> dict | list:
    resp = _SESSION.get(url, params=params, headers=headers, timeout=60)
    resp.raise_for_status()
    return resp.json()


def _openaq(path: str, params: dict | None = None) -> dict:
    if not config.OPENAQ_API_KEY:
        raise RuntimeError("OPENAQ_API_KEY is not set. Create a free key at https://explore.openaq.org")
    time.sleep(1.1)  # stay under the 60 requests per minute limit
    return _get(f"{config.OPENAQ_BASE}{path}", params, {"X-API-Key": config.OPENAQ_API_KEY})


# ---------- parsers ----------

def parse_locations(payload: dict) -> list[dict]:
    stations = []
    for r in payload.get("results", []):
        if (r.get("country") or {}).get("code") != "BD":
            continue
        sensors = {}
        for s in r.get("sensors", []):
            name = (s.get("parameter") or {}).get("name")
            if name in config.PARAMETERS:
                sensors[name] = s["id"]
        if "pm25" not in sensors:
            continue  # PM2.5 is the core measure of this project
        coords = r.get("coordinates") or {}
        stations.append({
            "station_id": r["id"],
            "name": r.get("name") or f"Station {r['id']}",
            "locality": r.get("locality"),
            "provider": (r.get("provider") or {}).get("name"),
            "owner": (r.get("owner") or {}).get("name"),
            "latitude": coords.get("latitude"),
            "longitude": coords.get("longitude"),
            "is_monitor": r.get("isMonitor"),
            "sensors": sensors,
            "first_reading_utc": (r.get("datetimeFirst") or {}).get("utc"),
            "last_reading_utc": (r.get("datetimeLast") or {}).get("utc"),
        })
    return stations


def parse_hours(payload: dict, station_id: int, sensor_id: int, parameter: str) -> list[dict]:
    rows = []
    for r in payload.get("results", []):
        period = r.get("period") or {}
        start = (period.get("datetimeFrom") or {}).get("utc")
        if r.get("value") is None or start is None:
            continue
        rows.append({
            "station_id": station_id,
            "sensor_id": sensor_id,
            "parameter": parameter,
            "units": (r.get("parameter") or {}).get("units"),
            "value": float(r["value"]),
            "period_start_utc": start,
            "period_end_utc": (period.get("datetimeTo") or {}).get("utc"),
            "coverage_pct": (r.get("coverage") or {}).get("percentComplete"),
        })
    return rows


def parse_weather(payload: dict, station_id: int) -> list[dict]:
    h = payload.get("hourly") or {}
    times = h.get("time", [])
    out = []
    for i, t in enumerate(times):
        out.append({
            "station_id": station_id,
            "observed_at_utc": t,
            "temperature_c": h["temperature_2m"][i],
            "humidity_pct": h["relative_humidity_2m"][i],
            "wind_speed_ms": h["wind_speed_10m"][i],
            "wind_direction_deg": h["wind_direction_10m"][i],
            "precipitation_mm": h["precipitation"][i],
            "pressure_hpa": h["surface_pressure"][i],
        })
    return out


def parse_worldbank(payload: list) -> list[dict]:
    if not isinstance(payload, list) or len(payload) < 2 or not payload[1]:
        return []
    return [
        {
            "indicator_code": r["indicator"]["id"],
            "indicator_name": r["indicator"]["value"],
            "year": int(r["date"]),
            "value": r["value"],
        }
        for r in payload[1]
        if r.get("value") is not None
    ]


# ---------- fetchers ----------

def discover_stations() -> list[dict]:
    lat, lon = config.DHAKA_CENTER
    stations, page = [], 1
    while True:
        payload = _openaq("/locations", {
            "coordinates": f"{lat},{lon}", "radius": config.SEARCH_RADIUS_M,
            "limit": 1000, "page": page,
        })
        stations.extend(parse_locations(payload))
        if len(payload.get("results", [])) < 1000:
            break
        page += 1
    log.info("discovered %d stations with pm25 near Dhaka", len(stations))
    return stations


def fetch_sensor_hours(station_id: int, sensor_id: int, parameter: str,
                       start: datetime, end: datetime) -> list[dict]:
    rows, page = [], 1
    while True:
        payload = _openaq(f"/sensors/{sensor_id}/hours", {
            "datetime_from": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "datetime_to": end.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "limit": 1000, "page": page,
        })
        rows.extend(parse_hours(payload, station_id, sensor_id, parameter))
        if len(payload.get("results", [])) < 1000:
            return rows
        page += 1


def fetch_weather(station_id: int, lat: float, lon: float, start: str, end: str) -> list[dict]:
    payload = _get(config.OPEN_METEO_ARCHIVE, {
        "latitude": lat, "longitude": lon, "start_date": start, "end_date": end,
        "hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m,wind_direction_10m,precipitation,surface_pressure",
        "wind_speed_unit": "ms", "timezone": "GMT",
    })
    return parse_weather(payload, station_id)


def fetch_worldbank() -> list[dict]:
    rows = []
    for code in config.WORLD_BANK_INDICATORS:
        payload = _get(f"{config.WORLD_BANK_BASE}/country/BGD/indicator/{code}",
                       {"format": "json", "per_page": 200})
        rows.extend(parse_worldbank(payload))
    return rows
