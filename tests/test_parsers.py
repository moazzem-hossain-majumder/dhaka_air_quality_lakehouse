"""Parser tests use tiny trimmed real API payloads as fixtures.
They are test fixtures only. The pipeline itself never generates data."""
from dhaka_aq import sources

LOCATIONS = {
    "meta": {"name": "openaq-api", "website": "/", "page": 1, "limit": 5, "found": 49},
    "results": [
        {
            "id": 22,
            "name": "SPARTAN - Dhaka University",
            "locality": None,
            "timezone": "Asia/Dhaka",
            "country": {"id": 128, "code": "BD", "name": "Bangladesh"},
            "owner": {"id": 4, "name": "Unknown Governmental Organization"},
            "provider": {"id": 226, "name": "Spartan"},
            "isMobile": False,
            "isMonitor": True,
            "sensors": [
                {"id": 41, "name": "pm25 µg/m³", "parameter": {"id": 2, "name": "pm25", "units": "µg/m³"}},
                {"id": 42, "name": "pm10 µg/m³", "parameter": {"id": 1, "name": "pm10", "units": "µg/m³"}},
                {"id": 43, "name": "relativehumidity %", "parameter": {"id": 98, "name": "relativehumidity"}},
            ],
            "coordinates": {"latitude": 23.728, "longitude": 90.398},
            "datetimeFirst": None,
            "datetimeLast": None,
        },
        {
            "id": 8,
            "name": "Elsewhere",
            "country": {"id": 9, "code": "IN", "name": "India"},
            "sensors": [{"id": 80, "parameter": {"id": 2, "name": "pm25"}}],
        },
        {
            "id": 9,
            "name": "No PM25",
            "country": {"id": 128, "code": "BD", "name": "Bangladesh"},
            "sensors": [{"id": 90, "parameter": {"id": 5, "name": "no2"}}],
        },
    ],
}


def test_locations_keep_only_bangladesh_stations_with_pm25():
    out = sources.parse_locations(LOCATIONS)
    assert [s["station_id"] for s in out] == [22]
    assert out[0]["sensors"] == {"pm25": 41, "pm10": 42}
    assert out[0]["provider"] == "Spartan"
    assert out[0]["first_reading_utc"] is None


def test_hours_skip_null_values():
    payload = {
        "meta": {"name": "openaq-api", "page": 1, "limit": 5, "found": 1},
        "results": [
            {
                "value": 73.4,
                "flagInfo": {"hasFlags": False},
                "parameter": {"id": 2, "name": "pm25", "units": "µg/m³", "displayName": None},
                "period": {
                    "label": "1hour",
                    "interval": "01:00:00",
                    "datetimeFrom": {"utc": "2026-11-28T00:00:00Z", "local": "2026-11-28T06:00:00+06:00"},
                    "datetimeTo": {"utc": "2026-11-28T01:00:00Z", "local": "2026-11-28T07:00:00+06:00"},
                },
                "coordinates": None,
                "coverage": {"expectedCount": 1, "observedCount": 1, "percentComplete": 100.0},
            },
            {
                "value": None,
                "period": {"datetimeFrom": {"utc": "2026-11-28T01:00:00Z"}},
            },
        ],
    }
    rows = sources.parse_hours(payload, 3194367, 11106529, "pm25")
    assert len(rows) == 1
    assert rows[0]["value"] == 73.4
    assert rows[0]["parameter"] == "pm25"
    assert rows[0]["coverage_pct"] == 100.0
    assert rows[0]["period_start_utc"] == "2026-11-28T00:00:00Z"


def test_weather_parser():
    payload = {"hourly": {"time": ["2026-01-01T00:00"], "temperature_2m": [18.2], "relative_humidity_2m": [80],
                          "wind_speed_10m": [1.5], "wind_direction_10m": [200], "precipitation": [0.0],
                          "surface_pressure": [1015.0]}}
    row = sources.parse_weather(payload, 7)[0]
    assert row["humidity_pct"] == 80 and row["station_id"] == 7


def test_worldbank_parser_drops_missing_years():
    payload = [{"page": 1}, [
        {"indicator": {"id": "X", "value": "Name"}, "date": "2020", "value": 1.5},
        {"indicator": {"id": "X", "value": "Name"}, "date": "2021", "value": None},
    ]]
    assert sources.parse_worldbank(payload) == [
        {"indicator_code": "X", "indicator_name": "Name", "year": 2020, "value": 1.5}]
