"""Parser tests use tiny hand written payloads that mimic the documented API shapes.
They are test fixtures only. The pipeline itself never generates data."""
from dhaka_aq import sources

LOCATIONS = {"results": [
    {"id": 7, "name": "Dhaka Station", "locality": "Dhaka", "country": {"code": "BD"},
     "provider": {"name": "ProviderX"}, "owner": {"name": "OwnerY"}, "isMonitor": True,
     "coordinates": {"latitude": 23.79, "longitude": 90.40},
     "datetimeFirst": {"utc": "2023-01-01T00:00:00Z"}, "datetimeLast": {"utc": "2026-11-01T00:00:00Z"},
     "sensors": [{"id": 70, "parameter": {"name": "pm25"}}, {"id": 71, "parameter": {"name": "pm10"}},
                 {"id": 72, "parameter": {"name": "humidity"}}]},
    {"id": 8, "name": "Elsewhere", "country": {"code": "IN"}, "sensors": [{"id": 80, "parameter": {"name": "pm25"}}]},
    {"id": 9, "name": "No PM25", "country": {"code": "BD"}, "sensors": [{"id": 90, "parameter": {"name": "no2"}}]},
]}


def test_locations_keep_only_bangladesh_stations_with_pm25():
    out = sources.parse_locations(LOCATIONS)
    assert [s["station_id"] for s in out] == [7]
    assert out[0]["sensors"] == {"pm25": 70, "pm10": 71}


def test_hours_skip_null_values():
    payload = {"results": [
        {"value": 55.2, "parameter": {"units": "µg/m³"},
         "period": {"datetimeFrom": {"utc": "2026-01-01T00:00:00Z"}, "datetimeTo": {"utc": "2026-01-01T01:00:00Z"}},
         "coverage": {"percentComplete": 100}},
        {"value": None, "period": {"datetimeFrom": {"utc": "2026-01-01T01:00:00Z"}}},
    ]}
    rows = sources.parse_hours(payload, 7, 70, "pm25")
    assert len(rows) == 1 and rows[0]["value"] == 55.2 and rows[0]["parameter"] == "pm25"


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
