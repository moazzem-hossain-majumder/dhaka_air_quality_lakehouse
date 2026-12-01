import pytest

from dhaka_aq.transforms import pm25_to_aqi


@pytest.mark.parametrize("pm25,expected", [
    (0, 0), (9.0, 50), (9.1, 51), (35.4, 100), (35.5, 101), (55.4, 150),
    (55.5, 151), (125.4, 200), (125.5, 201), (225.4, 300), (225.5, 301), (325.4, 500), (900, 500),
])
def test_breakpoint_edges(pm25, expected):
    assert pm25_to_aqi(pm25) == expected


def test_truncates_to_one_decimal():
    assert pm25_to_aqi(35.49) == pm25_to_aqi(35.4)


def test_invalid_values():
    assert pm25_to_aqi(None) is None
    assert pm25_to_aqi(-1) is None
