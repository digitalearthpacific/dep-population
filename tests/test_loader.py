"""Tests for finding countries and loading their population counts.

The network tests download source rasters: Fiji from DEP's S3 bucket, and one
small country each from the Pacific Data Hub and WorldPop. Skip them offline
with `pytest -m "not network"`.
"""

from odc.geo.geobox import GeoBox
import pytest

from loader import country_codes_for_area, load_population_counts

# About 10 km around Suva, Fiji
SUVA = GeoBox.from_bbox((178.4, -18.2, 178.5, -18.1), crs=4326, resolution=0.001)
# All of Nauru, which has Pacific Data Hub data
NAURU = GeoBox.from_bbox((166.9, -0.56, 166.97, -0.5), crs=4326, resolution=0.001)
# Fakaofo atoll, Tokelau, which has WorldPop data
FAKAOFO = GeoBox.from_bbox((-171.3, -9.42, -171.17, -9.33), crs=4326, resolution=0.001)


def test_country_without_data_returns_none():
    assert load_population_counts("AUS", SUVA) is None


@pytest.mark.network
def test_country_codes_for_area_finds_fiji():
    assert country_codes_for_area(SUVA) == ["FJI"]


@pytest.mark.network
@pytest.mark.parametrize(
    "country_code, area",
    [("FJI", SUVA), ("NRU", NAURU), ("TKL", FAKAOFO)],
    ids=["dep-s3", "pacific-data-hub", "worldpop"],
)
def test_load_population_counts_has_people(country_code, area):
    counts = load_population_counts(country_code, area)
    assert counts is not None
    assert float(counts.sum()) > 0


@pytest.mark.network
def test_load_population_counts_outside_raster_returns_none():
    # Funafuti, Tuvalu, which is outside the Fiji raster
    funafuti = GeoBox.from_bbox((179.1, -8.6, 179.2, -8.5), crs=4326, resolution=0.001)
    assert load_population_counts("FJI", funafuti) is None
