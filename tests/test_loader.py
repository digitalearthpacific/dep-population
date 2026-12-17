"""Tests for loading population counts.

The network tests download source rasters: Fiji from DEP's S3 bucket, and one
small country each from the Pacific Data Hub and WorldPop. Skip them offline
with `pytest -m "not network"`. The Pacific Data Hub and WorldPop ones are also
marked `blocked`, because those sites refuse scripted downloads from some
networks; CI skips them with `pytest -m "not blocked"`.
"""

from odc.geo.geobox import GeoBox
import pytest

from loader import load_population_counts

# About 10 km around Suva, Fiji
SUVA = GeoBox.from_bbox((178.4, -18.2, 178.5, -18.1), crs=4326, resolution=0.001)
# All of Nauru, which has Pacific Data Hub data
NAURU = GeoBox.from_bbox((166.9, -0.56, 166.97, -0.5), crs=4326, resolution=0.001)
# Fakaofo atoll, Tokelau, which has WorldPop data
FAKAOFO = GeoBox.from_bbox((-171.3, -9.42, -171.17, -9.33), crs=4326, resolution=0.001)


def test_country_without_data_returns_none():
    assert load_population_counts("AUS", SUVA) is None


@pytest.mark.network
@pytest.mark.parametrize(
    "country_code, area",
    [
        pytest.param("FJI", SUVA, id="dep-s3"),
        pytest.param("NRU", NAURU, id="pacific-data-hub", marks=pytest.mark.blocked),
        pytest.param("TKL", FAKAOFO, id="worldpop", marks=pytest.mark.blocked),
    ],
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
