"""Tests for the tile grid and per-tile processing.

The network tests process whole 96 km tiles of Fiji, whose data is on DEP's S3
bucket. Skip them offline with `pytest -m "not network"`.
"""

from odc.geo.geobox import GeoBox
from odc.geo.geom import point
import pytest

import main


def test_parse_tile_id():
    assert main.parse_tile_id("[12, 345]") == (12, 345)


@pytest.fixture(scope="module")
def population_grid():
    return main.population_grid()


def tile_containing(population_grid, lon: float, lat: float):
    """The id and GeoBox of the grid tile that contains a point."""
    for tile_id, geobox in population_grid.items():
        if geobox.extent.contains(point(lon, lat, crs=4326).to_crs(geobox.crs)):
            return tile_id, geobox
    raise ValueError(f"No tile contains {lon}, {lat}")


@pytest.mark.network
def test_population_grid_is_100m_tiles(population_grid):
    _, geobox = tile_containing(population_grid, 178.44, -18.14)  # Suva
    assert geobox.resolution.x == 100
    assert geobox.shape == (960, 960)


@pytest.mark.network
@pytest.mark.parametrize(
    "lon, lat",
    # Suva, and Taveuni, which crosses the antimeridian
    [(178.44, -18.14), (179.98, -16.85)],
    ids=["suva", "antimeridian"],
)
def test_population_density_for_area(population_grid, lon, lat):
    _, geobox = tile_containing(population_grid, lon, lat)
    density = main.population_density_for_area(geobox).pop_per_sqkm

    assert density.odc.geobox == geobox
    assert density.dtype == "float32"
    assert float(density.max()) > 0
    # Denser than this anywhere in the Pacific would mean wrong units
    assert float(density.max()) < 100_000


@pytest.mark.network
def test_population_density_for_area_without_data_is_empty():
    # Open ocean between Fiji and Tonga, with no country in it
    area = GeoBox.from_bbox((-177.5, -20.5, -177.4, -20.4), crs=4326, resolution=0.001)
    density = main.population_density_for_area(area).pop_per_sqkm

    assert density.odc.geobox == area
    assert density.dtype == "float32"
    assert density.isnull().all()
