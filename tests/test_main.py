"""Tests for the tile list and per-tile processing.

The network tests process whole 96 km tiles of Fiji, whose data is on DEP's S3
bucket. Skip them offline with `pytest -m "not network"`.
"""

from dep_tools.grids import COUNTRIES_AND_CODES, grid
from odc.geo.geobox import GeoBox
from odc.geo.geom import point
import pytest

import main
from tiles import load_tiles

SUVA = (178.44, -18.14)
TAVEUNI = (179.98, -16.85)  # Crosses the antimeridian


def test_parse_tile_id():
    assert main.parse_tile_id("[12, 345]") == (12, 345)


def test_tile_list_has_unique_tiles_with_dep_countries():
    tiles = load_tiles()

    assert tiles.index.is_unique
    assert set(tiles.explode()) <= set(COUNTRIES_AND_CODES.values())


@pytest.mark.parametrize("lon_lat", [SUVA, TAVEUNI], ids=["suva", "antimeridian"])
def test_tile_list_finds_fiji(lon_lat):
    assert "FJI" in load_tiles().loc[tile_id_containing(*lon_lat)]


@pytest.mark.network
@pytest.mark.parametrize("lon_lat", [SUVA, TAVEUNI], ids=["suva", "antimeridian"])
def test_population_density_for_area(lon_lat):
    # As run_task does
    tile_id = tile_id_containing(*lon_lat)
    geobox = grid(resolution=100).tile_geobox(tile_id)
    density = main.population_density_for_area(
        geobox, load_tiles().loc[tile_id]
    ).pop_per_sqkm

    assert density.odc.geobox == geobox
    assert density.dtype == "float32"
    assert float(density.max()) > 0
    # Denser than this anywhere in the Pacific would mean wrong units
    assert float(density.max()) < 100_000


@pytest.mark.network
def test_population_density_for_area_without_data_is_empty():
    # Funafuti, Tuvalu, is outside the Fiji raster, so Fiji has no data here
    area = GeoBox.from_bbox((179.1, -8.6, 179.2, -8.5), crs=4326, resolution=0.001)
    density = main.population_density_for_area(area, ["FJI"]).pop_per_sqkm

    assert density.odc.geobox == area
    assert density.dtype == "float32"
    assert density.isnull().all()


def tile_id_containing(lon: float, lat: float) -> tuple[int, int]:
    """The (column, row) id of the 100 m grid tile that contains a point."""
    gridspec = grid(resolution=100)
    x, y = point(lon, lat, crs=4326).to_crs(gridspec.crs).coords[0]
    index = gridspec.pt2idx(x, y)
    return (index.x, index.y)
