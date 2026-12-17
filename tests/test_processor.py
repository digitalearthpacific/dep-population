"""Tests for converting population counts to densities. These run offline."""

import math

from odc.geo.geobox import GeoBox
from odc.geo.xr import xr_zeros
import pytest

from processor import area_raster, population_density


def test_area_raster_projected_is_resolution_squared():
    counts = xr_zeros(GeoBox.from_bbox((0, 0, 1_000, 1_000), crs=3832, resolution=100))
    assert (area_raster(counts) == 100 * 100).all()


@pytest.mark.parametrize("row, south, north", [(0, 0, 1), (-1, -60, -59)])
def test_area_raster_geographic_matches_sphere(row, south, north):
    # Rasters opened with rioxarray have x and y coordinates, not longitude and latitude
    counts = xr_zeros(GeoBox.from_bbox((0, -60, 1, 1), crs=4326, resolution=1)).rename(
        longitude="x", latitude="y"
    )
    area = float(area_raster(counts).isel(y=row, x=0))

    assert area == pytest.approx(sphere_cell_area(south, north), rel=0.01)


def test_population_density_is_people_per_square_kilometer():
    # 100 m cells are 0.01 km², so 5 people per cell is 500 per km²
    counts = (
        xr_zeros(GeoBox.from_bbox((0, 0, 1_000, 1_000), crs=3832, resolution=100)) + 5
    )
    assert population_density(counts).values == pytest.approx(500)


def sphere_cell_area(south: float, north: float) -> float:
    """Area in square meters of a 1° wide cell on a sphere the size of the Earth.

    The code uses the WGS84 ellipsoid, which differs from this by under 1%.
    """
    radius = 6_371_007  # meters; a sphere with the same area as WGS84
    return (
        radius**2
        * math.radians(1)
        * (math.sin(math.radians(north)) - math.sin(math.radians(south)))
    )
