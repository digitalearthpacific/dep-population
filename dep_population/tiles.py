"""The tiles to make, and the countries in each.

`write_tile_list` builds tiles.csv once from GADM boundaries, and the file is
committed. Processing reads it instead of GADM, which dep-tools downloads from
UC Davis on first use.
"""

from pathlib import Path

from dep_tools.grids import PACIFIC_EPSG, gadm, grid
import pandas as pd

TILES_FILE = Path(__file__).parent / "tiles.csv"


def load_tiles() -> pd.Series:
    """The country codes in each tile, as lists, indexed by (column, row)."""
    tiles = pd.read_csv(TILES_FILE, index_col=["column", "row"])
    return tiles.countries.str.split(" ")


def write_tile_list() -> None:
    """Write tiles.csv: every 100 m grid tile that overlaps a DEP country's land,
    with the codes of the countries in it."""
    boundaries = gadm().to_crs(PACIFIC_EPSG)
    rows = []
    for (column, row), geobox in grid(resolution=100, intersect_with=boundaries):
        countries = boundaries.clip(geobox.boundingbox.bbox).GID_0.unique()
        # The grid is matched against simplified boundaries, so a tile can
        # touch them without touching the real ones. Those would have no data.
        if len(countries) > 0:
            rows.append(
                dict(column=column, row=row, countries=" ".join(sorted(countries)))
            )
    pd.DataFrame(rows).sort_values(["column", "row"]).to_csv(TILES_FILE, index=False)
