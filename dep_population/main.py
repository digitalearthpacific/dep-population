import json
import sys
from typing import Annotated

from dep_tools.grids import grid
from dep_tools.stac_utils import (
    StacCreator,
    remove_items_with_existing_stac,
    set_stac_properties,
)
from dep_tools.writers import AwsDsCogWriter, AwsStacWriter
from dep_tools.namers import S3ItemPath
from odc.geo.geobox import GeoBox
from odc.geo.xr import xr_reproject, xr_zeros
import typer
import xarray as xr

from catalog import population_collection, write_catalog
from loader import load_population_counts
from processor import population_density
from tiles import load_tiles, write_tile_list

app = typer.Typer()

DATASET_ID = "population"
VERSION = "0.2.0"
DATETIME = "2023_2026"


# Typer needs this before the commands that use it as a parser
def parse_tile_id(tile_str: str) -> tuple[int, ...]:
    # "[12, 345]" -> (12, 345)
    return tuple(int(value) for value in tile_str[1:-1].split(","))


BucketOption = Annotated[str, typer.Option(help="Output S3 bucket.")]


@app.command()
def run_task(
    tile_id: Annotated[str, typer.Option(parser=parse_tile_id)],
    bucket: BucketOption = "dep-public-prod",
):
    """Create population density for the given tile id.

    Args:
        tile_id: In the format "[column, row]"
        bucket: The S3 bucket to write the COG and STAC item to.
    """
    itempath = item_path(bucket)
    output = population_density_for_area(
        grid(resolution=100).tile_geobox(tile_id), load_tiles().loc[tile_id]
    )

    # Date the item by the source years, e.g. "2023_2026" -> 2023-01-01 to
    # 2026-12-31, not by when it was processed
    set_stac_properties(output, output, period=DATETIME.replace("_", "/"))

    writer = AwsDsCogWriter(itempath)
    writer.write(output, tile_id)

    # Reuse what the writer recorded, so the COG isn't read back from S3
    stac_item = StacCreator(itempath).process(
        output,
        tile_id,
        file_info=writer.file_info,
        raster_info=writer.raster_info,
        sample_cog_bytes=writer.sample_cog_bytes,
    )
    # dep-tools links items to DEP's STAC API, which doesn't have this dataset
    stac_item.set_collection(population_collection(itempath))
    AwsStacWriter(itempath).write(stac_item, tile_id)


@app.command()
def print_ids(bucket: BucketOption = "dep-public-prod"):
    """Print, as JSON, the ids of tiles that have no STAC item in the bucket yet."""
    tiles_to_do = remove_items_with_existing_stac(load_tiles(), item_path(bucket))
    json.dump(list(tiles_to_do.index), sys.stdout)


@app.command()
def write_stac_catalog(bucket: BucketOption = "dep-public-prod"):
    """Write the stac-geoparquet file and collection.json for all tiles.

    They go in the version's folder. Run after all tiles are done.
    """
    write_catalog(item_path(bucket))


@app.command()
def make_tile_list():
    """Rebuild dep_population/tiles.csv from GADM boundaries.

    Only needed if the grid or the countries change. Commit the result.
    """
    write_tile_list()


def population_density_for_area(area: GeoBox, country_codes: list[str]) -> xr.Dataset:
    """Population density, in persons per square kilometer, for an area.

    Where the given countries overlap, the highest density is used.
    """
    pop_density = []
    for code in country_codes:
        pop_count = load_population_counts(code, area)
        if pop_count is not None:  # no data for this area
            country_pop_density = population_density(pop_count)
            # Only reproject now since densities are not cell-area specific
            country_pop_density_reproj = xr_reproject(country_pop_density, area)
            pop_density.append(country_pop_density_reproj)

    if pop_density:
        output = xr.concat(pop_density, dim="z").max(dim="z")
    else:
        # No source raster covers the tile (e.g. remote uninhabited islands), so
        # write a tile with no data. Its STAC item stops reruns from retrying it.
        output = xr_zeros(area, dtype="float32") * float("nan")

    return output.to_dataset(name="pop_per_sqkm").astype("float32")


def item_path(bucket: str) -> S3ItemPath:
    """Where outputs for this dataset go in the given bucket."""
    return S3ItemPath(
        bucket=bucket,
        sensor="pdhhdx",
        dataset_id=DATASET_ID,
        version=VERSION,
        time=DATETIME,
        # Both dep-public-prod and dep-public-staging. Saves a lookup per run.
        region="us-west-2",
    )


if __name__ == "__main__":
    app()
