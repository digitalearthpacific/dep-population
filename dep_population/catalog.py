"""A static STAC catalog for the outputs: a collection.json and a stac-geoparquet
file of all items, next to the tiles in the version's folder.

The dataset isn't in DEP's STAC API, so these are how people find the tiles.
"""

from datetime import datetime, timezone
import json

from dep_tools.aws import write_to_s3
from dep_tools.namers import S3ItemPath
from dep_tools.stac_geoparquet import PARQUET_MEDIA_TYPE
from dep_tools.stac_geoparquet import main as write_stac_geoparquet
from pystac import (
    Asset,
    Collection,
    Extent,
    Item,
    Link,
    MediaType,
    Provider,
    SpatialExtent,
    TemporalExtent,
)


def write_catalog(itempath: S3ItemPath, start_year: int, end_year: int) -> None:
    """Write the stac-geoparquet file of all items, then the collection that
    points to it."""
    write_stac_geoparquet(
        f"s3://{itempath.bucket}/{_folder(itempath)}/",
        f"s3://{itempath.bucket}/{_folder(itempath)}/{_parquet_name(itempath)}",
    )
    collection = population_collection(itempath, start_year, end_year)
    write_to_s3(
        json.dumps(collection.to_dict(), indent=4),
        f"{_folder(itempath)}/collection.json",
        bucket=itempath.bucket,
        ContentType="application/json",
    )


def link_item_to_collection(item: Item, itempath: S3ItemPath) -> None:
    """Point the item's collection link at our collection.json.

    dep-tools links items to a collection in DEP's STAC API, which doesn't have
    this dataset.
    """
    item.remove_links("collection")
    item.add_link(
        Link("collection", collection_url(itempath), media_type=MediaType.JSON)
    )


def population_collection(
    itempath: S3ItemPath, start_year: int, end_year: int
) -> Collection:
    """The STAC collection describing the population density tiles."""
    collection = Collection(
        id=itempath.item_prefix,
        title="DEP population density",
        description=(
            "Population density, in persons per square kilometer, on the Digital "
            "Earth Pacific grid at 100 m. Made from Pacific Data Hub population "
            "grids from SPC, a Fiji grid, and WorldPop estimates for countries "
            "SPC doesn't cover. Not a production product."
        ),
        # The sources have different licenses
        license="other",
        extent=Extent(
            # The DEP grid area. It crosses 180°, so west is greater than east.
            SpatialExtent([[120.0, -30.0, -80.0, 30.0]]),
            TemporalExtent(
                [
                    [
                        datetime(start_year, 1, 1, tzinfo=timezone.utc),
                        datetime(end_year, 12, 31, 23, 59, 59, tzinfo=timezone.utc),
                    ]
                ]
            ),
        ),
        providers=[
            Provider(
                "Pacific Community (SPC)",
                roles=["producer", "licensor"],
                url="https://pacificdata.org",
            ),
            Provider(
                "WorldPop",
                roles=["producer", "licensor"],
                url="https://www.worldpop.org",
            ),
            Provider(
                "Digital Earth Pacific",
                roles=["processor", "host"],
                url="https://digitalearthpacific.org",
            ),
        ],
        href=collection_url(itempath),
    )
    collection.add_asset(
        "geoparquet-items",
        Asset(
            href=f"{itempath.full_path_prefix}{_folder(itempath)}/{_parquet_name(itempath)}",
            media_type=PARQUET_MEDIA_TYPE,
            roles=["collection-mirror"],
            title="All items, as stac-geoparquet",
        ),
    )
    return collection


def collection_url(itempath: S3ItemPath) -> str:
    """The public URL of the collection.json."""
    return f"{itempath.full_path_prefix}{_folder(itempath)}/collection.json"


def _folder(itempath: S3ItemPath) -> str:
    # The version's folder, e.g. dep_pdhhdx_population/0-2-0. dep-tools has no
    # public property for it.
    return itempath._folder_prefix


def _parquet_name(itempath: S3ItemPath) -> str:
    # e.g. dep_pdhhdx_population_0-2-0.parquet
    return f"{_folder(itempath).replace('/', '_')}.parquet"
