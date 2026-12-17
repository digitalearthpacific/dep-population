"""Tests for the static STAC catalog. These run offline."""

from datetime import datetime, timezone

from dep_tools.namers import S3ItemPath
from pystac import Item, Link
import pytest

from catalog import collection_url, link_item_to_collection, population_collection

FOLDER_URL = (
    "https://dep-public-prod.s3.us-west-2.amazonaws.com/dep_pdhhdx_population/0-2-0"
)


@pytest.fixture
def itempath():
    # Giving the region stops dep-tools looking it up over the network
    return S3ItemPath(
        bucket="dep-public-prod",
        sensor="pdhhdx",
        dataset_id="population",
        version="0.2.0",
        time="2023_2026",
        region="us-west-2",
    )


def test_collection_url(itempath):
    assert collection_url(itempath) == f"{FOLDER_URL}/collection.json"


def test_population_collection(itempath):
    collection = population_collection(itempath, 2023, 2026)

    assert collection.id == "dep_pdhhdx_population"
    assert collection.get_self_href() == f"{FOLDER_URL}/collection.json"
    assert collection.extent.temporal.intervals == [
        [
            datetime(2023, 1, 1, tzinfo=timezone.utc),
            datetime(2026, 12, 31, 23, 59, 59, tzinfo=timezone.utc),
        ]
    ]
    parquet = collection.assets["geoparquet-items"]
    assert parquet.href == f"{FOLDER_URL}/dep_pdhhdx_population_0-2-0.parquet"
    assert parquet.roles == ["collection-mirror"]


def test_link_item_to_collection_replaces_link(itempath):
    item = Item("an-item", None, None, datetime(2026, 1, 1), {})
    item.add_link(
        Link(
            "collection",
            "https://stac.staging.digitalearthpacific.io/collections/a-collection",
        )
    )

    link_item_to_collection(item, itempath)

    collection_links = item.get_links("collection")
    assert [link.href for link in collection_links] == [f"{FOLDER_URL}/collection.json"]
