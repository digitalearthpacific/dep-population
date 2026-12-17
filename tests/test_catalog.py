"""Tests for the static STAC catalog. These run offline."""

from datetime import datetime, timezone

from pystac import Item
import pytest

from catalog import collection_url, population_collection
import main

FOLDER_URL = (
    "https://dep-public-prod.s3.us-west-2.amazonaws.com/dep_pdhhdx_population/0-2-0"
)


@pytest.fixture
def itempath():
    return main.item_path("dep-public-prod")


def test_collection_url(itempath):
    assert collection_url(itempath) == f"{FOLDER_URL}/collection.json"


def test_population_collection(itempath):
    collection = population_collection(itempath)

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


def test_items_link_to_collection_json(itempath):
    # As run_task does for each tile's item
    item = Item("an-item", None, None, datetime(2026, 1, 1), {})
    item.set_collection(population_collection(itempath))

    links = [link for link in item.to_dict()["links"] if link["rel"] == "collection"]
    assert [link["href"] for link in links] == [f"{FOLDER_URL}/collection.json"]
    assert item.collection_id == "dep_pdhhdx_population"
