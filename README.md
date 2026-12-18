# DEP Population

Population density grids for the 22 Pacific Island countries and territories
covered by [Digital Earth Pacific](https://digitalearthpacific.org) (DEP), made
from national population grids.

## Outputs

One cloud-optimized GeoTIFF and one STAC item per DEP grid tile, in
`s3://dep-public-prod/dep_pdhhdx_population/0-2-0/<column>/<row>/2023_2026/`:

| File | Contents |
|---|---|
| `dep_pdhhdx_population_<column>_<row>_2023_2026_pop_per_sqkm.tif` | Persons per square kilometer, float32 |
| `dep_pdhhdx_population_<column>_<row>_2023_2026.stac-item.json` | STAC item for the tile |

Tiles are 96 km square with 100 m pixels, in the DEP grid (EPSG:3832). Only the
517 tiles that overlap a DEP country's land are made. A tile that no source grid
covers, such as one with only remote uninhabited islands, has no data in every
pixel.

## Finding the data with STAC

This isn't a production product, so it isn't in DEP's STAC API. Instead the
version's folder has a static STAC catalog:

| File | Contents |
|---|---|
| `collection.json` | STAC collection describing the dataset. Every item links to it. |
| `dep_pdhhdx_population_0-2-0.parquet` | All items in one [stac-geoparquet](https://github.com/stac-utils/stac-geoparquet) file |

Each item is dated by the source years: `start_datetime` 2023-01-01,
`end_datetime` 2026-12-31, and `datetime` the middle of that span.

Search the parquet file with [rustac](https://github.com/stac-utils/rustac-py),
DuckDB or any GeoParquet reader. For example, to find the tiles that cover Suva:

```python
import rustac

items = await rustac.search(
    "https://dep-public-prod.s3.us-west-2.amazonaws.com/dep_pdhhdx_population/0-2-0/dep_pdhhdx_population_0-2-0.parquet",
    intersects={"type": "Point", "coordinates": [178.44, -18.14]},
)
```

The time label `2023_2026` covers the source years: Fiji is 2023, all other
countries are 2026.

## Sources

| Countries | Source | Year |
|---|---|---|
| COK, FSM, KIR, MHL, NIU, NRU, PLW, SLB, TON, TUV, VUT, WLF, WSM | [Pacific Data Hub](https://pacificdata.org) population grids from SPC's Statistics for Development Division, copied to `s3://dep-public-staging/dep_population/raw/` | 2026 |
| FJI | Fiji Population Grids, copied to `s3://dep-public-staging/dep_population/raw/` | 2023 |
| ASM, GUM, MNP, NCL, PCN, PNG, PYF, TKL | [WorldPop](https://www.worldpop.org) constrained 100 m estimates, release R2025A, copied to `s3://dep-public-staging/dep_population/raw/` | 2026 |

SPC recommends WorldPop for the countries it doesn't make grids for. WorldPop
labels R2025A an alpha release that may change.

WorldPop's server has gone down under load, so its 8 GeoTIFFs were downloaded one
at a time and copied to the bucket with their original names. Each came from
`https://data.worldpop.org/GIS/Population/Global_2015_2030/R2025A/2026/<ISO3>/v1/100m/constrained/<iso3>_pop_2026_CN_100m_R2025A_v1.tif`,
where `<ISO3>` is the upper-case and `<iso3>` the lower-case country code. To
update them, download the new files with a pause between each, upload them to the
same folder, and change the file name in `loader.py` if it differs.

The Pacific Data Hub puts a Cloudflare bot check in front of all of
pacificdata.org, including its CKAN API, and an API token doesn't get past it. So
the 13 zips were downloaded in a browser and copied to the bucket with their
original names. To update them, download the new zips from each dataset's page,
upload them to the same folder, and change the file names in `loader.py` if they
differ. The dataset pages are [COK](https://pacificdata.org/data/dataset/027adf45-9d1b-4a65-a02b-772cec2d14d0), [FSM](https://pacificdata.org/data/dataset/fa5e834a-4258-4fcf-8c59-74d4a2d5f420), [KIR](https://pacificdata.org/data/dataset/d0c7c3a3-1ff1-48c5-89a2-1cb706d78bed), [MHL](https://pacificdata.org/data/dataset/6f131699-32cc-4d78-aa08-f4f03a1d6f1b), [NIU](https://pacificdata.org/data/dataset/c9da2914-8381-4f63-acd3-db1c98c7697b), [NRU](https://pacificdata.org/data/dataset/01616881-3cd0-49b8-9d2d-132cb9d775d4), [PLW](https://pacificdata.org/data/dataset/4bcc5dcb-a9bc-49ef-85da-114f6bdbb0e8), [SLB](https://pacificdata.org/data/dataset/aa6136cb-af04-40f3-8601-2a51073083a0), [TON](https://pacificdata.org/data/dataset/1769723c-924d-4dd5-a31c-5925b1c90e5f), [TUV](https://pacificdata.org/data/dataset/9948ab3f-6ac1-4ccb-baab-3e6ea3d18e5a), [VUT](https://pacificdata.org/data/dataset/8020ae25-1c46-40db-af99-f14961a7d9ac), [WLF](https://pacificdata.org/data/dataset/b18c3709-bfb7-4900-bcf5-024087bd0c3e), [WSM](https://pacificdata.org/data/dataset/f9d508ff-01a5-478f-b410-95e49275bd92).

## How it works

The tiles to make, and the countries in each, are listed in
`dep_population/tiles.csv`. It was built once from [GADM](https://gadm.org)
country boundaries, so processing doesn't need them.

For each tile, the processing:

1. Looks up the countries in the tile in `tiles.csv`.
2. Downloads each country's population count grid and crops it to the tile.
3. Divides counts by cell area to get density, in the grid's own projection.
   Reprojecting counts would make them wrong, so this happens first.
4. Reprojects the densities to the tile. Where countries overlap, the highest
   density is used.

## Running locally

Install [uv](https://docs.astral.sh/uv/), then from the repository root:

```bash
uv sync
uv run python dep_population/main.py print-ids                          # tiles not yet made, as JSON
uv run python dep_population/main.py run-task --tile-id "[12, 345]"     # make one tile
```

Once all tiles are made, write the STAC catalog:

```bash
uv run python dep_population/main.py write-stac-catalog
```

All commands use your AWS credentials. `run-task` and `write-stac-catalog` write
to S3. Each takes `--bucket <bucket>` for the output bucket (default
`dep-public-prod`).

Run `main.py` as a script, as above, not with `python -m`.

To rebuild `tiles.csv`, for example if a country is added, run the command below
and commit the result. It downloads GADM boundaries from UC Davis the first time.

```bash
uv run python dep_population/main.py make-tile-list
```

## Tests

```bash
uv run pytest                    # all tests; most download data
uv run pytest -m "not network"   # offline tests only
```

The network tests download Fiji's grid from S3 and process two Fiji tiles, one of
which crosses 180°, and a patch of ocean with no data. They also download Nauru's Pacific Data Hub
grid and Tokelau's WorldPop grid from S3. The GitHub Action runs all tests inside
the Docker image before pushing it.

## Running on Argo

The workflow runs on the DEP prod Argo cluster and is started by hand. It lists
the tiles that have no STAC item in the bucket yet, then makes each one, so a
rerun only does what is missing. If every tile succeeds, it then writes the STAC
catalog. If any fail, rerun the workflow: it makes only the missing tiles, then
writes the catalog.

All steps run on the `data-processing` tier's spot nodes, in private subnets.
They read and write only buckets in the cluster's region (us-west-2), which the
S3 gateway endpoint reaches without NAT charges. See ADRs 0003 and 0004 in
`internal-documentation`.

```bash
argo submit -n argo .argo/population.yml
argo submit -n argo .argo/population.yml -p bucket=dep-public-staging
```

Parameters (see `.argo/population.yml`):

- `image-tag`: tag of `ghcr.io/digitalearthpacific/dep-population` (default `v0.2.0.post2`)
- `bucket`: output bucket (default `dep-public-prod`)

The image is built from the `Dockerfile` and pushed to the GitHub Container
Registry by `.github/workflows/build-push-docker.yml`. Every push to `main` gets a
short commit hash tag and `latest`; pushing a `v*` git tag also gets that tag.
Pull requests only check that the image builds and the tests pass.

## Making a new version

When a source or the processing changes, update `VERSION` and, if the source
years change, `DATETIME` in `dep_population/main.py`. Both are part of the
output path, so a new version doesn't overwrite the old one.
