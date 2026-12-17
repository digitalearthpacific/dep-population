# AGENTS.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

Digital Earth Pacific (DEP) population density grids. For each 100 m-resolution tile of the DEP grid, it downloads population **count** rasters for the countries that overlap the tile, converts them to density (persons/km²), reprojects to the tile, and writes a COG and a STAC item to S3 (default bucket `dep-public-prod`). It isn't in DEP's STAC API: after all tiles, `write-stac-catalog` writes a stac-geoparquet file of all items and a static `collection.json` to the version's folder. Runs as an Argo workflow on the DEP cluster. See `README.md` for outputs and sources.

## Commands

```bash
uv sync
uv run python dep_population/main.py print-ids [--bucket B]                  # JSON list of tile ids with no STAC item yet
uv run python dep_population/main.py run-task --tile-id "[12, 345]" [--bucket B]
uv run python dep_population/main.py write-stac-catalog [--bucket B]         # after all tiles are done
uv run pytest                                  # all tests
uv run pytest -m "not network"                 # offline only (what CI runs)
uv run pytest tests/test_main.py::test_parse_tile_id   # a single test
uv run black dep_population tests              # format
docker build --target test -t dep-population-test . && docker run --rm dep-population-test
argo lint --offline .argo/population.yml
```

- Run `main.py` as a script, not as a module: it uses flat imports (`from loader import ...`). Pytest gets the same via `pythonpath = ["dep_population"]` in `pyproject.toml`.
- `run-task` and `print-ids` need AWS credentials; `run-task` writes to S3. `S3ItemPath` looks up the bucket's region when built, so building it also needs credentials.
- dep-tools comes from PyPI as `depacific-tools` (imported as `dep_tools`) and needs Python ≥ 3.11.
- Tests use real data. `network`-marked tests download from DEP S3 (Fiji), GADM, the Pacific Data Hub and WorldPop. The Pacific Data Hub's Cloudflare check returns 403 to scripted requests from many networks, and `data.worldpop.org` drops connections from some, so those tests can fail for reasons outside the code.

## Architecture

- `main.py`: Typer CLI. `population_grid()` builds a `pd.Series` of `GeoBox`es indexed by a `(column, row)` MultiIndex from `dep_tools.grids.grid(resolution=100, intersect_with=gadm())`. `population_density_for_area()` does the per-tile work and is what tests call. `VERSION` and `DATETIME` are part of the output path (`item_path()`); bump `VERSION` when output changes and update `DATETIME` when source years change.
- `loader.py`: chooses the data source per country (GADM `GID_0` code): WorldPop R2025A 2026 for countries SPC doesn't cover, or direct downloads (Pacific Data Hub 2026 zips; Fiji 2023 from a DEP-hosted zip). Files are downloaded into memory (`MemoryFile`/`ZipMemoryFile`); inside PDH zips the tif opened is `<ISO3>_t_pop_2026.tif` (zips also hold age/sex grids, which are unused), with a special case for FJI. Countries in neither list return `None`, as do areas outside a country's raster. A tile with no data from any country becomes an all-NaN tile, so it gets a STAC item and isn't retried.
- `catalog.py`: the static STAC catalog. dep-tools always links items to a collection in DEP's STAC API, so `run-task` replaces that link with one to our `collection.json`. The parquet file is made by dep-tools' `dep-stac-geoparquet` code from every `.stac-item.json` in the version's folder.
- `processor.py`: count → density. Cell area is computed geodesically per row for geographic CRSs, or as resolution squared for projected CRSs.

Key ordering constraint: data is cropped and converted to density **in its native projection**, and only reprojected to the tile afterwards, because reprojecting counts would make them wrong. Where several countries overlap a tile, densities are combined with a max across countries.

Antimeridian: footprint intersection checks use EPSG:3832 rather than 4326 because 4326 breaks for areas crossing 180°.

## Deployment

- `.github/workflows/build-push-docker.yml` builds the Dockerfile's `test` stage and runs the offline tests, then pushes `ghcr.io/digitalearthpacific/dep-population` tagged with the short commit hash (plus `latest` on main, and the tag name on `v*` tags). Pull requests only build and test.
- The Docker image is `ghcr.io/astral-sh/uv` slim with rasterio's bundled GDAL; it needs `libexpat1` from apt.
- `.argo/population.yml` runs `print-ids`, then fans out `run-task` per tile (32 Gi / 4 CPU each), then runs `write-stac-catalog` only if every tile succeeded (or none were left). Parameters: `image-tag`, `bucket`.
- `data/` is gitignored local scratch and is not read by the code.
