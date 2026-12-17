# AGENTS.md

Guidance for coding agents working in this repository. `README.md` covers the
outputs, sources, commands, tests and Argo workflow; this file adds what you need
to change the code.

## Development notes

```bash
uv run pytest tests/test_main.py::test_parse_tile_id   # a single test
uv run black dep_population tests                      # format
docker build --target test -t dep-population-test . && docker run --rm dep-population-test
argo lint --offline .argo/population.yml
```

- Run `main.py` as a script, not as a module: it uses flat imports (`from loader import ...`). Pytest gets the same via `pythonpath = ["dep_population"]` in `pyproject.toml`.
- dep-tools comes from PyPI as `depacific-tools` (imported as `dep_tools`) and needs Python ≥ 3.11.
- Tests use real data, not mocks. Mark tests that download with `network`, and those that download from WorldPop also with `blocked`; CI runs `-m "not blocked"`.
- The Docker image uses rasterio's bundled GDAL, which needs `libexpat1` from apt.

## Architecture

- `main.py`: Typer CLI. `run_task` gets its tile's GeoBox from `grid(resolution=100).tile_geobox(tile_id)` and its countries from `tiles.csv`. `population_density_for_area()` does the per-tile work and is what tests call. `VERSION` and `DATETIME` are part of the output path (`item_path()`); bump `VERSION` when output changes and update `DATETIME` when source years change.
- `tiles.py`: reads `tiles.csv`, the 517 tiles to make with the country codes in each. `write_tile_list` (the `make-tile-list` command) builds it from GADM; it's the only code that uses GADM, which dep-tools downloads from UC Davis, so processing, tests and CI never do. Rebuild and commit it only if the grid or countries change.
- `loader.py`: chooses the data source per country (GADM `GID_0` code) and downloads it into memory (`MemoryFile`/`ZipMemoryFile`). Pacific Data Hub and Fiji zips are read from copies in `s3://dep-public-staging/dep_population/raw/`, because pacificdata.org blocks scripted downloads. Inside Pacific Data Hub zips the tif opened is `<ISO3>_t_pop_2026.tif` (the zips also hold unused age/sex grids), with a special case for FJI. It returns `None` for countries with no source and for areas outside a country's raster. A tile with no data from any country becomes an all-NaN tile, so it gets a STAC item and isn't retried.
- `processor.py`: count → density. Cell area is computed geodesically per row for geographic CRSs, or as resolution squared for projected CRSs.
- `catalog.py`: the static STAC catalog (`collection.json` and a stac-geoparquet file), because the dataset isn't in DEP's STAC API. dep-tools always links items to a collection in that API, so `run_task` calls `item.set_collection(population_collection(...))` to point them at our `collection.json`. `_folder` reads dep-tools' private `S3ItemPath._folder_prefix`, which has no public equivalent.

Key ordering constraint: data is cropped and converted to density **in its native projection**, and only reprojected to the tile afterwards, because reprojecting counts would make them wrong. Where several countries overlap a tile, densities are combined with a max across countries.

Antimeridian: footprint intersection checks use EPSG:3832 rather than 4326 because 4326 breaks for areas crossing 180°.
