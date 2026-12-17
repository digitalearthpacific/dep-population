from dep_tools.grids import gadm
from odc.geo.geobox import GeoBox
import odc.geo.xr
import requests
from rasterio.io import MemoryFile, ZipMemoryFile
import rioxarray as rx
import xarray as xr


def country_codes_for_area(area: GeoBox) -> list[str]:
    """Determine the country codes for countries within an area."""
    return gadm().to_crs(area.crs).clip(area.boundingbox.bbox).GID_0.unique().tolist()


def load_population_counts(country_code: str, area: GeoBox) -> xr.DataArray | None:
    """Load population count data within the given country and area.

    Args:
        country_code: A three letter country code.
        area: An area within the country for which we want count data.

    Returns:
        Data in the native projection, which varies by country. If there is no data
        for the given country, returns None.
    """
    # Countries for which we fall back to WorldPop R2025A 2026 data
    worldpop_codes = ["ASM", "GUM", "MNP", "NCL", "PCN", "PNG", "PYF", "TKL"]

    # Countries that have PDH (2026) or other (Fiji, 2023) data
    direct_downloads = dict(
        COK="https://pacificdata.org/data/dataset/027adf45-9d1b-4a65-a02b-772cec2d14d0/resource/f5c438dd-0e0b-40be-94ad-b35a8b656437/download/cok_popgrid_2026.zip",
        FJI="https://dep-public-staging.s3.us-west-2.amazonaws.com/dep_population/raw/Fiji+Population+Grids+2023.zip",
        FSM="https://pacificdata.org/data/dataset/fa5e834a-4258-4fcf-8c59-74d4a2d5f420/resource/f522beaf-75bf-489f-a640-ee4d2cd68802/download/fsm_popgrid_2026.zip",
        KIR="https://pacificdata.org/data/dataset/d0c7c3a3-1ff1-48c5-89a2-1cb706d78bed/resource/91f12748-c18b-4089-8ad7-d565ba6b87db/download/kir_popgrid_2026.zip",
        MHL="https://pacificdata.org/data/dataset/6f131699-32cc-4d78-aa08-f4f03a1d6f1b/resource/7f251bf2-5d06-4fc1-a636-b6b7c6bd45f8/download/mhl_popgrid_2026.zip",
        NIU="https://pacificdata.org/data/dataset/c9da2914-8381-4f63-acd3-db1c98c7697b/resource/855f72ef-f3ff-4dd4-a455-2598b6333ec3/download/niu_popgrid_2026.zip",
        NRU="https://pacificdata.org/data/dataset/01616881-3cd0-49b8-9d2d-132cb9d775d4/resource/eedbb335-e89f-4669-a95e-8ad99a164849/download/nru_popgrid_2026.zip",
        PLW="https://pacificdata.org/data/dataset/4bcc5dcb-a9bc-49ef-85da-114f6bdbb0e8/resource/7b7e4a75-0821-4d6a-83c3-15c33771f922/download/plw_popgrid_2026.zip",
        SLB="https://pacificdata.org/data/dataset/aa6136cb-af04-40f3-8601-2a51073083a0/resource/9f348dbb-70a4-4b59-a64a-17a61cd79960/download/slb_t_pop_2026.zip",
        TON="https://pacificdata.org/data/dataset/1769723c-924d-4dd5-a31c-5925b1c90e5f/resource/3b52b8f8-3761-4e46-9538-e9e9e2c409e5/download/ton_popgrid_2026.zip",
        TUV="https://pacificdata.org/data/dataset/9948ab3f-6ac1-4ccb-baab-3e6ea3d18e5a/resource/af37664a-cf87-43b9-8df5-b97a33d9bbea/download/tuv_popgrid_2026.zip",
        VUT="https://pacificdata.org/data/dataset/8020ae25-1c46-40db-af99-f14961a7d9ac/resource/ceb71906-5081-4c46-b9b0-928fde249e99/download/vut_popgrid_2026.zip",
        WLF="https://pacificdata.org/data/dataset/b18c3709-bfb7-4900-bcf5-024087bd0c3e/resource/dd2a4ccb-4544-4326-9c92-691738fe87d5/download/wlf_popgrid_2026.zip",
        WSM="https://pacificdata.org/data/dataset/f9d508ff-01a5-478f-b410-95e49275bd92/resource/89ee2ec1-a0d1-4766-8e7e-9908407711b8/download/wsm_popgrid_2026.zip",
    )

    if country_code.upper() in worldpop_codes:
        base = "https://data.worldpop.org/GIS/Population/Global_2015_2030/R2025A/2026/"
        suffix = "_pop_2026_CN_100m_R2025A_v1.tif"
        url = f"{base}/{country_code.upper()}/v1/100m/constrained/{country_code.lower()}{suffix}"
        return _open_via_memoryfile(url, country_code, area)
    elif country_code.upper() in direct_downloads.keys():
        return _open_via_memoryfile(
            direct_downloads[country_code.upper()], country_code, area
        )


def _open_and_crop(src, area: GeoBox) -> xr.DataArray | None:
    da = rx.open_rasterio(
        src, mask_and_scale=True, chunks=dict(x=4096, y=4096)
    ).squeeze(drop=True)

    # sometimes the raster doesn't have values in this area, i.e.
    # uninhabited island, etc
    # Using 3832 because 4326 can't deal with the antimeridian.
    if not da.odc.geobox.footprint(3832).intersects(area.footprint(3832)):
        return None

    # Return in native src because these are still counts and reprojecting
    # will make them wrong
    return da.odc.crop(area.footprint(da.odc.crs)).compute()


def _open_via_memoryfile(
    url: str, country_code: str, area: GeoBox
) -> xr.DataArray | xr.Dataset:
    resp = requests.get(url)
    resp.raise_for_status()
    if url.endswith(".zip"):
        with ZipMemoryFile(resp.content) as zipmemfile:
            if country_code == "FJI":
                tif_file = "1_FJI_t_pop_ahs_2023.tif"
            else:
                tif_file = f"{country_code.upper()}_t_pop_2026.tif"
            with zipmemfile.open(tif_file) as tifmemfile:
                return _open_and_crop(tifmemfile, area)
    with MemoryFile(resp.content) as memfile:
        return _open_and_crop(memfile, area)
