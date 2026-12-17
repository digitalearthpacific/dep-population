from odc.geo.geobox import GeoBox
import odc.geo.xr
import requests
from rasterio.io import MemoryFile, ZipMemoryFile
import rioxarray as rx
import xarray as xr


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

    # Countries that have Pacific Data Hub (2026) or Fiji (2023) data. The Pacific
    # Data Hub's Cloudflare bot check blocks scripted downloads, so these zips were
    # downloaded from pacificdata.org by hand and copied to DEP's bucket.
    raw = "https://dep-public-staging.s3.us-west-2.amazonaws.com/dep_population/raw"
    direct_downloads = dict(
        COK=f"{raw}/cok_popgrid_2026.zip",
        FJI=f"{raw}/Fiji+Population+Grids+2023.zip",
        FSM=f"{raw}/fsm_popgrid_2026.zip",
        KIR=f"{raw}/kir_popgrid_2026.zip",
        MHL=f"{raw}/mhl_popgrid_2026.zip",
        NIU=f"{raw}/niu_popgrid_2026.zip",
        NRU=f"{raw}/nru_popgrid_2026.zip",
        PLW=f"{raw}/plw_popgrid_2026.zip",
        SLB=f"{raw}/slb_t_pop_2026.zip",
        TON=f"{raw}/ton_popgrid_2026.zip",
        TUV=f"{raw}/tuv_popgrid_2026.zip",
        VUT=f"{raw}/vut_popgrid_2026.zip",
        WLF=f"{raw}/wlf_popgrid_2026.zip",
        WSM=f"{raw}/wsm_popgrid_2026.zip",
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
