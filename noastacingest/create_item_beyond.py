"""
Generic helper functions for creating Beyond specific STAC items
"""

from typing import Final

import os
import urllib
import fnmatch
from pathlib import Path
from datetime import datetime, timezone
import logging

import antimeridian
import boto3


import pystac
from pystac import Asset, Item, Provider
from pystac.utils import now_to_rfc3339_str

# TODO zarr is essentially a datacube. Add it as such
# from pystac.extensions.datacube import DatacubeExtension
from pystac.extensions.projection import ProjectionExtension
from pystac.extensions.raster import RasterExtension, RasterBand

import rasterio

logger = logging.getLogger(__name__)

COORD_ROUNDING: Final[int] = 6


# TODO proper logging 
def create_chdm_items(
    path: Path | str, additional_providers: list[Provider]
) -> set[Item]:
    """
    Create a STAC Item the S2 Change Detection mapping Beyond
    product.
    """
    image_paths = []
    s3_paths = False
    parts = None
    processed = set()
    created_items = set()

    # _pred is the binary prediction
    # _pred_logits shows the confidence
    if "https://s3" in path:
        s3_paths = True
        bucket = ""
        try:
            parsed = urllib.parse.urlparse(path)
            parts = parsed.path.strip("/").split("/")
            products_date = parts[-1]
            s3 = boto3.resource(
                "s3",
                aws_access_key_id=os.getenv("CREODIAS_S3_ACCESS_KEY", None),
                aws_secret_access_key=os.getenv("CREODIAS_S3_SECRET_KEY", None),
                endpoint_url=os.getenv("CREODIAS_ENDPOINT", None),
                region_name=os.getenv("CREODIAS_REGION", None),
            )
            pattern = "*_pred.tif"
            matched_files = []
            bucket = s3.Bucket(os.getenv("CREODIAS_S3_BUCKET_PRODUCT_OUTPUT"))
            for obj in bucket.objects.filter(Prefix=f"products/{products_date}/"):
                key = obj.key
                if fnmatch.fnmatch(key, pattern):
                    matched_files.append(key)
            for matched_file in matched_files:
                image_paths.append("/".join([bucket.name, matched_file]))
        except Exception as issue:
            print("The following error occurred:")
            print(issue)
            return
    # _pred is the binary prediction
    # _pred_logits shows the confidence
    else:
        image_paths = path.glob("*_pred.tif")
    for image in image_paths:
        if s3_paths:
            parts = image.split("_")

        else:
            parts = image.stem.split("_")

        # TODO add further checks. we might end up ingesting anything
        # Need to add name specific patterns for the products we create
        # ChDM_S2_20220215_20230316_TJ35_AD6548_pred.tif
        if len(parts) <= 5:
            error_message = """
                Invalid filename pattern: %s
                (expected name_date_date_tile_idAlphanumeric_pred.tif)"
            """
            logger.error(
                error_message,
                str(image),
            )
            continue

        area_dates = "_".join(parts[:-2])
        if area_dates not in processed:
            processed.add(area_dates)
            scene_id = "_".join(
                [
                    "ChDM",
                    "S2",
                    parts[-5],  # date from
                    parts[-4],  # date to
                    parts[-3],  # tile
                    parts[-2],  # random number
                ]
            )

            # TODO check if this if else is needed. Maybe both .Env could work
            if s3_paths:
                s3_client = boto3.client(
                    service_name="s3",
                    aws_access_key_id=os.getenv("CREODIAS_S3_ACCESS_KEY", None),
                    aws_secret_access_key=os.getenv("CREODIAS_S3_SECRET_KEY", None),
                    region_name=os.getenv("CREODIAS_REGION", None),
                    endpoint_url=os.getenv("CREODIAS_ENDPOINT", None),
                )

                url_part = s3_client.generate_presigned_url(
                    "get_object",
                    Params={"Bucket": "noa", "Key": str(image).strip("noa/")},
                    ExpiresIn=900,  # 15minutes validity
                )
                url = f"/vsicurl/{url_part}"

                with rasterio.Env():
                    with rasterio.open(url) as src:
                        bounds = src.bounds
                        bbox = [bounds.left, bounds.bottom, bounds.right, bounds.top]
                        geometry = {
                            "type": "Polygon",
                            "coordinates": [
                                [
                                    [bounds.left, bounds.bottom],
                                    [bounds.left, bounds.top],
                                    [bounds.right, bounds.top],
                                    [bounds.right, bounds.bottom],
                                    [bounds.left, bounds.bottom],
                                ]
                            ],
                        }
                        crs = src.crs.to_epsg()
                        transform = src.transform
                        shape = [src.height, src.width]
            else:
                with rasterio.open(image) as src:
                    bounds = src.bounds
                    bbox = [bounds.left, bounds.bottom, bounds.right, bounds.top]
                    geometry = {
                        "type": "Polygon",
                        "coordinates": [
                            [
                                [bounds.left, bounds.bottom],
                                [bounds.left, bounds.top],
                                [bounds.right, bounds.top],
                                [bounds.right, bounds.bottom],
                                [bounds.left, bounds.bottom],
                            ]
                        ],
                    }
                    crs = src.crs.to_epsg()
                    transform = src.transform
                    shape = [src.height, src.width]

            start_datetime = datetime.strptime(parts[-5], "%Y%m%d").replace(
                tzinfo=timezone.utc
            )
            end_datetime = datetime.strptime(parts[-4], "%Y%m%d").replace(
                tzinfo=timezone.utc
            )

            item = Item(
                id=scene_id,
                start_datetime=start_datetime,
                end_datetime=end_datetime,
                geometry=geometry,
                bbox=bbox,
                datetime=None,
                properties={"created": now_to_rfc3339_str()},
                collection="chdm_s2",
            )
            item.common_metadata.providers = additional_providers
            # TODO NOA-Product id as in service is external to this item creation

            projection = ProjectionExtension.ext(item, add_if_missing=True)
            projection.epsg = crs
            centroid = antimeridian.centroid(item.geometry)
            projection.centroid = {
                "lat": round(centroid.y, 5),
                "lon": round(centroid.x, 5),
            }

            RasterExtension.add_to(item)
            # TODO:
            # DatacubeExtension.add_to(item)
            sub_products = {}

            binary_title = "Change Detection Mapping - binary"
            confidence_title = "Change Detection Mapping - confidence"
            if s3_paths:
                confidence_file = "_".join(parts[:-1]) + "_pred_logits.tif"
            else:
                confidence_file = Path(image.parent, parts[:-1] + "_pred_logits.tif")

            sub_products[binary_title] = image
            sub_products[confidence_title] = confidence_file

            for band_name, band_path in sub_products.items():
                if s3_paths:
                    with rasterio.Env():
                        url_part = s3_client.generate_presigned_url(
                            "get_object",
                            Params={
                                "Bucket": "noa",
                                "Key": str(band_path).strip("noa/"),
                            },
                            ExpiresIn=3600,  # 1 hour validity
                        )
                        url = f"/vsicurl/{url_part}"
                        with rasterio.open(url) as src:
                            dtype = src.dtypes[0]
                            nodata = src.nodata
                            resolution = (src.res[0], src.res[1])
                            shape = [src.height, src.width]
                            transform = src.transform
                            crs = src.crs.to_epsg()
                        band_path = (
                            os.getenv("CREODIAS_ENDPOINT", None) + "/" + band_path
                        )

                else:
                    with rasterio.open(band_path) as src:
                        dtype = src.dtypes[0]
                        nodata = src.nodata
                        resolution = (src.res[0], src.res[1])
                        shape = [src.height, src.width]
                        transform = src.transform
                        crs = src.crs.to_epsg()

                resolution = 10  # that's hardcoded: resolution of S2 RGB bands

                asset_id = band_name
                asset = Asset(
                    href=(
                        str(band_path.resolve())
                        if type(band_path) is Path
                        else band_path
                    ),
                    media_type=pystac.MediaType.COG,
                    roles=["data", "aggregation"],
                    title=asset_id,
                )
                proj_asset = ProjectionExtension.ext(asset)
                proj_asset.epsg = crs
                proj_asset.transform = list(transform)[:6]
                proj_asset.shape = shape

                raster_asset = RasterExtension.ext(asset)
                raster_asset.bands = [
                    RasterBand.create(
                        data_type=dtype,
                        nodata=nodata,
                        spatial_resolution=resolution,
                    )
                ]

                item.add_asset(band_name, asset)

            if s3_paths:
                zarr_path = os.getenv(
                    "CREODIAS_ENDPOINT", None
                ) + "/" + "_".join(parts[:-1]) + ".zarr"
            else:
                zarr_path = Path(image.parent, "_".join(parts[:-1]) + ".zarr")

            item.add_asset(
                "zarr",
                Asset(
                    href=zarr_path,
                    media_type="application/vnd+zarr",
                    roles=["data", "cube"],
                    title="Multiband dataset (Zarr)"
                )
            )
            created_items.add(item)
    return created_items
