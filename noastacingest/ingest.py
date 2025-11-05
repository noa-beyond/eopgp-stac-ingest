"""Main Ingest module."""

from __future__ import annotations
import os

from pathlib import Path, PurePosixPath
from urllib.parse import urlparse
import json
import logging

import boto3

from pystac import Catalog, Item
from pystac.layout import AsIsLayoutStrategy
from psycopg.errors import ConnectionFailure

from noastacingest import utils
from noastacingest.db import utils as db_utils
from noastacingest.create_item_beyond import create_chdm_items


class Ingest:
    """
    A class
    """

    def __init__(
        self,
        config: str | None,
        logger=logging.getLogger(__name__),
    ) -> Ingest:
        """
        Ingest main class implementing single and batch item creation.
        """
        self.logger = logger
        self._config = {}

        with open(config, encoding="utf8") as f:
            self._config = json.load(f)

        logger.info(" Starting service with config: %s ", self._config)

        s3_client = boto3.client(
            "s3",
            endpoint_url=os.getenv("CREODIAS_ENDPOINT", None),
            aws_access_key_id=os.getenv("CREODIAS_S3_ACCESS_KEY"),
            aws_secret_access_key=os.getenv("CREODIAS_S3_SECRET_KEY"),
        )
        response = s3_client.get_object(
            Bucket=os.getenv("CREODIAS_S3_BUCKET_STAC"), Key="catalog.json"
        )
        catalog_dict = json.loads(response["Body"].read())
        self._catalog = Catalog.from_dict(catalog_dict)
        self._catalog.set_self_href(
            f"{os.getenv('CREODIAS_ENDPOINT')}/{os.getenv('CREODIAS_S3_BUCKET_STAC')}/catalog.json"
        )
        self._catalog.normalize_hrefs(
            f"{os.getenv('CREODIAS_ENDPOINT')}/{os.getenv('CREODIAS_S3_BUCKET_STAC')}/catalog.json"
        )
        self._catalog.resolve_links()

    @property
    def config(self):
        """Get config"""
        return self._config

    def _save_item_add_to_collection(
        self, item: Item, collection: str, update_db: bool, s3=False
    ):
        item_path = (
            self._config.get("collection_path") + collection + "/items/" + item.id
        )
        # TODO throw error if collection or catalog are not in path
        json_file_path = item_path + "/" + item.id + ".json"
        # Catalog and Collections must exist
        item.set_root(self._catalog)

        if s3:
            collection_key = f"collections/{collection}/collection.json"
            stac_collection = utils.s3_collection_to_local(
                collection_key, self._catalog
            )
            collection_path = urlparse(stac_collection.get_self_href()).path

            item_path = PurePosixPath(collection_path).parent / "items" / item.id
            item.set_self_href(
                f"{os.getenv('CREODIAS_ENDPOINT')}"
                + str(item_path)
                + "/"
                + f"{item.id}.json"
            )
            item.set_parent(stac_collection)

            stac_collection.add_item(item, strategy=AsIsLayoutStrategy())
            stac_collection.update_extent_from_items()

            s3_client = boto3.client(
                "s3",
                endpoint_url=os.getenv("CREODIAS_ENDPOINT", None),
                aws_access_key_id=os.getenv("CREODIAS_S3_ACCESS_KEY"),
                aws_secret_access_key=os.getenv("CREODIAS_S3_SECRET_KEY"),
            )
            s3_client.put_object(
                Bucket=os.getenv("CREODIAS_S3_BUCKET_STAC"),
                Key=f"collections/{collection}/items/{item.id}/{item.id}.json",
                Body=json.dumps(item.to_dict(), indent=2),
                ContentType="application/json",
            )
            s3_client.put_object(
                Bucket=os.getenv("CREODIAS_S3_BUCKET_STAC"),
                Key=f"collections/{collection}/collection.json",
                Body=json.dumps(stac_collection.to_dict(), indent=2),
                ContentType="application/json",
            )
            self.logger.info("Uploaded STAC Item: %s", item.get_self_href())
            collection_instance = stac_collection

        else:
            collection_instance = self._catalog.get_child(collection)
            item.set_collection(collection_instance)

            # TODO most providers do not have a direct collection/items relation
            # Rather, they provide an items link, where all items are present
            # e.g. https://earth-search.aws.element84.com/v1/
            # collections/sentinel-2-l2a/items
            # Like so, we question if an "extent" property is needed.
            # If it is, update it:
            # TODO fix spatial and temporal extent when new item is added
            collection_instance.update_extent_from_items()
            collection_instance.normalize_and_save(
                self._config.get("collection_path") + collection + "/"
            )

        if not s3:
            item.set_self_href(json_file_path)
            item.save_object(include_self_link=True)
        if update_db:
            try:
                db_utils.load_stac_items_to_pgstac(
                    [collection_instance.to_dict()], collection=True
                )
                db_utils.load_stac_items_to_pgstac([item.to_dict()])
            except ConnectionFailure:
                self.logger.error("Could not update pgSTAC")
        return True

    def ingest_directory(
        self, input_path: Path | str, collection: str | None, update_db: bool
    ) -> bool:
        # TODO create noa-product-id
        """
        Create a new Beyond STAC Item.
        Catalog and Collection must be present (paths defined in config)
        """

        if not collection:
            try:
                # NOTE while this collection extraction method is for the generic
                # processor, we keep it here as reference
                collection = utils.get_collection_from_path(input_path)
            except RuntimeError:
                message = """
                STAC Collection not defined or could not infer it
                from filenames in path
                """
                self.logger.error(message)
        # Additional provider for the item. Beyond host some Copernicus
        # data but also produces new products.
        additional_providers = utils.get_additional_providers(collection=collection)
        created_items = set()
        if collection == "chdm_s2":
            created_items = create_chdm_items(
                path=input_path, additional_providers=additional_providers
            )
        else:
            raise RuntimeError("Not other collection is implemented but ChDM items")
        self.logger.info("Created Item ids:")
        for item in created_items:
            result = self._save_item_add_to_collection(
                item=item, collection=collection, update_db=update_db, s3=True
            )
            if result:
                self.logger.info(item.id)
                # append to return list??
        # TODO need to re-upload the updated collection with the new extent
