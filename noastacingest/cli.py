"""Cli for NOA-Beyond STAC Ingest processor.

This interface and processor are used to create STAC Items
from various data sources.
"""

from __future__ import annotations
import os
import sys
from time import sleep
from datetime import datetime
import json
import logging
from pathlib import Path

import click
from click import Argument, Option
from kafka import KafkaConsumer as k_KafkaConsumer
from kafka.errors import (
    NoBrokersAvailable,
    TopicAuthorizationFailedError,
    InvalidTopicError,
    UnknownTopicOrPartitionError,
    UnsupportedForMessageFormatError,
    InvalidMessageError,
)

# Appending the module path in order to have a kind of cli "dry execution"
sys.path.append(str(Path(__file__).parent / ".."))

from noastacingest import ingest  # noqa:402 pylint:disable=wrong-import-position
from noastacingest import utils  # noqa:402 pylint:disable=wrong-import-position
from noastacingest.messaging.message import (  # noqa:402 pylint:disable=wrong-import-position
    Message,
)
from noastacingest.messaging import (  # noqa:402 pylint:disable=wrong-import-position
    AbstractConsumer,
)
from noastacingest.messaging.kafka_consumer import (  # noqa:402 pylint:disable=wrong-import-position
    KafkaConsumer,
)

PROCESSOR = "[NOA-STACIngest]"


@click.group(
    help=(
        "Creates STAC Items from filename, "
        "according to parameters as defined in the [CONFIG_FILE]."
    )
)
@click.option(
    "--log",
    default="INFO",
    help="Log level (optional, e.g. DEBUG. Default is INFO)",
)
def cli(log):
    """Click cli group for query, download, describe cli commands"""
    numeric_level = getattr(logging, log.upper(), "DEBUG")
    logging.basicConfig(
        format=f"[%(asctime)s.%(msecs)03d] [%(levelname)s] {PROCESSOR} %(message)s",
        level=numeric_level,
        datefmt="%Y-%m-%dT%H:%M:%S",
    )


@cli.command(
    help=(
        """
        Microservice facilitating EO data STAC db ingestion.
        Implemented using a kafka producer/consumer pattern.
        """
    )
)
@click.option(
    "--db_ingest",
    "-db",
    is_flag=True,
    help="Ingesting to pgSTAC, not only creating STAC Items. Should be enabled",
)
@click.argument("config_file", required=True)
def noa_stac_ingest_service(
    config_file: Argument | str,
    db_ingest: Option | bool,
) -> None:
    """
    Instantiate Ingest class, activating service, listening to kafka topic.
    When triggered, it creates, stores and populates pgstac with Items,
    based on the list argument from kafka message.

    Parameters:
        config_file (click.Argument | str): config file with necessary parameters
        db_ingest (click.Option | bool): Ingest Item to db. Set to true for production
    """
    logger = logging.getLogger(__name__)
    logger.debug("Starting STAC-Ingest service...")

    ingestor = ingest.Ingest(config=config_file, logger=logger)

    # test: product_path = "https://s3.waw4-1.cloudferro.com/noa/products/20250611/"
    # ingestor.ingest_directory(product_path, None, db_ingest)

    # Consumer
    consumer: AbstractConsumer | k_KafkaConsumer = None
    # Warning: topics is a list, even if there is only one topic
    # So it should be defined as a list in the config json file
    consumer_topics = ingestor.config.get(
        "topics_consumer",
        os.environ.get("KAFKA_INPUT_TOPICS", ["noa.stac.request"]),
    )
    schema_def = Message.schema_request()
    consumer_bootstrap_servers = ingestor.config.get(
        "kafka_bootstrap_servers",
        (os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")),
    )
    kafka_group_id = ingestor.config.get(
        "kafka_request_group_id",
        (os.getenv("KAFKA_REQUEST_GROUP_ID", "stacingest-group-request")),
    )

    # Producer
    producer_bootstrap_servers = ingestor.config.get(
        "kafka_bootstrap_servers",
        os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )

    producer_topic = ingestor.config.get(
        "topic_producer", os.environ.get("KAFKA_OUTPUT_TOPIC", "noa.stac.response")
    )

    retries = 0
    while consumer is None:
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=consumer_bootstrap_servers,
                group_id=kafka_group_id,
                topics=consumer_topics,
                schema=schema_def,
            )
            consumer.subscribe_to_topics(consumer_topics)
        except NoBrokersAvailable as e:
            logger.error(
                "Kafka configuration error, no brokers available for (%s) : %s ",
                consumer_bootstrap_servers,
                e,
            )
            raise
        except (
            UnknownTopicOrPartitionError,
            TopicAuthorizationFailedError,
            InvalidTopicError,
        ) as e:
            if retries < 5:
                logger.warning("Could not subscribe to Topic(s): %s", consumer_topics)
                if consumer is None:
                    sleep(5)
                    retries += 1
                    continue
            else:
                logger.error(
                    "Kafka Error on Topic subscription after %i retries: %s", retries, e
                )

    logger.info("Service started, subscribed to topics %s", consumer_topics)

    while True:
        try:
            for message in consumer.read():
                result = 0
                item = message.value
                now_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                msg = f"Digesting Item from Topic {message.topic} ({now_time})..."
                msg += "\n> Item: " + json.dumps(item)
                logger.debug("Kafka message: %s", msg)
                logger.info("Received list to ingest: %s", item)
                # NOTE this s3 path is mounted. We run on Cloudferro
                # Run either as mounted or s3 directly
                product_paths = item["noaS3Path"]
                order_id = item["orderId"]
                for product_path in product_paths:
                    try:
                        ingestor.ingest_directory(product_path, None, db_ingest)
                    except RuntimeError as e:
                        logger.error("Could not ingest %s: %s", product_path, e)
                        result = 1
                try:
                    # TODO, also this: we should have one message schema
                    # for response
                    utils.send_kafka_message_chdm(
                        producer_bootstrap_servers,
                        producer_topic,
                        order_id,
                        result
                    )
                    logger.info(
                        "Sending message to Kafka consumer. %s %s",
                        order_id,
                        result,
                    )
                except BrokenPipeError as e:
                    logger.error("Error sending kafka message: %s", e)
            sleep(1)
        except (UnsupportedForMessageFormatError, InvalidMessageError) as e:
            logger.error("Error in STAC ingestion: %s", e)
            continue


if __name__ == "__main__":  # pragma: no cover
    cli()
