"""
Step 5 — 경량 Python PyIceberg 마이크로배치 적재기 (`cold-loader`).

특징:
- Spark/Flink/Trino 없이 단일 경량 Python 프로세스(0.5 vCPU / 384MB RAM)로 동작
- Kafka `fep-tx-raw`를 ClickHouse와 독립된 컨슈머 그룹(`iceberg_fep_tx_cold_v1`)으로 병렬 소비
- 소파일(Small File) 방지를 위해 `BATCH_MAX_ROWS`(기본 500건) 또는 `BATCH_MAX_SECONDS`(기본 30초)
  단위로 묶어 1개의 ZSTD 압축 Parquet 파일로 Apache Iceberg 테이블(`fep_cold.tx_log_cold`)에 커밋
- Iceberg 커밋 성공 직후에만 Kafka 오프셋을 수동 커밋하여 유실 방지
"""

from __future__ import annotations

import logging
import os
import signal
import sys
import time
from typing import Any

import boto3
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, KafkaError
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError, TableAlreadyExistsError
from pyiceberg.table import Table

from schema import (
    ICEBERG_PARTITION_SPEC,
    ICEBERG_SCHEMA,
    ICEBERG_TABLE_PROPERTIES,
    parse_kafka_envelope,
    rows_to_arrow_table,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("fep-cold-loader")


class ColdLoaderConfig:
    def __init__(self) -> None:
        self.kafka_brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
        self.kafka_topic = os.getenv("KAFKA_TOPIC", "fep-tx-raw")
        self.kafka_group_id = os.getenv("KAFKA_GROUP_ID", "iceberg_fep_tx_cold_v1")

        self.s3_endpoint = os.getenv("S3_ENDPOINT", "http://seaweedfs:8333")
        self.s3_access_key = os.getenv("S3_ACCESS_KEY", "fep_admin")
        self.s3_secret_key = os.getenv("S3_SECRET_KEY", "fep_admin")
        self.s3_region = os.getenv("S3_REGION", "us-east-1")
        self.warehouse_bucket = os.getenv("ICEBERG_WAREHOUSE_BUCKET", "warehouse")

        self.iceberg_rest_uri = os.getenv("ICEBERG_REST_URI", "http://seaweedfs:8181")
        self.iceberg_auth_mode = os.getenv("ICEBERG_AUTH_MODE", "sigv4").lower()
        self.iceberg_signing_name = os.getenv("ICEBERG_SIGNING_NAME", "s3tables")
        self.iceberg_namespace = os.getenv("ICEBERG_NAMESPACE", "fep_cold")
        self.iceberg_table = os.getenv("ICEBERG_TABLE", "tx_log_cold")

        self.batch_max_rows = max(1, int(os.getenv("BATCH_MAX_ROWS", "500")))
        self.batch_max_bytes = max(1024 * 1024, int(os.getenv("BATCH_MAX_BYTES", str(32 * 1024 * 1024))))
        self.batch_max_seconds = max(5, int(os.getenv("BATCH_MAX_SECONDS", "30")))
        self.poll_timeout_seconds = float(os.getenv("POLL_TIMEOUT_SECONDS", "1.0"))


def ensure_s3_bucket(cfg: ColdLoaderConfig) -> None:
    """SeaweedFS S3에 Iceberg 웨어하우스 버킷이 없으면 자동 생성한다."""
    s3 = boto3.client(
        "s3",
        endpoint_url=cfg.s3_endpoint,
        aws_access_key_id=cfg.s3_access_key,
        aws_secret_access_key=cfg.s3_secret_key,
        region_name=cfg.s3_region,
    )
    try:
        s3.head_bucket(Bucket=cfg.warehouse_bucket)
        logger.info("Verified S3 warehouse bucket exists: s3://%s", cfg.warehouse_bucket)
    except ClientError:
        logger.info("Creating S3 warehouse bucket: s3://%s", cfg.warehouse_bucket)
        s3.create_bucket(Bucket=cfg.warehouse_bucket)


def build_iceberg_catalog(cfg: ColdLoaderConfig) -> Catalog:
    props: dict[str, str] = {
        "type": "rest",
        "uri": cfg.iceberg_rest_uri,
        "warehouse": cfg.warehouse_bucket,
        "s3.endpoint": cfg.s3_endpoint,
        "s3.access-key-id": cfg.s3_access_key,
        "s3.secret-access-key": cfg.s3_secret_key,
        "s3.region": cfg.s3_region,
        "s3.path-style-access": "true",
    }
    if cfg.iceberg_auth_mode == "sigv4":
        props.update(
            {
                "rest.sigv4-enabled": "true",
                "rest.signing-name": cfg.iceberg_signing_name,
                "rest.signing-region": cfg.s3_region,
                "client.access-key-id": cfg.s3_access_key,
                "client.secret-access-key": cfg.s3_secret_key,
                "client.region": cfg.s3_region,
            }
        )
    elif cfg.iceberg_auth_mode == "oauth2":
        props["credential"] = f"{cfg.s3_access_key}:{cfg.s3_secret_key}"

    return load_catalog("seaweedfs", **props)


def ensure_iceberg_table(cfg: ColdLoaderConfig) -> Table:
    """SeaweedFS 기동 완료까지 재시도하며 네임스페이스와 Iceberg 테이블을 준비한다."""
    attempt = 0
    while True:
        attempt += 1
        try:
            ensure_s3_bucket(cfg)
            catalog = build_iceberg_catalog(cfg)
            try:
                catalog.create_namespace(cfg.iceberg_namespace)
                logger.info("Created Iceberg namespace: %s", cfg.iceberg_namespace)
            except NamespaceAlreadyExistsError:
                pass

            table_ident = (cfg.iceberg_namespace, cfg.iceberg_table)
            try:
                table = catalog.load_table(table_ident)
                logger.info("Loaded existing Iceberg table: %s.%s", cfg.iceberg_namespace, cfg.iceberg_table)
                return table
            except NoSuchTableError:
                try:
                    table = catalog.create_table(
                        identifier=table_ident,
                        schema=ICEBERG_SCHEMA,
                        partition_spec=ICEBERG_PARTITION_SPEC,
                        properties=ICEBERG_TABLE_PROPERTIES,
                    )
                    logger.info(
                        "Created Iceberg table %s.%s (ZSTD Parquet, partitioned by event_date).",
                        cfg.iceberg_namespace,
                        cfg.iceberg_table,
                    )
                    return table
                except TableAlreadyExistsError:
                    return catalog.load_table(table_ident)
        except Exception as ex:
            wait_sec = min(10, 2 * attempt)
            logger.warning(
                "Waiting for SeaweedFS S3/Iceberg REST Catalog (attempt=%d, retry in %ds): %s",
                attempt,
                wait_sec,
                ex,
            )
            time.sleep(wait_sec)


def flush_batch(table: Table, consumer: Consumer, batch: list[dict[str, Any]], batch_bytes: int) -> bool:
    if not batch:
        return True
    started = time.monotonic()
    try:
        arrow_table = rows_to_arrow_table(batch)
        table.append(arrow_table)
        consumer.commit(asynchronous=False)
        elapsed_ms = int((time.monotonic() - started) * 1000)
        logger.info(
            "Committed Cold Iceberg micro-batch: rows=%d, raw_bytes=%d, parquet_codec=zstd, elapsed_ms=%d",
            len(batch),
            batch_bytes,
            elapsed_ms,
        )
        batch.clear()
        return True
    except Exception as ex:
        logger.error(
            "Failed to commit micro-batch (rows=%d, raw_bytes=%d) to Iceberg; will retry: %s",
            len(batch),
            batch_bytes,
            ex,
        )
        return False


def main() -> int:
    cfg = ColdLoaderConfig()
    logger.info(
        "Starting fep-cold-loader (kafka=%s topic=%s group=%s iceberg=%s batch=%d rows/%d bytes/%ds)",
        cfg.kafka_brokers,
        cfg.kafka_topic,
        cfg.kafka_group_id,
        cfg.iceberg_rest_uri,
        cfg.batch_max_rows,
        cfg.batch_max_bytes,
        cfg.batch_max_seconds,
    )

    table = ensure_iceberg_table(cfg)

    consumer = Consumer(
        {
            "bootstrap.servers": cfg.kafka_brokers,
            "group.id": cfg.kafka_group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "fetch.max.bytes": 16 * 1024 * 1024,
            "max.partition.fetch.bytes": 10 * 1024 * 1024,
        }
    )
    consumer.subscribe([cfg.kafka_topic])

    running = True

    def handle_signal(signum: int, _frame: Any) -> None:
        nonlocal running
        logger.info("Received signal %d; flushing remaining micro-batch before exit...", signum)
        running = False

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    batch: list[dict[str, Any]] = []
    batch_bytes = 0
    last_flush = time.monotonic()

    try:
        while running:
            msg = consumer.poll(timeout=cfg.poll_timeout_seconds)
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        logger.warning("Kafka poll error: %s", msg.error())
                else:
                    try:
                        row = parse_kafka_envelope(msg.value())
                        batch.append(row)
                        batch_bytes += len(row["raw_payload"])
                    except Exception as parse_ex:
                        logger.warning("Skipping malformed Kafka message at offset=%s: %s", msg.offset(), parse_ex)

            now = time.monotonic()
            should_flush = (
                len(batch) >= cfg.batch_max_rows
                or batch_bytes >= cfg.batch_max_bytes
                or (len(batch) > 0 and (now - last_flush) >= cfg.batch_max_seconds)
            )
            if should_flush:
                if flush_batch(table, consumer, batch, batch_bytes):
                    batch_bytes = 0
                    last_flush = now
                else:
                    # 브로커/스토리지 일시 장애 시 과도한 재시도 스핀 방지
                    time.sleep(3.0)
                    table = ensure_iceberg_table(cfg)
    finally:
        if batch:
            flush_batch(table, consumer, batch, batch_bytes)
        consumer.close()
        logger.info("fep-cold-loader stopped cleanly.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
