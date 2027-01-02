"""
Step 5 — Cold 영역 Apache Iceberg / PyArrow 스키마 및 EUC-KR 바이트 오프셋 유틸리티.

Kafka `fep-tx-raw`의 `JSONEachRow` Envelope를 받아:
- `raw_payload_b64` -> `base64.b64decode`로 순수 EUC-KR `bytes`(PyArrow `binary()`, Iceberg `BinaryType`) 복원
- EUC-KR 본문은 적재 시 문자열 변환하지 않고 원문 바이트 그대로 ZSTD Parquet에 보관
- 조회 시점(DuckDB Schema-on-Read)에만 Kotlin `FixedLengthTelegramLayout`과 동일한
  0-indexed 바이트 오프셋([52..72), [72..84), [84..))으로 슬라이싱 후 `euc-kr` 디코딩
"""

from __future__ import annotations

import base64
import json
from datetime import datetime, timezone, timedelta
from typing import Any

import pyarrow as pa
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    BinaryType,
    IntegerType,
    NestedField,
    StringType,
    TimestamptzType,
)

KST = timezone(timedelta(hours=9))

# Kotlin FixedLengthTelegramLayout과 100% 일치하는 실무 표준 EUC-KR 바이트 오프셋 규격 (공통부 52B)
TOTAL_LENGTH_OFFSET = 0
TOTAL_LENGTH_FIELD_LENGTH = 8
GUID_OFFSET = 8
GUID_LENGTH = 32
INTERFACE_ID_OFFSET = 40
INTERFACE_ID_LENGTH = 8
RESPONSE_CODE_OFFSET = 48
RESPONSE_CODE_LENGTH = 4
CUSTOMER_NAME_OFFSET = 52
CUSTOMER_NAME_LENGTH = 20
AMOUNT_OFFSET = 72
AMOUNT_LENGTH = 12
MEMO_OFFSET = 84
MIN_FIXED_BODY_LENGTH = 84


ICEBERG_SCHEMA = Schema(
    NestedField(field_id=1, name="event_time", field_type=TimestamptzType(), required=True),
    NestedField(field_id=2, name="event_date", field_type=StringType(), required=True),
    NestedField(field_id=3, name="ingested_time", field_type=TimestamptzType(), required=True),
    NestedField(field_id=4, name="guid", field_type=StringType(), required=True),
    NestedField(field_id=5, name="interface_id", field_type=StringType(), required=True),
    NestedField(field_id=6, name="response_code", field_type=StringType(), required=True),
    NestedField(field_id=7, name="direction", field_type=StringType(), required=True),
    NestedField(field_id=8, name="channel_id", field_type=StringType(), required=True),
    NestedField(field_id=9, name="elapsed_ms", field_type=IntegerType(), required=True),
    NestedField(field_id=10, name="payload_size", field_type=IntegerType(), required=True),
    NestedField(field_id=11, name="raw_payload", field_type=BinaryType(), required=True),
)

ICEBERG_PARTITION_SPEC = PartitionSpec(
    PartitionField(
        source_id=2,
        field_id=1000,
        transform=IdentityTransform(),
        name="event_date",
    )
)

ICEBERG_TABLE_PROPERTIES = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
    "write.parquet.compression-level": "3",
}

ARROW_SCHEMA = pa.schema(
    [
        pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("event_date", pa.string(), nullable=False),
        pa.field("ingested_time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("guid", pa.string(), nullable=False),
        pa.field("interface_id", pa.string(), nullable=False),
        pa.field("response_code", pa.string(), nullable=False),
        pa.field("direction", pa.string(), nullable=False),
        pa.field("channel_id", pa.string(), nullable=False),
        pa.field("elapsed_ms", pa.int32(), nullable=False),
        pa.field("payload_size", pa.int32(), nullable=False),
        pa.field("raw_payload", pa.binary(), nullable=False),
    ]
)


def parse_kafka_envelope(raw_json_bytes: bytes) -> dict[str, Any]:
    """Kafka `fep-tx-raw` JSONEachRow 1건을 Iceberg 행 딕셔너리로 변환한다."""
    doc = json.loads(raw_json_bytes.decode("utf-8"))

    event_ms = int(doc.get("event_time_ms", 0))
    ingested_ms = int(doc.get("ingested_time_ms", event_ms))
    event_dt_utc = datetime.fromtimestamp(event_ms / 1000.0, tz=timezone.utc)
    ingested_dt_utc = datetime.fromtimestamp(ingested_ms / 1000.0, tz=timezone.utc)
    event_date_kst = event_dt_utc.astimezone(KST).strftime("%Y-%m-%d")

    raw_b64 = doc.get("raw_payload_b64", "")
    raw_bytes = base64.b64decode(raw_b64) if raw_b64 else b""

    return {
        "event_time": event_dt_utc,
        "event_date": event_date_kst,
        "ingested_time": ingested_dt_utc,
        "guid": str(doc.get("guid", "")),
        "interface_id": str(doc.get("interface_id", "")),
        "response_code": str(doc.get("response_code", "")),
        "direction": str(doc.get("direction", "UNKNOWN")),
        "channel_id": str(doc.get("channel_id", "")),
        "elapsed_ms": int(doc.get("elapsed_ms", -1)),
        "payload_size": int(doc.get("payload_size", len(raw_bytes))),
        "raw_payload": raw_bytes,
    }


def rows_to_arrow_table(rows: list[dict[str, Any]]) -> pa.Table:
    """마이크로배치 행 목록을 Iceberg 스키마 호환 PyArrow Table로 변환한다."""
    columns: dict[str, list[Any]] = {field.name: [] for field in ARROW_SCHEMA}
    for row in rows:
        for col_name in columns:
            columns[col_name].append(row[col_name])
    return pa.Table.from_pydict(columns, schema=ARROW_SCHEMA)


def slice_euckr_bytes(raw_payload: bytes | None, offset: int, length: int = -1) -> str:
    """순수 EUC-KR 바이트 배열에서 지정 오프셋을 자른 뒤 UTF-8 문자열로 디코딩한다."""
    if not raw_payload or offset < 0 or len(raw_payload) <= offset:
        return ""
    sliced = raw_payload[offset:] if length < 0 else raw_payload[offset : offset + length]
    return sliced.decode("euc-kr", errors="replace").rstrip(" ")


def slice_amount(raw_payload: bytes | None) -> int:
    """[72..84) ASCII 금액 필드를 정수로 파싱한다."""
    if not raw_payload or len(raw_payload) < MIN_FIXED_BODY_LENGTH:
        return 0
    raw_digits = raw_payload[AMOUNT_OFFSET : AMOUNT_OFFSET + AMOUNT_LENGTH].decode("ascii", errors="ignore").strip()
    return int(raw_digits) if raw_digits.isdigit() else 0
