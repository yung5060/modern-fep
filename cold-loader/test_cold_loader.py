"""Unit tests for cold-loader EUC-KR byte preservation and Arrow/Iceberg schema mapping."""

from __future__ import annotations

import base64
import json
import unittest

from schema import (
    CUSTOMER_NAME_LENGTH,
    CUSTOMER_NAME_OFFSET,
    MEMO_OFFSET,
    parse_kafka_envelope,
    rows_to_arrow_table,
    slice_amount,
    slice_euckr_bytes,
)


def build_fixed_euckr_telegram(
    guid: str,
    interface_id: str,
    response_code: str,
    customer_name: str,
    amount: int,
    memo: str,
) -> bytes:
    memo_bytes = memo.encode("euc-kr")
    total_size = 84 + len(memo_bytes)
    buf = bytearray(b" " * total_size)
    buf[0:8] = str(total_size).zfill(8).encode("ascii")
    buf[8:40] = guid.encode("ascii").ljust(32, b" ")[:32]
    buf[40:48] = interface_id.encode("ascii").ljust(8, b" ")[:8]
    buf[48:52] = response_code.encode("ascii").ljust(4, b" ")[:4]
    cname_bytes = customer_name.encode("euc-kr")
    buf[52 : 52 + len(cname_bytes)] = cname_bytes
    buf[72:84] = str(amount).zfill(12).encode("ascii")
    buf[84:] = memo_bytes
    return bytes(buf)


class ColdLoaderSchemaTest(unittest.TestCase):
    def test_parse_and_arrow_conversion_preserves_euckr_bytes(self) -> None:
        guid = "20270102160000001VNCOLD000000001"
        raw = build_fixed_euckr_telegram(
            guid=guid,
            interface_id="CARD_AUT",
            response_code="0000",
            customer_name="최지우",
            amount=240000,
            memo="할부승인완료",
        )
        envelope = {
            "event_time_ms": 1798795763985,
            "ingested_time_ms": 1798795771391,
            "guid": guid,
            "interface_id": "CARD_AUT",
            "response_code": "0000",
            "direction": "INBOUND_RES",
            "channel_id": "724b7675",
            "elapsed_ms": 512,
            "payload_size": len(raw),
            "raw_payload_b64": base64.b64encode(raw).decode("ascii"),
        }

        row = parse_kafka_envelope(json.dumps(envelope).encode("utf-8"))
        self.assertEqual(row["guid"], guid)
        self.assertEqual(row["event_date"], "2027-01-01")
        self.assertEqual(row["raw_payload"], raw)

        arrow_tbl = rows_to_arrow_table([row])
        self.assertEqual(arrow_tbl.num_rows, 1)
        stored_bytes = arrow_tbl["raw_payload"][0].as_py()
        self.assertEqual(stored_bytes, raw)

        self.assertEqual(stored_bytes[0:8].decode("ascii"), str(len(raw)).zfill(8))
        self.assertEqual(slice_euckr_bytes(stored_bytes, CUSTOMER_NAME_OFFSET, CUSTOMER_NAME_LENGTH), "최지우")
        self.assertEqual(slice_amount(stored_bytes), 240000)
        self.assertEqual(slice_euckr_bytes(stored_bytes, MEMO_OFFSET, -1), "할부승인완료")

    def test_large_4mb_telegram_preserves_exact_bytes(self) -> None:
        guid = "20270102165200001OBBIG0000000001"
        memo = "대용량정산내역행_0123456789ABCDEF|" * 100_000
        raw = build_fixed_euckr_telegram(
            guid=guid,
            interface_id="BATCH_TX",
            response_code="0000",
            customer_name="홍길동",
            amount=50_000_000,
            memo=memo,
        )
        self.assertGreater(len(raw), 3_000_000)
        envelope = {
            "event_time_ms": 1798795763985,
            "ingested_time_ms": 1798795771391,
            "guid": guid,
            "interface_id": "BATCH_TX",
            "response_code": "0000",
            "direction": "OUTBOUND_RES",
            "channel_id": "ch-big",
            "elapsed_ms": 210,
            "payload_size": len(raw),
            "raw_payload_b64": base64.b64encode(raw).decode("ascii"),
        }
        row = parse_kafka_envelope(json.dumps(envelope).encode("utf-8"))
        self.assertEqual(row["raw_payload"], raw)
        self.assertEqual(slice_euckr_bytes(row["raw_payload"], CUSTOMER_NAME_OFFSET, CUSTOMER_NAME_LENGTH), "홍길동")
        self.assertEqual(slice_amount(row["raw_payload"]), 50_000_000)


if __name__ == "__main__":
    unittest.main()
