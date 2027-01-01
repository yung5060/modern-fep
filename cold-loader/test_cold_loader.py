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
    buf = bytearray(b" " * 56)
    buf[0:12] = guid.encode("ascii").ljust(12, b" ")[:12]
    buf[12:20] = interface_id.encode("ascii").ljust(8, b" ")[:8]
    buf[20:24] = response_code.encode("ascii").ljust(4, b" ")[:4]
    cname_bytes = customer_name.encode("euc-kr")
    buf[24 : 24 + len(cname_bytes)] = cname_bytes
    buf[44:56] = str(amount).zfill(12).encode("ascii")
    buf.extend(memo.encode("euc-kr"))
    return bytes(buf)


class ColdLoaderSchemaTest(unittest.TestCase):
    def test_parse_and_arrow_conversion_preserves_euckr_bytes(self) -> None:
        raw = build_fixed_euckr_telegram(
            guid="COLD00000001",
            interface_id="CARD_AUT",
            response_code="0000",
            customer_name="최지우",
            amount=240000,
            memo="할부승인완료",
        )
        envelope = {
            "event_time_ms": 1798795763985,
            "ingested_time_ms": 1798795771391,
            "guid": "COLD00000001",
            "interface_id": "CARD_AUT",
            "response_code": "0000",
            "direction": "INBOUND_RES",
            "channel_id": "724b7675",
            "elapsed_ms": 512,
            "payload_size": len(raw),
            "raw_payload_b64": base64.b64encode(raw).decode("ascii"),
        }

        row = parse_kafka_envelope(json.dumps(envelope).encode("utf-8"))
        self.assertEqual(row["guid"], "COLD00000001")
        self.assertEqual(row["event_date"], "2027-01-01")
        self.assertEqual(row["raw_payload"], raw)

        arrow_tbl = rows_to_arrow_table([row])
        self.assertEqual(arrow_tbl.num_rows, 1)
        stored_bytes = arrow_tbl["raw_payload"][0].as_py()
        self.assertEqual(stored_bytes, raw)

        self.assertEqual(slice_euckr_bytes(stored_bytes, CUSTOMER_NAME_OFFSET, CUSTOMER_NAME_LENGTH), "최지우")
        self.assertEqual(slice_amount(stored_bytes), 240000)
        self.assertEqual(slice_euckr_bytes(stored_bytes, MEMO_OFFSET, -1), "할부승인완료")


if __name__ == "__main__":
    unittest.main()
