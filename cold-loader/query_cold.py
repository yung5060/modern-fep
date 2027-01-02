"""
Step 5 — Cold 영역 Apache Iceberg(Parquet + ZSTD) DuckDB 온디맨드 조회 CLI.

사용 예시 (홈서버 컨테이너 내부 실행 — 별도 호스트 설치 불필요):
  docker exec fep-cold-loader python /app/query_cold.py
  docker exec fep-cold-loader python /app/query_cold.py --interface-id CARD_AUT --response-code 9001
  docker exec fep-cold-loader python /app/query_cold.py --guid VNF5T0000041
"""

from __future__ import annotations

import argparse
import os
import sys

import duckdb
from pyiceberg.catalog import load_catalog

from schema import (
    CUSTOMER_NAME_LENGTH,
    CUSTOMER_NAME_OFFSET,
    MEMO_OFFSET,
    slice_amount,
    slice_euckr_bytes,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="DuckDB on-demand query over SeaweedFS Apache Iceberg cold logs")
    parser.add_argument("--guid", default="", help="특정 거래고유번호(GUID) 필터")
    parser.add_argument("--interface-id", default="", help="특정 인터페이스 ID 필터 (예: CARD_AUT, BANK_TRF)")
    parser.add_argument("--response-code", default="", help="응답코드 필터 (예: 0000, 9001)")
    parser.add_argument("--limit", type=int, default=15, help="최대 출력 행 수 (기본 15)")
    parser.add_argument("--full", action="store_true", help="대용량 전문(3~4MB+)도 절단 없이 전체 출력")
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    rest_uri = os.getenv("ICEBERG_REST_URI", "http://seaweedfs:8181")
    auth_mode = os.getenv("ICEBERG_AUTH_MODE", "sigv4").lower()
    signing_name = os.getenv("ICEBERG_SIGNING_NAME", "s3tables")
    s3_endpoint = os.getenv("S3_ENDPOINT", "http://seaweedfs:8333")
    s3_access = os.getenv("S3_ACCESS_KEY", "fep_admin")
    s3_secret = os.getenv("S3_SECRET_KEY", "fep_admin")
    s3_region = os.getenv("S3_REGION", "us-east-1")
    warehouse = os.getenv("ICEBERG_WAREHOUSE_BUCKET", "warehouse")
    namespace = os.getenv("ICEBERG_NAMESPACE", "fep_cold")
    table_name = os.getenv("ICEBERG_TABLE", "tx_log_cold")

    props = {
        "type": "rest",
        "uri": rest_uri,
        "warehouse": warehouse,
        "s3.endpoint": s3_endpoint,
        "s3.access-key-id": s3_access,
        "s3.secret-access-key": s3_secret,
        "s3.region": s3_region,
        "s3.path-style-access": "true",
    }
    if auth_mode == "sigv4":
        props.update(
            {
                "rest.sigv4-enabled": "true",
                "rest.signing-name": signing_name,
                "rest.signing-region": s3_region,
                "client.access-key-id": s3_access,
                "client.secret-access-key": s3_secret,
                "client.region": s3_region,
            }
        )
    elif auth_mode == "oauth2":
        props["credential"] = f"{s3_access}:{s3_secret}"

    catalog = load_catalog("seaweedfs", **props)

    table = catalog.load_table((namespace, table_name))
    snapshots = list(table.metadata.snapshots)
    data_files = [task.file for task in table.scan().plan_files()]

    print("============================================================")
    print(f" Iceberg Cold Table : {namespace}.{table_name}")
    print(f" REST Catalog URI   : {rest_uri}")
    print(f" Snapshots          : {len(snapshots)}")
    print(f" Parquet Data Files : {len(data_files)}")
    for idx, df in enumerate(data_files[:5], start=1):
        print(f"   [{idx}] {df.file_path} (rows={df.record_count}, size={df.file_size_in_bytes}B)")
    print("============================================================")

    arrow_data = table.scan().to_arrow()
    if arrow_data.num_rows == 0:
        print("적재된 Cold 데이터가 아직 없습니다. (마이크로배치 플러시 주기 대기 후 재실행하세요.)")
        return 0

    con = duckdb.connect(database=":memory:")
    con.register("tx_log_cold", arrow_data)

    print("\n[1] DuckDB 집계 — 인터페이스 / 응답코드별 건수 및 평균 소요시간:")
    summary = con.sql(
        """
        SELECT
            event_date,
            direction,
            interface_id,
            response_code,
            COUNT(*) AS cnt,
            ROUND(AVG(CASE WHEN elapsed_ms >= 0 THEN elapsed_ms END), 1) AS avg_ms
        FROM tx_log_cold
        GROUP BY 1, 2, 3, 4
        ORDER BY event_date DESC, cnt DESC
        """
    )
    summary.show()

    where_clauses = ["1 = 1"]
    params: list[object] = []
    if args.guid:
        where_clauses.append("guid = ?")
        params.append(args.guid)
    if args.interface_id:
        where_clauses.append("interface_id = ?")
        params.append(args.interface_id)
    if args.response_code:
        where_clauses.append("response_code = ?")
        params.append(args.response_code)

    sql = f"""
        SELECT
            strftime(event_time AT TIME ZONE 'Asia/Seoul', '%Y-%m-%d %H:%M:%S.%g') AS event_time_kst,
            direction,
            guid,
            interface_id,
            response_code,
            elapsed_ms,
            payload_size,
            raw_payload
        FROM tx_log_cold
        WHERE {' AND '.join(where_clauses)}
        ORDER BY event_time DESC
        LIMIT ?
    """
    params.append(args.limit)

    print(f"\n[2] DuckDB Schema-on-Read EUC-KR 슬라이싱 조회 (최신 {args.limit}건):")
    con.execute(sql, params)
    rows = con.fetchall()
    header = [
        "event_time_kst",
        "direction",
        "guid",
        "interface_id",
        "response_code",
        "elapsed_ms",
        "payload_size",
        "customer_name",
        "amount",
        "memo",
        "raw_payload_text",
    ]
    print(" | ".join(header))
    print("-" * 120)
    for event_time_kst, direction, guid, interface_id, response_code, elapsed_ms, payload_size, raw_blob in rows:
        raw_bytes = bytes(raw_blob) if raw_blob is not None else b""
        customer_name = slice_euckr_bytes(raw_bytes, CUSTOMER_NAME_OFFSET, CUSTOMER_NAME_LENGTH)
        amount = slice_amount(raw_bytes)
        memo = slice_euckr_bytes(raw_bytes, MEMO_OFFSET, -1)
        raw_text = slice_euckr_bytes(raw_bytes, 0, -1)
        if not args.full:
            if len(memo) > 120:
                memo = f"{memo[:120]}... [truncated]"
            if len(raw_text) > 200:
                raw_text = f"{raw_text[:200]}... [truncated, total={len(raw_bytes)}B]"
        print(
            " | ".join(
                str(v)
                for v in (
                    event_time_kst,
                    direction,
                    guid,
                    interface_id,
                    response_code,
                    elapsed_ms,
                    payload_size,
                    customer_name,
                    amount,
                    memo,
                    raw_text,
                )
            )
        )

    con.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
