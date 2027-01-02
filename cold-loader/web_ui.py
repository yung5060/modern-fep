"""
Cold 영역 독립 경량 웹 조회 서비스 (`cold-ui`, 포트 8092).

설계 원칙:
- Hot 영역(ClickHouse)과 컴퓨트/메모리를 완전히 물리 격리하여 Cold 장기 조회가 실시간 온라인 로그에 영향을 주지 않는다.
- 정식 Apache Iceberg REST Catalog(`seaweedfs:8181`)의 `event_date` 파티션 프루닝과
  Parquet 컬럼 프로젝션(`selected_fields`)으로 Master 목록 조회 시 `raw_payload` 3.5MB+ 대용량 본문을 메모리에 적재하지 않는다.
- DuckDB `SET memory_limit='200MB'` 및 스트리밍 Arrow Batch Reader로 384MB 컨테이너 한도 내에서 OOM 없이 동작한다.
- 일반 전문은 화면에서 마우스 드래그/복사 가능하며, 3~4MB 대용량 전문은 2,000자 안전 미리보기 + UTF-8(.txt) / EUC-KR(.euckr.bin) 스트리밍 다운로드를 제공한다.
"""

from __future__ import annotations

import logging
import os
import re
import threading
import time
from datetime import datetime
from typing import Any, Iterator

import duckdb
import pyarrow as pa
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, StreamingResponse
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo
from pyiceberg.table import Table

from schema import (
    CUSTOMER_NAME_LENGTH,
    CUSTOMER_NAME_OFFSET,
    KST,
    MEMO_OFFSET,
    TOTAL_LENGTH_FIELD_LENGTH,
    TOTAL_LENGTH_OFFSET,
    slice_amount,
    slice_euckr_bytes,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("fep-cold-ui")

GUID_PATTERN = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
DIRECTION_PATTERN = re.compile(r"^[A-Z0-9_]{1,32}$")
MEMORY_LIMIT_PATTERN = re.compile(r"^[0-9]+(MB|GB|MiB|GiB)$")

META_FIELDS = (
    "event_time",
    "event_date",
    "guid",
    "interface_id",
    "response_code",
    "direction",
    "channel_id",
    "elapsed_ms",
    "payload_size",
)

DUCKDB_MEMORY_LIMIT = os.getenv("DUCKDB_MEMORY_LIMIT", "200MB").strip()
if not MEMORY_LIMIT_PATTERN.match(DUCKDB_MEMORY_LIMIT):
    DUCKDB_MEMORY_LIMIT = "200MB"

META_CACHE_TTL_SECONDS = max(1, int(os.getenv("META_CACHE_TTL_SECONDS", "15")))

app = FastAPI(title="Modern FEP Cold Archive Search UI", version="1.1.0")


class _SnapshotMetaCache:
    """
    Iceberg `snapshot_id` 기반 경량 메타데이터 캐시 (원문 `raw_payload` 미포함).

    - 같은 스냅샷에서는 S3 Parquet을 다시 내려받지 않고 캐시된 경량 Arrow 테이블로 DuckDB가 10~30ms 내 응답한다.
    - 새 마이크로배치 스냅샷이 커밋되면 TTL 만료 또는 강제 갱신 시점에 자동으로 1회만 재적재한다.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._last_checked: float = 0.0
        self._snapshot_id: int | None = None
        self._table: Table | None = None
        self._snapshots_count: int = 0
        self._parquet_files_count: int = 0
        self._total_parquet_bytes: int = 0
        self._meta_arrow: pa.Table | None = None
        self._partitions: list[str] = []
        self._interfaces: list[str] = []

    def get_snapshot_state(self, force_refresh: bool = False) -> dict[str, Any]:
        with self._lock:
            now = time.monotonic()
            if (
                not force_refresh
                and self._meta_arrow is not None
                and (now - self._last_checked) < META_CACHE_TTL_SECONDS
            ):
                return self._snapshot_view(cache_hit=True)

            table = _load_cold_table()
            self._last_checked = now
            if table is None:
                self._table = None
                self._snapshot_id = None
                self._meta_arrow = None
                self._snapshots_count = 0
                self._parquet_files_count = 0
                self._total_parquet_bytes = 0
                self._partitions = []
                self._interfaces = []
                return self._snapshot_view(cache_hit=False)

            current_snap = table.current_snapshot()
            current_snap_id = current_snap.snapshot_id if current_snap is not None else -1
            self._table = table
            self._snapshots_count = len(list(table.metadata.snapshots))

            # 스냅샷 ID가 동일하면 S3 Parquet을 다시 읽지 않고 기존 경량 메타 Arrow를 그대로 재사용한다.
            if not force_refresh and self._meta_arrow is not None and self._snapshot_id == current_snap_id:
                return self._snapshot_view(cache_hit=True)

            started = time.monotonic()
            files = [task.file for task in table.scan().plan_files()]
            self._parquet_files_count = len(files)
            self._total_parquet_bytes = sum(f.file_size_in_bytes for f in files)
            meta_arrow = table.scan(selected_fields=META_FIELDS).to_arrow()
            self._meta_arrow = meta_arrow
            self._snapshot_id = current_snap_id

            partitions: list[str] = []
            interfaces: list[str] = []
            if meta_arrow.num_rows > 0:
                con = _open_duckdb()
                try:
                    con.register("meta_tbl", meta_arrow)
                    partitions = [
                        r[0]
                        for r in con.execute("SELECT DISTINCT event_date FROM meta_tbl ORDER BY event_date DESC").fetchall()
                        if r[0]
                    ]
                    interfaces = [
                        r[0]
                        for r in con.execute(
                            "SELECT DISTINCT interface_id FROM meta_tbl WHERE interface_id != '' ORDER BY interface_id"
                        ).fetchall()
                    ]
                finally:
                    con.close()

            self._partitions = partitions
            self._interfaces = interfaces
            elapsed_ms = int((time.monotonic() - started) * 1000)
            logger.info(
                "Refreshed Cold metadata cache (snapshot_id=%s, rows=%d, parquet_files=%d, elapsed_ms=%d)",
                current_snap_id,
                meta_arrow.num_rows,
                self._parquet_files_count,
                elapsed_ms,
            )
            return self._snapshot_view(cache_hit=False)

    def _snapshot_view(self, cache_hit: bool) -> dict[str, Any]:
        return {
            "ready": self._table is not None,
            "table": self._table,
            "snapshot_id": self._snapshot_id,
            "snapshots": self._snapshots_count,
            "parquet_files": self._parquet_files_count,
            "total_parquet_bytes": self._total_parquet_bytes,
            "meta_arrow": self._meta_arrow,
            "partitions": self._partitions,
            "interfaces": self._interfaces,
            "cache_hit": cache_hit,
        }


_META_CACHE = _SnapshotMetaCache()


def _build_catalog() -> Catalog:
    rest_uri = os.getenv("ICEBERG_REST_URI", "http://seaweedfs:8181")
    auth_mode = os.getenv("ICEBERG_AUTH_MODE", "sigv4").lower()
    signing_name = os.getenv("ICEBERG_SIGNING_NAME", "s3tables")
    s3_endpoint = os.getenv("S3_ENDPOINT", "http://seaweedfs:8333")
    s3_access = os.getenv("S3_ACCESS_KEY", "fep_admin")
    s3_secret = os.getenv("S3_SECRET_KEY", "fep_admin")
    s3_region = os.getenv("S3_REGION", "us-east-1")
    warehouse = os.getenv("ICEBERG_WAREHOUSE_BUCKET", "warehouse")

    props: dict[str, str] = {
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

    return load_catalog("seaweedfs", **props)


def _load_cold_table() -> Table | None:
    namespace = os.getenv("ICEBERG_NAMESPACE", "fep_cold")
    table_name = os.getenv("ICEBERG_TABLE", "tx_log_cold")
    try:
        catalog = _build_catalog()
        return catalog.load_table((namespace, table_name))
    except NoSuchTableError:
        return None


def _open_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(database=":memory:")
    con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
    con.execute("SET threads = 2")
    return con


def _fmt_kst(dt: Any) -> str:
    if isinstance(dt, datetime):
        return dt.astimezone(KST).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    return str(dt or "")


@app.get("/health")
def health() -> dict[str, Any]:
    return {"status": "UP", "service": "fep-cold-ui", "duckdb_memory_limit": DUCKDB_MEMORY_LIMIT}


@app.get("/api/cold/meta")
def get_meta(refresh: bool = Query(default=False)) -> dict[str, Any]:
    state = _META_CACHE.get_snapshot_state(force_refresh=refresh)
    if not state["ready"]:
        return {
            "ready": False,
            "snapshots": 0,
            "parquet_files": 0,
            "total_parquet_bytes": 0,
            "partitions": [],
            "interfaces": [],
            "duckdb_memory_limit": DUCKDB_MEMORY_LIMIT,
            "cache_hit": False,
        }

    return {
        "ready": True,
        "table": f"{os.getenv('ICEBERG_NAMESPACE', 'fep_cold')}.{os.getenv('ICEBERG_TABLE', 'tx_log_cold')}",
        "snapshots": state["snapshots"],
        "parquet_files": state["parquet_files"],
        "total_parquet_bytes": state["total_parquet_bytes"],
        "partitions": state["partitions"],
        "interfaces": state["interfaces"],
        "duckdb_memory_limit": DUCKDB_MEMORY_LIMIT,
        "cache_hit": state["cache_hit"],
    }


@app.get("/api/cold/search")
def search_master(
    date_from: str = Query(default=""),
    date_to: str = Query(default=""),
    interface_id: str = Query(default=""),
    response_code: str = Query(default=""),
    direction: str = Query(default=""),
    guid: str = Query(default=""),
    limit: int = Query(default=100, ge=1, le=300),
    refresh: bool = Query(default=False),
) -> dict[str, Any]:
    clean_from = date_from.strip()
    clean_to = date_to.strip()
    if clean_from and not DATE_PATTERN.match(clean_from):
        raise HTTPException(status_code=400, detail="Invalid date_from (expected YYYY-MM-DD).")
    if clean_to and not DATE_PATTERN.match(clean_to):
        raise HTTPException(status_code=400, detail="Invalid date_to (expected YYYY-MM-DD).")

    state = _META_CACHE.get_snapshot_state(force_refresh=refresh)
    arrow_meta = state["meta_arrow"]
    if not state["ready"] or arrow_meta is None or arrow_meta.num_rows == 0:
        return {
            "kpi": {"total_logs": 0, "total_tx": 0, "archived_days": 0, "max_bytes": 0},
            "rows": [],
            "cache_hit": state["cache_hit"],
        }

    where_parts = ["1 = 1"]
    params: list[Any] = []
    if clean_from:
        where_parts.append("event_date >= ?")
        params.append(clean_from)
    if clean_to:
        where_parts.append("event_date <= ?")
        params.append(clean_to)
    if interface_id.strip():
        where_parts.append("interface_id = ?")
        params.append(interface_id.strip())
    if direction.strip():
        where_parts.append("direction = ?")
        params.append(direction.strip().upper())
    if guid.strip():
        where_parts.append("LOWER(guid) LIKE '%' || LOWER(?) || '%'")
        params.append(guid.strip())

    where_sql = " AND ".join(where_parts)
    having_sql = ""
    having_params: list[Any] = []
    if response_code.strip():
        having_sql = "HAVING final_response_code = ?"
        having_params.append(response_code.strip())

    con = _open_duckdb()
    try:
        con.register("cold_meta", arrow_meta)

        kpi_row = con.execute(
            f"""
            SELECT
                COUNT(*) AS total_logs,
                COUNT(DISTINCT guid) AS total_tx,
                COUNT(DISTINCT event_date) AS archived_days,
                COALESCE(MAX(payload_size), 0) AS max_bytes
            FROM cold_meta
            WHERE {where_sql}
            """,
            params,
        ).fetchone()

        master_rows = con.execute(
            f"""
            SELECT
                strftime(MIN(event_time) AT TIME ZONE 'Asia/Seoul', '%Y-%m-%d %H:%M:%S.%g') AS tx_time,
                MIN(event_date) AS tx_date,
                guid,
                CASE WHEN SUM(CASE WHEN STARTS_WITH(direction, 'OUTBOUND') THEN 1 ELSE 0 END) > 0
                     THEN 'OUTBOUND' ELSE 'INBOUND' END AS tx_type,
                COALESCE(MAX(CASE WHEN interface_id != '' THEN interface_id END), '') AS iface_id,
                CASE
                    WHEN SUM(CASE WHEN ENDS_WITH(direction, '_RES') THEN 1 ELSE 0 END) > 0
                    THEN COALESCE(MAX(CASE WHEN ENDS_WITH(direction, '_RES') THEN response_code END), '')
                    ELSE 'NO_RES'
                END AS final_response_code,
                COALESCE(MAX(CASE WHEN elapsed_ms >= 0 THEN elapsed_ms END), -1) AS duration_ms,
                COALESCE(MAX(payload_size), 0) AS max_bytes,
                COUNT(*) AS log_count
            FROM cold_meta
            WHERE {where_sql}
            GROUP BY guid
            {having_sql}
            ORDER BY MIN(event_time) DESC
            LIMIT ?
            """,
            [*params, *having_params, limit],
        ).fetchall()
    finally:
        con.close()

    items = [
        {
            "tx_time": _fmt_kst(tx_time),
            "tx_date": tx_date,
            "guid": g,
            "tx_type": tx_type,
            "interface_id": iface_id,
            "final_response_code": final_res,
            "duration_ms": int(duration_ms),
            "max_bytes": int(max_bytes),
            "log_count": int(log_count),
        }
        for tx_time, tx_date, g, tx_type, iface_id, final_res, duration_ms, max_bytes, log_count in master_rows
    ]

    return {
        "kpi": {
            "total_logs": int(kpi_row[0]) if kpi_row else 0,
            "total_tx": int(kpi_row[1]) if kpi_row else 0,
            "archived_days": int(kpi_row[2]) if kpi_row else 0,
            "max_bytes": int(kpi_row[3]) if kpi_row else 0,
        },
        "rows": items,
        "cache_hit": state["cache_hit"],
    }


@app.get("/api/cold/detail/{guid}")
def get_detail(
    guid: str,
    event_date: str = Query(default=""),
) -> dict[str, Any]:
    clean_guid = guid.strip()
    if not GUID_PATTERN.match(clean_guid):
        raise HTTPException(status_code=400, detail="Invalid guid.")

    state = _META_CACHE.get_snapshot_state(force_refresh=False)
    table = state["table"]
    if table is None:
        return {"guid": clean_guid, "rows": []}

    row_filter: Any = EqualTo("guid", clean_guid)
    if event_date.strip():
        if not DATE_PATTERN.match(event_date.strip()):
            raise HTTPException(status_code=400, detail="Invalid event_date.")
        row_filter = And(EqualTo("event_date", event_date.strip()), row_filter)

    reader = table.scan(row_filter=row_filter).to_arrow_batch_reader()
    details: list[dict[str, Any]] = []
    for batch in reader:
        py_rows = batch.to_pylist()
        for r in py_rows:
            raw_bytes = bytes(r["raw_payload"]) if r.get("raw_payload") else b""
            full_memo = slice_euckr_bytes(raw_bytes, MEMO_OFFSET, -1) if len(raw_bytes) <= 4096 else slice_euckr_bytes(raw_bytes[:2048], MEMO_OFFSET, -1)
            memo_truncated = len(raw_bytes) > 4096 or len(full_memo) > 500
            memo_preview = f"{full_memo[:500]}... [truncated]" if memo_truncated else full_memo

            preview_slice = raw_bytes[:4096]
            raw_text_preview = slice_euckr_bytes(preview_slice, 0, -1)
            raw_truncated = len(raw_bytes) > 4096 or len(raw_text_preview) > 2000
            if raw_truncated:
                raw_text_preview = f"{raw_text_preview[:2000]}... [truncated, total={len(raw_bytes):,}B — 다운로드 버튼으로 전체 원문 확인]"

            tg_len = ""
            if len(raw_bytes) >= TOTAL_LENGTH_FIELD_LENGTH:
                tg_len = raw_bytes[TOTAL_LENGTH_OFFSET : TOTAL_LENGTH_OFFSET + TOTAL_LENGTH_FIELD_LENGTH].decode(
                    "ascii", errors="ignore"
                )

            direction = str(r.get("direction") or "")
            event_time = r.get("event_time")
            details.append(
                {
                    "_sort_dir": 0 if direction.endswith("_REQ") else 1,
                    "_sort_ts": event_time.timestamp() if isinstance(event_time, datetime) else 0.0,
                    "event_time": _fmt_kst(event_time),
                    "event_date": str(r.get("event_date") or ""),
                    "direction": direction,
                    "guid": str(r.get("guid") or ""),
                    "interface_id": str(r.get("interface_id") or ""),
                    "response_code": str(r.get("response_code") or ""),
                    "elapsed_ms": int(r.get("elapsed_ms", -1)),
                    "payload_size": int(r.get("payload_size", len(raw_bytes))),
                    "telegram_length": tg_len,
                    "channel_id": str(r.get("channel_id") or ""),
                    "customer_name": slice_euckr_bytes(raw_bytes[:256], CUSTOMER_NAME_OFFSET, CUSTOMER_NAME_LENGTH),
                    "amount": slice_amount(raw_bytes[:256]),
                    "memo": memo_preview,
                    "raw_payload_text": raw_text_preview,
                    "truncated": raw_truncated,
                }
            )

    details.sort(key=lambda item: (item["_sort_dir"], item["_sort_ts"]))
    for item in details:
        item.pop("_sort_dir", None)
        item.pop("_sort_ts", None)

    return {"guid": clean_guid, "rows": details}


@app.get("/api/cold/download")
def download_cold_payload(
    guid: str = Query(...),
    direction: str = Query(default=""),
    encoding: str = Query(default="utf8"),
    event_date: str = Query(default=""),
):
    clean_guid = guid.strip()
    clean_dir = direction.strip().upper()
    clean_enc = encoding.strip().lower()
    clean_date = event_date.strip()

    if not GUID_PATTERN.match(clean_guid):
        raise HTTPException(status_code=400, detail="Invalid guid.")
    if clean_dir and not DIRECTION_PATTERN.match(clean_dir):
        raise HTTPException(status_code=400, detail="Invalid direction.")
    if clean_enc not in ("utf8", "euckr"):
        raise HTTPException(status_code=400, detail="encoding must be 'utf8' or 'euckr'.")
    if clean_date and not DATE_PATTERN.match(clean_date):
        raise HTTPException(status_code=400, detail="Invalid event_date.")

    state = _META_CACHE.get_snapshot_state(force_refresh=False)
    table = state["table"]
    if table is None:
        raise HTTPException(status_code=404, detail="Cold table not initialized.")

    row_filter: Any = EqualTo("guid", clean_guid)
    if clean_date:
        row_filter = And(EqualTo("event_date", clean_date), row_filter)
    if clean_dir:
        row_filter = And(EqualTo("direction", clean_dir), row_filter)

    reader = table.scan(
        row_filter=row_filter,
        selected_fields=("event_time", "raw_payload"),
    ).to_arrow_batch_reader()

    best_ts = -1.0
    best_bytes: bytes | None = None
    for batch in reader:
        col_time = batch.column("event_time").to_pylist()
        col_raw = batch.column("raw_payload")
        for idx, dt in enumerate(col_time):
            ts = dt.timestamp() if isinstance(dt, datetime) else 0.0
            if ts >= best_ts:
                best_ts = ts
                val = col_raw[idx].as_py()
                best_bytes = bytes(val) if val is not None else b""

    if best_bytes is None:
        raise HTTPException(status_code=404, detail=f"Cold log not found for guid={clean_guid}")

    suffix = f"_{clean_dir}" if clean_dir else ""
    if clean_enc == "euckr":
        filename = f"{clean_guid}{suffix}.euckr.bin"
        media_type = "application/octet-stream"
        out_bytes = best_bytes
    else:
        filename = f"{clean_guid}{suffix}.txt"
        media_type = "text/plain; charset=utf-8"
        out_bytes = best_bytes.decode("euc-kr", errors="replace").encode("utf-8")

    def chunk_iter(data: bytes, chunk_size: int = 65536) -> Iterator[bytes]:
        for offset in range(0, len(data), chunk_size):
            yield data[offset : offset + chunk_size]

    return StreamingResponse(
        chunk_iter(out_bytes),
        media_type=media_type,
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


HTML_PAGE = """<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Modern FEP - Cold 장기 거래 로그 조회 (Apache Iceberg)</title>
<style>
  :root {
    --bg: #111217; --panel: #181b1f; --border: #2c3235; --text: #d8d9da;
    --muted: #8e9299; --accent: #3274d9; --green: #37872d; --orange: #e07b18;
    --red: #c4162a; --blue: #1f60c4; --row-hover: #22262c; --row-sel: #1d2d44;
  }
  * { box-sizing: border-box; }
  body { margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "Malgun Gothic", sans-serif; background: var(--bg); color: var(--text); font-size: 13px; }
  header { display: flex; justify-content: space-between; align-items: center; padding: 12px 20px; background: var(--panel); border-bottom: 1px solid var(--border); flex-wrap: wrap; gap: 10px; }
  header h1 { margin: 0; font-size: 16px; font-weight: 600; color: #fff; }
  .meta-pill { font-size: 12px; color: var(--muted); background: #202328; padding: 4px 10px; border-radius: 12px; border: 1px solid var(--border); }
  main { padding: 14px 20px 30px; max-width: 1800px; margin: 0 auto; }
  .filters { display: flex; flex-wrap: wrap; gap: 10px; align-items: end; background: var(--panel); padding: 12px 14px; border: 1px solid var(--border); border-radius: 6px; margin-bottom: 14px; }
  .field { display: flex; flex-direction: column; gap: 4px; }
  .field label { font-size: 11px; color: var(--muted); }
  input, select { background: #111217; color: var(--text); border: 1px solid var(--border); border-radius: 4px; padding: 6px 8px; font-size: 13px; }
  input[type="text"] { min-width: 220px; }
  button { cursor: pointer; background: var(--accent); color: #fff; border: none; border-radius: 4px; padding: 7px 14px; font-size: 13px; font-weight: 500; }
  button:hover { filter: brightness(1.1); }
  button.secondary { background: #2b3036; border: 1px solid var(--border); color: var(--text); padding: 4px 9px; font-size: 12px; }
  button.secondary:hover { background: #363c44; }
  .kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px; margin-bottom: 14px; }
  .kpi { background: var(--panel); border: 1px solid var(--border); border-radius: 6px; padding: 12px 14px; }
  .kpi .label { font-size: 11px; color: var(--muted); margin-bottom: 4px; }
  .kpi .val { font-size: 22px; font-weight: 700; color: #fff; }
  .card { background: var(--panel); border: 1px solid var(--border); border-radius: 6px; margin-bottom: 14px; overflow: hidden; }
  .card-title { padding: 10px 14px; font-weight: 600; border-bottom: 1px solid var(--border); display: flex; justify-content: space-between; align-items: center; }
  .table-wrap { overflow-x: auto; max-height: 410px; overflow-y: auto; }
  table { width: 100%; border-collapse: collapse; white-space: nowrap; }
  th, td { padding: 7px 10px; border-bottom: 1px solid var(--border); text-align: left; }
  th { position: sticky; top: 0; background: #202328; color: var(--muted); font-weight: 600; font-size: 12px; z-index: 1; }
  tbody tr { cursor: pointer; }
  tbody tr:hover { background: var(--row-hover); }
  tbody tr.selected { background: var(--row-sel); }
  .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 12px; }
  .badge { display: inline-block; padding: 2px 7px; border-radius: 4px; font-size: 11px; font-weight: 600; color: #fff; }
  .b-ok { background: var(--green); } .b-dec { background: var(--orange); } .b-err { background: var(--red); } .b-req { background: var(--blue); }
  .detail-item { border-bottom: 1px solid var(--border); padding: 12px 14px; }
  .detail-item:last-child { border-bottom: none; }
  .detail-head { display: flex; flex-wrap: wrap; gap: 10px; align-items: center; justify-content: space-between; margin-bottom: 8px; }
  .detail-meta { display: flex; flex-wrap: wrap; gap: 12px; align-items: center; font-size: 12px; color: var(--muted); }
  .detail-meta strong { color: var(--text); }
  .detail-actions { display: flex; gap: 6px; flex-wrap: wrap; }
  .raw-box { background: #0d0e12; border: 1px solid var(--border); border-radius: 4px; padding: 9px 10px; font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 12px; white-space: pre-wrap; word-break: break-all; max-height: 220px; overflow-y: auto; user-select: text; color: #e6edf3; }
  .status { font-size: 12px; color: var(--muted); }
  .empty { padding: 24px; text-align: center; color: var(--muted); }
</style>
</head>
<body>
<header>
  <h1>Modern FEP — Cold 장기 거래 로그 조회 (Apache Iceberg / DuckDB)</h1>
  <div id="metaPill" class="meta-pill">Iceberg 메타데이터 불러오는 중...</div>
</header>
<main>
  <form id="searchForm" class="filters">
    <div class="field"><label>시작일 (event_date)</label><input type="date" id="dateFrom" /></div>
    <div class="field"><label>종료일 (event_date)</label><input type="date" id="dateTo" /></div>
    <div class="field"><label>인터페이스ID</label><select id="iface"><option value="">전체</option></select></div>
    <div class="field"><label>응답코드</label>
      <select id="resCode">
        <option value="">전체</option><option value="0000">0000 (정상)</option>
        <option value="9001">9001 (거절)</option><option value="9999">9999 (타임아웃)</option><option value="NO_RES">NO_RES (무응답)</option>
      </select>
    </div>
    <div class="field"><label>방향</label>
      <select id="direction">
        <option value="">전체</option><option value="OUTBOUND_REQ">OUTBOUND_REQ</option><option value="OUTBOUND_RES">OUTBOUND_RES</option>
        <option value="INBOUND_REQ">INBOUND_REQ</option><option value="INBOUND_RES">INBOUND_RES</option>
      </select>
    </div>
    <div class="field"><label>GUID 검색</label><input type="text" id="guid" placeholder="부분 일치 검색" /></div>
    <div class="field"><label>최대 건수</label>
      <select id="limit"><option value="50">50</option><option value="100" selected>100</option><option value="200">200</option></select>
    </div>
    <button type="submit" id="btnSearch">조회</button>
    <button type="button" id="btnRefresh" class="secondary">최신 스냅샷 갱신</button>
    <span id="statusMsg" class="status"></span>
  </form>

  <div class="kpis">
    <div class="kpi"><div class="label">조회 구간 총 로그 건수</div><div class="val" id="kLogs">-</div></div>
    <div class="kpi"><div class="label">조회 구간 총 거래 건수 (GUID)</div><div class="val" id="kTx">-</div></div>
    <div class="kpi"><div class="label">보관 일수 (event_date 파티션)</div><div class="val" id="kDays">-</div></div>
    <div class="kpi"><div class="label">최대 전문 크기</div><div class="val" id="kMax">-</div></div>
  </div>

  <div class="card">
    <div class="card-title">
      <span>[Cold Master] GUID별 거래 목록 (행 클릭 시 하단 REQ → RES 상세 표시)</span>
      <span id="masterCount" class="status"></span>
    </div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>거래시각 (KST)</th><th>일자</th><th>GUID</th><th>구분</th><th>인터페이스</th>
            <th>최종응답</th><th>소요시간</th><th>최대크기</th><th>건수</th>
          </tr>
        </thead>
        <tbody id="masterBody"><tr><td colspan="9" class="empty">조회 중...</td></tr></tbody>
      </table>
    </div>
  </div>

  <div class="card">
    <div class="card-title">
      <span id="detailTitle">[Cold Detail] 선택 거래 상세 전문 (REQ → RES)</span>
      <span class="status">일반 전문은 아래 박스에서 마우스 드래그/복사 가능 · 대용량 전문은 다운로드 버튼 이용</span>
    </div>
    <div id="detailBody"><div class="empty">위 Master 목록에서 거래 행을 클릭하세요.</div></div>
  </div>
</main>

<script>
const $ = (id) => document.getElementById(id);
const fmtNum = (n) => Number(n || 0).toLocaleString("ko-KR");
const fmtBytes = (b) => {
  b = Number(b || 0);
  if (b >= 1048576) return (b / 1048576).toFixed(2) + " MB";
  if (b >= 1024) return (b / 1024).toFixed(1) + " KB";
  return b + " B";
};
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;" }[c]));
const badgeHtml = (code) => {
  if (code === "0000") return `<span class="badge b-ok">0000 (정상)</span>`;
  if (code === "9001") return `<span class="badge b-dec">9001 (거절)</span>`;
  if (code === "REQ") return `<span class="badge b-req">REQ</span>`;
  return `<span class="badge b-err">${esc(code)}</span>`;
};

async function loadMeta(forceRefresh = false) {
  try {
    const res = await fetch("/api/cold/meta" + (forceRefresh ? "?refresh=true" : ""));
    const m = await res.json();
    if (!m.ready) {
      $("metaPill").textContent = "Cold Iceberg 테이블 미생성 (첫 마이크로배치 대기 중)";
      return;
    }
    $("metaPill").textContent = `${m.table} · Snapshots: ${m.snapshots} · Parquet: ${m.parquet_files}개 (${fmtBytes(m.total_parquet_bytes)}) · DuckDB 한도: ${m.duckdb_memory_limit}`;
    const sel = $("iface");
    const prevVal = sel.value;
    sel.innerHTML = `<option value="">전체</option>`;
    for (const ifId of m.interfaces || []) {
      const opt = document.createElement("option");
      opt.value = ifId; opt.textContent = ifId;
      sel.appendChild(opt);
    }
    sel.value = prevVal;
    if (!forceRefresh && m.partitions && m.partitions.length > 0 && !$("dateTo").value) {
      $("dateTo").value = m.partitions[0];
      $("dateFrom").value = m.partitions[Math.min(m.partitions.length - 1, 6)];
    }
  } catch (e) {
    $("metaPill").textContent = "메타데이터 조회 실패: " + e.message;
  }
}

async function runSearch(e, forceRefresh = false) {
  if (e) e.preventDefault();
  $("statusMsg").textContent = forceRefresh ? "Iceberg 최신 스냅샷 갱신 중..." : "DuckDB 조회 중...";
  $("btnSearch").disabled = true;
  $("btnRefresh").disabled = true;
  const qs = new URLSearchParams({
    date_from: $("dateFrom").value,
    date_to: $("dateTo").value,
    interface_id: $("iface").value,
    response_code: $("resCode").value,
    direction: $("direction").value,
    guid: $("guid").value.trim(),
    limit: $("limit").value,
    refresh: forceRefresh ? "true" : "false",
  });
  try {
    const t0 = performance.now();
    const res = await fetch("/api/cold/search?" + qs.toString());
    if (!res.ok) throw new Error(await res.text());
    const data = await res.json();
    const ms = Math.round(performance.now() - t0);
    $("kLogs").textContent = fmtNum(data.kpi.total_logs);
    $("kTx").textContent = fmtNum(data.kpi.total_tx);
    $("kDays").textContent = fmtNum(data.kpi.archived_days);
    $("kMax").textContent = fmtBytes(data.kpi.max_bytes);
    $("masterCount").textContent = `${data.rows.length}건 표시 (${ms}ms${data.cache_hit ? ", 캐시 적중" : ", S3 스캔"})`;
    $("statusMsg").textContent = `조회 완료 (${ms}ms)`;

    const tbody = $("masterBody");
    if (!data.rows.length) {
      tbody.innerHTML = `<tr><td colspan="9" class="empty">조건에 맞는 Cold 거래 로그가 없습니다.</td></tr>`;
      $("detailBody").innerHTML = `<div class="empty">표시할 상세 로그가 없습니다.</div>`;
      return;
    }
    tbody.innerHTML = data.rows.map((r, i) => `
      <tr data-guid="${esc(r.guid)}" data-date="${esc(r.tx_date)}" class="${i === 0 ? "selected" : ""}">
        <td class="mono">${esc(r.tx_time)}</td>
        <td class="mono">${esc(r.tx_date)}</td>
        <td class="mono">${esc(r.guid)}</td>
        <td>${esc(r.tx_type)}</td>
        <td class="mono">${esc(r.interface_id)}</td>
        <td>${badgeHtml(r.final_response_code)}</td>
        <td class="mono">${r.duration_ms >= 0 ? r.duration_ms + " ms" : "-"}</td>
        <td class="mono">${fmtBytes(r.max_bytes)}</td>
        <td class="mono">${r.log_count}</td>
      </tr>
    `).join("");

    tbody.querySelectorAll("tr").forEach((tr) => {
      tr.addEventListener("click", () => {
        tbody.querySelectorAll("tr.selected").forEach((el) => el.classList.remove("selected"));
        tr.classList.add("selected");
        loadDetail(tr.dataset.guid, tr.dataset.date);
      });
    });
    loadDetail(data.rows[0].guid, data.rows[0].tx_date);
  } catch (err) {
    $("statusMsg").textContent = "오류: " + err.message;
  } finally {
    $("btnSearch").disabled = false;
    $("btnRefresh").disabled = false;
  }
}

async function loadDetail(guid, eventDate) {
  $("detailTitle").textContent = `[Cold Detail] 선택 거래 상세 전문 (REQ → RES) — ${guid}`;
  $("detailBody").innerHTML = `<div class="empty">상세 전문 로딩 중...</div>`;
  try {
    const qs = new URLSearchParams({ event_date: eventDate || "" });
    const res = await fetch(`/api/cold/detail/${encodeURIComponent(guid)}?` + qs.toString());
    if (!res.ok) throw new Error(await res.text());
    const data = await res.json();
    if (!data.rows.length) {
      $("detailBody").innerHTML = `<div class="empty">상세 로그가 없습니다.</div>`;
      return;
    }
    $("detailBody").innerHTML = data.rows.map((r, idx) => {
      const dlUtf8 = `/api/cold/download?guid=${encodeURIComponent(r.guid)}&direction=${encodeURIComponent(r.direction)}&encoding=utf8&event_date=${encodeURIComponent(r.event_date)}`;
      const dlEuckr = `/api/cold/download?guid=${encodeURIComponent(r.guid)}&direction=${encodeURIComponent(r.direction)}&encoding=euckr&event_date=${encodeURIComponent(r.event_date)}`;
      return `
        <div class="detail-item">
          <div class="detail-head">
            <div class="detail-meta">
              ${badgeHtml(r.response_code)}
              <strong>${esc(r.direction)}</strong>
              <span class="mono">${esc(r.event_time)}</span>
              <span>IF: <strong>${esc(r.interface_id)}</strong></span>
              <span>고객명: <strong>${esc(r.customer_name)}</strong></span>
              <span>금액: <strong>₩${fmtNum(r.amount)}</strong></span>
              <span>소요: <strong>${r.elapsed_ms >= 0 ? r.elapsed_ms + " ms" : "-"}</strong></span>
              <span>크기: <strong>${fmtBytes(r.payload_size)}</strong> (헤더=${esc(r.telegram_length)})</span>
            </div>
            <div class="detail-actions">
              <button type="button" class="secondary" onclick="copyPreview(${idx})">미리보기 복사</button>
              <a href="${dlUtf8}" download><button type="button" class="secondary">UTF-8 (.txt) 다운로드</button></a>
              <a href="${dlEuckr}" download><button type="button" class="secondary">EUC-KR (.bin) 다운로드</button></a>
            </div>
          </div>
          <div id="raw-${idx}" class="raw-box">${esc(r.raw_payload_text)}</div>
        </div>
      `;
    }).join("");
  } catch (err) {
    $("detailBody").innerHTML = `<div class="empty">상세 조회 실패: ${esc(err.message)}</div>`;
  }
}

window.copyPreview = async (idx) => {
  const el = $("raw-" + idx);
  if (!el) return;
  try {
    await navigator.clipboard.writeText(el.textContent);
    $("statusMsg").textContent = "미리보기 원문을 클립보드에 복사했습니다.";
  } catch {
    const range = document.createRange();
    range.selectNodeContents(el);
    const sel = window.getSelection();
    sel.removeAllRanges();
    sel.addRange(range);
  }
};

$("searchForm").addEventListener("submit", (e) => runSearch(e, false));
$("btnRefresh").addEventListener("click", () => loadMeta(true).then(() => runSearch(null, false)));
loadMeta().then(() => runSearch(null, false));
</script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def index() -> HTMLResponse:
    return HTMLResponse(content=HTML_PAGE)
