-- =============================================================================
-- Step 4: Hot 영역 ClickHouse 자동 적재 파이프라인 DDL
--
-- 흐름:
--   Kafka (fep-tx-raw, JSONEachRow + ZSTD)
--     └─> fep_logs.tx_log_kafka_queue (Kafka Engine)
--           └─> fep_logs.tx_log_hot_mv (Materialized View: tryBase64Decode)
--                 └─> fep_logs.tx_log_hot (MergeTree: 순수 EUC-KR 원문 바이트 ZSTD 저장)
--                       └─> fep_logs.v_tx_log_decoded (Schema-on-Read 바이트 오프셋 슬라이싱 뷰)
--
-- 실무 표준 EUC-KR 고정길이 전문 바이트 오프셋 (ClickHouse substring은 1-indexed 바이트 기준):
--   [0..8)   -> substring(raw_payload,  1,  8) : TOTAL_LENGTH (ASCII 8B, 헤더 포함 전체 길이)
--   [8..40)  -> substring(raw_payload,  9, 32) : GUID (ASCII 32B, 날짜·시분초ms 기반)
--   [40..48) -> substring(raw_payload, 41,  8) : INTERFACE_ID (ASCII 8B)
--   [48..52) -> substring(raw_payload, 49,  4) : RESPONSE_CODE (ASCII 4B)
--   [52..72) -> substring(raw_payload, 53, 20) : CUSTOMER_NAME (EUC-KR 20B)
--   [72..84) -> substring(raw_payload, 73, 12) : AMOUNT (ASCII 12B)
--   [84..)   -> substring(raw_payload, 85)     : MEMO (EUC-KR 가변)
-- =============================================================================

CREATE DATABASE IF NOT EXISTS fep_logs;

-- 1. Hot 원본 저장 테이블 (MergeTree)
--    raw_payload는 Base64가 아닌 디코딩된 순수 EUC-KR 바이트 원형을 ZSTD(3)로 보관
CREATE TABLE IF NOT EXISTS fep_logs.tx_log_hot
(
    event_time      DateTime64(3, 'Asia/Seoul') CODEC(Delta, ZSTD(1)),
    ingested_time   DateTime64(3, 'Asia/Seoul') CODEC(Delta, ZSTD(1)),
    guid            String                      CODEC(ZSTD(1)),
    interface_id    LowCardinality(String),
    response_code   LowCardinality(String),
    direction       LowCardinality(String),
    channel_id      LowCardinality(String),
    elapsed_ms      Int32                       CODEC(ZSTD(1)),
    payload_size    UInt32                      CODEC(ZSTD(1)),
    raw_payload     String                      CODEC(ZSTD(3)),

    INDEX idx_guid guid TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (interface_id, response_code, event_time, guid)
TTL toDateTime(event_time) + INTERVAL 7 DAY DELETE
SETTINGS index_granularity = 8192;

-- 2. Kafka 스트리밍 소비 테이블 (별도 커넥터 없이 ClickHouse 내장 Kafka 엔진 사용)
CREATE TABLE IF NOT EXISTS fep_logs.tx_log_kafka_queue
(
    event_time_ms     Int64,
    ingested_time_ms  Int64,
    guid              String,
    interface_id      String,
    response_code     String,
    direction         String,
    channel_id        String,
    elapsed_ms        Int32,
    payload_size      UInt32,
    raw_payload_b64   String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'fep-tx-raw',
    kafka_group_name = 'clickhouse_fep_tx_hot_v1',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_max_block_size = 256,
    kafka_skip_broken_messages = 100;

-- 3. 자동 적재 Materialized View (Base64 -> 순수 EUC-KR 바이트 즉시 복원)
CREATE MATERIALIZED VIEW IF NOT EXISTS fep_logs.tx_log_hot_mv
TO fep_logs.tx_log_hot
AS
SELECT
    fromUnixTimestamp64Milli(event_time_ms, 'Asia/Seoul')    AS event_time,
    fromUnixTimestamp64Milli(ingested_time_ms, 'Asia/Seoul') AS ingested_time,
    guid,
    interface_id,
    response_code,
    direction,
    channel_id,
    elapsed_ms,
    payload_size,
    tryBase64Decode(raw_payload_b64)                         AS raw_payload
FROM fep_logs.tx_log_kafka_queue;

-- 4. Schema-on-Read 조회용 뷰 (디스크 중복 저장 없이 조회 시점에만 EUC-KR 바이트 슬라이싱 -> UTF-8 디코딩)
CREATE OR REPLACE VIEW fep_logs.v_tx_log_decoded
AS
SELECT
    event_time,
    ingested_time,
    guid,
    interface_id,
    response_code,
    direction,
    channel_id,
    elapsed_ms,
    payload_size,
    if(
        length(raw_payload) >= 8,
        substring(raw_payload, 1, 8),
        ''
    ) AS telegram_length,
    if(
        length(raw_payload) >= 84,
        trimRight(convertCharset(substring(raw_payload, 53, 20), 'EUC-KR', 'UTF-8')),
        ''
    ) AS customer_name,
    if(
        length(raw_payload) >= 84,
        substring(raw_payload, 73, 12),
        ''
    ) AS amount_raw,
    if(
        length(raw_payload) >= 84,
        toInt64OrZero(substring(raw_payload, 73, 12)),
        0
    ) AS amount,
    if(
        length(raw_payload) > 84,
        convertCharset(substring(raw_payload, 85), 'EUC-KR', 'UTF-8'),
        ''
    ) AS memo,
    convertCharset(raw_payload, 'EUC-KR', 'UTF-8') AS raw_payload_text,
    hex(substring(raw_payload, 53, 20)) AS customer_name_euckr_hex
FROM fep_logs.tx_log_hot;

-- 5. Cold 영역(SeaweedFS Apache Iceberg Parquet) 온디맨드 직접 조회 뷰
--    ClickHouse 디스크에 데이터를 복제·저장하지 않고, 조회 시점에만 SeaweedFS S3의 ZSTD Parquet을
--    스트리밍으로 읽어 Hot과 동일한 52B 표준전문 EUC-KR 오프셋 슬라이싱을 수행한다. (추가 RAM ~0MB)
CREATE OR REPLACE VIEW fep_logs.v_tx_log_cold_decoded
AS
SELECT
    toTimeZone(event_time, 'Asia/Seoul')    AS event_time,
    event_date,
    toTimeZone(ingested_time, 'Asia/Seoul') AS ingested_time,
    guid,
    interface_id,
    response_code,
    direction,
    channel_id,
    elapsed_ms,
    toUInt32(greatest(payload_size, 0))     AS payload_size,
    if(
        length(raw_payload) >= 8,
        substring(raw_payload, 1, 8),
        ''
    ) AS telegram_length,
    if(
        length(raw_payload) >= 84,
        trimRight(convertCharset(substring(raw_payload, 53, 20), 'EUC-KR', 'UTF-8')),
        ''
    ) AS customer_name,
    if(
        length(raw_payload) >= 84,
        substring(raw_payload, 73, 12),
        ''
    ) AS amount_raw,
    if(
        length(raw_payload) >= 84,
        toInt64OrZero(substring(raw_payload, 73, 12)),
        0
    ) AS amount,
    if(
        length(raw_payload) > 84,
        convertCharset(substring(raw_payload, 85), 'EUC-KR', 'UTF-8'),
        ''
    ) AS memo,
    convertCharset(raw_payload, 'EUC-KR', 'UTF-8') AS raw_payload_text,
    raw_payload
FROM s3(
    'http://seaweedfs:8333/warehouse/fep_cold/tx_log_cold-*/data/event_date=*/*.parquet',
    'fep_admin',
    'fep_admin',
    'Parquet',
    'event_time DateTime64(6, ''UTC''), event_date String, ingested_time DateTime64(6, ''UTC''), guid String, interface_id String, response_code String, direction String, channel_id String, elapsed_ms Int32, payload_size Int32, raw_payload String'
);
