# Step 4 — Hot 영역 ClickHouse DB 구축 및 적용 가이드

별도 커넥터(Kafka Connect / Spark / Flink) 없이 ClickHouse 내장 **`Kafka` 테이블 엔진 + `Materialized View`**로 `fep-tx-raw` 토픽을 실시간 소비해 `MergeTree`에 순수 EUC-KR 바이트 원형으로 자동 적재합니다.

- **리소스 제한**: `cpus: "1.0"`, `memory: 1.5g` (내부 상한 1.2GB, `mark_cache_size=128MB`, `trace_log`/`metric_log`/`query_thread_log` 등 내부 로그 비활성화)
- **포트 충돌 회피**: 호스트 `9000`은 `mock-institution` TCP 서버가 사용하므로 ClickHouse Native 포트는 **`19000:9000`**, HTTP 포트는 **`8123:8123`** 으로 매핑합니다.
- **Kafka 내부 통신**: 홈서버 공통 `compose.yaml` 내부 네트워크의 `kafka:29092`에 직접 연결합니다.

---

## 홈서버 공통 `compose.yaml` 추가 블록

### 1. `services:` 하단에 `clickhouse` 추가

```yaml
  clickhouse:
    image: clickhouse/clickhouse-server:24.8-alpine
    container_name: clickhouse
    depends_on:
      - kafka
    ports:
      - "8123:8123"   # HTTP 인터페이스 (Grafana ClickHouse 플러그인 / curl 조회)
      - "19000:9000"  # Native TCP (호스트 9000은 mock-institution 사용 중이므로 19000 매핑)
    environment:
      CLICKHOUSE_DB: fep_logs
      CLICKHOUSE_USER: fep_admin
      CLICKHOUSE_PASSWORD: fep_admin
      CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT: "1"
    configs:
      - source: clickhouse_lightweight_conf
        target: /etc/clickhouse-server/config.d/homeserver-lightweight.xml
      - source: clickhouse_init_sql
        target: /docker-entrypoint-initdb.d/01_fep_tx_logs.sql
    volumes:
      - clickhouse_data:/var/lib/clickhouse
    ulimits:
      nofile:
        soft: 262144
        hard: 262144
    deploy:
      resources:
        limits:
          cpus: "1.0"
          memory: 1.5g
    restart: unless-stopped
```

### 2. `configs:` 하단에 2개 config 추가

```yaml
  clickhouse_lightweight_conf:
    content: |
      <?xml version="1.0"?>
      <clickhouse>
          <logger>
              <level>warning</level>
              <console>1</console>
          </logger>
          <max_server_memory_usage>1288490188</max_server_memory_usage>
          <max_server_memory_usage_to_ram_ratio>0.8</max_server_memory_usage_to_ram_ratio>
          <mark_cache_size>134217728</mark_cache_size>
          <uncompressed_cache_size>0</uncompressed_cache_size>
          <max_concurrent_queries>20</max_concurrent_queries>
          <background_pool_size>4</background_pool_size>
          <background_schedule_pool_size>4</background_schedule_pool_size>
          <merge_tree>
              <number_of_free_entries_in_pool_to_lower_max_size_of_merge>2</number_of_free_entries_in_pool_to_lower_max_size_of_merge>
              <number_of_free_entries_in_pool_to_execute_mutation>2</number_of_free_entries_in_pool_to_execute_mutation>
              <number_of_free_entries_in_pool_to_execute_optimize_entire_partition>2</number_of_free_entries_in_pool_to_execute_optimize_entire_partition>
          </merge_tree>
          <trace_log remove="1"/>
          <metric_log remove="1"/>
          <asynchronous_metric_log remove="1"/>
          <query_log remove="1"/>
          <query_thread_log remove="1"/>
          <query_views_log remove="1"/>
          <part_log remove="1"/>
          <text_log remove="1"/>
          <opentelemetry_span_log remove="1"/>
          <processors_profile_log remove="1"/>
          <kafka>
              <auto_offset_reset>earliest</auto_offset_reset>
              <message_max_bytes>10485760</message_max_bytes>
              <fetch_message_max_bytes>10485760</fetch_message_max_bytes>
          </kafka>
      </clickhouse>

  clickhouse_init_sql:
    content: |
      CREATE DATABASE IF NOT EXISTS fep_logs;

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
          if(length(raw_payload) >= 8, substring(raw_payload, 1, 8), '') AS telegram_length,
          if(length(raw_payload) >= 84, trimRight(convertCharset(substring(raw_payload, 53, 20), 'EUC-KR', 'UTF-8')), '') AS customer_name,
          if(length(raw_payload) >= 84, substring(raw_payload, 73, 12), '') AS amount_raw,
          if(length(raw_payload) >= 84, toInt64OrZero(substring(raw_payload, 73, 12)), 0) AS amount,
          if(length(raw_payload) > 84, convertCharset(substring(raw_payload, 85), 'EUC-KR', 'UTF-8'), '') AS memo,
          convertCharset(raw_payload, 'EUC-KR', 'UTF-8') AS raw_payload_text,
          hex(substring(raw_payload, 53, 20)) AS customer_name_euckr_hex
      FROM fep_logs.tx_log_hot;
```

### 3. `volumes:` 하단에 볼륨 추가

```yaml
volumes:
  clickhouse_data:
```

---

## 기동 및 EUC-KR 바이트 오프셋 슬라이싱 검증

```bash
# 1. ClickHouse 기동 (기존 fep-tx-raw 메시지까지 earliest부터 자동 적재됨)
docker compose up -d clickhouse

# 2. 검증 스크립트 실행 (또는 curl로 직접 조회)
curl -fsSL https://raw.githubusercontent.com/yung5060/modern-fep/main/scripts/verify-clickhouse-hot.sh -o verify-clickhouse-hot.sh \
  && chmod +x verify-clickhouse-hot.sh
./verify-clickhouse-hot.sh
```
