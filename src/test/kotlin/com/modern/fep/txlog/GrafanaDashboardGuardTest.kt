package com.modern.fep.txlog

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import tools.jackson.module.kotlin.jsonMapper
import tools.jackson.module.kotlin.kotlinModule
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path

/**
 * Step 6 — Grafana ClickHouse 통합 로그 조회 대시보드, Prometheus 운영 대시보드 보강본,
 * 및 홈서버 공통 Compose 통합본의 JSON/프로비저닝 정합성 가드 테스트.
 */
class GrafanaDashboardGuardTest {

    private val mapper = jsonMapper { addModule(kotlinModule()) }
    private val txLogDashboardPath: Path = Path.of("monitoring", "grafana", "fep-txlog-search-dashboard.json")
    private val coldDashboardPath: Path = Path.of("monitoring", "grafana", "fep-txlog-cold-dashboard.json")
    private val fepDashboardPath: Path = Path.of("monitoring", "grafana", "modern-fep-dashboard.json")
    private val commonComposePath: Path = Path.of("infra", "homeserver", "compose.common.yaml")

    @Test
    fun `ClickHouse 통합 거래 로그 조회 대시보드 JSON이 유효하며 필수 필터 변수와 EUC-KR 디코딩 뷰를 사용한다`() {
        assertTrue(Files.exists(txLogDashboardPath), "Missing $txLogDashboardPath")
        val raw = Files.readString(txLogDashboardPath, StandardCharsets.UTF_8)
        val root = mapper.readTree(raw)

        val panels = root["panels"]
        assertTrue(panels.isArray && panels.size() >= 10, "Expected at least 10 panels/rows in txlog search dashboard")

        // 모든 패널 ID 중복 없음 확인
        val ids = (0 until panels.size()).map { panels[it]["id"].asInt() }
        assertEquals(ids.size, ids.toSet().size, "Dashboard panel IDs must be unique")

        // 필수 상단 필터 변수 확인
        val vars = root["templating"]["list"]
        val varNames = (0 until vars.size()).map { vars[it]["name"].asString() }.toSet()
        assertTrue(varNames.contains("DS_CLICKHOUSE"))
        assertTrue(varNames.contains("interface_id"))
        assertTrue(varNames.contains("response_code"))
        assertTrue(varNames.contains("direction"))
        assertTrue(varNames.contains("guid"))
        assertTrue(varNames.contains("selected_guid"))
        assertTrue(varNames.contains("download_base_url"))

        // Master(GROUP BY guid) -> Detail(selected_guid Data Link) + 대용량 원문 다운로드 링크 확인
        assertTrue(raw.contains("GROUP BY guid"), "Master table must aggregate 1 row per GUID")
        assertTrue(raw.contains("var-selected_guid="), "Master table must drill down into selected_guid via Data Link")
        assertTrue(raw.contains("/api/logs/download?guid="), "Detail table must provide 1-click raw payload download link")

        // Grafana custom allValue는 :sqlstring이 감싸지 않으므로 SQL 리터럴 따옴표("'__ALL__'")가 포함되어야 함
        for (i in 0 until vars.size()) {
            val v = vars[i]
            val name = v["name"].asString()
            if (name in setOf("interface_id", "response_code", "direction")) {
                assertEquals("'__ALL__'", v["allValue"].asString(), "Variable $name must quote allValue for ClickHouse SQL")
            }
        }

        // ClickHouse 공식 플러그인 + Schema-on-Read 뷰 + 전체 원문 평문(2,000자 안전 미리보기) 컬럼 확인
        assertTrue(raw.contains("grafana-clickhouse-datasource"))
        assertTrue(raw.contains("fep_logs.v_tx_log_decoded"))
        assertTrue(raw.contains("raw_payload_text"))
        assertTrue(
            raw.contains("substringUTF8(raw_payload_text, 1, 2000)"),
            "Detail panel must truncate raw_payload_text to 2,000 chars to protect browser on 4MB+ telegrams",
        )
        assertTrue(raw.contains("\$__timeFilter(event_time)"))
    }

    @Test
    fun `기존 Prometheus FEP 운영 대시보드가 유효하며 TxLog 및 Log-Bridge 패널이 포함되어 있다`() {
        assertTrue(Files.exists(fepDashboardPath), "Missing $fepDashboardPath")
        val raw = Files.readString(fepDashboardPath, StandardCharsets.UTF_8)
        val root = mapper.readTree(raw)

        val panels = root["panels"]
        assertTrue(panels.isArray && panels.size() >= 20, "Expected expanded panels in modern-fep-dashboard.json")

        val ids = (0 until panels.size()).map { panels[it]["id"].asInt() }
        assertEquals(ids.size, ids.toSet().size, "Dashboard panel IDs must be unique")

        assertTrue(raw.contains("fep_txlog_events_total"), "Must include fep_txlog_events_total panel")
        assertTrue(raw.contains("fep_txlog_buffer_size"), "Must include fep_txlog_buffer_size panel")
        assertTrue(raw.contains("fep_logbridge_messages_total"), "Must include fep_logbridge_messages_total panel")
    }

    @Test
    fun `홈서버 공통 Compose 통합본이 미사용 DB 비활성화 및 ClickHouse 플러그인·리소스 제한을 준수한다`() {
        assertTrue(Files.exists(commonComposePath), "Missing $commonComposePath")
        val yaml = Files.readString(commonComposePath, StandardCharsets.UTF_8)

        assertTrue(yaml.contains("profiles: [\"disabled\"]"), "postgres and redis must be disabled via profiles")
        assertTrue(yaml.contains("GF_INSTALL_PLUGINS: grafana-clickhouse-datasource"))
        assertTrue(yaml.contains("type: grafana-clickhouse-datasource"))
        assertTrue(yaml.contains("job_name: \"fep-log-bridge\""))
        assertTrue(yaml.contains("cpus: \"1.0\""))
        assertTrue(yaml.contains("memory: 1.5g"))
    }

    @Test
    fun `Cold 영역 온디맨드 조회 대시보드 JSON이 유효하며 자동 새로고침 비활성화 및 tier=cold 다운로드를 제공한다`() {
        assertTrue(Files.exists(coldDashboardPath), "Missing $coldDashboardPath")
        val raw = Files.readString(coldDashboardPath, StandardCharsets.UTF_8)
        val root = mapper.readTree(raw)

        assertEquals("", root["refresh"].asString(), "Cold S3 dashboard must disable auto-refresh for on-demand queries")

        val panels = root["panels"]
        assertTrue(panels.isArray && panels.size() >= 8)
        val ids = (0 until panels.size()).map { panels[it]["id"].asInt() }
        assertEquals(ids.size, ids.toSet().size, "Cold dashboard panel IDs must be unique")

        assertTrue(raw.contains("fep_logs.v_tx_log_cold_decoded"), "Must query ClickHouse Cold S3 view")
        assertTrue(raw.contains("GROUP BY guid"), "Cold Master panel must aggregate by GUID")
        assertTrue(raw.contains("tier=cold"), "Cold Detail download links must pass tier=cold")
        assertTrue(raw.contains("substringUTF8(raw_payload_text, 1, 2000)"), "Cold Detail must cap browser preview to 2000 chars")
    }
}
