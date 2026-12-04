# Super Planet 운영 관리 화면 레퍼런스

2026-12-03 · 공식 문서와 문서에 실린 화면, Super Planet의 현재 작업 트리 기준

## 추천 조합

**운영 홈은 Home Assistant Repairs, 연결 목록과 상세는 Airbyte, AI 접근 관리는 GitHub, 기록 검토는 Directus, 후속 작업 상세는 Temporal을 먼저 본다.** 이벤트 전달 측에는 Stripe와 n8n, 장애 묶음에는 Sentry, 엔지니어 진단에는 Supabase를 보조로 본다.

사용자와 AI 클라이언트는 기존 MCP를 통해 데이터를 조회한다. 사람용 운영 화면은 데이터가 왜 안 보이는지 추적하고, 정정과 권한 변경처럼 담당자가 직접 판단해야 할 일을 처리하는 데 집중한다.

## 제품별로 참조할 화면

| 운영 작업 | 공식 화면에서 확인한 기능 | Super Planet에 가져올 요소 | 공식 자료 |
| --- | --- | --- | --- |
| 대응할 문제 고르기 | **Home Assistant → Settings → System → Repairs**. 대응이 필요한 항목을 표시하고 항목별로 조치 방법을 안내한다. | 첫 화면에 저장 지연·종료 실패·취소 확인 대기 등을 띄운다. 제목은 관측된 증상, 본문은 영향 범위와 마지막으로 확인된 시각, 버튼은 해당 상세 링크로 구성한다. | [Repairs](https://www.home-assistant.io/integrations/repairs/) |
| 외부 소스 상태 확인 | **Airbyte → Connection status → Connection timeline**. 연결별 최신 결과와 과거 이력을 확인하고, 개별 실행으로 들어가 처리 건수·시도 이력을 본다. | 소스 행에서 상태·최근 접수·최근 저장·최근 오류를 보이고, 상세에서 자료 유형과 추적 이력을 확인한다. 외부 푸시 소스의 예정 전송 시각은 근거가 있을 때 표시한다. | [Connection status](https://docs.airbyte.com/platform/cloud/managing-airbyte-cloud/review-connection-status) · [Connection timeline](https://docs.airbyte.com/platform/cloud/managing-airbyte-cloud/review-connection-timeline) |
| 단일 이벤트 확인 | **Stripe → Workbench → Webhooks → Event deliveries**. 개별 전달 상태, HTTP 응답 상태, 제공되는 경우 다음 재시도 시각을 노출한다. | 추적 ID로 접수·브로커 확인·저장·품질 처리·후속 생성 단계를 순서대로 펼친다. HTTP 202를 접수 상태로 표시하고, 저장은 서버에 저장 증거가 있을 때 표시한다. | [Event deliveries](https://docs.stripe.com/webhooks#view-event-deliveries) |
| AI 앱의 접근 범위 확인과 철회 | **GitHub → Settings → Applications → Authorized GitHub Apps / Installed GitHub Apps**. 앱별 개인 인가와 설치 범위가 각 화면에 드러난다. **Microsoft Entra → Enterprise apps → Permissions**는 관리자 동의와 개별 사용자 동의를 구분한다. | 사용자·AI 클라이언트·도메인·읽기/쓰기 범위를 한 행에 둔다. 상세에서 현재 동의, 사용자 관계 및 토큰 권한을 따로 설명한다. 철회 확인에서는 정확히 어느 앱과 도메인에 적용되는지 보여준다. 수집기 연결은 연결 화면에서 관리한다. | [GitHub Authorized Apps](https://docs.github.com/en/apps/using-github-apps/reviewing-and-revoking-authorization-of-github-apps) · [GitHub Installed Apps](https://docs.github.com/en/apps/using-github-apps/reviewing-and-modifying-installed-github-apps) · [Entra Permissions](https://learn.microsoft.com/en-us/entra/identity/enterprise-apps/manage-application-permissions) |
| 기록 정정 검토 | **Directus → Activity Log / Item revisions / Content Versions**. 누가 언제 무엇을 바꿨는지 확인하고, 변경 이력과 버전 비교 화면을 제공한다. | 현재 기록과 제안된 값의 차이, 기준 리비전, 제안자, 원본 소스, 처리 결과를 함께 보여준다. 승인·거절은 기존 정정 심사를 사용한다. 기록을 원래 상태로 돌리는 기능이 필요하면 현재 리비전을 기준으로 다시 정정 심사를 거쳐야 한다. | [Directus Accountability](https://directus.com/docs/guides/auth/accountability) · [Directus Content Versioning](https://directus.com/docs/guides/content/content-versioning) |
| 후속 작업 조사 | **Temporal → Workflows → Execution details**는 실행 상태, 이벤트 이력, 대기 작업을 보여준다. **n8n → Overview → Executions**는 상태·기간·워크플로 필터와 실패 실행 상세를 제공한다. | 후속 요청과 외부 실행 ID를 연결하고, 배정·실행·heartbeat·마감·취소 요청·취소 확인을 시간순으로 표시한다. 보상 조치 결과는 worker가 보고한 경우에 표시한다. | [Temporal Web UI](https://docs.temporal.io/web-ui) · [n8n Executions](https://docs.n8n.io/workflows/executions/all-executions/) |
| 반복 장애 묶기 | **Sentry → Issues → Issue details**. 묶인 문제에서 시각과 발생 건수를 확인하고 개별 사례를 살핀다. | 같은 처리 단계·도메인·소스 또는 유형·원인으로 묶고 원본 근거로 연결한다. 현재 응답 기반의 수는 조회한 페이지 범위로 표기한다. | [Sentry Issue Details](https://docs.sentry.io/product/issues/issue-details/) |
| 서비스 내부 진단 | **Supabase → Studio → Logs**는 기간·서비스·HTTP 상태로 필터링하고 개별 이벤트를 펼친다. **PocketBase → Superusers dashboard**는 작은 자체 설치형 관리자 진입점의 사례다. | 엔지니어 진단 화면에 서비스·시각·요청 ID·오류 필터를 적용한다. PocketBase에서 참고할 범위는 설치 직후 관리자 접근 구조다. | [Supabase Logs in Studio](https://supabase.com/docs/guides/observability/logs) · [PocketBase 관리자 진입점](https://pocketbase.io/docs/) |

## 화면 흐름과 구현 범위

| 화면 | 보여줄 내용 | 현재 코드에서 확인 | 추가로 필요한 것 |
| --- | --- | --- | --- |
| 운영 홈 | 확인이 필요한 사건과 다음 행동 | `/readyz`의 준비 상태 JSON, `get_runtime_reconciliation`, `get_followup_delivery_alerts`의 처리·전달 경보와 페이지 내 사건 묶음 | 운영자 세션과 조회 권한, 사건에서 근거 상세로 가는 링크, 필터 범위 표시. 전체 건수가 필요하면 집계 계약 추가 |
| 연결 | 소스와 허용 유형, 최근 접수·저장, 지연, 실패와 추적 | `get_data_source_overview`는 권한이 있는 사용자와 도메인의 페이지 조회를 지원한다. `get_processing_trace`는 추적 ID가 있는 이벤트의 처리 단계를 조회한다 | 세션에 맞춘 연결·추적 상세 결합. 여러 사용자를 가로지르는 운영 범위나 소스별 이벤트 목록이 필요하면 별도 조회 계약 추가 |
| AI 접근 | 앱별 사용자·도메인·읽기/쓰기 동의와 실제 접근 판정 근거 | MCP 정책이 OIDC 신원, 토큰 범위, 동의, OpenFGA 관계 등을 검사한다. 운영 CLI에 감사 기록이 남는 동의 철회가 있다 | 조회 권한이 제한된 동의 목록과 접근 판정 사유, 행 단위 확인과 결과가 있는 브라우저 경로. 서비스 제어 자격 증명은 서버에 둔다 |
| 기록 검토 | 현재 값과 정정 제안, 기준 리비전, 승인·거절 | `get_data_records`, 시점 기준 `get_data_record_history`, ID로 정정 제안 조회, 등록된 검토 클라이언트로 승인·거절 가능 | 검토 세션, 변경 비교 화면. 담당자에게 쌓인 정정 요청을 보여주려면 권한 범위가 적용된 대기 목록, 전체 리비전 타임라인이 필요하면 전용 조회 계약 추가 |
| 후속 작업 | 배정, 외부 실행, 응답 마감, 취소 요청과 작업자 확인 | 전달 경보, 실행 연결과 heartbeat, worker의 취소 처리 확인이 있다 | 처음에는 경보 상세를 보여준다. 정상 완료를 포함한 실행 탐색과 전체 이력을 제공하려면 조회 계약 추가 |

코드와 문서 근거: [HTTP 진입점](../services/watch-tower-api/src/main.rs#L206) · [운영 조회 계약](watch-tower-runtime-patterns.md#L44) · [수집 상태와 추적](watch-tower-data-flow-patterns.md#L6) · [연결 상태·정정 검토 계약](generic-event-ingestion.md#L224) · [접근 판정](../services/watch-tower-api/src/unified_mcp/tool_policy.rs#L132) · [감사되는 동의 철회](../services/watch-tower-api/src/provision.rs#L1474) · [외부 후속 작업 계약](runtime.md#L37).

## 첫 화면에서 빠르게 풀어야 하는 문제

예시 상황은 **“외부 수집기는 보냈다고 하는데 AI가 오늘 기록을 읽지 못한다.”**

1. **연결**에서 해당 사용자와 도메인을 선택해 소스가 활성 상태인지, 그 자료 유형을 보낼 권한이 있는지 확인한다.
2. **최근 접수·최근 저장**을 비교한다. 이벤트가 접수됐고 저장 근거가 없으면 추적 ID로 처리 위치를 본다. 관측이 없지만 수집 구간 완료 증거가 있다면 그 상태를 구분해서 보여준다. 옛 데이터에 타임스탬프가 없을 수 있으므로 확인 불가와 지연도 구분한다.
3. 저장이 확인되면 **AI 접근**으로 이동해 같은 사용자와 도메인을 해당 앱이 읽을 수 있는지 확인한다. 화면이 처리한 조회의 권한 범위를 표시한다.
4. 예외가 해결되지 않으면 사용자 데이터 본문 없이 오류 분류, 소스 ID, 추적 ID, 확인 시각을 넘긴다. 이벤트 추적 ID가 없는 경우 조회 가능한 범위의 예외부터 확인한다.

### 적용 순서

1. **운영 홈과 연결 상세**. 첫 화면의 경보에서 구체적 소스나 원본 사건 한 건으로 내려간다. 화면에서 선택한 사용자·도메인·기간을 아래 단계에도 이어 간다.
2. **AI 접근 확인과 철회**. 먼저 앱별 조회와 접근 사유를 제공한다. 철회 경로에서는 실행자, 대상 앱, 대상 사용자·도메인, 결과를 감사 기록과 연결한다.
3. **기록 검토와 후속 작업 상세**. 기존 정정 제안과 전달 경보를 사용한다. 대기열 전체, 정상 실행 전체, 일반 로그 탐색은 각 조회 계약과 운영 수요를 확인하면서 추가한다.

상태 이름은 색과 함께 텍스트로 표시한다. 각 상세에는 상태의 근거, 마지막 확인 시각, 다음 행동을 먼저 보여준다. 역할과 데이터 범위는 서버에서 검사한다. 자료 유형에 따라 접수·저장·커버리지 증거의 형식이 다르므로 같은 상태 전이를 모든 소스에 강제할 필요는 없다.

경쟁 제품의 기능 근거는 공식 문서와 공개 화면이다. Super Planet의 기능 근거는 현재 작업 트리의 코드와 문서다. 적용 순서와 화면 구성은 이 자료를 기반으로 한 제안이다. 계정으로 로그인해 동작을 실측하거나 사용자 테스트를 진행한 범위는 없다.
