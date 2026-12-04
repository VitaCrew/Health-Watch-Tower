# Super Planet와 Home Assistant, n8n, Supabase, PocketBase, Directus 비교

2026년 12월 3일 · 공식 제품 문서와 Super Planet 작업 트리 기준

## 결론

**Directus가 제품 단위로 가장 가깝다.** 셀프호스팅 SQL 백엔드, 입력 화면, API와 MCP 쓰기, OAuth 동의, 행·필드 권한, 변경 이력, 이벤트 자동화를 함께 제공한다. **Directus + n8n**은 기록·관리 화면과 폭넓은 수집·워크플로를 조합할 수 있어 직접 구축의 비교 기준이 된다. [Directus 개요](https://directus.com/docs/getting-started/overview) · [Directus OAuth](https://directus.com/docs/guides/ai/mcp/oauth) · [n8n MCP](https://docs.n8n.io/connect/connect-to-n8n-mcp-server/)

나머지는 사용자의 출발점에 따라 경쟁한다. **Home Assistant**는 기기·센서부터, **n8n**은 앱 연결·자동화부터, **Supabase**는 PostgreSQL 기반 앱 백엔드부터, **PocketBase**는 단일 실행 파일 기반 소규모 백엔드부터 시작한다. [Home Assistant MCP](https://www.home-assistant.io/integrations/mcp_server/) · [n8n 가이드](https://docs.n8n.io/connect/connect-to-n8n-mcp-server/) · [Supabase 셀프호스팅](https://supabase.com/docs/guides/self-hosting) · [PocketBase 소개](https://pocketbase.io/docs/)

## 기능 비교

| 제품 | 입력과 저장 | MCP와 접근 제어 | 계획·상태·후속 처리 | 도입 판단 |
| --- | --- | --- | --- | --- |
| **Super Planet** | 소스 자격 증명으로 HTTP 이벤트·시계열을 받고, 등록된 스키마와 재시도 키를 적용한다. PostgreSQL/TimescaleDB와 이벤트용 JetStream. | 개인 기록 및 계획 MCP 읽기·쓰기. OIDC 신원, 클라이언트·도메인 동의, OpenFGA 관계. 수집 소스는 주체·도메인·타입에 묶인다. | Timetable에서 반복 계획·실적·응답 창·기간 목표를 다룬다. 기록 리비전, CEL 상태 머신, 유효성·동의를 재확인하는 외부 Workflow 전달이 있다. | GPLv3 셀프호스팅. 서버, OIDC, OpenFGA 설정이 필요하다. [수집 계약](generic-event-ingestion.md) · [권한](data-and-permissions.md) · [런타임](runtime.md) |
| **Home Assistant** | 기기·센서·서비스를 엔티티로 통합하고, 상태 변경과 이벤트를 Recorder에 저장한다. 자동화에 웹훅을 사용할 수 있다. | 공식 MCP의 기기 도구는 노출한 엔티티를 읽고 제어한다. 관리자 전용 도구는 더 넓은 상태·기록 접근과 관리를 수행한다. | 캘린더·할 일과 시간/이벤트 트리거를 제공한다. 여러 사람의 계획과 실제 기록을 연결하고 목표를 계산하는 흐름은 각 엔티티와 자동화에서 구성한다. | 실제 기기 연결, 센서 상태, 제어, 현장 자동화가 중요한 경우 강하다. Recorder의 일반 기록 기본 보존은 10일이며 장기 통계는 별도다. [MCP](https://www.home-assistant.io/integrations/mcp_server/) · [Recorder](https://www.home-assistant.io/integrations/recorder/) · [캘린더](https://www.home-assistant.io/integrations/calendar/) · [할 일](https://www.home-assistant.io/integrations/todo/) |
| **n8n** | 앱 노드·인증된 웹훅으로 입력을 받고, 내장 Data Tables나 외부 DB에서 저장·조회한다. Data Tables에 중복 방지 표식을 저장할 수 있다. | 공식 MCP로 워크플로를 실행하고 구성한다. 인스턴스 MCP는 사용자별 가시성과 워크플로 노출을 적용한다. 같은 사용자가 연결한 클라이언트별로 워크플로를 제한하려면 워크플로 단위 MCP Trigger 등 별도 구성을 비교해야 한다. | 스케줄, 분기, API 호출에 강하다. 계획·실적 스키마, 기간 목표, 데이터 정정 후 재계산과 실행 취소 정책은 직접 설계한다. | 커넥터와 자동화 구성이 빠르다. 무료 셀프호스팅 Community와 Cloud·유료 에디션이 있다. [MCP 범위](https://docs.n8n.io/connect/connect-to-n8n-mcp-server/) · [Data Tables](https://docs.n8n.io/build/work-with-data/data-tables/) · [Webhook](https://docs.n8n.io/integrations/builtin/core-nodes/n8n-nodes-base.webhook/) · [에디션](https://docs.n8n.io/hosting/community-edition-features/) |
| **Supabase** | PostgreSQL과 Data API, Auth, Realtime, DB Webhooks 및 Queues. `pg_jsonschema`로 JSON Schema 검증을 구성할 수 있다. | 앱에서 RLS로 행 접근을 강제한다. 공식 MCP는 개발자 권한으로 프로젝트를 다루며, Supabase는 이를 최종 사용자에게 제공하는 대신 내부 개발에 쓰도록 안내한다. 고객용 MCP와 동의 모델은 별도 구축 대상이다. | SQL, 제약 조건, 트리거, 함수와 큐로 공통 계획·기록 모델을 만들 수 있다. 모델·권한·변경 후 재처리의 의미는 애플리케이션이 정한다. | 개발팀이 Postgres·인증·저장 계층을 직접 조립하기에 강하다. 관리형과 셀프호스팅을 제공한다. [RLS](https://supabase.com/docs/guides/database/postgres/row-level-security) · [MCP](https://supabase.com/docs/guides/ai-tools/mcp) · [JSON Schema](https://supabase.com/docs/guides/database/extensions/pg_jsonschema) · [Queues](https://supabase.com/docs/guides/queues) |
| **PocketBase** | 단일 바이너리, 내장 SQLite, 컬렉션과 관계, REST API, 인증, 실시간 구독, 관리자 UI. | 컬렉션의 작업별 API Rule이 허용 여부와 레코드 필터를 결정한다. 조사한 공식 문서의 기본 기능에서 내장 MCP는 확인되지 않았다. 제품용 MCP를 붙인다면 별도 구현이다. | JavaScript/Go 훅과 스케줄 작업으로 이벤트와 후속 동작을 구현한다. 공통 계획·목표, 기록 리비전과 취소 처리는 그 위에 설계한다. | 적은 운영 구성으로 자체 앱을 올리기 좋다. MIT. 공식 문서는 v1 이전에 완전한 하위 호환을 보장하지 않으며 중요 운영 앱에 대한 권장 범위를 명시한다. [소개](https://pocketbase.io/docs/) · [API Rules](https://pocketbase.io/docs/api-rules-and-filters/) · [이벤트 훅](https://pocketbase.io/docs/js-event-hooks/) · [작업 스케줄](https://pocketbase.io/docs/js-jobs-scheduling/) · [라이선스](https://github.com/pocketbase/pocketbase) |
| **Directus** | 기존 SQL에 Studio, REST·GraphQL·실시간 API를 붙인다. 컬렉션·관계와 필드 검증, 차단형 이벤트 Flow, 아이템 리비전을 제공한다. | 공식 MCP 읽기·쓰기의 권한은 연결한 사용자 계정의 Directus 권한을 따른다. MCP 전용 OAuth 동의가 있고, 컬렉션·행·필드·작업별 정책을 구성할 수 있다. | 이벤트·웹훅·일정 Flows, 수정 이력과 복원. 계획·실적·응답 창·목표·정정 이후 재처리는 컬렉션과 Flows 또는 확장 코드로 설계한다. | 관리 UI, 범용 API, 정책, MCP를 한 번에 얻는 직접 경쟁자다. 관리형·셀프호스팅, MSCL 무료 Core와 조건부 Grant 및 유료 기능이 있다. [제품 개요](https://directus.com/docs/getting-started/overview) · [접근 제어](https://directus.com/docs/guides/auth/access-control) · [MCP 설치](https://directus.com/docs/guides/ai/mcp/installation) · [OAuth](https://directus.com/docs/guides/ai/mcp/oauth) · [가격](https://directus.com/pricing) |

## Directus에서 특히 겹치는 부분

| 비교 질문 | Directus가 제공하는 기능 | Super Planet에서 비교할 동작 |
| --- | --- | --- |
| AI 두 개에 다른 권한을 줄 수 있나 | 사용자 권한을 이어받는 OAuth와 `mcp:access` 스코프. 컬렉션·행·필드·작업 정책으로 접근을 세밀하게 설계한다. 유효 정책이 여러 개면 항목·필드가 합산되는 규칙을 고려해야 한다. [OAuth](https://directus.com/docs/guides/ai/mcp/oauth) · [정책 결합](https://directus.com/docs/guides/auth/access-control) | 같은 개인 기록에서 AI A의 한 도메인 읽기와 AI B의 다른 도메인 쓰기를 각각 동의·철회하고, 외부 관계자에게 부여한 OpenFGA 권한도 함께 검사한다. [권한 모델](data-and-permissions.md) |
| 잘못된 쓰기를 저장 전에 막을 수 있나 | 필드 검증과 차단형 Event Hook Flow로 저장 전에 입력을 검증·변환하고 쓰기를 중단할 수 있다. [접근 제어](https://directus.com/docs/guides/auth/access-control) · [Flow 트리거](https://directus.com/docs/guides/flows/triggers) | 앱·기기·MCP 경로가 등록 데이터 타입과 소스 범위를 따르는지, 재시도 키가 같은 입력을 중복 저장하지 않는지 확인한다. [수집 계약](generic-event-ingestion.md) |
| 정정한 원본과 이미 생성된 결과는 어떻게 연결되나 | 아이템 리비전으로 변경을 보존·복원하고, 데이터 변경을 Flow에서 처리한다. 팀이 목표 집계, 중복 인도, 대기·실행 중 작업의 처리 정책을 데이터 모델과 스크립트로 정한다. [리비전](https://directus.com/docs/guides/content/content-versioning) · [Flows](https://directus.com/docs/guides/flows/) | 정정된 리비전과 연결된 목표·상태를 다시 평가한다. 취소가 필요한 외부 실행은 워커가 중단과 필요한 보상을 수행하고 결과를 회신한다. [상태 머신](generic-state-machines.md) · [Workflow 전달](runtime.md#workflow-delivery) |
| 운영자가 데이터와 앱 화면을 얼마나 빨리 얻나 | Data Studio의 컬렉션 설정·조회·편집 화면과 API를 바로 사용한다. [Directus 개요](https://directus.com/docs/getting-started/overview) | 서버와 MCP를 기준으로 시작한다. 데이터 열람·수정과 소스/동의 운영 화면은 Directus의 강점과 비교할 항목이다. [시작 가이드](../README.md#quick-start) |

Directus의 OAuth 동의와 저장 전 검증은 실제 비교 대상이다. 차이는 **동의가 걸리는 데이터 단위**와 **동의가 철회되거나 기록이 정정됐을 때 이미 연결된 계획·목표·후속 작업을 처리하는 범위**에서 평가해야 한다.

## 같은 흐름으로 비교할 시나리오

공부의 주간 집중 목표와 업무의 반복 점검 계획을 등록한다. 외부 기기가 실제 활동을 두 번 전송한다. 사용자가 활동 시간을 정정하고, 외부 AI의 읽기 동의를 철회한다. 아직 인도하지 않은 후속 작업과 실행 중인 후속 작업을 구분해 결과를 확인한다.

| 비교할 부분 | Directus + n8n에서 필요한 구성 | Super Planet가 정의한 계약 |
| --- | --- | --- |
| 입력과 중복 | n8n 수집·변환, Directus 컬렉션 또는 고유 키, 데이터 필터·권한 | 소스·주체·도메인·타입 바인딩, HTTP 수집과 재시도 키 |
| 계획·실적·목표 | 컬렉션 관계, 반복 생성 방식, 주간 집계와 시간대·응답 창 정의 | Timetable 계획과 실제 기록 연결, 응답 창과 기간 목표 |
| 철회와 정정 | 범위별 권한 설정, 목표 재계산, 후속 실행을 유효하지 않게 만드는 절차 | MCP 동의 검증, 리비전 기반 처리, Workflow 인도·갱신 시 권한과 유효성 검사, 취소 경로 |

**경쟁 기준은 새 도메인을 추가할 때 구현량이 얼마나 줄어드는가다.** Directus + n8n은 관리자 화면과 연결 수에서 강하다. Super Planet는 반복해서 필요한 기록·계획·동의 규칙을 도메인마다 구현하는 수고를 줄일 수 있는지 보여줘야 한다.

이번 비교는 공식 문서와 코드 확인에 기반한다. 제품별 동일 시나리오의 설치 시간, 처리량, 실제 계정 및 기기 동작은 계측하지 않았다.
