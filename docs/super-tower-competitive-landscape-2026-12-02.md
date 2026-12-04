# Super Planet 경쟁사 조사 · 널리 쓰이는 범용 도구

2026년 12월 3일 · 공식 제품 문서와 Super Planet 작업 트리 기준

## 범위와 결론

n8n과 Notion을 기준으로 익숙한 범용 도구 7개를 골랐다. 사용자가 공부·업무·생활 등 여러 분야의 기록과 흐름을 직접 구성할 수 있는 제품만 비교했다. 건강, 운동, 의료, 특정 기기나 산업을 주력으로 하는 제품은 제외했다.

- **n8n은 셀프호스팅 수집·자동화의 가장 가까운 경쟁자다.** 이미 여러 서비스를 연결해 운영하는 사용자는 MCP, Data Tables 또는 PostgreSQL을 같은 흐름에 추가할 수 있다. [n8n MCP](https://docs.n8n.io/connect/connect-to-n8n-mcp-server/) · [Data Tables](https://docs.n8n.io/build/work-with-data/data-tables/)
- **Notion은 사용자가 기록을 남기는 곳에서 가장 가까운 경쟁자다.** 익숙한 화면 안에서 맞춤 데이터베이스, 캘린더·보드, 협업, MCP 기록 읽기·쓰기가 이어진다. [Notion 데이터 소스](https://www.notion.com/help/data-sources-and-linked-databases) · [Notion MCP](https://www.notion.com/help/notion-mcp)
- **비교할 조합은 n8n + Notion이다.** 앱·기기 이벤트를 받아 Notion에 실적을 쓰고, 계획 데이터베이스와 관계를 연결한 뒤, 집계와 후속 자동화를 만들 수 있다. Super Planet의 경쟁력은 이 조합으로 직접 구성해야 하는 데이터 규칙을 얼마나 공통 기능으로 제공하는지에 달려 있다. [n8n MCP](https://docs.n8n.io/connect/connect-to-n8n-mcp-server/) · [Notion 관계와 롤업](https://www.notion.com/help/relations-and-rollups) · [Super Planet Timetable](../GLOSSARY.md#timetable)

## 제품 비교

| 제품 | 사용자가 이미 선택하는 이유 | MCP·자동화·저장 | Super Planet와 경쟁하는 지점 |
| --- | --- | --- | --- |
| **n8n** | 외부 앱과 자체 API를 연결하고, 반복 작업을 셀프호스팅할 수 있다. | 워크플로 선택 노출, MCP 실행·구성, 내장 Data Tables, 별도 DB 연동. 무료 셀프호스팅 Community와 관리형·유료 플랜이 있다. | 기기 이벤트 수집과 후속 작업 실행이 가장 많이 겹친다. 공통 데이터 타입, 사용자별 동의, 계획·목표·정정 정책은 선택한 저장소와 워크플로에서 구성한다. [MCP](https://docs.n8n.io/connect/connect-to-n8n-mcp-server/) · [Data Tables](https://docs.n8n.io/build/work-with-data/data-tables/) · [에디션](https://docs.n8n.io/hosting/community-edition-features/) |
| **Notion** | 공부, 프로젝트, 생활 기록을 같은 화면에서 만들고 검색·공유한다. | 사용자 정의 데이터베이스, 관계와 롤업, 자동화. 공식 MCP로 페이지와 데이터베이스를 읽고 쓰며, 워크스페이스 권한과 연결 설정이 적용된다. | 수동 입력과 AI 기록부터 시작하는 사용자는 바로 대체할 수 있다. 외부 기기 이벤트, 소스별 데이터 규칙, 정정 이후 업무 처리는 별도 API와 자동화 조합으로 구성하는 영역이다. [MCP](https://www.notion.com/help/notion-mcp) · [관계와 롤업](https://www.notion.com/help/relations-and-rollups) · [자동화](https://www.notion.com/help/database-automations) |
| **Airtable** | 관계형 테이블을 폼과 인터페이스로 만들어 여러 팀이 함께 쓴다. | 계정 권한에 따라 MCP가 레코드를 조회·생성·수정한다. 웹훅으로 자동화를 시작할 수 있다. 무료 플랜과 유료 좌석제. | 데이터 스키마와 사용자 화면이 동시에 필요한 팀의 대안이다. 업무별 필드, 계획 관계, 재시도·정정 이후 동작을 베이스에서 직접 설계한다. [MCP](https://support.airtable.com/docs/using-the-airtable-mcp-server) · [웹훅](https://support.airtable.com/articles/6618712925-airtable-automation-trigger-when-webhook-received) · [가격](https://airtable.com/pricing) |
| **Zapier** | 이미 쓰는 앱을 연결하고 코드 없이 작업을 실행한다. | MCP에서 허용한 앱 액션을 실행하며, Zap과 Zapier Tables로 자동화·저장을 구성한다. 유료 사용량은 작업 수를 기준으로 한다. | 배포 전에 연결할 앱이 많을수록 강하다. 어느 시스템의 기록을 기준으로 삼고 여러 앱의 변경을 어떻게 맞출지는 연결 구성에서 정한다. [MCP](https://help.zapier.com/hc/en-us/articles/48308034391821-What-is-Zapier-MCP) · [Tables](https://zapier.com/tables) · [가격](https://zapier.com/pricing) |
| **Make** | 여러 앱을 거치는 웹훅 처리와 데이터 변환을 시각적으로 구성한다. | 웹훅, 시나리오, Data Stores. MCP에 허용한 시나리오 실행을 노출하며 관리 도구는 유료 플랜 범위다. 요금은 크레딧 기반이다. | 입력을 변환하고 다른 도구로 보내는 과정에서 경쟁한다. 데이터를 저장하고 재처리하는 방식은 시나리오와 Data Store 또는 연결 DB에서 정의한다. [MCP](https://developers.make.com/mcp-server) · [웹훅](https://help.make.com/webhooks) · [Data Stores](https://help.make.com/data-stores) · [가격](https://www.make.com/pricing) |
| **Google Sheets + Apps Script** | 익숙한 표, 수식, 차트, 공유 링크로 별도 앱 없이 기록을 시작한다. | 공식 Sheets MCP에서 셀 조회·갱신·추가와 일괄 변경이 가능하다. Google Cloud OAuth 설정이 필요하다. Apps Script는 시간·이벤트 트리거로 처리 흐름을 작성할 수 있다. | 가벼운 기록과 목표 집계에는 진입 비용이 낮다. 계획과 실적의 키, 소스 검증, 동의 범위, 정정 이후 처리는 시트와 스크립트에 구성한다. [Sheets MCP](https://developers.google.com/workspace/sheets/api/guides/configure-mcp-server) · [Apps Script 트리거](https://developers.google.com/apps-script/guides/triggers/installable) |
| **Microsoft Power Automate + Dataverse** | Microsoft 환경에서 맞춤 데이터, 조직 권한, 워크플로를 한 제품군으로 운영한다. | Power Automate 흐름과 Dataverse 사용자 정의 테이블을 연결한다. Dataverse 공식 MCP에서 레코드 CRUD를 지원하고, 환경의 허용 클라이언트와 역할·소유권을 관리한다. | 데이터 모델·권한·자동화를 모두 비교할 수 있는 기업용 대안이다. 조직이 이미 Power Platform을 운영한다면 도입 판단에 기존 관리 체계가 크게 작용한다. [Dataverse MCP](https://learn.microsoft.com/en-us/power-apps/maker/data-platform/data-platform-mcp) · [소유권 보안](https://learn.microsoft.com/en-us/power-platform/admin/wp-security-cds) · [Power Automate 가격](https://www.microsoft.com/en-us/power-platform/products/power-automate/pricing) |

## 같은 사용 사례에서 비교하기

공부의 주간 집중 목표와 업무의 반복 점검 계획을 함께 등록한다. 외부 앱이 실적을 전송하면 두 번째 AI가 허용된 분야의 실적과 계획을 읽는다. 운영자는 중복 전송, 기록 정정, 접근 철회가 있을 때의 결과를 확인한다.

| 단계 | n8n + Notion으로 구성 | Super Planet에서 확인할 기준 |
| --- | --- | --- |
| 수집과 저장 | n8n 웹훅에서 입력을 받고 필드를 변환한 뒤 Notion 데이터베이스에 쓴다. 재전송 처리와 소스 키를 연결 흐름에 정의한다. | 등록 스키마와 소스 인증을 거친 이벤트·시계열 수집, 재시도 키와 기록 리비전. [수집 계약](generic-event-ingestion.md) |
| 계획과 실적 | 계획·실적 데이터베이스와 관계를 만들고 주 단위 집계를 구성한다. 반복 생성과 결과 반영을 자동화에서 연결한다. | 공통 데이터 타입으로 계획과 실적을 연결하고, 같은 Timetable 계약 안에서 반복 계획과 기간 목표를 설정한다. [용어와 의미](../GLOSSARY.md#timetable) · [예제](../example/README.md) |
| 권한과 후속 작업 | Notion 페이지·데이터베이스 접근과 n8n 워크플로 노출을 설정한다. 개인별 위임과 철회 후 처리 기준이 필요하면 워크플로에 반영한다. | OIDC 신원, 클라이언트·도메인 동의, OpenFGA 관계를 평가한다. 사용자 권한과 역할은 후속 작업 전달 전에 다시 확인한다. [권한](data-and-permissions.md) · [Workflow 전달](runtime.md#workflow-delivery) |
| 정정 | 원본 행 식별, 변경 이력, 기존 집계 및 후속 작업 상태 갱신을 설계한다. | 정정된 리비전을 조회하고, 상태 및 후속 작업이 변경된 입력을 반영하는지 확인한다. [상태 머신](generic-state-machines.md) · [런타임](runtime.md) |

## 경쟁력 판단

**가장 설득력 있는 비교는 이미 n8n과 Notion을 쓰는 사람이 Super Planet를 추가할 이유다.** 기존 도구는 연결과 편집이 빠르다. Super Planet는 여러 도메인에서 반복되는 **소스 검증 → 계획·실적 연결 → 목표 계산 → 정정·철회 후 재처리**를 같은 데이터 계약으로 제공할 때 가치가 생긴다. 첫 사용자 기준으로는 별도 서버와 OIDC·OpenFGA를 설치하는 비용도 함께 계산해야 한다. [Super Planet 시작 가이드](../README.md#quick-start) · [권한](data-and-permissions.md)

비교표는 공식 문서와 현재 작업 트리의 기능을 대조한 결과다. 동일 시나리오를 실제 계정과 장치에서 재현하거나 설정 시간·비용을 계측하지 않았다.
