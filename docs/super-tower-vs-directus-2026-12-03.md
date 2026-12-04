# Super Planet와 Directus 비교

2026년 12월 3일 · Super Planet 현재 작업 트리, Directus 12.7.0 Core 로컬 실행, Directus 공식 문서 기준

## 결론

**Directus는 기존 SQL 데이터를 화면·API·권한·자동화와 함께 운영하는 데 강하다. Super Planet는 여러 출처의 기록, 계획, 목표, 동의와 후속 실행을 하나의 모델로 다루는 데 강하다.** 일반 관리 앱, 콘텐츠, 내부 업무 도구는 Directus가 제공하는 화면과 범용 기능이 바로 유용하다. 서로 다른 분야에 같은 계획·실적 규칙을 반복 적용하고, 기록을 정정했을 때 이미 실행 중인 후속 작업까지 추적해야 하면 Super Planet와 직접 겹친다. [Directus 개요](https://directus.com/docs/getting-started/overview) · [Super Planet 런타임](runtime.md)

## 제품과 기술 비교

| 비교 축 | Directus | Super Planet | 실제 선택을 가르는 차이 |
| --- | --- | --- | --- |
| **관리 화면과 사용자 경험** | Data Studio에서 스키마, 관계, 필드 UI, 입력·조회, 권한, 흐름을 운영한다. 파일·미디어와 콘텐츠 버전도 함께 다룬다. | 작업 트리의 주 진입점은 API·MCP와 운영자 도구다. 에이전트가 타임라인, 계획과 실적, 목표를 사용한다. | 사람이 직접 자료를 만들고 고치는 내부 도구는 Directus에서 출발하기 쉽다. 에이전트 중심 제품은 Super Planet API에 맞춰 화면을 구성한다. [Studio와 API](https://directus.com/docs/getting-started/overview) · [필드 인터페이스](https://directus.com/docs/guides/data-model/interfaces) · [Super Planet 시작](../README.md#quick-start) |
| **데이터 모델** | 기존 SQL 테이블 및 관계를 컬렉션으로 활용하며 프로젝트가 스키마를 설계한다. 관리자가 스냅샷·차이·적용 API로 환경 간 스키마를 옮길 수 있다. | 등록된 도메인별 JSON Schema가 이벤트, 시계열, 기록, 계획, 항목을 정의한다. 계획·실적과 기록 리비전은 공통 테이블을 사용한다. | 기존 관계형 모델과 복잡한 관계를 보존하면 Directus가 자연스럽다. 다른 도메인에도 계획·목표·권한 처리를 공유하려면 Super Planet의 등록 계약이 구현량을 줄일 수 있다. [Directus Schema API](https://directus.com/docs/api/schema) · [Super Planet 런타임](runtime.md) |
| **수집과 원본 추적** | REST·GraphQL CRUD, 웹훅·이벤트 Flow와 확장으로 입력을 받을 수 있다. 외부 출처 ID, 중복 키와 재전송 의미는 컬렉션과 흐름에서 정의한다. | HTTP 등록 소스, 사용자·도메인·타입 바인딩, 만료되는 관리형 소스 연결 코드, 소스 원본 ID와 재시도 계약이 있다. 이벤트와 시계열의 저장 경로가 구분된다. | 기기와 수집기가 재전송하는 입력을 원본별로 조정할 때 Super Planet의 적용 범위가 넓다. 직접 수집기와 외부 연결은 별도 구축 영역이다. [Directus 트리거](https://directus.com/docs/guides/flows/triggers) · [Super Planet 수집](generic-event-ingestion.md) |
| **API와 실시간** | REST·GraphQL·SDK·Realtime, 파일 API와 데이터 관리 기능을 제공한다. | 특정 작업을 표현하는 MCP와 소스 수집 HTTP가 중심이다. 현재 작업 트리에 권한·클라이언트 범위의 레코드 변경 피드 구현과 문서가 있다. | 범용 프런트엔드 백엔드, 데이터 구독과 파일 관리에는 Directus 기능 폭이 넓다. 에이전트가 단일 데이터 계약으로 기록·계획·집계를 처리하는 흐름은 Super Planet의 초점이다. [Directus 개요](https://directus.com/docs/getting-started/overview) · [Super Planet 변경 피드](watch-tower-data-flow-patterns.md#변경분과-대량-반영) |
| **MCP** | 컬렉션과 아이템을 읽고 쓰며 계정 권한이 적용된다. OAuth 동의와 클라이언트 등록을 지원한다. | 등록 타입과 도메인을 바탕으로 계획 생성, 기록 수정, 목표 평가, 소스 연결 등의 업무 동작을 노출한다. | 같은 요청에서 원하는 결과가 테이블 변경인지, 규칙이 적용된 업무 동작인지에 따라 도구 설계가 달라진다. [Directus MCP](https://directus.com/docs/guides/ai/mcp/installation) · [OAuth](https://directus.com/docs/guides/ai/mcp/oauth) · [Super Planet MCP 구현](../services/watch-tower-api/src/unified_mcp.rs) |
| **권한과 동의** | 역할·정책·행·필드·작업별 권한을 구성한다. MCP OAuth 토큰은 연결한 계정의 권한을 이어받는다. 세부 규칙은 에디션 조건을 확인해야 한다. | OIDC 신원에 클라이언트·도메인별 활성 동의와 OpenFGA 관계를 결합한다. 수집 소스의 권한 및 철회와 후속 작업 대상의 배정을 별도로 다룬다. | Directus의 행·필드 정책은 범용 접근 조건을 설계하기 좋다. 한 사람에게 연결된 AI별 동의와 철회, 외부 관계자 권한, 소스 권한을 함께 적용하면 Super Planet의 모델이 가깝다. [Directus 접근 제어](https://directus.com/docs/guides/auth/access-control) · [OAuth 권한](https://directus.com/docs/guides/ai/mcp/oauth) · [Super Planet 권한](data-and-permissions.md) |
| **계획·일정·목표** | 관계형 테이블과 스케줄 Flow로 계획, 실적, 기간을 표현하고 계산을 구현할 수 있다. | Timetable에서 일회성·반복 계획, 실적 연결, 응답 창, 기간별 목표를 처리한다. 일정 예외·이동과 완료 분모의 규칙은 현재 작업 트리에 구현과 문서가 있다. | 목표와 계획 규칙을 업무마다 다르게 만들면 Directus의 모델 유연성이 유용하다. 동일한 규칙을 여러 도메인에 적용하면 Super Planet의 API를 재사용할 수 있다. [Directus 스케줄](https://directus.com/docs/guides/flows/triggers) · [Timetable](../GLOSSARY.md#timetable) · [일정 예외](watch-tower-runtime-patterns.md#일정-예외) |
| **자동화와 후속 작업** | Flow에서 입력을 저장 전에 검증하거나 저장 후 반응하고, 일정·웹훅·수동 버튼·외부 HTTP 등을 연결한다. | CEL 상태 머신과 규칙으로 상태와 후속 요청을 만든다. 워커가 실행하고, 인도·실행 연결·heartbeat 단계에서 유효성을 검사한다. 워커가 필요한 취소·보상을 처리하고 응답한다. | 새 자동화를 범용으로 설계하는 쪽에는 Directus가 강하다. 이미 생성된 작업이 정정·철회·만료 때문에 유효하지 않게 되는 흐름은 Super Planet의 작업 모델에서 다룬다. [Directus Flows](https://directus.com/docs/guides/flows/) · [CEL](generic-state-machines.md) · [Workflow 전달](runtime.md#workflow-delivery) |
| **리비전과 감사** | 변경 기록, 콘텐츠 작업 버전, 이전 상태 복원을 제공한다. REST 변경의 리비전 기록을 로컬에서 확인했다. | 예상 리비전으로 정정하고, 기존 계획·목표·상태 및 후속 작업과 연결해 재평가한다. 도메인 기록 수정 전에는 현재 리비전을 검증한다. | 편집자 초안·게시·복원에는 Directus의 콘텐츠 모델이 강하다. 정정이 집계와 외부 작업 의미를 바꾸는 경우 Super Planet의 기록 수명주기가 가까운 모델이다. [Directus 콘텐츠 버전](https://directus.com/docs/guides/content/content-versioning) · [리비전 API](https://directus.com/docs/api/revisions) · [Super Planet 레코드 수정](../services/watch-tower-api/src/timetable/domain_records.rs) |
| **보존·삭제·백업** | 데이터 삭제, 감사 및 운영 백업을 구성한다. 업무별 보존 범위, 원천 재수집 차단, 파생 결과 처리 기준은 구현 범위에 포함한다. | 데이터 타입별 보존, 운영자 기록·주체 삭제, 원천 식별자 삭제 표시, 백업 복원 뒤 삭제 명세 재적용 절차가 문서화돼 있다. | 오래 실행되는 개인 데이터 시스템에서는 누가 어떤 SQL·소스·백업·외부 작업을 책임지는지 비교해야 한다. 실운영 백업 복구를 이번 비교에서 실행하지 않았다. [Directus Activity API](https://directus.com/docs/api/activity) · [Super Planet 삭제와 복원](privacy-erasure-and-backup-restore.md) |
| **운영과 비용** | Docker 셀프호스팅과 관리형 선택이 있다. Core 공식 가격표는 25개 컬렉션, 3 Studio 좌석, 5 Flows를 표시하고 Custom Access Policies를 별도 범위로 둔다. 자격 요건이 있는 Open Innovation Grant도 있다. | GPLv3. 로컬은 API·게이트웨이·TimescaleDB·JetStream을 구동한다. 개인 기록에는 OIDC·OpenFGA, 업무 실행에는 외부 작업자가 필요하다. | Directus는 기본 관리자 UX와 관리형 운영 선택지가 있다. Super Planet는 라이선스 구조가 단순하고, 권한·실행 의존성의 운영비를 별도로 계산해야 한다. [Directus 셀프호스트](https://directus.com/docs/self-hosting/overview) · [가격](https://directus.com/pricing) · [Grant](https://directus.com/oig) · [Super Planet 라이선스](../LICENSE) · [설정](runtime.md#local-startup) |

## 먼저 확인한 실행 결과

**두 제품에서 공부·업무의 반복 계획, 실적 재시도, 공부 기록의 20 → 45분 정정, 목표 재계산, 실행 중 후속 작업 취소 확인, 공부 MCP 권한 철회까지 실행했다.** Directus + n8n 쪽은 별도 도메인 읽기 컬렉션과 SQL의 공통 규칙을 사용했다. Super Planet에서는 실제 OpenFGA와 로컬에서 발급한 RS256 토큰으로 같은 사용자의 두 클라이언트를 검증했다. Directus는 정적 자격 증명을 가진 서비스 사용자 두 개를 사용했다. [양쪽 실험과 결과](experiments/directus-n8n/README.md)

- Directus Core에서 공유 컬렉션의 행 규칙을 만들었을 때 `403 RESOURCE_RESTRICTED`가 반환됐다. 별도 읽기 컬렉션의 기본 권한 범위에서는 같은 효과를 확인했다. 이 실험은 Core에 해당하며, 유료 정책이나 Grant 적용 인스턴스의 결과를 포함하지 않는다. [Core 검증 결과](experiments/directus-n8n/directus-n8n-results.json) · [Directus 가격](https://directus.com/pricing)
- Directus + n8n 실험의 집계 규칙은 n8n이 호출하는 SQL에 있었다. Directus 관리자 REST에서 50분으로 직접 수정하자 원본은 50분, 집계는 45분, 실험 리비전은 2로 남았다. 편집 경로에서 SQL 규칙을 호출하지 않는 해당 구성의 결과다. [실험 결과](experiments/directus-n8n/directus-n8n-results.json)
- Super Planet MCP에서 정정하자 리비전이 2가 됐고, 목표가 달성 상태로 바뀌면서 실행 참조가 연결된 후속 작업에 취소 요청이 생겼다. 로컬 합성 워커가 이를 확인했다. 실제 외부 메시지나 업무 완료는 이 실험의 범위 밖이다. [Super Planet 실행 결과](experiments/directus-n8n/super-tower-results.json)

## Directus 단독 Flow 추가 검증

Directus 12.7 Core에서 `items.update` 이벤트에 **기본 연산 두 개**를 연결했다. 첫 연산이 기록의 합계를 읽고, 두 번째가 목표 테이블에 합계를 쓴다. n8n과 커스텀 집계 코드를 사용하지 않았다.

| 쓰기 경로 | 실행 결과 |
| --- | --- |
| Flow가 연결된 Directus 관리자 REST | 첫 기록을 20 → 45로 수정했다. 두 번째 기록 5를 포함한 목표 집계가 25 → 50으로 바뀌고 Directus 리비전이 1개 남았다. |
| 같은 DB를 직접 SQL로 수정 | 첫 기록을 60으로 수정했다. 목표 집계는 50으로 유지됐고 Directus 리비전 수는 1로 유지됐다. |

앞선 n8n 실험의 집계 불일치는 Directus에서 직접 편집하면 언제나 생기는 현상으로 볼 수 없다. **Directus API를 통과하는 수정에는 자체 Flow로 집계와 감사 이력을 연결할 수 있었다.** 확인한 Flow는 저장 후 실행되는 Action이며, 원본과 집계가 한 트랜잭션에 함께 저장되는지는 이 결과가 증명하지 않는다. 두 실험의 집계 사례는 서로 다르다. 단독 Flow 검증 범위는 두 건 합계와 리비전이며, 반복 계획·기간 경계·권한 철회·실행 취소 전체를 Directus만으로 다시 구현하는 실험은 수행하지 않았다. [단독 실험 결과](experiments/directus-n8n/directus-native-flow-results.json) · [재현 스크립트](experiments/directus-n8n/run-directus-flow.py) · [Flow 트리거](https://directus.com/docs/guides/flows/triggers)

## 사용자 입장에서의 판단

| 가장 중요한 요구 | 가까운 제품과 이유 |
| --- | --- |
| 기존 SQL을 운영자 화면으로 열고 일반 CRUD를 제공 | **Directus.** 기존 스키마, Studio, 파일, API와 권한을 묶는다. |
| 여러 분야에서 AI와 기기가 보내는 실적을 같은 계약으로 검증·정정 | **Super Planet.** 등록 타입과 소스, 리비전, 계획 연결을 공유한다. |
| 화면에서 웹훅과 승인 흐름을 만드는 범용 자동화 | **Directus.** Flow 트리거와 여러 기본 동작을 바로 조합한다. |
| 개인 데이터에 대한 AI별 동의와 작업 인도·취소까지 통제 | **Super Planet.** 동일 사용자의 클라이언트별 데이터 접근과 후속 작업 유효성을 처리한다. |
| 처음 운영하는 조직의 데이터 관리 편의 | **Directus.** 편집·권한 화면과 호스팅 선택지가 있다. 기존 시스템에서 특정 기록의 의미와 수명주기를 공유해야 하는지에 따라 판단이 달라진다. |

비교 실험의 데이터는 합성이며, 설치 시간, 처리량, 장애 복구, 실제 외부 OAuth 로그인은 동일 조건에서 계측하지 않았다. 작업 트리 기능과 공개 배포 증거는 구분했다.
