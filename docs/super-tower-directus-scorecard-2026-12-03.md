# Super Planet와 Directus 증거 기반 점수표

2026년 12월 3일 · Super Planet 현재 작업 트리와 Directus 12.7.0 Core · 로컬 합성 데이터 및 공식 문서

## 점수

| 평가 관점 | Directus | Super Planet |
| --- | ---: | ---: |
| **Super Planet 핵심 시나리오** | **53.3 / 100** | **80.0 / 100** |
| **범용 SQL 백엔드** | **76.7 / 100** | **51.7 / 100** |
| 가중치 적용 전 충족 수 | 15 / 24 | 17 / 24 |

8개 축에 각 3개 조건을 적용했다. 제품이 제공하는 경로가 조건을 충족하면 1점이다. 기본 스키마, 설정, 내장 Flow 조합은 인정했다. 추가 SQL·별도 앱에서 구현한 동작은 해당 제품 기능의 점수에서 제외하고, 실행 증거로 표시했다. **실행 1**은 보존한 로컬 실행값과 재현 스크립트로 확인한 항목이다. **명시 1**은 공식 문서나 현재 소스가 기능을 명시한 항목이다. **0**은 정한 버전·에디션·조건에 대해 가산 근거가 확보되지 않았거나 실패한 항목이다.

두 관점은 같은 항목을 채점한다. 범용 백엔드는 관리 UI·API와 범용 자동화에, 핵심 시나리오는 AI별 동의와 소스 수집, 계획·실적·목표에 가중치를 더 줬다. 가중치는 사용자 요청의 사용 목적을 반영해 이번 비교에서 정했다. 시장 점유율, 설치 시간, 처리량, 운영비 추정은 점수에서 사용하지 않았다.

`점수 = 각 축의 (획득 점수 ÷ 3 × 가중치) 합계`. 반올림은 전체 합계에만 적용했다.

| 평가 축 | Directus | Super Planet | 범용 가중치 | 핵심 시나리오 가중치 |
| --- | ---: | ---: | ---: | ---: |
| 관리 UI·범용 API | 3/3 | 0/3 | 30 | 5 |
| MCP 기반 기능 | 3/3 | 3/3 | 15 | 10 |
| 권한·동의 | 1/3 | 3/3 | 5 | 20 |
| 외부 수집·재시도 | 1/3 | 3/3 | 5 | 15 |
| 계획·실적·목표 | 1/3 | 3/3 | 5 | 20 |
| 리비전·편집 | 2/3 | 2/3 | 15 | 10 |
| 자동화·후속 작업 | 2/3 | 1/3 | 15 | 15 |
| 배포·데이터 수명주기 | 2/3 | 2/3 | 10 | 5 |

## 가산점 24개의 근거

| 조건 | Directus | Super Planet |
| --- | --- | --- |
| **관리 UI·범용 API** · 브라우저에서 범용 레코드 조회·편집 | 명시 1 · Data Studio의 기본 기능. [Directus Studio·API](https://directus.com/docs/getting-started/overview) | 0 · 현재 비교 범위의 배포 진입점은 API·MCP. [Super Planet README](../README.md) |
| **관리 UI·범용 API** · 기존 SQL 테이블을 범용 컬렉션으로 사용 | 명시 1 · 기존 DB에 Studio와 API 연결. [Directus Studio·API](https://directus.com/docs/getting-started/overview) | 0 · 등록 스키마와 공통 Super Planet 테이블을 사용. [Super Planet 런타임](runtime.md) |
| **관리 UI·범용 API** · 동일 모델에 범용 REST·GraphQL·실시간 API 제공 | 명시 1 · 세 접근 방식과 SDK 제공. [Directus Studio·API](https://directus.com/docs/getting-started/overview) | 0 · 장치용 HTTP와 업무별 MCP가 제공 범위. [Super Planet README](../README.md) · [Super Planet 수집](generic-event-ingestion.md) |
| **MCP 기반 기능** · 제품 공식 MCP에서 권한에 맞게 실데이터 읽기 | 실행 1 · 공부·업무 서비스 계정으로 네이티브 items 도구 조회. [Directus+n8n 실행값](experiments/directus-n8n/directus-n8n-results.json) | 실행 1 · 실제 실행한 두 클라이언트의 허용 조회. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) · [Super Planet 재현 코드](experiments/directus-n8n/run-super-tower.py) |
| **MCP 기반 기능** · MCP에서 데이터 쓰기·수정 | 명시 1 · 공식 MCP의 컬렉션 아이템 C/U 문서. [Directus MCP](https://directus.com/docs/guides/ai/mcp/installation) | 실행 1 · MCP 정정으로 리비전 2 기록. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) |
| **MCP 기반 기능** · MCP 요청에 OAuth 계열 사용자 액세스 토큰 적용 | 명시 1 · MCP OAuth, 브라우저 동의와 토큰 적용 문서. [Directus MCP OAuth](https://directus.com/docs/guides/ai/mcp/oauth) | 실행 1 · 로컬 발급자의 RS256 토큰으로 실제 API와 OpenFGA 검증. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) |
| **권한·동의** · 공부·업무 조회 분리 후 공부 권한만 철회 | 실행 1 · 컬렉션 분리와 서로 다른 서비스 계정 사용. [Directus+n8n 실행값](experiments/directus-n8n/directus-n8n-results.json) | 실행 1 · 교차 접근과 철회는 403, 업무 조회 유지. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) |
| **권한·동의** · 한 공통 저장 모델에서 도메인 범위 필터 적용 | 0 · Core에서 한 컬렉션의 사용자 정의 행 필터가 403. [Directus+n8n 실행값](experiments/directus-n8n/directus-n8n-results.json) · [Directus 에디션](https://directus.com/pricing) | 실행 1 · 공통 기록 모델 안에서 도메인 범위 차단. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) · [Super Planet 런타임](runtime.md) |
| **권한·동의** · 같은 사용자의 클라이언트·도메인별 독립 동의 | 0 · 공식 MCP OAuth가 연결한 계정 권한을 상속. 실험은 두 계정으로 분리. [Directus MCP OAuth](https://directus.com/docs/guides/ai/mcp/oauth) · [Directus+n8n 실행값](experiments/directus-n8n/directus-n8n-results.json) | 실행 1 · 같은 사용자 토큰 두 개에서 한 도메인 동의만 철회. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) · [Super Planet 권한](data-and-permissions.md) |
| **외부 수집·재시도** · 인증된 HTTP 쓰기로 서버에 데이터 반영 | 실행 1 · Directus 관리자 액세스 토큰으로 REST 변경 및 읽기 확인. [Directus 단독 Flow 실행값](experiments/directus-n8n/directus-native-flow-results.json) | 실행 1 · 관리형 소스 HTTP 기록 수락 및 재조회. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) · [Super Planet 재현 코드](experiments/directus-n8n/run-super-tower.py) |
| **외부 수집·재시도** · 일회용 연결 코드로 주체·도메인·종류별 수집 자격 증명 발급 | 0 · 검증한 Directus 계정·MCP 권한을 이 수집 계약의 근거로는 채택하지 않음. [Directus MCP OAuth](https://directus.com/docs/guides/ai/mcp/oauth) · [Directus+n8n 실행값](experiments/directus-n8n/directus-n8n-results.json) | 실행 1 · 두 연결 발급·교환. 소모한 코드 재사용 401, 다른 도메인 전송 403. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) · [Super Planet 재현 코드](experiments/directus-n8n/run-super-tower.py) · [Super Planet 수집](generic-event-ingestion.md) |
| **외부 수집·재시도** · 원본 요청 재전송은 같은 결과, 바뀐 본문은 충돌 | 0 · 통과한 200/409는 n8n과 커스텀 SQL로 만든 동작. [Directus+n8n 실행값](experiments/directus-n8n/directus-n8n-results.json) · [경쟁 구성의 커스텀 SQL](experiments/directus-n8n/scenario.sql) | 실행 1 · 제품 관리형 HTTP에서 같은 레코드 ID와 replayed, 변경된 본문 422. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) |
| **계획·실적·목표** · 반복 계획 실체화와 재조회 시 발생 ID 유지 | 0 · 4개 생성과 0개 재생성은 추가 SQL의 스케줄 코드. [Directus+n8n 실행값](experiments/directus-n8n/directus-n8n-results.json) · [경쟁 구성의 커스텀 SQL](experiments/directus-n8n/scenario.sql) | 실행 1 · 두 도메인에서 계획 2개씩 생성. 재조회에서 같은 발생 ID 유지 확인. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) · [Super Planet 재현 코드](experiments/directus-n8n/run-super-tower.py) |
| **계획·실적·목표** · 공통 계획 계약에서 실제 기록을 plan ID에 연결 | 0 · 별도 테이블과 FK를 작성해 연결. [경쟁 구성의 커스텀 SQL](experiments/directus-n8n/scenario.sql) | 실행 1 · 관리형 HTTP 쓰기 후 두 계획의 actual_id가 각각 저장된 기록 ID와 일치. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) · [Super Planet 재현 코드](experiments/directus-n8n/run-super-tower.py) · [Super Planet Timetable](../GLOSSARY.md#timetable) |
| **계획·실적·목표** · 지원되는 제품 경로에서 정정 시 합계 자동 갱신 | 실행 1 · Core의 네이티브 Flow 두 연산으로 REST 편집 뒤 합계 25→50. [Directus 단독 Flow 실행값](experiments/directus-n8n/directus-native-flow-results.json) | 실행 1 · 공통 기록 정정 후 공부 합계 20→45. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) |
| **리비전·편집** · 수정이 제품의 리비전 기록을 남김 | 실행 1 · REST 정정 뒤 Directus 리비전 1건 확인. [Directus 단독 Flow 실행값](experiments/directus-n8n/directus-native-flow-results.json) | 실행 1 · 수정 결과가 리비전 2이며 기록 리비전 저장 코드 확인. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) · [Super Planet 수정 구현](../services/watch-tower-api/src/timetable/domain_records.rs) |
| **리비전·편집** · 편집자가 Studio의 콘텐츠 작업 버전·복원을 사용 | 명시 1 · 작업 버전 및 이전 리비전 복원 공식 문서. [Directus 리비전·복원](https://directus.com/docs/guides/content/content-versioning) | 0 · 공통 기록 정정·리비전이 검증 범위. 콘텐츠 Studio 작업 버전은 가산 근거 없음. [Super Planet README](../README.md) · [Super Planet 런타임](runtime.md) |
| **리비전·편집** · 공개 기록 수정 계약에서 예상 리비전 불일치를 거절 | 0 · 실험한 409는 추가 SQL의 expected_revision 검사. [Directus+n8n 실행값](experiments/directus-n8n/directus-n8n-results.json) · [경쟁 구성의 커스텀 SQL](experiments/directus-n8n/scenario.sql) | 실행 1 · 이전 리비전의 요청을 MCP 도구 오류로 거절. HTTP는 200. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) · [Super Planet 재현 코드](experiments/directus-n8n/run-super-tower.py) · [Super Planet 수정 구현](../services/watch-tower-api/src/timetable/domain_records.rs) |
| **자동화·후속 작업** · 브라우저에서 범용 자동화 흐름을 편집 | 명시 1 · Data Studio에서 Flow 편집. [Directus Studio·API](https://directus.com/docs/getting-started/overview) · [Directus Flow 트리거](https://directus.com/docs/guides/flows/triggers) | 0 · CEL 등록과 외부 실행자 연계가 현재 제품 경로. [Super Planet 런타임](runtime.md) |
| **자동화·후속 작업** · 웹훅·스케줄·수동 버튼 시작을 같은 내장 Flow 런타임으로 실행 | 명시 1 · 세 트리거 유형 공식 문서. [Directus Flow 트리거](https://directus.com/docs/guides/flows/triggers) | 0 · 외부 스케줄링과 실행은 워커·에이전트에 위임. [Super Planet 런타임](runtime.md) |
| **자동화·후속 작업** · 정정으로 이미 연결된 후속 작업 취소 요청 및 확인 | 0 · 관찰한 취소 상태는 n8n+SQL에 정의한 상태 전이. [Directus+n8n 실행값](experiments/directus-n8n/directus-n8n-results.json) · [경쟁 구성의 커스텀 SQL](experiments/directus-n8n/scenario.sql) | 실행 1 · 실제 OpenFGA 배정·참조 바인딩·MCP 취소 확인. [Super Planet 실행값](experiments/directus-n8n/super-tower-results.json) · [Super Planet 런타임](runtime.md) |
| **배포·데이터 수명주기** · 로컬 Docker 셀프호스팅 공식 경로 제공 | 명시 1 · 공식 Docker 이미지와 Self-Hosting. [Directus 배포 방식](https://directus.com/docs/self-hosting/overview) | 명시 1 · Docker Compose 공식 시작 가이드. [Super Planet README](../README.md) |
| **배포·데이터 수명주기** · 동일 제품의 공식 관리형 클라우드 옵션 | 명시 1 · Directus Cloud 공식 옵션. [Directus Studio·API](https://directus.com/docs/getting-started/overview) · [Directus 에디션](https://directus.com/pricing) | 0 · 현재 공개 안내의 자체 서버 배포가 채점 범위. [Super Planet README](../README.md) |
| **배포·데이터 수명주기** · 데이터 타입별 보존과 복원 후 삭제 명세 재적용 계약 | 0 · 이번 비교에서 같은 범위의 제품 계약을 확인하지 못함. [Directus 리비전·복원](https://directus.com/docs/guides/content/content-versioning) · [Directus 배포 방식](https://directus.com/docs/self-hosting/overview) | 명시 1 · 타입별 보존과 백업 복원 뒤 erasure manifest 재적용 운영 문서. [Super Planet README](../README.md) · [Super Planet 보존·삭제](privacy-erasure-and-backup-restore.md) |

## 수치를 재검증하는 방법

저장소 루트에서 아래 명령을 실행하면 3개 실험 JSON의 필드와 예상값을 비교하고, 항목별 점수와 두 가중 합계를 다시 계산한다. 공식 문서로 채점한 항목은 위 표의 링크에서 확인할 수 있다. 실행 환경 자체를 재현할 때는 [실험 실행 안내](experiments/directus-n8n/README.md)를 사용한다.

```powershell
python -B docs/experiments/directus-n8n/verify-scorecard.py
```

[채점 데이터](experiments/directus-n8n/comparison-scorecard.json) · [검증 스크립트](experiments/directus-n8n/verify-scorecard.py) · [제품별 상세 비교](super-tower-vs-directus-2026-12-03.md)
