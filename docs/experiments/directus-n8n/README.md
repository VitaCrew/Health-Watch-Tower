# Directus + n8n과 Super Planet 실행 비교

2026년 12월 3일 · 로컬 Docker와 합성 데이터

## 같은 입력

한 사람에게 공부 주간 목표 30분과 업무 주간 점검 목표 1회를 설정했다. 2026년 11월 23일과 30일에 두 영역의 반복 계획을 만들고, 첫 계획에 공부 20분과 업무 점검 1회를 연결했다. 공부 입력을 재전송한 뒤 같은 키의 본문을 바꿔 보내고, 공부 기록을 45분으로 정정했다. 기간이 닫힌 공부 목표의 후속 작업을 워커에 연결하고 정정 후 취소를 확인했다. 두 MCP 접근 경로를 사용해 도메인 교차 조회와 철회도 비교했다.

## 실험 구성

- **Directus 12.7.0 Core + n8n 3.4.2.** n8n의 인증된 기기·운영자 웹훅 두 개를 게시했다. 각 워크플로는 Webhook, PostgreSQL, Respond to Webhook 세 노드다. Directus는 같은 PostgreSQL 데이터의 REST 조회·편집과 자체 MCP를 제공했다. 실험의 반복 계획, 입력 유효 범위, 재시도, 리비전, 기간 집계, 후속 상태는 별도 SQL에 구현했다. 기본 컬렉션 수준 읽기 권한에 맞춰 공부와 업무의 읽기 테이블을 원본과 동기화했다. [실행 스크립트](run.py) · [공통 규칙 SQL](scenario.sql)
- **Super Planet 작업 트리.** 현재 소스에서 빌드한 API에 TimescaleDB·JetStream·OpenFGA를 연결했다. 두 OAuth 클라이언트의 RS256 토큰을 로컬 JWKS 발급자에서 생성해 같은 주체에 연결하고, 실제 MCP·HTTP 관리형 소스 엔드포인트를 호출했다. SQL로 주체·신원·동의·담당자 연결을 넣었고, 레코드 타입·반복 계획·소스 등록·정정은 제품 API를 사용했다. [실행 스크립트](run-super-tower.py) · [실행 결과](super-tower-results.json)
- **검증 범위.** 모든 서비스는 격리된 로컬 컨테이너와 임시 DB를 사용했다. 기기 입력은 시험 클라이언트가 보냈다. 후속 작업의 클레임·바인딩·취소 확인은 실제 로컬 API를 사용했고, 외부 알림이나 실제 업무 실행은 합성 워커가 대신했다. 브라우저 OAuth 로그인과 부하·장애 복구는 이 사례의 범위 밖이다.

## 실제 결과

| 검증 | Directus + n8n | Super Planet |
| --- | --- | --- |
| 반복 계획과 실적 | 두 영역 총 4개 계획. 같은 생성 요청을 다시 보내도 추가 0개. 공부·업무 실적 2개 저장. | 영역별 계획 2개. 타임라인 재조회 시 계획 ID 동일. 관리형 소스 HTTP로 두 영역의 실적 저장. |
| 중복과 범위 | 같은 본문은 원래 ID로 응답. 같은 키와 다른 값은 `409`, 타입 불일치는 `403`, 응답 창 밖은 `422`. | 같은 본문은 `replayed`와 같은 ID. 같은 키와 다른 값은 관리형 HTTP `422`, 다른 영역의 소스 토큰은 `403`. |
| 정정과 목표 | 공부 실적 `20 → 45`로 목표 30 달성. 업무는 1 유지. 리비전 2, 이전 리비전으로 다시 수정하면 `409`. | 동일한 집계 결과. 리비전 2, 이전 리비전 수정은 MCP 도구 오류로 거절. 이 RPC의 HTTP 상태는 `200`. |
| 후속 작업 | `queued → running → cancel_requested → canceled`. n8n이 호출한 실험 SQL의 상태 전이와 합성 워커의 확인으로 처리. | `pending` 후 실제 OpenFGA 담당자 검증, Workflow 실행 참조 바인딩, 정정 후 취소 요청과 MCP 워커 확인까지 처리. |
| MCP 접근과 철회 | 공부와 업무를 별도 읽기 컬렉션과 Directus 서비스 사용자로 나눴다. 교차 MCP 조회를 막았고, 공부 권한 제거 뒤 공부 MCP가 오류를 반환했다. 같은 요청의 REST는 `403`. 업무 조회는 유지됐다. | **같은 사용자**에 연결한 두 클라이언트를 도메인별로 구분했다. 교차 MCP 조회는 `403`. 공부 읽기 동의를 철회하자 공부 조회만 `403`이고 업무 조회는 유지됐다. |

[Directus + n8n 결과](directus-n8n-results.json) · [Super Planet 결과](super-tower-results.json)

## 실험에서 드러난 차이

1. **Directus 12.7 Core에서는 한 컬렉션의 행 조건으로 권한을 분리할 수 없었다.** 관리자 API에서 `bench_records`에 공부 행만 읽는 정책을 만들자 `403 RESOURCE_RESTRICTED`와 `custom_permission_rules_enabled`가 반환됐다. Core에서 허용되는 컬렉션 권한을 사용하려고 공부·업무 읽기 테이블 두 개를 만들고 원본과 동기화했다. Directus 공식 가격표도 Custom Access Policies를 Core 범위 밖으로 표기한다. 유료 기능 및 Open Innovation Grant에서 같은 행 정책을 실행한 결과는 이 실험에 포함되지 않는다. [Directus 가격·에디션](https://directus.com/pricing) · [Directus 접근 제어](https://directus.com/docs/guides/auth/access-control)
2. **편집 경로가 하나 더 열리면 업무 규칙도 그 경로에 걸어야 한다.** n8n을 거쳐 공부 기록을 45분으로 정정했을 때는 집계·리비전·취소가 함께 바뀌었다. 이후 같은 원본을 Directus 관리자 REST로 50분으로 편집하자 **원본 50분, 목표 집계 45분, 실험 리비전 2**가 됐다. 이 차이는 업무 규칙을 n8n이 호출하는 SQL 함수에 둔 이번 구성에서 실측했다. Directus에서 계속 구현한다면 허용 쓰기 경로를 그 함수로 모으거나, Directus Flow 또는 DB 트리거에도 동일한 처리를 적용하는 설계가 필요하다.
3. **핵심 차이는 기존 규칙을 다음 도메인에서도 쓸 수 있는가다.** 이 구성에서는 n8n 워크플로 2개에 더해 공통 저장·집계·접근 분리를 위한 테이블 9개, SQL 함수 3개, 트리거 1개를 만들었다. Super Planet에도 OIDC·OpenFGA, 소스·타입·역할 등록 작업이 있었다. 다만 같은 시나리오의 계획·실적, 정정, 목표와 후속 작업에는 제품의 공통 API를 사용했다. 두 시스템을 구축하는 데 걸리는 시간이나 처리량은 같은 조건으로 계측하지 않았다.

Super Planet에서는 위 재현에 더해 TimescaleDB와 JetStream을 사용하는 관련 Rust 테스트 10개와 NGINX HTTP 게이트웨이 테스트도 통과했다. 철회 단계는 데이터 읽기 차단과 다른 클라이언트 보존을 확인했고, 실행 중 후속 작업의 취소는 **기록 정정**으로 발생시켜 검증했다.

## 재현

Docker가 실행 중인 저장소 루트에서 다음을 실행한다. Super Planet 실행에는 현재 Rust 빌드와 Python의 `cryptography`가 필요하다. 각 스크립트는 자체 컨테이너를 종료하고 검증값을 JSON으로 남긴다.

```powershell
python -B docs/experiments/directus-n8n/run.py
cargo build --locked --manifest-path services/watch-tower-api/Cargo.toml
python -B docs/experiments/directus-n8n/run-super-tower.py
```

## Directus 단독 Flow 추가 실험

Directus Core의 기본 집계·업데이트 연산만으로 관리자 REST 변경 후 두 기록의 합계가 25 → 50으로 갱신됐고 리비전이 1개 남았다. 같은 DB를 직접 SQL로 수정했을 때 집계와 리비전은 그대로였다. 앞선 비교에서 집계가 따라오지 않은 결과는 갱신 규칙이 n8n 경로에만 연결된 구성에서 나온 것이다. [단독 실험 결과](directus-native-flow-results.json) · [재현 스크립트](run-directus-flow.py) · [제품별 상세 비교](../../super-tower-vs-directus-2026-12-03.md)
