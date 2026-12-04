# Super Planet 제품 평가

2026-12-03 · 외부 팀이 자체 호스팅 AI 데이터 백엔드로 도입할 수 있는지를 평가

## 판단

**제한된 외부 파일럿은 진행할 가치가 있다. 일반 출시 준비도는 54.5/100이다.** 수집된 실적을 정정하면 목표와 이미 시작된 후속 작업까지 바뀌고, 같은 사용자에게 연결된 AI 하나만 접근을 철회할 수 있음을 로컬에서 확인했다. 외부 팀이 자기 계정으로 첫 성공까지 가는 비용, 지속 수집, 반복 사용의 증거는 약하다.

초기 사용자로 OIDC와 외부 수집기, AI 에이전트를 운용하는 소규모 팀을 가정했다. 구매 동기는 계획·실적·정정·권한·후속 작업의 규칙을 소스와 도메인마다 다시 구현하는 비용을 줄이는 것이다. 요구가 기존 SQL 편집이나 단방향 알림에 그치면 전환 이유가 약하다.

## 출시 준비도 점수

0점은 활용 경로 미확인, 4점은 기술자가 수동 설정으로 이용 가능, 6점은 일반 사용 경로와 문서 확보, 8점은 핵심 경로 반복 검증, 10점은 일반적인 운영 조건의 외부 사용까지 입증한 상태로 잡았다. 총점은 각 점수를 10으로 나눠 가중치를 곱한 합이다. 평가자 판단이며 테스트 통과율과는 별개다.

| 평가 축 | 가중치 | 점수 | 판단 근거 |
| --- | ---: | ---: | --- |
| 핵심 사용자 가치 | 15 | 8/10 | 두 도메인의 반복 계획, 실적 중복 제거, 리비전 충돌, 목표 재계산, 후속 취소를 로컬 제품 경로로 실행했다. 외부 업무 실행에는 합성 워커를 사용했다. [실험](experiments/directus-n8n/README.md) |
| 데이터 연결과 생태계 | 15 | 4/10 | 소스별 권한·등록·재시도와 공통 업로드 계약은 있다. 공급자 인증·정규화·지속 수집은 외부가 맡는다. 현재 자료로 여러 실제 공급자의 지속 수집을 확인하지 못했다. [수집 계약](generic-event-ingestion.md) · [연결 후보 조사](seoul-personal-data-pilot.md) |
| 첫 사용과 설정 비용 | 15 | 4/10 | 공개 가이드와 데모가 있다. 첫 기록도 Compose, OIDC, OpenFGA, 신원·역할·동의, 타입 등록을 요구한다. 외부 사용자 완료 시간은 미측정이다. [공개 가이드](https://github.com/VitaCrew/Super-Planet/blob/6a6ec52046f684c16f1fc47532180c27abd11b71/docs/first-record.md) |
| 개발자와 MCP 연동 | 10 | 6/10 | MCP와 소스 전용 HTTP, 예제와 로컬 실행이 확인됐다. 주요 호스트별 실제 OAuth 연결·쓰기·철회를 확인한 공개 호환 표는 찾지 못했다. [로컬 실행](experiments/directus-n8n/super-tower-results.json) |
| 데이터 제어와 신뢰 | 10 | 7/10 | 같은 사람의 두 AI 중 하나만 도메인 접근을 철회하는 실측과 보존·복원 후 삭제 절차가 있다. 실제 운영 환경의 복원 증거는 확인하지 못했다. [실험](experiments/directus-n8n/README.md) · [복원 절차](privacy-erasure-and-backup-restore.md) |
| 운영 안정성 | 10 | 5/10 | 접수·커밋 분리, 재시도, 추적·대조 기능이 있다. 기본 JetStream은 단일 노드다. 노드 유실 복구와 장기 부하는 미검증이다. [수집 계약](generic-event-ingestion.md) · [운영 대조](watch-tower-runtime-patterns.md) |
| 운영자 업무 수행 | 10 | 5/10 | 소스 추적·경보, 정정 승인, 동의 철회 CLI가 있다. 팀용 화면에서 앱별 동의 목록·철회와 모든 후속 작업 탐색을 제공할 경로는 추가가 필요하다. [운영 화면 평가](super-tower-operator-console-references-2026-12-03.md) |
| 포지셔닝과 대체 비용 | 10 | 6/10 | 범용 대안은 유사 흐름을 만들 수 있다. 이번 실험에서는 별도 SQL과 워크플로를 구성했다. 현재 공개 설명은 어떤 첫 연결로 어떤 반복 업무를 해결하는지 약하다. [실험](experiments/directus-n8n/README.md) · [공개 설명](https://github.com/VitaCrew/Super-Planet) |
| 공개 배포와 채택 준비 | 5 | 3/10 | 소스, 데모와 설치 가이드, 별도 PR의 API/Core CI 성공을 확인했다. 공개 GitHub Releases와 태그는 0개였다. [릴리스](https://github.com/VitaCrew/Super-Planet/releases) · [공개 CI](https://github.com/VitaCrew/Super-Planet/actions/runs/46898177050) |
| **합계** | **100** | **54.5/100** | 외부 팀 도입 관점의 출시 준비도. |

## 시장과 경쟁

- **Directus**의 즉시 가치는 기존 SQL과 관리 UI/API다. Super Planet가 앞서는 사례는 실적 정정이 목표와 후속 요청에 함께 작용할 때다. 기존 24개 조건의 Super Planet 핵심 시나리오 80.0점과 SQL 백엔드 51.7점은 서로 다른 가중치의 점수다. 유료·Grant Directus의 60.0점과 78.3점에는 문서 가산이 들어갔다. [Directus 공식 문서](https://directus.com/docs/) · [동일 조건 재계산](super-tower-directus-licensed-scorecard-2026-12-03.md)
- **n8n과 Home Assistant**는 소스와 실행 환경으로 함께 사용할 수 있다. 단순 알림이나 이미 연동된 기기 한두 개를 보는 팀이 Super Planet를 도입할 이유는 약하다. [n8n 실행 화면](https://docs.n8n.io/workflows/executions/all-executions/) · [Home Assistant 연결 목록](https://www.home-assistant.io/integrations/)
- **Supermemory**는 문서와 대화에서 기억을 찾는 요구의 대안이다. Super Planet는 출처 있는 기록, 목표 판정, 정정으로 달라진 결과를 보여줄 때 구분된다. [Supermemory 제품](https://supermemory.ai/product/)

수요, 반복 사용, 유료 의향은 **판정 보류**다. 공개 스타 0과 포크 0은 유통 신호이며 고객 수를 보여주지 않는다. 내부 활성 사용이나 매출 자료는 제공받지 않았다. 설치 지원이나 관리형 서비스에 대한 지불 의향은 가설로 둔다. [공개 저장소](https://github.com/VitaCrew/Super-Planet)

## 다음 의사결정

1. **대표 흐름 하나로 도입 비용을 잰다.** 일정과 시간 기록 같은 실제 외부 소스 두 곳을 연결해 계획 대비 실적을 재조회하고, 실적 정정으로 결과가 달라지는 사례를 고정 버전에서 재현한다. 첫 유효 조회까지 걸린 시간과 필요한 도움을 기록한다.
2. **외부 팀이 다시 사용하는지 확인한다.** 파일럿 목표로 외부 팀 3곳 중 2곳이 직접 자기 데이터로 첫 결과를 얻고, 두 번째 주에도 실사용 질문을 조회하도록 잡는다. 기존 방법과 비교해 작업 시간과 지원 요청도 기록한다. 이 숫자는 검증 목표다.
3. **반복해서 막히는 구간을 고친다.** 연결 오류라면 외부 어댑터 예제와 진단을, 매번 같은 운영 조회가 필요하면 기존 오픈소스 콘솔 설정을 보강한다. 전용 콘솔과 범용 SQL·GraphQL은 파일럿에서 수요가 확인되면 순서를 다시 잡는다.

## 증거 범위

공개 main은 `6a6ec52`, 로컬 작업 트리 기준 커밋은 `011aa15`다. 공개 main에는 첫 기록 가이드와 데모가 있고, 로컬에는 미커밋 변경과 신규 로컬 파일이 있었다. 랜딩과 데모의 HTTP 200, 별도 PR 커밋 `5f97879`의 API/Core CI 성공, 기존 실험 JSON을 입력으로 한 점수 재계산을 확인했다. Windows Docker 엔진에 연결되지 않아 이번에는 전체 서비스를 재실행하거나 첫 설치 시간을 재지 않았다. [공개 main](https://github.com/VitaCrew/Super-Planet/tree/6a6ec52046f684c16f1fc47532180c27abd11b71) · [기존 로컬 실행값](experiments/directus-n8n/super-tower-results.json)
