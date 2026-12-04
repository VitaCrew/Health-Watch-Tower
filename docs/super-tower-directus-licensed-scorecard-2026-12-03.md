# Directus 유료·Grant와 Super Planet 동일 기준 재채점

2026년 12월 3일 · 기존 24개 조건과 두 가중치 적용

## 결과

| 기준 | Directus 12.7 Core | Directus Team·Enterprise 또는 활성화된 Grant | Super Planet |
| --- | ---: | ---: | ---: |
| 가중치 적용 전 | 15/24 | **16/24** | 17/24 |
| Super Planet 핵심 시나리오 | 53.3/100 | **60.0/100** | 80.0/100 |
| 범용 SQL 백엔드 | 76.7/100 | **78.3/100** | 51.7/100 |

기존 24개 조건에서 **한 공통 저장 모델에서 도메인 범위 필터 적용**만 Directus의 0점에서 문서 근거 1점으로 변경했다. 이 조건은 권한·동의 축의 세 조건 중 하나다. 핵심 관점에서는 `20 × 1/3`점, 범용 관점에서는 `5 × 1/3`점을 더했다. 가중치와 나머지 23개 평가 조건은 [기존 점수표](super-tower-directus-scorecard-2026-12-03.md)를 그대로 사용했다.

## 실측과 문서 근거

| 증거 | 확인한 내용 |
| --- | --- |
| **Core 실측** | 하나의 공유 컬렉션에 도메인 행 필터 정책을 생성하는 요청에 HTTP `403 RESOURCE_RESTRICTED`, 범주 `custom_permission_rules_enabled`가 반환됐다. 도메인별 읽기 컬렉션 두 개와 별도 서비스 계정으로 분리 조회·철회는 검증했다. [원시 결과](experiments/directus-n8n/directus-n8n-results.json) |
| **유료·Grant 공식 문서** | Directus의 기능표는 Custom Access Policies를 Core의 제공 범위 밖으로 표시한다. Directus의 Item Permissions는 같은 컬렉션에서 행에 필터 규칙을 적용한다. Grant 공식 안내도 Custom Access Policies를 명시한다. 이 조건을 문서 근거로 가산했다. [에디션 비교](https://directus.com/pricing) · [행 필터 규칙](https://directus.com/docs/guides/auth/access-control#item-permissions) · [Grant](https://directus.com/oig) |
| **유료·Grant 실행 범위** | 별도 라이선스를 활성화한 인스턴스의 MCP 교차 조회·철회는 실행하지 않았다. 기존 Core 관찰값 5개 가산 항목과 문서 10개 가산 항목을 기준으로 이어받고, 유료·Grant 전용 문서 근거 1개를 추가했다. |
| **Super Planet 실측** | 같은 주체의 두 클라이언트를 실제 OpenFGA와 로컬 발급 토큰으로 확인했다. 교차 접근 및 공부 동의 철회는 각각 HTTP `403`, 업무 조회는 유지됐다. 기존 17점 중 15점은 로컬 실행 증거, 2점은 문서·코드 근거다. [원시 결과](experiments/directus-n8n/super-tower-results.json) |

## 동일한 8개 축

| 평가 축 | Core | 유료·Grant | Super Planet |
| --- | ---: | ---: | ---: |
| 관리 UI·범용 API | 3/3 | 3/3 | 0/3 |
| MCP 기반 기능 | 3/3 | 3/3 | 3/3 |
| 권한·동의 | 1/3 | **2/3** | 3/3 |
| 외부 수집·재시도 | 1/3 | 1/3 | 3/3 |
| 계획·실적·목표 | 1/3 | 1/3 | 3/3 |
| 리비전·편집 | 2/3 | 2/3 | 2/3 |
| 자동화·후속 작업 | 2/3 | 2/3 | 1/3 |
| 배포·데이터 수명주기 | 2/3 | 2/3 | 2/3 |

권한·동의 축의 마지막 조건은 **같은 사용자에 연결한 두 MCP 클라이언트에 독립적인 도메인 동의를 걸고 한 클라이언트만 철회**하는 것이다. Directus 공식 문서는 OAuth 토큰이 연결한 사용자의 Directus 권한을 상속하고 `mcp:access` 스코프를 사용한다고 설명한다. 행·필드 정책은 공유 컬렉션에서 권한을 나누는 근거가 된다. 같은 사용자에 연결한 클라이언트별 도메인 동의까지 확인할 공식 근거는 확보하지 못했다. [Directus MCP OAuth](https://directus.com/docs/guides/ai/mcp/oauth) · [Directus 접근 제어](https://directus.com/docs/guides/auth/access-control)

다른 가산 기준은 기존 비교와 같다. Directus의 내장 Flow로 정정 후 합계를 갱신한 값은 이미 Core 1점에 들어 있다. 동일 키 재전송과 충돌, 반복 발생 ID 유지와 계획·실적 연결, 예상 리비전 불일치 거절, 실행 중 후속 작업 취소·확인에는 앞선 실험의 커스텀 구성이 있었다. 이번에 검토한 라이선스 기능에서 이 조건들을 제품 경로로 충족한다는 새 증거는 확인하지 못했다. 일회용 관리형 소스 연결과 타입별 보존·복원 후 삭제 명세도 기존 판정을 유지했다. SSO, 좌석·컬렉션·Flow 한도는 이번 24개 조건에 별도 점수가 없다. [기존 24개 조건](super-tower-directus-scorecard-2026-12-03.md) · [Directus 단독 Flow 실행값](experiments/directus-n8n/directus-native-flow-results.json)

실무상 변화는 **같은 컬렉션을 유지하면서 도메인별 행 수준으로 분리할 수 있다는 것**이다. 앞선 Core 실험에서 읽기 권한을 표현하기 위해 만들었던 두 읽기 컬렉션을 행 정책으로 대체하는 설계를 검토할 수 있다. 현재 증거 수준은 문서다.

## 재계산

```powershell
python -B docs/experiments/directus-n8n/verify-scorecard.py --licensed-directus
```

이 옵션은 기본 점수표와 실험 JSON을 먼저 확인한 뒤, 유료·Grant 문서 근거로 Directus 한 셀만 바꿔 다시 계산한다. [문서 근거로 변경한 셀](experiments/directus-n8n/comparison-scorecard-licensed-overlay.json) · [검증 코드](experiments/directus-n8n/verify-scorecard.py)
