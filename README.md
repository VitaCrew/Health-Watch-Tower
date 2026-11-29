<p align="center">
  <img src="docs/assets/health-watch-tower-logo.png" width="120" height="120" alt="">
</p>

<h1 align="center">Health Watch Tower</h1>

<p align="center"><strong>개인 건강관리 플랫폼</strong></p>

<p align="center">
  AI가 건강 계획을 조회하고 실제 수행을 기록해, 다음 확인이나 담당자 검토로 이어갑니다.
</p>

<p align="center">
  <a href="#로컬에서-실행"><strong>로컬에서 실행</strong></a> ·
  <a href="#ai-연결"><strong>AI 연결</strong></a> ·
  <a href="#데이터-카탈로그"><strong>데이터 카탈로그</strong></a> ·
  <a href="#사용-예시"><strong>사용 예시</strong></a> ·
  <a href="#작동-방식"><strong>작동 방식</strong></a>
</p>

## Overview

Health Watch Tower는 개인 건강정보, 의료기관 진료정보, 외부 정보를 한곳에 모아 AI가 일상 건강관리에 활용할 수 있도록 연결합니다.

외부 정보에는 식약처의 식품 영양성분과 의약품 정보, Open Food Facts·USDA의 식품 데이터, Strong·Hevy에서 내보낸 운동 이력이 포함됩니다.

![운동 계획 조회부터 수행 기록, 계획 비교, 다음 확인 및 담당자 검토까지의 흐름과 Health Watch Tower의 데이터 처리 및 활용 서비스 개요](docs/assets/health-watch-tower-overview.png)

**예시** · 운동을 마치고 AI에 이렇게 말할 수 있어요.

> **나**　오늘 스쿼트 40kg으로 8회씩 2세트 했어. 기록해줘.
>
> **AI**　오늘 계획 3세트 중 수행한 2세트를 기록했어요. 다음 운동 전에 다시 확인할까요?

## Quick Start

### 로컬에서 실행

Docker Compose와 별도로 확보한 런타임 소스가 필요합니다. 먼저 [로컬 실행 준비](docs/local-setup.md#환경-설정)에 따라 환경을 설정한 뒤, 소스 루트에서 PowerShell로 기동합니다.

```powershell
docker compose --env-file target/avatar-docker.env -f docker-compose.avatar-mvp.yml up -d
curl.exe -f http://127.0.0.1:17842/healthz
```

`/healthz`가 HTTP 200을 반환하면 Health Watch Tower API가 준비된 상태입니다.

### AI 연결

로컬 **Watch Tower MCP** 주소는 `http://127.0.0.1:17842/mcp`입니다. AI 에이전트는 이 인터페이스로 건강 계획을 조회하고, 수행을 기록하고, Timetable에서 개인 건강 기록을 함께 봅니다.

개인 기록을 사용하려면 [계정 연결, 동의 및 OpenFGA 관계](docs/local-setup.md#개인-기록-접근-권한)를 먼저 설정합니다. 오늘 운동 계획을 준비한 뒤 AI에 **“오늘 운동 계획 보여줘”**라고 요청하면 등록된 운동 종목과 목표 세트·횟수를 확인할 수 있습니다.

## 사용 예시

| 예시 | 해볼 수 있는 일 |
| --- | --- |
| [운동 계획과 실제 수행](example/workout-plan-and-actual.md) | 오늘 계획을 불러오고 수행 기록을 다음 점검이나 트레이너 검토로 연결합니다. |
| [기존 운동 기록 가져오기](example/workout-csv-import.md) | Strong·Hevy CSV를 미리 보고 가져온 뒤 운동 기록을 확인합니다. |
| [수면 기록 비교](example/sleep-review.md) | 수면 기록을 기간별로 비교하고 누락된 날짜를 확인합니다. |
| [식사 기록과 영양 확인](example/meal-and-nutrition.md) | 식사 기록을 확인해 저장하고, 하루 영양 합계와 담당자 검토를 살펴봅니다. |
| [수분 섭취 기록](example/water-intake.md) | 마신 물을 기록하고 오늘 기록된 양을 합산합니다. |
| [복약 확인](example/medication-confirmation.md) | 예정된 복약 기록을 조회하고 실제 응답을 남깁니다. |
| [웨어러블 활동 기록 확인](example/wearable-activity.md) | 연결된 기기의 걸음 수와 운동 세션을 살펴봅니다. |
| [개인 건강 상태 갱신과 후속 확인](example/health-state-follow-up.md) | 새 기록이 HSM에 반영되고 확인이나 검토로 이어지는 흐름을 살펴봅니다. |
| [낙상 이벤트 이후 안부 확인](example/fall-event-follow-up.md) | 연동 기기의 낙상 의심 이벤트 이후 사용자 상태를 확인하는 목표 시나리오입니다. |
| [여러 기록을 함께 보는 사전 확인](example/combined-signal-check-in.md) | 수면과 운동 기록을 함께 살펴 다음 계획을 확인하도록 알리는 목표 시나리오입니다. |
| [AI 접근 권한과 동의 철회](example/ai-access-and-consent.md) | 읽기 권한과 쓰기 권한이 요청 결과에 어떻게 반영되는지 확인합니다. |

## 작동 방식

```mermaid
flowchart TD
    subgraph Agent["AI Agent"]
        AI["AI Agent 클라이언트"]
        Workflow["기존 Cron · Workflow<br/>응답·미응답·기한 확정"]
    end
    AI -->|"/mcp"| MCP["Health Watch Tower MCP"]
    Workflow -->|"확정 결과 · 기존 MCP 호출"| MCP
    MCP -->|"권한 검사"| Access["권한 · 동의 · 감사"]
    Access -->|"계획·기록 조회와 관리"| Timetable["Timetable<br/>계획·기록 검증과 연결"]
    Access -->|"검토 요청 등록"| Followup["후속 업무와 담당자 배정"]
    Devices["기기 · 클라우드"] --> Collect["웨어러블 수집 · 정규화"]

    subgraph DB["DB"]
        PlanData[("Plan · 계획")]
        Original[("Record · 개인 건강 이벤트<br/>personal_health_record")]
        Canonical[("교차 제공자 대표 기록 조회<br/>운동·수면 유형 · 시작·종료 시각 일치")]
        Revision[("기록 변경 이력")]
        StateEvent[("이벤트 저널 · 전달 대기열")]
        RuleData[("규칙 버전 · 평가 이력")]
        Wearable[("웨어러블 세션·제공자 요약<br/>wearable_record · 상세")]
        Series[("월 파티션 시계열 원본<br/>heart_rate_sample · hrv_sample · gps_point")]
        Summary[("시간 구간별 집계<br/>wearable_series_summary · revision")]
    end

    Timetable -->|"계획 조회·등록·변경"| PlanData
    PlanData ---|"계획 ID · 버전"| Original
    Timetable -->|"기록 조회·저장·정정·삭제"| Original
    Original -->|"중복 대표 행 선택, 출처 보존"| Canonical
    Timetable -->|"버전과 삭제 여부 보관"| Revision
    Timetable -->|"같은 트랜잭션에서 변경 이벤트 기록"| StateEvent
    StateEvent -->|"상태 이벤트 적용 · 전달 재시도"| HSM["HSM · 개인 건강 상태 갱신"]
    Workflow <-->|"검토 실행 · 요청 키"| MCP

    Collect --> Wearable
    Wearable -->|"수면·운동 세션을 공통 기록에 반영"| Original
    Wearable -->|"수면·운동 세션 상세"| Timetable

    Collect -->|"고빈도 표본 정규화·분리 저장"| Series
    Series -->|"dirty bucket 큐로 변경 합치기"| Summary
    Summary -->|"버킷별 재집계 · 단조 revision"| StateEvent
    Summary -->|"기간 요약 조회"| Timetable
    Summary -->|"멱등 요약 변경 outbox"| StateEvent
    Access -->|"동의 확인 후 지정 구간 상세 조회"| Series

    Original -.->|"버전을 지정한 기록"| Decision["규칙 관리와 평가"]
    Decision -.->|"규칙과 평가 결과 저장"| RuleData
    RuleData -.->|"활성 규칙"| Decision
    RuleData -.->|"당시 입력과 규칙 버전"| Replay["과거 판정 재현과 후보 규칙 시험"]
    RuleData -.->|"평가에서 생성한 상태 이벤트"| StateEvent
    RuleData -.->|"평가에서 생성한 검토 요청"| Followup
```

AI Agent는 기존 Workflow로 결과를 확정하고 MCP를 통해 Health Watch Tower에 기록합니다. Watch Tower는 개인 건강 기록·수정 이력·시계열 표본·집계·HSM 이벤트를 자체 PostgreSQL에 저장합니다. 기록 쓰기는 멱등 키로 같은 Workflow 실행의 재호출을 중복 저장하지 않습니다. Watch Tower는 검토 요청의 전달 대기, Workflow가 전달한 업무 기한, 실행 heartbeat timeout을 감시하고 미전달·기한 초과·실행 중단 참조를 MCP로 노출합니다. 실행 중인 AI Agent는 설정된 timeout보다 자주 `heartbeat_followup_workflow`를 호출해야 합니다. 기본 timeout은 5분이며 `watch_tower.workflow_delivery_policy`에서 1분~1시간 범위로 조정합니다. 원본 기록이 정정되면 이전 revision에 연결된 후속 Workflow를 취소 상태로 만들고 `get_followup_delivery_alerts`에서 AI Agent에 전달합니다. AI Agent는 실제 실행을 멈추고 부수효과를 확인해 `ack_followup_cancellation`으로 결과를 남기며, 보상이 필요한 요청은 완료될 때까지 알림에 남습니다. Heartbeat 경보는 실행이 살아 있지 않음을 나타내며 사람의 응답 기한을 연장하거나 변경하지 않습니다.

**Timetable**은 날짜별 계획과 실제 기록을 함께 조회하고 관리하는 공통 MCP 모듈입니다. `get_personal_health_timeline`이 계획과 기록을 한 흐름으로 읽고, `timetable_write`가 계획 변경과 기록 입력·정정·삭제를 받습니다. 기록은 저장 전에 계획 ID와 버전을 확인해 연결하며, 각 기록 유형의 세부 검증·저장은 소유 모듈에 위임합니다.

독립 실행과 통합 Compose는 같은 `watch-tower-api` 이미지와 마이그레이션을 사용합니다. 각 배포는 자체 PostgreSQL을 사용합니다. OpenHuman UI는 AI Agent의 프론트엔드로 동작하며 기존 백엔드를 사용합니다. AI Agent는 Health Watch Tower와 MCP로 통신합니다.

두 배포 모두 `get_personal_health_timeline`으로 계획과 운동·식사·복약·수면 기록을 함께 조회하고, `timetable_write`로 계획·기록 생성·정정·삭제를 처리합니다. 쓰기는 소유 모듈에서 검증하고 공통 원본 및 revision을 갱신합니다. HSM 저널·outbox가 변경을 반영하며 기록 정정·삭제 후 상태 재생을 지원합니다.

정정·삭제는 원본의 버전과 변경 이력에 남습니다. 변경 경로에 따라 이벤트를 같은 트랜잭션에서 저널에 기록하거나 전달 대기열에 저장합니다. Watch Tower는 대기열에 저장된 이벤트의 전달을 재시도할 수 있습니다. **HSM(Health State Machine)**은 이벤트를 적용해 개인 건강 상태를 갱신합니다.

기존 **AI Agent Workflow**가 확인 응답·미응답과 기한을 실행에 남깁니다. 예약된 확인은 Cron이 시작하고, 확정된 기록은 MCP로 공통 원본에 저장합니다. 담당자 검토가 필요하면 Watch Tower가 검토 요청을 기록에 연결하고 현재 동의와 권한을 확인해 배정한 뒤 Workflow로 실행합니다.

### 시계열 데이터 분리

식사·복약 결과·운동 실적과 수면·운동 세션은 발생 시각이나 시작·종료 시각을 가진 공통 개인 건강 이벤트로 조회합니다. `avatar_hsm.wearable_record`는 제공자별 웨어러블 세션과 요약을 유지하고, 고빈도 표본은 아래 전용 테이블에 둡니다. Timetable은 건강 이벤트·세션·시계열 구간 요약을 함께 조회합니다.

심박 표본, 타임스탬프가 있는 정규화 HRV 표본, GPS 좌표는 같은 PostgreSQL의 `avatar_hsm.heart_rate_sample`, `avatar_hsm.hrv_sample`, `avatar_hsm.gps_point` 월별 RANGE 파티션에 저장합니다. 제공자·출처·원본 식별자를 유지하며, 기존 웨어러블 세션 행은 세션 메타데이터와 제공자 상세의 원본으로 남습니다. 현재 기본 보존 기간은 심박 90일, HRV 365일, GPS 30일입니다. 기존 설치의 초기 전환은 원본 테이블을 계속 서비스하면서 원본 변경을 새 파티션 테이블에 복제하고, HSM worker가 유형별 1,000행씩 반복 백필합니다. 데이터가 따라잡히면 worker가 짧은 `ACCESS EXCLUSIVE NOWAIT` 이름 교체를 시도하고, 읽기·쓰기 중이면 다음 주기에 재시도합니다. 전환 중에는 기존 테이블을 계속 사용합니다. 백필은 유효 보존기간 안의 표본만 옮기며, 만료된 행은 설정된 보존 정책대로 정리합니다. 전환 후 HSM worker는 UTC 기준 보존기간 시작 월부터 미래 25개월까지 파티션을 유지하고, 보존기간이 지난 완전한 월 파티션은 제거합니다. 해당 월의 자료가 이미 DEFAULT 파티션에 있으면 새 파티션 생성을 건너뛰고 기존 행은 그대로 조회되며 보존 만료 후 최대 2,000개씩 정리합니다. 1일을 초과한 미래 표본 시각은 거부해 DEFAULT에 장기 미래 데이터가 쌓이고 이후 파티션 생성이 막히는 것을 예방합니다. 값은 `avatar_hsm.wearable_series_retention`에서 유형별로 조정합니다.

기존 심박 envelope의 원본 표본은 전용 테이블로 옮긴 뒤 `wearable_record.payload`에서 제거합니다. Samsung/Health Connect/HealthKit, Apple Health export, Google Health, FIT 및 Garmin 상세 경로도 전용 저장소와 연결해 보존기간이 끝난 원본 경로를 정리합니다. 심박·HRV 정규화 표본은 각자의 90일·365일 보존기간을 따릅니다. 표본 변경은 dirty bucket에 합쳐지고 HSM worker가 500개씩 최대 10회(한 주기 최대 5,000개) 재계산해 대량 가져오기에서 행마다 같은 집계를 반복하지 않습니다. 각 배치는 별도 DB 호출로 끝나며 5분(심박·GPS) 또는 1시간(HRV) 단위 집계 revision과 HSM outbox는 같은 트랜잭션에서 갱신됩니다. 대기열은 `queued_at` 인덱스로 오래된 항목부터 처리하며, 5,000개 이상이거나 가장 오래된 항목이 5분 이상 대기하면 HSM worker가 경고 로그를 남깁니다. GPS 거리는 첫 좌표를 제외하고, 정확도가 있을 때 최대 50m, 점 간격 최대 120초, 이동량은 5m 또는 두 점 정확도 합보다 커야 하며, 최대 속도는 15m/s로 제한합니다. 정확도 정보가 없는 구간에는 정확도 필터를 적용할 수 없고 나머지 필터만 적용합니다. HSM worker는 outbox를 bucket별 현재 상태 projection과 상태 저널에 멱등 적용하고, 재시작 후 미전달 항목을 이어 처리합니다. Bucket revision은 삭제·재삽입 뒤에도 단조 증가하며 이벤트 키에 subject ID를 포함합니다.

Timetable은 운동·수면 기록 중 유형과 시작·종료 시각이 정확히 같은 행을 원본 ID가 달라도 한 그룹으로 묶습니다. 대표 행은 `watch_tower.record_source_priority`의 공급자 우선순위로 선택하고 `also_reported_by`와 `also_reported_source_record_ids`에 모든 출처 ID를 남깁니다. 우선순위는 `set-record-source-priority` 운영자 CLI로 바꾸며 변경 행위자와 이전·새 우선순위가 append-only 감사 테이블에 기록됩니다. 시간 구간이 겹치지만 정확히 같지 않은 운동·수면은 최대 5개 후보와 겹친 초·짧은 구간 대비 비율을 노출합니다. 담당자가 `review_record_overlap` MCP 쓰기로 `duplicate` 또는 `distinct`를 판정하면 두 기록 ID와 revision, 검토자, 시각이 `watch_tower.record_overlap_review`에 append-only로 저장됩니다. `duplicate`는 선택된 대표 기록에 검토된 원본으로 표시하고 중복 후보 행은 Timetable에서 접습니다. `distinct`는 둘 다 계속 표시하지만 재검토 후보에서 제외합니다. 어느 기록이 정정되면 이전 revision에 매인 결정은 더 이상 적용되지 않고 새 후보 검토가 필요합니다. 자동 시간 근접 병합은 하지 않습니다.

`get_personal_health_timeline`은 기간별 집계를 공통 타임라인에 포함합니다. MCP `wearable_series`는 최대 7일 구간의 집계와 세션을 지정한 원본 표본 페이지를 제공하며, 기기 연결·해당 데이터 grant와 Google 위치 동의를 확인합니다. 기존 FIT의 타임스탬프 없는 RR 간격은 기존 FIT 상세 원본으로 조회합니다. 시계열 HRV 표본에는 실제 타임스탬프가 있는 정규화 입력만 저장합니다.

### 규칙 관리와 평가

규칙은 ZEN decision model의 불변 버전으로 저장합니다. `stage-rule`은 검증된 후보를 draft로 저장하고, `simulate-rule`은 후보와 운영 버전을 입력 스냅샷으로 각각 시험합니다. `publish-rule`은 이전 활성 버전을 retired 처리하고 새 버전을 활성화합니다. 운영자는 MCP 서버 호스트의 로컬 CLI로만 배포하며 MCP 클라이언트가 임의로 운영 규칙을 바꾸지는 않습니다.

| 단계 | 작동 방식 |
| --- | --- |
| 규칙 배포 | `stage-rule`로 draft를 등록하고 입력 샘플로 시험한 뒤 `publish-rule`로 활성화합니다. 활성화와 이전 버전 retired 처리는 한 DB 트랜잭션입니다. 공개된 버전은 편집하거나 재활성화하지 않고 새 버전을 배포합니다. |
| 운영 판정 | 개인 건강 기록 revision 트리거가 활성 규칙 평가를 durable queue에 넣습니다. worker는 불변 revision snapshot과 고정된 규칙 버전으로 평가하고, 결정 ID·입력 hash·결과·HSM 이벤트·queue 완료를 같은 PostgreSQL 트랜잭션에서 기록합니다. 네 worker가 `SKIP LOCKED`로 작업을 나누고 재시도는 결정 ID가 같아 중복 HSM 이벤트를 만들지 않습니다. 실패·장기대기·만료 lease는 `get_followup_delivery_alerts`에 별도 규칙 평가 경보로 노출됩니다. |
| 정정과 상태 갱신 | 새 revision은 미처리 이전 평가를 supersede하고 현재 활성 규칙의 새 평가를 큐에 넣습니다. 같은 rule ID의 새 버전 판정은 이전 버전의 활성 판정을 `superseded`로 바꾸고, 검토 의도가 바뀌면 기존 Workflow 취소 요청과 새 revision/규칙 버전 연결을 기록합니다. 같은 검토 의도면 기존 Workflow를 중복 생성하지 않고 새 판정에 연결합니다. 늦게 도착한 과거 revision 판정은 활성 상태가 되지 않습니다. `replay-rule-decision`은 과거 snapshot과 당시 버전으로 재현만 하며 운영 side effect는 실행하지 않습니다. |
| 후보 시험과 안전 경계 | `simulate-rule`은 저장된 draft/active/retired 버전으로 주어진 입력을 평가하고 HSM이나 Workflow를 변경하지 않습니다. 판정 결과는 자동 진단이나 치료 지시가 아닙니다. 유효한 `follow_up`(reason_code, role, urgency)은 판정과 같은 트랜잭션에 Workflow 전달 대기로 기록합니다. AI Agent가 실제 Workflow로 전달하기 직전에 OpenFGA 관계와 identity mapping을 다시 확인합니다. 권한 있는 담당자가 없으면 pending 요청을 전달 경보에 남깁니다. |

운영자 CLI는 Watch Tower 호스트에서 `AVATAR_HSM_DATABASE_URL`을 설정하고 JSON을 stdin으로 전달합니다. 규칙 배포는 `stage-rule`/`publish-rule`을 사용합니다. 기록 유형, ZEN `decision_model`, `actor`를 입력하며, 후보 평가는 `simulate-rule`, 저장된 기록 재현은 `replay-rule-decision`을 사용합니다. 대표 출처 우선순위 변경은 `set-record-source-priority`에 `{"source_prefix":"garmin","priority":20,"actor_identity":"operator-id"}`를 전달합니다. 같은 우선순위를 다시 지정하면 변경 없이 반환합니다. 변경 이력은 `watch_tower.record_source_priority_audit`에 남습니다. Timetable의 시간 구간 겹침 검토는 `review_record_overlap`으로 idempotency key, 두 record ID/revision과 `duplicate` 또는 `distinct`를 제출합니다. 쓰기 정책·동의·OpenFGA 관계와 MCP 감사 로그를 통과하며, 같은 key 재시도는 한 번만 기록되고 새 key로 남긴 최신 결정이 이전 결정을 대체합니다.

## 데이터와 권한

- AI는 사용자가 허용한 범위에서 기록을 읽거나 남길 수 있습니다.
- AI가 제출한 검토 요청은 저장된 기록에 연결되며, Health Watch Tower는 현재 권한을 확인해 담당자를 배정합니다.
- 동의를 철회하면 해당 범위에서 AI가 새로 요청하는 접근이 차단됩니다. [AI 접근 권한과 동의 철회](example/ai-access-and-consent.md)
- [아키텍처 평가 개선 현황](docs/assessment-remediation.md)에서 반영된 항목과 남은 기술 게이트를 확인할 수 있습니다.
- subject 및 단일 건강 기록 파기와 백업 복원 후 재파기 절차는 [개인정보 파기·복원 runbook](docs/privacy-erasure-and-backup-restore.md)을 따릅니다. subject·record hash tombstone manifest는 별도 암호화 저장소에 보관하고, 복구 후 MCP를 열기 전에 재적용합니다.
- 일반 기록 정정·삭제는 revision 이력을 보존하는 논리 삭제입니다. 별도의 `erase-subject` 운영 명령은 Health Watch Tower DB와 OpenFGA 관계를 물리 파기합니다. 외부 웨어러블 제공자, AI Agent Workflow 복사본, DB 백업 파기는 각 시스템의 절차가 필요합니다.
- HSM 재생은 수정된 원본 사실과 인과관계가 연결된 판정 이벤트로 현재 상태 projection을 다시 만듭니다. 판정에는 입력 기록·revision·hash와 rule version이 붙고, 기록이 정정되거나 늦은 과거 revision 판정이 도착하면 projection에서 `superseded` 처리됩니다. rule worker는 정정된 현재 revision을 자동 평가하지만 이미 취소 요청된 외부 Workflow를 새 판정에서 자동 재배정하지는 않습니다. 상세 경계는 [아키텍처 평가 개선 현황](docs/assessment-remediation.md)을 따릅니다.

### 개인 기록 물리 파기

보존 의무가 없고 삭제 요청이 확인된 공통 개인 기록은 운영자가 `erase-personal-record` 명령으로 파기할 수 있습니다. 운동·식사·복약·수면·수분·근력 기록을 지원하며, 운동을 파기하면 Fitness 세트와 계획 연결도 공통 기록의 FK cascade로 함께 삭제합니다. 연결된 AI Agent Workflow가 있으면 요청 즉시 해당 개인의 일반 MCP 건강 조회·기록 변경을 일시 차단하고 대기 중 규칙 평가를 중단합니다. 취소·보상 확인 도구만 hold 중에도 사용할 수 있습니다. 모든 Workflow가 중지·정리됐다는 ACK를 받을 때까지 명령은 `erased:false`를 반환하며 원본 삭제를 보류합니다. ACK 후 같은 명령을 다시 실행하면 revision snapshot, HSM 규칙 판정, Fitness 연결도 파기하고 저널을 재생합니다. 웨어러블 원본과 FHIR 진료 원본은 소유 모듈의 파기 절차를 사용합니다. `watch_tower.record_retention_hold`에 유효한 법적·운영 보존 근거가 있으면 파기를 거부합니다. 명령 자체는 Watch Tower 감사 로그에 행위자와 subject를 남깁니다.

```powershell
@'
{"subject_id":"SUBJECT_ID","record_id":"RECORD_ID","actor_identity":"OPERATOR_ID","confirmation":"ERASE SUBJECT_ID/RECORD_ID"}
'@ | cargo run --manifest-path services/watch-tower-api/Cargo.toml -- erase-personal-record
```

계정 전체의 Watch Tower 내부 파기는 `erase-subject`로 요청합니다. 이 경로는 활성 보존 hold가 없는지 검사한 다음 subject 상태를 `active → erasing`으로 전환하고, subject ID의 SHA-256 tombstone을 먼저 커밋합니다. 이 동안 기존 MCP identity 해석·담당자 매핑·역할 부여·계정 재연결은 차단됩니다. tombstone은 재시도 가능한 파기 상태를 유지하고 동일 subject ID가 새 계정으로 다시 생성되는 일을 막습니다. 그 뒤 OpenFGA에서 해당 개인 객체와 연동 identity가 가진 관계 tuple을 제거합니다. 검토 Workflow가 대기·실행 중이거나 이미 끝났으면 그 취소와 보상/데이터 제거 ACK를 기다린 뒤 실제 DB 파기를 수행합니다. 첫 실행이 `erased:false`와 `awaiting_workflow_cancellation:true`를 반환하면 AI Agent가 `get_followup_delivery_alerts`를 조회하고 실행을 중단하며, 기록 파기 사유이면 Workflow 저장 데이터에서 해당 기록도 제거한 뒤 `ack_followup_cancellation`을 호출해야 합니다. 보상이 필요하면 완료 후 `compensation_completed`로 ACK합니다. 모든 ACK가 끝난 뒤 같은 `erase-subject` 입력을 다시 실행합니다. 그 다음 HSM·공통 기록·FHIR·웨어러블·후속 업무·Fitness 소유 스키마의 subject 행을 FK 자식부터 삭제합니다. Fitness의 owner ID는 identity link와 건강 기록 provenance에서 해석하며, 다른 subject와 공유된 owner ID가 발견되면 파기를 거부합니다. 감사 행은 subject 연결자를 비우고 최소 행위 기록만 남깁니다. OpenFGA 또는 DB 작업이 실패해도 `erasing` 상태와 해시 tombstone이 남으므로 같은 요청으로 재시도할 수 있습니다. 외부 tuple을 먼저 차단하므로 실패 중 접근은 제한된 상태로 남습니다.

백업 복원 뒤의 재파기는 [개인정보 파기·복원 runbook](docs/privacy-erasure-and-backup-restore.md)에 따라 `export-erasure-manifest`와 `reapply-erasure-manifest`를 사용합니다. manifest는 별도 저장해야 합니다.

```powershell
@'
{"subject_id":"SUBJECT_ID","actor_identity":"OPERATOR_ID","confirmation":"ERASE SUBJECT/SUBJECT_ID"}
'@ | cargo run --manifest-path services/watch-tower-api/Cargo.toml -- erase-subject
```

이 명령은 Watch Tower가 직접 소유한 PostgreSQL 데이터와 OpenFGA 관계까지만 파기합니다. 외부 웨어러블 제공자 데이터, 이미 복사된 AI Agent Workflow 데이터, PostgreSQL 백업은 각 외부 시스템의 파기·보존 절차가 별도로 필요합니다. 보존 예외와 파기 범위는 데이터 처리 목적 및 적용 법령에 따라 운영 정책으로 확정해야 합니다. 개인정보보호법 제21조는 불필요해진 개인정보의 파기와 법령상 보존 예외를, 위치정보법 제23조는 개인위치정보 파기를 별도로 규정합니다. [개인정보보호법 제21조](https://www.law.go.kr/lsLinkCommonInfo.do?lsJoLnkSeq=1029331499) · [위치정보법 제23조](https://law.go.kr/lsLinkCommonInfo.do?chrClsCd=010202&lsJoLnkSeq=1029559963)

## 데이터 카탈로그

[내가 남긴 기록](#내가-남긴-기록) · [기기에서 가져오는 데이터](#기기에서-가져오는-데이터) · [클라우드 연결](#클라우드-연결) · [파일 가져오기](#파일-가져오기) · [의료기관 진료정보](#의료기관-진료정보) · [식품과 의약품 참고 데이터](#식품과-의약품-참고-데이터)

아래 표는 구현된 수집·조회 경로를 기준으로 합니다. 기기·계정·동의 범위에 따라 가져올 수 있는 데이터가 달라집니다. 공급자별 운영 계정과 실기기 연동 검증 범위도 다릅니다.

### 내가 남긴 기록

| 데이터 | 기록하는 항목 |
| --- | --- |
| 운동 계획과 수행 | 종목, 목표 세트·반복·중량, 실제 수행한 세트·반복·중량, 연결된 계획 항목 |
| 식사와 영양 | 음식명, 섭취량, 열량, 탄수화물·단백질·지방, 하루 섭취 합계 |
| 수분 | 마신 양과 시각, 하루 섭취 합계 |
| 복약 | 예정된 복약과 실제로 복용했는지 또는 건너뛰었는지에 대한 응답 |

### 기기에서 가져오는 데이터

| 출처 | 수집하는 데이터 | 연결 조건 |
| --- | --- | --- |
| **Apple HealthKit** | 걸음·거리·고도·에너지, 보행·러닝·사이클·수영·잠수·설상 운동·휠체어 지표, 운동 강도와 GPS 경로, 수면 단계·호흡 방해 기록, 심박·HRV·심박 회복·VO₂ Max, 산소포화도·폐기능, 체성분·혈압·혈당·체온·혈중알코올, 수분·영양소, 명상, 기기가 기록한 소음·일광·자외선 노출 | iPhone·Apple Watch에서 읽기 허용 |
| **Android Health Connect** | 걸음, 거리, 에너지, 층 수·고도 변화, 활동 강도, 운동·세트·경로·속도·파워·케이던스, 휠체어 활동, 수면, 심박·HRV·호흡·산소포화도·VO₂ Max, 체성분·혈당·혈압·체온·피부 온도, 기초대사량, 수분·영양소, 명상 | 호환 Android·동기화 앱과 항목별 읽기 동의 |
| **Samsung Health Data SDK** | 걸음·일일 활동·목표, 운동·GPS 경로, 에너지 점수, 수면 단계·점수, 심박·산소포화도, 체성분·혈압·혈당·체온·피부 온도, 식단·수분, 지원 기기의 심장 리듬 알림·수면 무호흡 기록 | SDK 포함 앱과 항목별 동의. 리듬·무호흡 데이터는 SDK 1.1과 지원 기기 필요 |

### 클라우드 연결

| 출처 | 수집하는 데이터 | 연결 조건 |
| --- | --- | --- |
| **Google Health** · Fitbit, Pixel Watch | 걸음·거리·에너지·층 수·고도, 활동 강도·좌식 시간, 심박과 심박 구간·HRV·산소포화도, 수면 단계·호흡, 운동·수영 구간·TCX 경로, VO₂ Max, 키·체중·체지방·혈당·체온. 별도 권한으로 ECG·리듬 알림과 식사·수분 | 승인된 Google Health 프로젝트와 OAuth |
| **Garmin Connect Personal** | 운동·FIT 원본, 심박, 수면·단계, 공급자 일일 요약, 주기·증상과 관련 기록 | 개인 API 키 |
| **Garmin Health** · 사업자 연동 | 일일·구간 활동, Move IQ, 운동 상세·FIT, 수면·낮잠, 심박·야간 HRV·호흡수·산소포화도, 스트레스·Body Battery, 체성분·혈압·VO₂ Max·피부 온도 편차, 지원되는 주기 기록 | Garmin 파트너 승인과 사용자 OAuth |
| **Oura** | 수면 단계·심박·HRV, 운동, 활동·수면·준비도·스트레스·회복탄력성·취침 권장 시간, 휴식 모드, 권한에 따른 산소포화도·호흡 교란·심혈관 나이·VO₂ Max·가이드 세션 | Oura OAuth와 항목별 동의 |
| **WHOOP** | 수면·운동 상세, 사이클·회복, 걸음·소비 에너지, 신체 측정값 | WHOOP OAuth |
| **Polar** | 운동 상세·심박 구간·훈련 부하·FIT, 수면·Nightly Recharge·SleepWise, 일일 활동·연속 심박, Elixir 체온·피부 온도·접촉·ECG·산소포화도, 신체·훈련 프로필 | Polar Flow와 AccessLink OAuth |
| **Suunto** | 운동·FIT, 수면·낮잠, 일일 걸음·활동 에너지, 심박·HRV·산소포화도, 회복 기록 | OAuth와 개발자 구독 키 |
| **COROS** | 운동·멀티스포츠·FIT, 일일 활동, 안정 시 및 수면 심박, HRV, 권한이 있는 수면·낮잠 상세 | 파트너 승인과 사용자 토큰 |
| **Withings** | 수면 단계·코골이·호흡·HRV 시계열, 운동·일일 활동, 체성분·혈압·혈당·체온·산소포화도, ECG 파형, 맥파 속도·혈관 나이·VO₂ Max·기초대사량, U‑Scan 소변 지표 | Withings OAuth와 측정 권한 |
| **Ultrahuman** | 수면 세션·단계·효율, 일일 활동, 시각별 심박·HRV·온도·걸음, 링 일일 지표 | 파트너 OAuth |
| **Sensor Bio** | 수면·단계, 심박·HRV·산소포화도·호흡수, 회복 상세, 걸음·거리·열량과 일일 점수, 운동 | 데이터가 있는 계정과 OAuth |
| **Strava** | 운동 세션 | 활동 읽기 권한 |
| **Hevy** | 운동·세트·반복·중량 | Hevy API 키 |
| **Liftosaur** | 운동 날짜·종목, 원본 Liftoscript, 지원되는 기본 세트 기록 | Liftosaur API 키 |
| **Intervals.icu** | 운동 세션·FIT, 걸음·체중·안정 시 심박·HRV·수면·회복·훈련 부하 | OAuth 또는 개인 시험용 API 키 |

### 파일 가져오기

| 출처 | 가져오는 데이터 | 형식 |
| --- | --- | --- |
| **Apple 건강 내보내기** | 활동·심박·수면·운동·체성분·생체 지표·영양·수분, 운동 원본 통계와 연결된 GPS 경로 | `export.xml` 또는 ZIP. GPX 경로는 ZIP에 포함된 경우 |
| **Strong** | 기존 운동, 종목, 세트·반복·중량 | Strong CSV |
| **Hevy** | 기존 운동, 종목, 세트·반복·중량 | Hevy CSV |

지원 공급자의 **FIT**에는 세션·랩·구간·수영 길이, 심박·HRV·속도·파워·GPS, 세트·센서·이벤트 등이 포함될 수 있습니다. [운동 CSV 가져오기 예시](example/workout-csv-import.md)

### 의료기관 진료정보

| 출처 | 가져오는 데이터 | 연결 조건 |
| --- | --- | --- |
| **연결한 의료기관 데이터 제공자** | 환자 연결 정보, 진단·상태, 검사·관찰 결과, 알레르기·불내성, 처방 요청 | 환자 연결 확인과 쓰기 동의, 지원하는 FHIR R4 형식 및 KR Core 프로필 설정 |

의료기관 데이터 가져오기 경로가 구현돼 있습니다. 실제 의료기관 계정 연동은 검증 전입니다.

### 식품과 의약품 참고 데이터

| 출처 | 조회하는 데이터 | 조회 방법 |
| --- | --- | --- |
| **식품의약품안전처 식품영양성분 데이터** | 국내 식품명, 기준량, 열량과 영양성분 | 식품명 검색 · 공공데이터포털 API 키 |
| **식품의약품안전처 e약은요** | 제품명, 제조사, 효능·용법, 주의사항·상호작용·이상반응 등 공개 제품 정보 | 제품명 검색 · 공공데이터포털 API 키 |
| **Open Food Facts** | 포장식품명, 바코드와 공급자가 제공한 영양성분 | 바코드 검색 |
| **USDA FoodData Central** | 식품명, 기준량과 영양소 | 식품명 검색 · USDA API 키 |

## Run the server

See the [runtime setup](docs/runtime.md) for the standalone MCP server and PostgreSQL.
