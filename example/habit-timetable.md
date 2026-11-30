# 건강 기록과 습관을 함께 추적하기

건강 도메인에 읽기·쓰기 권한을 부여한 뒤 공통 MCP 도구를 호출합니다.

## 습관 만들기

`create_data_habit`으로 주 3회 운동 목표를 만듭니다.

```json
{
  "domain_id": "health",
  "record_type": "exercise",
  "aggregation": "count",
  "title": "주 3회 운동하기",
  "cadence": "weekly",
  "target_value": 3,
  "timezone": "Asia/Seoul",
  "starts_on": "2026-11-30"
}
```

스트레칭처럼 직접 체크하는 습관은 `aggregation: "checkin"`을 사용합니다. 완료한 날에는 `write_data_habit`에 `operation: "check_in"`, 습관 ID, `local_date`, `status: "completed"`를 전달합니다.

## 계획과 기록 연결하기

- `write_data_plan`에 `domain_id`, `record_type`, `operation: "create_plan"`, `request_key`, `planned_at`, `payload`를 전달해 계획을 만듭니다.
- `write_data_record`에 `operation: "create_record"`, 기록 유형, `request_key`, `occurred_at`, `payload`를 전달합니다. 예를 들어 수분 500mL는 유형 `water`와 `{"ml":500}`으로 기록합니다. 계획에 연결할 때는 해당 유형의 연결 규칙에 맞춰 `plan_id` 또는 항목별 `plan_target`을 전달합니다.
- `get_data_timetable`에 `domain_id: "health"`, `start`, `end`를 전달하면 기간 내 기록, 계획과 수행 연결, 습관 진행률을 확인할 수 있습니다.
- 기록을 정정하거나 삭제할 때는 `write_data_record`에 해당 작업, 기록 ID, 유형, `expected_revision`을 전달합니다. 다음 조회에 변경된 집계가 반영됩니다.

운동을 세트별로 추적하려면 `exercise` 계획의 `payload.targets`에 목표를 순서대로 넣습니다. 예를 들어 `{"exercise_id":"bench_press","variant_id":"barbell"}`를 두 번 넣으면 목표가 두 개 생깁니다. 운동 기록의 `items`에는 아래처럼 실제 수행한 세트만 넣습니다. `get_data_timetable`의 계획 항목에서 연결된 실제 세트를 확인할 수 있습니다.

```json
{
  "payload": {
    "exercise_id": "bench_press",
    "variant_id": "barbell",
    "reps": 10,
    "load_kg": 40,
    "load_mode": "barbell_total",
    "set_type": "work"
  },
  "plan_target": {"plan_id": "<plan ID>", "plan_revision": 1, "position": 1}
}
```

[예시 목록](README.md)
