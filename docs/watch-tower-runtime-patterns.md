# Super Planet 런타임 패턴

## 준비 상태와 수집 장애

- `/healthz`는 API 프로세스의 생존 확인에 사용한다. `/readyz`는 DB 읽기, 설정된 OpenFGA 모델 조회, JetStream 수집과 소비, 규칙 작업 루프 상태를 돌려준다. 해당 의존성이 설정되지 않은 항목에는 `null`을 반환한다.
- DB 읽기가 되는 동안 `/readyz`는 HTTP 200을 반환하며 나머지 의존성 장애는 `status=degraded`로 표시한다. DB 읽기에 실패하면 HTTP 503을 반환한다.
- 이벤트 저장용 JetStream 확인을 받지 못하면 HTTP와 MCP에서 `event_ingest_temporarily_unavailable`을 반환한다. 같은 이벤트 키로 재시도하면 기존 중복 검증이 적용된다. 브로커 초기화와 소비자 재연결은 백그라운드에서 시도한다.

## 일정 예외

`create_data_habit`의 `schedule.exceptions`에 날짜별 예외를 넣거나, `write_data_habit`의 `set_occurrence_exception` 작업으로 한 날짜를 수정한다. 생성 시 일정의 `local_time`과 요일 규칙이 원본 발생일을 결정한다. 이동한 일정의 발생일과 ID는 유지되고 시간과 완료율 집계 구간은 이동한 시각을 따른다. 날짜별 키는 `YYYY-MM-DD`다.

```json
{
  "operation": "set_occurrence_exception",
  "domain_id": "study",
  "recurring_action_id": "<id>",
  "occurrence_date": "2026-12-02",
  "expected_revision": 1,
  "exception": {"action": "move", "planned_at": "2026-12-03T09:00:00+09:00"}
}
```

`{"action":"skip"}`은 완료율 분모에서 제외한다. `exception=null`은 정규 일정을 복원한다. 실제 기록이 연결된 발생일이나 별도로 삭제한 계획에는 예외 수정을 거부한다.

## MCP 레코드 리소스와 조회 예산

`resources/templates/list`는 등록된 데이터 계약 버전과 보존된 레코드 리비전 URI 템플릿을 제공한다. `describe_data_type`은 계약 버전 링크를 반환한다. `resources/read`에서 링크를 열 때마다 현재 사용자, 도메인 읽기 권한, 동의, 소유권, 공유 제한 및 보존 정책을 검사한다. 수정 전 리비전을 읽을 수 있는 동안에도 삭제나 삭제 요청이 발생하면 접근이 종료된다. MCP 2026-07-28에서 `Mcp-Name` 헤더에 리소스 URI를 전달한다. [MCP 리소스 규격](https://modelcontextprotocol.io/specification/2026-07-28/server/resources)

`query_data_sql`은 PostgreSQL 읽기 전용 쿼리를 최대 3초 동안 실행하고 결과는 최대 100행, 256 KiB까지 반환한다.

## 시계열 빈 구간 확인

수집기는 소스 토큰으로 `POST /ingest/v1/source/series-empty-window`에 `kind`, `start`, `end`를 제출해 해당 구간에서 수집이 끝났고 샘플이 0건임을 확인할 수 있다. 나중에 해당 구간에 저장된 샘플은 빈 구간 확인보다 우선한다.

## 소스 토큰 교체

관리자는 `POST /ingest/v1/sources/{source_id}/rotation`에 `subject_id`, `domain_id`, `operation`, `next_token`을 전달한다. `next_token`은 암호학적 난수 32바이트의 패딩 없는 Base64URL 문자열이다. `stage`에서 `overlap_seconds`를 60–86,400초로 지정할 수 있고 기본값은 3,600초다.

같은 토큰으로 `stage`를 재시도하면 기존 만료 시각을 반환한다. 새 토큰으로 접수한 이벤트, 시계열 샘플 또는 레코드가 실제로 저장된 뒤 `finalize`가 가능하다. 만료나 `cancel`은 후보를 종료한다. `finalize`는 이전 토큰을 폐기하고 소스 취소는 두 토큰의 접근을 닫는다. MQTT 발행자 자격 증명은 전용 연결 수명주기를 따른다.

## 운영 대조 및 인시던트

운영자 도구 `get_runtime_reconciliation`은 `subject_id`, `domain_id`, `start`, `end` 범위에서 이벤트 접수 원장과 저장 행의 불일치, 품질 보류·거절, 오래된 규칙 작업을 조회한다. 기간은 최대 7일이고 기본 응답 한도는 100건이다. 운영자가 세부 사례를 확인할 수 있도록 페이로드 없이 상태와 식별자만 반환한다.

`get_followup_delivery_alerts`의 `incident_groups`는 반환한 페이지의 원본 항목을 처리 단계, 도메인, 소스 또는 종류, 원인으로 묶는다. 그룹 키는 페이지에 걸쳐 같고 현재 페이지 건수, 첫·마지막 시각과 원본 참조를 포함한다.

## OpenFGA 전환 검증

```sh
python services/watch-tower-api/openfga/compare_models.py path/to/candidate.fga --docker
```

기준 모델과 후보 모델에 동일한 고정 테스트 데이터를 적용한다. Check, ListObjects, ListUsers 중 하나라도 기준 계약과 다르면 실패한다. 필요하면 `--baseline`으로 다른 기준 모델을 지정한다. [OpenFGA 모델 테스트](https://openfga.dev/docs/modeling/testing)
