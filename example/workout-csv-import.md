# 기존 운동 기록 가져오기

> “Strong에서 내보낸 파일에 어떤 운동이 있는지 먼저 보여줘. 확인하고 가져올게.”

1. Strong 또는 Hevy에서 CSV를 내보내고 외부 클라이언트에서 운동 기록과 세트 항목을 등록된 스키마에 맞게 변환합니다.
2. 변환된 기록을 확인한 뒤 출처와 원본 식별자를 포함해 공통 기록 API로 보냅니다.
3. 날짜별 운동 기록을 조회해 가져온 세트가 반영됐는지 확인합니다.

[정규화된 기록 제출](../docs/generic-event-ingestion.md#submit-agent-normalized-source-records) · [예시 목록](README.md)
