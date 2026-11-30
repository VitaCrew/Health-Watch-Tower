# Watch Tower 공용 수집 구조의 이전과 이후 {#watch-tower-source-migration}

**제공자별 실행 스크립트를 공용 외부 워커로 통합합니다.** AI Agent가 MCP에서 최초 연결을 시작하면, 기기나 워커가 권한을 받아 백그라운드에서 수집합니다. Watch Tower는 공통 스키마로 검증하고 저장합니다.

- 현재 작업 트리에는 Hevy·Liftosaur·Oura·WHOOP·Strava용 실행 스크립트가 8개 있습니다.[](source:collector-entrypoints)
- 기록 전용 소스는 이미 MCP로 등록할 수 있습니다. MQTT 발행 권한과 이벤트·시계열 소스 연결은 추가 구현이 필요합니다.[](source:current-onboarding)

@answer scope="현재 작업 트리와 구현 제안 · 실기기 검증 전"
@meta locale=ko
@source collector-entrypoints title="현재 외부 수집기 실행 경로" path=evidence/collector-readme.md lines=15:108
@source current-onboarding title="현재 MCP 소스 등록과 관리 경로" path=evidence/ingestion.md lines=38:53
@source existing-intake title="현재 HTTP 시계열과 MQTT 이벤트 수집" path=evidence/ingestion.md lines=87:127
@source bridge-output title="현재 Telegraf 구독과 단일 소스 토큰" path=evidence/telegraf.conf lines=9:46
@source rollout-scope title="소스 스냅샷의 출처" path=evidence/README.md lines=1:7

## 이전 · 제공자별로 실행하던 경로 {#before}

@architecture id=before-path title="현재 작업 트리의 데이터 흐름"
| services | Hevy · Liftosaur 등 | external |
| scripts | 제공자별 스크립트 | backend | source:collector-entrypoints |
| direct | MQTT 발행 기기 | external |
| bridge | Mosquitto → Telegraf | messagebus | source:bridge-output |
| api | Watch Tower 공통 API | backend | source:existing-intake |
| store | Watch Tower DB | database |
| services > scripts | API·웹훅 |
| scripts > api | HTTP·MCP | emphasis |
| direct > bridge | MQTT 이벤트 |
| bridge > api | HTTP |
| api > store | 검증·저장 | emphasis |

Oura 심박은 HTTP 시계열로, Hevy·Liftosaur 운동 본문은 MCP 기록으로 보냅니다. 기본 MQTT 브리지는 토큰 하나로 한 사용자·도메인·소스에 귀속합니다.[](source:collector-entrypoints)[](source:bridge-output)

## 이후 · 최초 연결을 어떻게 인계하나 {#onboarding}

@sequence id=setup-flow title="목표 · 한 번 연결"
| actor agent | AI Agent | frontend |
| actor mcp | Watch Tower MCP | backend | source:current-onboarding |
| actor worker | 공용 워커 또는 기기 | external |
| phase | 최초 연결 · 구현 예정 |
| agent | mcp | 소스 연결 요청 | emphasis |
| mcp | agent | 소스별 등록 결과 | return |
| agent | worker | 일회용 연결 정보 전달 | security |
| worker | mcp | 연결 수락 · 발행 권한 활성화 | emphasis |

Watch Tower는 사용자 동의와 허용 유형을 확인한 뒤 소스별 발행 권한을 발급합니다. 외부 API를 읽는 워커는 제공자 계정 승인과 자격 증명을 관리합니다. 연결이 끝나면 워커가 구독·폴링 상태를 유지합니다. 연결 철회 시 해당 소스의 MQTT 발행 권한과 Watch Tower 입력 권한을 함께 회수합니다.

## 이후 · 연결한 뒤 데이터는 어디로 가나 {#after}

@architecture id=after-path title="목표 · 공용 워커와 MQTT 수집"
| upstream | 외부 API · 웹훅 | external |
| worker | 공용 외부 워커 | backend |
| device | MQTT 지원 기기 | external |
| broker | 공용 MQTT 브리지 | messagebus |
| intake | Watch Tower 공통 API | backend |
| saved | Watch Tower DB | database |
| upstream > worker | 원본 데이터 |
| worker > broker | 이벤트·시계열 | emphasis |
| device > broker | 이벤트·시계열 |
| broker > intake | 소스별 검증 | security |
| worker > intake | MCP 기록 |
| intake > saved | 유형별 저장 | emphasis |

워커는 소스 설정에서 인증 방식, 조회·웹훅 방식, 필드 매핑을 읽습니다. Hevy 변경 피드 처리나 Liftosaur 세트 표기 파싱처럼 별도 로직이 필요한 부분은 기존 함수를 재사용합니다. 일정, 체크포인트, 재시도, 중복 방지, 전송은 한 워커가 담당합니다.[](source:collector-entrypoints)

브로커는 발행 자격 증명으로 소스별 토픽 접근을 제한합니다. 브리지는 토픽에 등록된 소스를 기준으로 사용자·도메인을 매핑합니다. 이벤트는 기존 JetStream 경로로, 시계열은 기존 샘플 검증·저장 경로로 전달합니다. 운동 기록 본문은 공통 MCP에서 수정·삭제와 리비전을 유지합니다.[](source:existing-intake)

## 어떻게 전환하나 {#migration}

| 순서 | 작업 | 완료 기준 |
| --- | --- | --- |
| 1. 외부 수집 통합 | Hevy·Liftosaur부터 조회와 변환을 공용 워커에 연결합니다. 그다음 Oura·WHOOP·Strava의 웹훅과 백필을 옮깁니다. | 동일 원본에서 기록 ID, 세트, 수정·삭제 결과가 기존 경로와 일치합니다. |
| 2. 최초 연결과 브리지 연결 | 기록 전용 MCP 등록을 바탕으로 이벤트·시계열 권한을 추가합니다. 브리지의 단일 토큰을 소스별 권한 매핑으로 확장합니다. | 사용자 두 명의 소스를 동시에 연결해 교차 발행을 차단하고 소스 하나의 철회를 검증합니다. |
| 3. 기존 수집에서 전환 | 공용 워커가 기존 소스 ID와 체크포인트를 인계받은 뒤 해당 소스의 기존 실행을 정지합니다. | Agent를 종료하고 워커를 재시작해도 누락·중복 없이 수집됩니다. 실제 웨어러블 한 대에서 초기 연결부터 저장까지 확인합니다. |
