# 서울 거주자 본인 데이터 실증 조사

조사일 2026-12-02. 실증 대상은 서울 거주 32세 남성 한 명이다. 휴대폰 OS, 웨어러블, 자치구, 실제 이용 앱과 계정 권한은 확인 전이다. 표의 연결 가능성은 공식 문서와 현재 작업 트리 기준이며, 본인 로그인·키 발급·실데이터 수신·배포는 이번에 수행하지 않았다.

**가장 빨리 검증할 조합은 보유 휴대폰의 걸음·수면·운동, 본인 일정, 서울 날씨·대기질, 나의건강기록에서 선택한 검진값이다.** 이미 보유한 기기와 계정으로 시작하고, 연결 유형을 하나씩 추가하면 데이터가 어디서 들어왔고 어떤 결과를 만들었는지 확인하기 쉽다.

## 국가가 보유한 본인 기록

| 출처 | 얻을 수 있는 것 | 본인 1인 실증 | 반복 수집 경로 |
|---|---|---|---|
| [나의건강기록·건강정보 고속도로](https://www.khis.kr/menu.es?mid=a10214000000) | 건보 진료·검진 이력, 심평원 투약, 질병청 예방접종, 참여 병원 진료·진단·검사·처방 등 | 본인인증 후 필요한 기록만 조회·저장·전송. 실제 다운로드 형식과 필드 범위는 본인 앱에서 확인 | [활용기관 신청](https://www.myhealthway.go.kr/portal/index?page=Organization%2FPortal%2FPortalFunction%2FOrFunctionServiceUse), 테스트베드와 FHIR 연계 |
| [국민건강보험 검진 결과](https://www.nhis.or.kr/static/html/guide/sub2_010503.html) | 과거 검진값과 결과, 검진 예정 확인에 필요한 정보 | 로그인 후 비교할 검진일·항목을 선택. 종합검진 결과는 해당 병원 앱·발급 문서도 확인 | 건강정보 고속도로의 해당 항목부터 검토 |
| [심평원 내가 먹는 약 한눈에](https://www.hira.or.kr/rb/dur/form.do?pgmid=HIRAA050300000100) | DUR 점검 후 조제된 약 중심의 투약 이력, 등록한 알레르기·부작용 | 본인 조회 후 필요한 항목만 가져오기. 처방·조제·실제 복용은 각각 다른 사건으로 저장 | 건강정보 고속도로 활용기관 연계 |
| [예방접종도우미](https://nip.kdca.go.kr/irhp/index.jsp) | 본인 예방접종 내역·증명서 | 조회·증명서 또는 나의건강기록. 건강 일정에 필요한 접종일·종류만 선택 | 건강정보 고속도로 활용기관 연계 |
| [정부24 공공 마이데이터](https://www.mydata.go.kr/pc/intro/serviceIntro.do) | 주민·납세·건보 자격·연금 등 서비스별 행정정보 | 본인 열람·제공 또는 해당 전자증명서 발급. 청년지원 매칭은 연령·거주 구·가구 및 소득 구간으로 시작 | 승인된 이용기관이 서비스 목적에 맞는 묶음정보 API 사용. [수행 가이드](https://adm.mydata.go.kr/images/guide_250410.pdf) |
| [홈택스](https://www.hometax.go.kr/)·[국민연금](https://www.nps.or.kr/)·[고용24](https://www.work24.go.kr/) | 의료비·소득 증빙, 가입·납부·고용 관련 자료 | 해당 서비스에서 필요한 증빙·발급 파일을 얻거나 필요한 항목만 입력. 의료비는 결제·세무 기록으로 취급 | 기관별 제휴·공공 마이데이터 묶음정보 여부 확인 |
| [금융결제원 오픈뱅킹](https://openapi.kftc.or.kr/service/openBanking)·[금융 마이데이터](https://www.fsc.go.kr/po010101/83150) | 은행 거래, 카드 청구 등 서비스별 계정 정보 | [어카운트인포](https://www.payinfo.or.kr/)는 본인 확인용. 식비·운동비 분석은 은행·카드사에서 제공하는 거래내역 파일로 시작 | 오픈뱅킹은 이용계약·승인 경로. 금융 마이데이터 사업자 연계는 별도 검토 |
| [개인정보 전송요구권](https://pipc.go.kr/np/cop/bbs/selectBoardArticle.do?bbsId=BS074&nttId=11815) | 대상 사업자가 보유한 본인 데이터의 이전 요청 | 배달·쇼핑·통신처럼 내보내기가 불분명한 앱은 사업자별 적용 대상, 유예기간, 제공 항목, 형식 확인 | 제3자 전송은 지정·협의 등 제도별 요건에 따름 |

32세라면 국민건강보험 일반검진의 실제 대상 여부, 마지막 검진일, 남성 이상지질혈증 항목의 적용 여부를 공단에서 확인할 가치가 있다. 일반검진 주기는 가입·근무 유형에 따라 달라진다. 검진수치에는 측정일, 단위, 기관, 해당 검사표의 참고범위를 함께 저장한다. [공단 검진 안내](https://www.nhis.or.kr/lm/lmxsrv/main/moviePopup.do?seqMovie=73) · [검진 주기](https://www.nhis.or.kr/lm/lmxsrv/law/lawFullContent.do?SEQ=28&SEQ_HISTORY=23154)

## 서울과 전국의 공개 데이터

| 출처 | 가져올 데이터 | 첫 활용 |
|---|---|---|
| [기상청 단기예보](https://www.data.go.kr/data/15084084/openapi.do) | 격자별 시간대 기온·강수·습도·바람 | 일정 시작 전 운동·이동 환경 |
| [에어코리아](https://www.data.go.kr/data/15073861/openapi.do) | 측정소별 PM2.5·PM10·오존, 대기질 예보 | 야외 활동 시점의 환경 기록. 관측·예보와 측정소 시각 표시 |
| [서울 실시간 도시데이터](https://data.seoul.go.kr/SeoulRtd/) | 주요 장소별 혼잡도, 교통·환경, 주차, 따릉이, 행사 | 방문할 장소 기준으로 조회. 서울 전체가 같은 해상도로 제공되는지 가정하지 않음 |
| [서울 열린데이터광장](https://data.seoul.go.kr/)·[따릉이 대여소](https://data.seoul.go.kr/dataList/datasetView.do?currentPageNo=1&infId=OA-15493&serviceKind=1&srvType=A) | 지하철·버스, 공공체육시설·공원·문화시설, 대여소 가용 자전거 등 | 거주·생활권의 운동 장소와 이동 옵션. 본인 탑승·이용 기록은 별도 출처 |
| [국립중앙의료원 병·의원](https://www.data.go.kr/data/15000736/openapi.do)·[응급의료기관](https://www.data.go.kr/data/15000563/openapi.do) | 진료과·기관·위치·운영 정보, 응급실 가용 정보 | 주변 병원 및 연락처 조회. 가용 정보에는 조회 시각 표시 |
| [식약처 식품영양](https://www.foodsafetykorea.go.kr/api/newDatasetDetail.do?svc_nm=&svc_no=I2791)·[K-FIND](https://various.foodsafetykorea.go.kr/nutrient/industry/openApi/info.do) | 음식·가공식품 영양 기준값 | 음식명 또는 바코드와 섭취량을 입력해 보강. 100g·1회분 기준, 제품 일치 여부와 제공 단위 보존 |
| [식약처 의약품 허가정보](https://www.data.go.kr/data/15095677/openapi.do) | 제품명·성분 등 허가정보 | 내 처방 데이터에 원문 제품 정보 연결 |
| [온통청년 API](https://www.youthcenter.go.kr/cmnFooter/openapiIntro/oaiDoc)·[공공서비스 혜택 API](https://www.data.go.kr/data/15113968/openapi.do)·[서울 청년몽땅정보통](https://youth.seoul.go.kr/) | 청년 주거·일자리·교육·복지 등 공고, 연령·지역·신청 일정 | 32세와 서울로 후보를 찾고, 자치구·소득·취업 상태·모집 마감은 공고별 판정 |
| [손목닥터9988](https://onhealth.seoul.go.kr/plus/web/announcement/app-info)·[서울 청년 마음건강](https://youth.seoul.go.kr/youthConts.do?key=2310100076)·[119 안심콜](https://www.nfa.go.kr/nfa/safetyinfo/emergencyservice/urelaxcallservice) | 건강관리·지원사업·긴급 등록 서비스 | 해당 서비스의 참여·신청 경로. Super Planet에서 본인 기록을 읽는 공개 API는 확인되지 않음 |

## 휴대폰과 건강·운동 앱

| 출처 | 수집 가능한 데이터 | 접근과 조건 |
|---|---|---|
| Android Health Connect | 걸음, 심박, 수면, 운동, 체중·체성분, 영양·수분, 기타 지원 측정값 | 기기 SDK, 항목별 동의. 백그라운드와 과거 데이터는 추가 읽기 권한. 소스 앱이 공유하는 항목만 들어옴. [Android 데이터 유형](https://developer.android.com/health-and-fitness/health-connect/data-types) |
| iPhone·Apple Watch HealthKit | 걸음·운동·수면·심박, 체중·영양 등 | 권한을 부여한 iOS 앱에서 읽기. 백필용 Apple 건강 ZIP/XML을 본인이 내보낼 수 있음. [HealthKit](https://developer.apple.com/documentation/healthkit/reading-data-from-healthkit) · [Apple 내보내기](https://support.apple.com/en-ca/guide/iphone/iph5ede58c3d/ios) |
| Galaxy Watch·Samsung Health | 활동·수면·운동, 심박과 지원 지표 | Health Connect 경로 우선. 부족한 항목은 Samsung Health Data SDK 직접 읽기 검토. 기기·SDK 버전에 따른 차이와 배포용 파트너 절차가 있음. [Samsung 앱 등록](https://developer.samsung.com/health/data/process.html) |
| Fitbit·Pixel Watch·Google Health | Google Health에 동기화된 활동·수면·운동·생체 지표 | Google Health API와 OAuth, 스코프별 검증 요건. 레거시 Fitbit Web API/OAuth는 2026-11-02 종료. Google Fit 연동은 마이그레이션 경로 사용. [Google Health](https://developers.google.com/health/about) · [검증](https://developers.google.com/health/app-verification) · [Google Fit 이전](https://developer.android.com/health-and-fitness/health-connect/migration/fit/faq) |
| Garmin Connect | 본인 계정의 지원 활동·헬스 데이터 | Personal API 키를 본인이 발급하고 토큰으로 교환. 다중 사용자 경로는 기업용 Health API. [Personal FAQ](https://developer.garmin.com/gc-developer-program/personal/personal-faq) · [기업용](https://developer.garmin.com/gc-developer-program/enterprise/health-api/) |
| Strava | 활동·운동 요약, 승인 범위 내 상세 | 공식 API/OAuth 또는 내보내기. 최근 API·MCP 정책 변화가 있어 신규 앱 접근 및 AI 사용 범위는 계정 등록 전에 확인. [Strava 공식 FAQ](https://support.strava.com/en-us/articles/15401526-strava-api-and-mcp-faq) |
| Oura·WHOOP·Polar·Withings | 수면·회복·활동·심박·체성분 등 업체별 지표 | 사용자 OAuth, 보유 기기와 계정 조건에 따라 선택. [Oura](https://support.ouraring.com/hc/en-us/articles/4415266939155-The-Oura-API) · [WHOOP](https://developer.whoop.com/) · [Polar](https://www.polar.com/accesslink-api/) · [Withings](https://developer.withings.com/) |
| Hevy·Strong·Liftosaur·Intervals.icu·Concept2 | 세트·횟수·중량, 훈련 부하, 로잉 기록 등 | Hevy는 공식 개발자 경로, Strong은 CSV. Liftosaur·Intervals.icu는 기존 HSM 경로의 계정 설정 확인. Concept2 공식 개발자 페이지는 이번 조사에서 403을 반환해 기존 연동 근거와 본인 Logbook 기능으로 확인 필요. [Hevy](https://developers.hevy.com/) · [Strong](https://help.strongapp.io/article/235-export-workout-data) · [Concept2](https://log.concept2.com/developers/) |
| Suunto·COROS·Ultrahuman·Sensor Bio | 운동 세션·수면·심박·회복 등 | 기존 HSM 문서에 경로가 있는 후보. 기기를 실제 가지고 있을 때 승인·구독키·OEM 조건과 지원 필드 재확인 |
| 체중계·혈압계·혈당계·실내 센서 | 측정값·단위·시각, 선택적으로 실내 온습도·CO₂ | 제품이 이미 내보내는 Health Connect·HealthKit·공식 API·CSV 사용. 기기가 없는 항목은 필요성이 생길 때 추가 |
| 음식·물·카페인·음주·기분·증상·복약 | 종류, 양, 시각, 주관적 상태, 복약 완료 | 앱으로 안 들어오는 항목은 짧은 수동 기록. 영수증의 구매와 섭취, 처방과 복용은 별도로 확인 |

## Google, 국내 생활 앱, 업무·디지털 기록

| 출처 | 본인 데이터로 쓸 범위 | 실증 방식 |
|---|---|---|
| Google Calendar·Tasks | 운동·업무·약속 시간, 반복 일정, 할 일 | 읽기 OAuth로 지정 캘린더·리스트만 연결하거나 ICS 최초 가져오기. 우선 시작·종료·종류·완료 상태. [Calendar 스코프](https://developers.google.com/workspace/calendar/api/auth) · [Tasks API](https://developers.google.com/workspace/tasks) |
| Google Sheets·Drive·Forms | 본인 운동·지출·식사표, 선택한 문서·폼 응답 | 파일 선택과 제한 권한, 또는 CSV. [Drive 권한](https://developers.google.com/workspace/drive/api/guides/api-specific-auth) · [Sheets API](https://developers.google.com/workspace/sheets/api) |
| Gmail | 예약·주문·영수증 | 처음에는 선택 메일에서 필요한 영수증 필드만 가져오기. 자동 동기화는 Gmail 스코프, 저장 방식과 검증 요건 점검. [Gmail 스코프](https://developers.google.com/workspace/gmail/api/auth/scopes) |
| Google Maps 타임라인·Google Takeout | 기기에 남은 방문·이동 이력, 선택 서비스 아카이브 | Maps 타임라인은 기기 내보내기 안내 기준. 위치는 우선 구 단위·이동 시간으로 가공. Maps 장소·길찾기는 별도의 API. [타임라인](https://support.google.com/maps/answer/6258979?co=GENIE.Platform%3DAndroid) · [Takeout](https://support.google.com/accounts/answer/3024190) · [Maps Platform](https://developers.google.com/maps) |
| YouTube·Google 내 활동 | 채널·구독·재생목록, 별도의 시청·검색 이력 | YouTube Data API는 지원 리소스에 사용. 시청·검색 이력은 Takeout 또는 Data Portability API의 지원 지역·스코프·앱 심사 확인. [YouTube Data API](https://developers.google.com/youtube/v3) · [Portability 스코프](https://developers.google.com/data-portability/user-guide/scopes) |
| 카카오톡·카카오맵·카카오 T | 메시지 발송, 장소 조회, 이용·결제 영수증 | 카카오톡 공개 메시지 문서는 발송 경로. 대화 이력 및 택시 이용 이력은 본인 앱의 제공 기능과 선택 영수증으로 확인. [카카오톡 메시지](https://developers.kakao.com/docs/latest/ko/message/common) · [카카오 로컬](https://developers.kakao.com/docs/latest/ko/local/common) |
| 네이버 지도·캘린더·예약·쇼핑·네이버페이 | 장소, 계정 인증, 본인이 필요한 일정·예약·구매 내역 | 로그인·검색·캘린더 문서의 지원 범위를 각각 확인. 예약·구매 이력은 선택 확인서·영수증 우선. [네이버 API 목록](https://developers.naver.com/docs/common/openapiguide/apilist.md) · [캘린더](https://developers.naver.com/products/login/calendar/calendar.md) |
| 쿠팡·배민·쿠팡이츠·요기요 | 주문일·메뉴·금액·상점 | 소비자 구매이력을 읽을 수 있는 공개 API는 확인되지 않음. 주문 화면·이메일·카드 영수증에서 선택한 필드 사용. 쿠팡 주문 개발자 문서는 판매자용. [쿠팡 판매자 개발자 센터](https://developers.coupangcorp.com/) |
| 교통카드·티머니·택시·따릉이 | 본인 승차·결제·대여 이력 | 각 계정의 내역 조회·파일 지원 확인. 공개 교통 API는 노선·정류장·대여소 정보에 사용 |
| Android 디지털 웰빙·iOS 스크린 타임 | 앱별 사용 시간, 사용 시간대 | Android는 사용자 사용정보 접근을 받은 `UsageStatsManager` 후보. iOS는 FamilyControls entitlement와 데이터 사용·공유 제약을 별도 검토. [Android](https://developer.android.com/reference/android/app/usage/UsageStatsManager) · [Apple](https://developer.apple.com/documentation/familycontrols/requesting-the-family-controls-entitlement) |
| Notion·Microsoft 365·GitHub·Slack | 공유한 페이지, 일정·할 일, 작업 이력·메시지 일부 | 실제 사용하는 서비스에서 선택 페이지·캘린더·리포지토리부터 연결. 업무 계정은 워크스페이스 승인과 데이터 범위 확인. [Notion](https://developers.notion.com/) · [Microsoft Graph](https://learn.microsoft.com/en-us/graph/overview) · [GitHub](https://docs.github.com/en/rest) · [Slack](https://api.slack.com/) |

## 현재 Super Planet에서 실행할 때

- 현재 작업 트리의 [공통 수집 계약](generic-event-ingestion.md)은 source token과 subject·domain·허용 타입을 연결한다. 시간의 흐름에 따라 쌓이는 샘플은 `/ingest/v1/series`, 발생 사건은 `/ingest/v1/events`, 수정할 수 있는 검사·일정·식사 기록은 `write_data_record` 또는 관리형 연결의 records write 경로를 사용한다.
- [인접 OpenHuman 기기 연동 문서](../../../openhuman-mvp/docs/avatar-device-integrations.md)는 모바일 Health Connect·HealthKit·Samsung SDK와 HSM 공급자 연동, Apple 건강 파일 가져오기를 기술한다. 이 문서의 기본 저장·조회 경로는 HSM PostgreSQL·MCP다. 현재 Super Planet의 범용 API까지 연결되었는지 여부는 실제 collector와 본인 subject로 확인해야 한다.
- 1인 실증에서 연결은 **건강 샘플**, **일정**, **선택 의료기록**, **공개 환경 데이터** 단위로 부여한다. 데이터마다 제공자·기기·원본 ID·측정 또는 발생 시각·수신 시각·원래 단위·동기화 범위를 남긴다. 일 기준은 Asia/Seoul을 사용한다. 수치가 비어 있으면 미기록으로 남기고, 기기·앱 양쪽에서 들어온 동일 활동은 두 번 집계하지 않는다.
- 일정은 시간과 분류부터, 환경은 사용자가 선택한 자치구나 활동 장소부터, 의료기록은 선택한 검사 결과부터 시작한다. 의료 PDF, 원본 위치, 메시지·금융 원문이 필요할 때는 해당 목적과 동의 범위를 먼저 확인한다. 본인 실증용 자격 증명은 로컬 환경이나 비밀 저장소에 넣는다.

## 7일 실증 순서와 확인 기준

| 순서 | 가져올 것 | 완료 기준 |
|---|---|---|
| 1 | 현재 쓰는 휴대폰·웨어러블에서 최근 7일 걸음·수면·운동 | 본인 앱에 존재하는 각 유형을 Super Planet 본인 계정에서 조회하고 날짜·값·출처를 대조 |
| 2 | 일정 한 개와 기상청·에어코리아 | 같은 날짜에 예정 일정과 발생 활동, 당시 관측과 미래 예보를 구분해 보여줌 |
| 3 | 나의건강기록에서 선택한 최근 검진 항목, 필요하면 체중 또는 복약 한 항목 | 날짜·단위·원본 항목을 대조. 실제 복용 여부는 별도 이벤트로 기록 |
| 4 | 이미 사용하는 운동 앱·식사 앱·카드/주문 소스 중 하나 | 대표 기록을 가져오고 모바일·클라우드 중복과 기록 수정 반영을 확인 |
| 5 | 재동기화·권한 철회 | 동일 입력 재처리, 과거 데이터 보강, 소스 접근 차단과 기존 데이터의 조회·삭제 정책을 각각 검증 |

실제 앱 목록을 확정하는 데 필요한 정보는 **휴대폰 OS와 워치 모델**, **서울 자치구 또는 주로 활동하는 구**, **이미 쓰는 운동·식사·일정 앱**, **실증에 포함하고 싶은 의료·위치·지출 범위**다. 앱 설치 목록이나 주소를 통째로 수집할 필요는 없다.
