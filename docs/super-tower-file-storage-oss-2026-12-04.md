# Super Planet 원본 파일 저장 오픈소스 조사

2026-12-04 · 공식 문서, 소스 및 공개 저장소 상태를 현재 Super Planet 구현에 대조

**Super Planet 코드에 먼저 가져올 기능은 보관 원본의 무결성 점검과 이전 첨부 복원이다.** 파일 전송에는 부분 다운로드와 이어 올리기, 형식별 기능에는 원본과 파생본의 분리를 적용할 수 있다. 현재 비공개 볼륨과 PostgreSQL 기록 리비전 위에서 구현할 수 있는 동작을 기준으로 골랐다.

## 현재 기준

- 파일 원본은 비공개 파일시스템에 둔다. PostgreSQL이 파일 상태와 `record_revision_file`을 관리한다. 한 파일은 한 기록에 귀속되고, 같은 기록의 여러 리비전이 동일한 불변 파일 ID를 공유할 수 있다. 기존 PDF 교체 시 앞선 리비전의 PDF를 그대로 읽는 동작을 격리 환경에서 검증했다. [파일 계약](record-attachments.md) · [연결 테이블](../services/watch-tower-core/migrations/record-attachments.sql#L25) · [통합 테스트](../services/watch-tower-api/src/unified_mcp/files_http_tests.rs#L6)
- 인증된 HTTP PUT으로 스트리밍하고 크기·SHA-256을 확인한다. 파일당 1 GiB, 미연결 예약 1시간이다. 실패 시 같은 예약으로 처음부터 다시 보내며 청크 재개 계약은 없다. 다운로드는 기록·리비전·파일의 현재 접근을 확인한 후 원본을 보낸다. 현재 HTTP 응답은 Range 또는 변환 미리보기 계약을 제공하지 않는다. [업로드·다운로드 구현](../services/watch-tower-api/src/unified_mcp/files_http.rs#L271)
- 기존 다이어그램에서 제안한 기록 연결과 삭제 수명주기는 구현됐다. 운영 저장소 변경, 미리보기, 벤치마크는 이번 조사의 실행 범위에 포함되지 않았다.

## 우리 코드에 가져올 기능

| 순서 | 오픈소스에서 가져올 동작 | 현재 코드의 확장 지점과 완료 기준 |
| --- | --- | --- |
| **1. 보관 후 무결성 점검** | **Paperless-ngx**는 원본 존재·읽기 가능 여부를 확인하고, 파일을 다시 읽어 DB의 체크섬과 대조하며, 메타데이터에 없는 파일도 보고한다. [원본 검사 코드](https://github.com/paperless-ngx/paperless-ngx/blob/fc2c32d2b2654318d52a0262d2cb6f3a7e56f7c3/src/documents/sanity_checker.py#L203-L224) · [고아 파일 검사](https://github.com/paperless-ngx/paperless-ngx/blob/fc2c32d2b2654318d52a0262d2cb6f3a7e56f7c3/src/documents/sanity_checker.py#L288-L325) | 다운로드는 현재 크기를 확인한다. 기존 `record_file.sha256`와 삭제 대기열을 활용하는 읽기 전용 `verify-record-files` 명령을 제안한다. 바이트를 스트리밍해 누락·길이 불일치·해시 불일치·DB에 없는 파일을 구분한다. 예약 중인 파일과 삭제 대기열이 정상인 경우도 따로 집계한다. 같은 크기의 변조 파일과 백업 복원 후 누락을 잡으면 완료다. [현재 다운로드](../services/watch-tower-api/src/unified_mcp/files_http.rs#L393) · [정리 명령 진입점](../services/watch-tower-api/src/main.rs#L51) |
| **2. 이전 첨부를 최신 기록으로 복원** | **ResourceSpace**는 파일 교체 내역에서 이전 바이트를 복원하고, 적용 전에 변경 내용을 보여준다. [파일 복원 흐름](https://www.resourcespace.com/knowledge-base/user/version-control) | 현재도 `get_record_attachments`로 옛 ID를 찾고 `attachment_ids`로 다시 연결할 수 있다. 가져올 기능은 첨부 전후 목록 비교와 첨부만 복원하는 명시적 작업이다. `from_revision`을 읽을 수 있고 `expected_revision`이 일치할 때 새 리비전을 만든다. 다른 필드와 항목은 최신값을 유지하고, 심사 대상이면 기존 정정 승인에 첨부 목록을 넣는다. 늦은 수정과 충돌하거나 원본이 지워졌으면 실패해야 한다. 첨부만 바뀐 경우 기존 규칙·후속 처리도 회귀 검증한다. [첨부 조회](../services/watch-tower-api/src/unified_mcp/resources.rs#L17) · [정정 미리보기와 승인 비교](../services/watch-tower-api/src/timetable/domain_records.rs#L370) · [첨부 연결](../services/watch-tower-api/src/record_files.rs#L79) |
| **3. 부분 다운로드** | **Go `ServeContent`**가 구현한 HTTP 바이트 범위 응답이다. 필요한 구간만 `206 Partial Content`로 받고, 유효한 단일 범위가 파일과 전혀 겹치지 않으면 `416`을 반환한다. [Go 구현](https://github.com/golang/go/blob/go1.25.0/src/net/http/fs.go) · [HTTP Range 규격](https://httpwg.org/specs/rfc9110.html#rfc.section.14) | 기존 Rust 다운로드 핸들러에서 현재 권한을 검사한 뒤 파일 시작 위치로 이동해 필요한 길이만 보낸다. 전체 다운로드와 동의 철회 동작이 유지되고, 인증된 클라이언트가 중단 지점부터 이어 받으면 완료다. Range 지원은 미리보기를 위한 전송 기반이다. [기존 스트림 응답](../services/watch-tower-api/src/unified_mcp/files_http.rs#L361) |
| **4. 큰 파일 이어 올리기** | **tusd**의 `HEAD`에서 받은 `Upload-Offset`을 `PATCH`로 보내는 계약과, 서버 오프셋과 다르면 아무 바이트도 변경하지 않고 `409`를 반환하는 동작을 가져온다. [tusd 오프셋 조회](https://github.com/tus/tusd/blob/cced88dac154c159094f80e8b6dc4847f7702dfd/pkg/handler/unrouted_handler.go#L660-L699) · [오프셋 충돌 처리](https://github.com/tus/tusd/blob/cced88dac154c159094f80e8b6dc4847f7702dfd/pkg/handler/unrouted_handler.go#L770-L823) · [tus 규격](https://tus.io/protocols/resumable-upload) | 현재 예약 ID와 사용자·소스 권한을 재사용하고 예약에 확정된 바이트 위치를 남긴다. 쓰기 동기화 후 위치를 기록하며, 재시작 때 기록된 위치 이후의 미확정 바이트를 처리한다. 최종 길이·SHA-256 일치 후 연결할 수 있다. 중단 후 프로세스 재시작, 이미 처리한 청크 재시도, 권한 철회를 검증한다. [현재 PUT과 원본 검증](../services/watch-tower-api/src/unified_mcp/files_http.rs#L271) |
| **5. 원본과 미리보기의 관계** | **Immich**는 원본 경로를 읽어 썸네일·재생용 변환본을 별도 파일 종류로 저장한다. 원본에 대한 요청과 재생용 파일에 대한 요청을 별도로 처리한다. [영상 변환 구현](https://github.com/immich-app/immich/blob/63a8f44d1bd26804f2ab7cd426d18f2818983d43/server/src/services/media.service.ts#L564-L667) · [원본·재생 응답](https://github.com/immich-app/immich/blob/main/server/src/controllers/asset-media.controller.ts) | 파일 ID에 파생본의 역할과 생성 버전을 연결하고, 기존 리비전은 원본 ID를 가리키게 한다. PDF 첫 페이지, 영상 포스터, GLB 썸네일을 같은 방식으로 표현할 수 있다. 미리보기 재생성 후 원본 해시는 같아야 하고, 원본이 영구 삭제될 때 파생본도 함께 정리돼야 한다. [현재 파일 모델](../services/watch-tower-core/migrations/record-attachments.sql#L1) |

**3D 파일 묶음이 필요할 때는 OCFL의 파일 목록 방식을 참고한다.** 등록된 원본이 `.gltf`, `.bin`, 텍스처처럼 여러 파일로 이루어진 경우에는 리비전마다 각 파일의 상대 경로와 SHA-256을 함께 가진다. 그래야 같은 이름의 텍스처가 폴더별로 달라도 내려받아서 다시 열 수 있다. glTF 규격은 외부 버퍼의 상대 경로를 허용한다. [glTF 버퍼 URI](https://registry.khronos.org/glTF/specs/2.0/glTF-2.0.html#_buffer_uri) · [OCFL 인벤토리](https://ocfl.io/1.1/spec/)

## 기록에 첨부하는 제품과 파일 관리 제품

| 프로젝트 | 공식 자료에서 확인 | 우리 기능과 비교 |
| --- | --- | --- |
| **Payload CMS** | 업로드 컬렉션, 파일을 참조하는 업로드 필드, 컬렉션 버전과 복구. MIT. | 앱 기록과 첨부의 관계를 설계하는 가장 비슷한 OSS 후보. 이전 기록 버전이 파일 ID를 기억하는 것과 그 ID가 가리키던 바이트가 별도로 보존되는 것은 각각 확인해야 한다. [업로드](https://payloadcms.com/docs/upload/overview) · [버전](https://payloadcms.com/docs/versions/overview) · [소스](https://github.com/payloadcms/payload) |
| **Supabase Storage** | Apache-2.0. PostgreSQL 파일 메타데이터, RLS, 표준 업로드와 TUS, 객체 버전 기능 문서. | 파일 API로는 가장 좋은 범용 비교 대상. RLS가 Super Planet의 기록 리비전, OIDC 클라이언트별 동의, OpenFGA 판정을 자동 상속하지는 않는다. 객체 버전 기능은 제품 문서 기준이며, 문서는 현재 S3 프로토콜에서 버전 의미론이 미지원이라고 명시한다. 문서 기능 전체를 동일한 셀프호스트 이미지에서 실측하지 않았다. [소스](https://github.com/supabase/storage) · [RLS](https://supabase.com/docs/guides/storage/security/access-control) · [객체 버전](https://supabase.com/docs/guides/storage/buckets/object-versioning) |
| **Appwrite Storage** | BSD-3-Clause. 버킷과 개별 파일 권한, 파일 업로드·다운로드 SDK와 API. | 파일 접근 판단을 명시하는 API의 비교 사례. 우리 다운로드는 현재 기록의 권한과 리비전 연결을 사용한다. [소스](https://github.com/appwrite/appwrite) · [파일 권한](https://appwrite.io/docs/products/storage/permissions) · [업로드·다운로드](https://appwrite.io/docs/products/storage/upload-download) |
| **PocketBase** | MIT. 레코드에 복수 파일 필드, 보호 파일 토큰, 로컬 및 S3 저장. | 작은 셀프호스트 제품의 첨부 UX 비교. 기존 GitHub 저장소는 보관 처리됐고 README가 새 프로젝트 주소를 가리킨다. [파일 문서](https://pocketbase.io/docs/files-handling/) · [저장소 이동 안내](https://github.com/pocketbase/pocketbase) |
| **ResourceSpace** | 오픈소스 DAM. 자산별 로그, 메타데이터 수정 복구, 교체 전 원본 복구와 확인 화면. | 파일 교체와 이전 원본 복구를 작업자에게 어떻게 보여주는지 가장 가까운 사례. [공개 소스 안내](https://www.resourcespace.com/knowledge-base/developers/) · [버전 관리](https://www.resourcespace.com/knowledge-base/user/version-control) |
| **Nextcloud Files** | 파일 중심 공유와 버전 이력 및 복원. | 파일 자체가 업무의 출발점인 서비스. 파일 이력, 복원 UX의 참고 후보. [소스](https://github.com/nextcloud/server) · [파일 버전](https://docs.nextcloud.com/server/latest/user_manual/en/files/version_control.html) |
| **Paperless-ngx** | GPL-3.0 문서 관리. 문서의 검색·색인·보관을 제공한다. | PDF 원본을 보관하고 검색 가능한 문서 정보를 만드는 사용자 흐름의 참고 후보. [소스와 기능](https://github.com/paperless-ngx/paperless-ngx) |
| **Immich** | AGPL-3.0 자체 호스팅 사진·영상 관리. | 타임라인, 사진·동영상 탐색의 참고 후보. 기록별 범용 첨부를 바꾸는 계층보다 미디어 UX에 가깝다. [소스와 기능](https://github.com/immich-app/immich) |

### 소스 공개 비교 대상으로 따로 본 제품

- **Directus**는 `directus_files`, 스토리지 어댑터, 관련 컬렉션, TUS, 콘텐츠 버전이 있는 가까운 비교 대상이다. 공식 파일 API는 같은 파일 ID의 바이트를 교체할 수 있다고 설명하고, 파일 라이브러리는 일부 편집에서 원본을 덮어쓴다면 되돌릴 수 없다고 밝힌다. 예전 콘텐츠 리비전의 파일 ID만 보관해도 예전 바이트가 복원된다고 볼 근거는 없다. 이전 원본을 보존하려면 새 파일로 올려 연결하거나 대상 버전의 동작을 별도로 검증해야 한다. 현재 저장소 라이선스는 MSCL-1.0-GPL이다. [파일 API](https://directus.com/docs/api/files) · [파일 관리](https://directus.com/docs/guides/files/manage) · [콘텐츠 버전](https://directus.com/docs/guides/content/content-versioning) · [라이선스](https://github.com/directus/directus/blob/main/license)
- **lakeFS Community**는 저장소·데이터셋에 Git식 커밋과 브랜치를 제공한다. 대규모 컬렉션의 재현에 참고할 수 있다. 현재 공식 에디션 문서 기준 BSL이다. [에디션](https://docs.lakefs.io/editions/) · [버전 구조](https://docs.lakefs.io/concepts/internals/)

## 저장소와 라이브러리에서 확인한 설계

| 프로젝트 | 확인한 동작 | Super Planet에 참고할 점 |
| --- | --- | --- |
| **Apache `object_store`** | Rust 파일 API의 조건부 생성 옵션과 Range 읽기. Apache-2.0. | 파일을 처음 확정할 때 덮어쓰기를 제한하고 읽을 바이트 범위를 지정하는 계약을 참고한다. [API](https://docs.rs/object_store/latest/object_store/) · [PutMode](https://docs.rs/object_store/latest/object_store/enum.PutMode.html) |
| **Apache OpenDAL** | 여러 백엔드의 공통 API와 기능 지원 여부. Apache-2.0. | 전송 기능의 지원 범위를 명시할 때 참고한다. 지원한다고 광고하는 경로에서 같은 무결성·재시도 테스트를 통과시키는 기준을 둔다. [공식 문서](https://opendal.apache.org/docs/) |
| **SeaweedFS** | Apache-2.0 분산 스토리지와 S3 호환표. | 큰 파일 전송의 생성·완료·중단을 각각 검증하는 데 참고한다. [S3 호환표](https://github.com/seaweedfs/seaweedfs/wiki/Amazon-S3-API) |
| **Garage** | multipart 지원, 공식 호환표에서 객체 버저닝 미지원. | 고유 파일 ID에 확정된 바이트를 쓰고 기록 리비전이 이를 참조하는 현재 모델이 왜 충분한지 비교할 수 있다. [S3 호환표](https://garagehq.deuxfleurs.fr/documentation/reference-manual/s3-compatibility/) |
| **RustFS** | Apache-2.0 S3 호환 서버. 확인 당시 GitHub 최신 릴리스 1.0.7. | 조건부 쓰기와 멀티파트 구현을 비교할 때 볼 수 있다. [소스](https://github.com/rustfs/rustfs) · [릴리스](https://github.com/rustfs/rustfs/releases/tag/1.0.7) |
| **Ceph RGW** | S3 버전·멀티파트 지원 범위. | 과거 버전이 남는 저장 계층에서 접근 차단과 물리 삭제 확인을 별도로 다루는 이유를 설명한다. [공식 S3 문서](https://docs.ceph.com/en/latest/radosgw/s3/) |
| **MinIO Community** | AGPL-3.0 S3 호환 서버. 공식 GitHub 저장소는 2026-04-25 보관 처리됐다. | 과거 S3 구현과 호환 범위를 비교할 때의 자료다. [공식 저장소](https://github.com/minio/minio) |

## 전송, 파일 버전, 미리보기

| 비교 대상 | 역할과 적용 범위 | 공식 자료 |
| --- | --- | --- |
| **tusd · Uppy** | 서버가 확정한 위치부터 요청을 재개하는 계약과 브라우저 진행 상태의 사례다. | [tus 규격](https://tus.io/protocols/resumable-upload) · [Uppy TUS](https://uppy.io/docs/tus/) |
| **Git LFS · DVC** | 큰 파일을 외부에 두고 버전별 포인터를 관리한다. Git이나 실험·데이터셋 버전 관리가 필요한 경우에 적합하다. 우리 기록이 바이트를 직접 가리키는 구조의 참고 사례다. | [Git LFS](https://git-lfs.com/) · [DVC 버전 관리](https://doc.dvc.org/example-scenarios/versioning-data-and-models) |
| **OCFL** | 버전·논리 파일 경로·다이제스트를 연결하는 공개 보존 규격. 장기 보존 패키지와 무결성 감사가 필요할 때 참고한다. | [OCFL 규격](https://ocfl.io/1.1/spec/) |
| **model-viewer** | 브라우저에서 GLB/glTF를 미리 본다. FBX·STEP·BLEND는 형식별 변환이나 외부 뷰어가 필요하다. 원본과 변환본은 별개 파일로 취급한다. | [지원 형식](https://modelviewer.dev/docs/) · [소스](https://github.com/google/model-viewer) |
| **PDF.js** | PDF 브라우저 렌더링. 원본 PDF 정책을 유지하고 허용된 바이트를 주는 방법이 필요하다. | [공식 문서](https://mozilla.github.io/pdf.js/) · [소스](https://github.com/mozilla/pdf.js) |
| **Video.js · FFmpeg** | Video.js는 웹 재생기, FFmpeg는 썸네일·변환에 쓰는 처리기다. 큰 영상의 탐색에는 Range 또는 스트리밍 제공 경로가 필요하다. FFmpeg는 빌드 옵션에 따라 라이선스 범위가 달라진다. | [Video.js](https://github.com/videojs/video.js) · [FFmpeg 라이선스](https://ffmpeg.org/legal.html) |
| **ClamAV** | 외부 업로드 검역이 필요한 배포에서 스트림 검사를 붙일 수 있다. 크기 제한을 넘은 검사 결과도 운영 상태로 취급해야 한다. | [ClamD 스트림 프로토콜](https://docs.clamav.net/manual/Usage/ClamdProtocol.html) |

## 우리 구현에서 검증할 시나리오

1. 같은 크기의 바이트 변조와 백업 복원 후 누락을 점검에서 각각 검출한다. 파일 교체·복원 후 과거와 최신 리비전에서 의도한 SHA-256의 바이트를 받는다.
2. 한 사용자의 서로 다른 AI 클라이언트에서 접근을 확인한다. 한 클라이언트만 철회하면 그 클라이언트의 새 전체·부분 다운로드가 모두 차단되어야 한다.
3. 중단된 업로드를 재개할 때 검증 전 파일이 첨부나 다운로드에 노출되지 않는지 본다. 완료 응답 유실과 동시 재시도까지 확인한다.
4. 기록 삭제, 미연결 파일 만료, 이전 백업 복원에서 물리 파일과 저장소의 옛 버전이 함께 처리되는지 확인한다. 삭제가 실패하면 재시도하고, 삭제 확인 뒤에만 완료를 반환한다.

**근거 범위** 가져올 기능은 원본 소스와 공식 문서에서 확인한 동작을 현재 구현에 대조한 설계 제안이다. Super Planet의 파일 전송·리비전·권한 철회·복원 후 삭제는 앞선 격리 실행을 근거로 삼았다.
