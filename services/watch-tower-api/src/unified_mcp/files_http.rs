use super::{resources, unauthorized, Access, Policy, URL_SAFE_NO_PAD};
use crate::{
    auth::{Authenticator, Principal},
    ingest, record_files, store,
};
use anyhow::{ensure, Result};
use axum::{
    body::Body,
    extract::{ConnectInfo, DefaultBodyLimit, Path, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post, put},
    Json, Router,
};
use base64::Engine;
use deadpool_postgres::Pool;
use ring::rand::{SecureRandom, SystemRandom};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{io::SeekFrom, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    sync::Semaphore,
};
use tokio_postgres::Transaction;

#[cfg(test)]
#[path = "files_http_tests.rs"]
mod tests;

#[derive(Clone)]
struct FileState {
    pool: Pool,
    authenticator: Arc<Authenticator>,
    root: PathBuf,
    uploads: Arc<Semaphore>,
}

type HttpResult<T> = std::result::Result<T, Response>;

pub(crate) fn router(pool: Pool, authenticator: Arc<Authenticator>, root: PathBuf) -> Router {
    Router::new()
        .route(
            "/files/v1/uploads/{domain}",
            post(reserve).layer(DefaultBodyLimit::max(8192)),
        )
        .route(
            "/files/v1/uploads/{domain}/{id}",
            put(upload).patch(upload).head(upload),
        )
        .route(
            "/files/v1/records/{domain}/{record}/{revision}/{id}",
            get(download),
        )
        .with_state(FileState {
            pool,
            authenticator,
            root,
            uploads: Arc::new(Semaphore::new(4)),
        })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reservation {
    record_type: String,
    request_key: String,
    filename: String,
    media_type: String,
    byte_count: i64,
    sha256: String,
    original_file_id: Option<String>,
    variant_role: Option<String>,
    variant_version: Option<i64>,
}

enum WriteGrant {
    Oidc { client: String, grant: String },
    Source { hash: Vec<u8>, id: String },
}

struct UploadAccess {
    subject: String,
    actor: String,
    grant: WriteGrant,
}

impl UploadAccess {
    async fn lock(&self, tx: &Transaction<'_>, domain: &str, kind: &str) -> Result<()> {
        ensure!(
            store::lock_active_subject(tx, &self.subject).await?,
            "subject unavailable"
        );
        match &self.grant {
            WriteGrant::Oidc { client, grant } => {
                store::lock_domain_consent(
                    tx,
                    &self.subject,
                    client,
                    domain,
                    "records.write",
                    Some(grant),
                )
                .await?;
            }
            WriteGrant::Source { hash, id } => {
                let source =
                    ingest::lock_record_source(tx, &self.subject, domain, kind, Some(hash)).await?;
                ensure!(source.as_ref() == Some(id), "file source is unavailable");
            }
        }
        Ok(())
    }
}

async fn writer(
    state: &FileState,
    peer: SocketAddr,
    headers: &HeaderMap,
    domain: &str,
) -> HttpResult<UploadAccess> {
    origin(headers)?;
    if headers.contains_key("x-watch-tower-managed-source") {
        let (hash, row) = ingest::connections::managed_identity(&state.pool, headers)
            .await
            .map_err(|(status, _)| status.into_response())?;
        if domain != row.get::<_, &str>(1) {
            return Err(StatusCode::FORBIDDEN.into_response());
        }
        let subject: String = row.get(0);
        if store::has_pending_record_erasure(&state.pool, &subject, domain)
            .await
            .map_err(internal)?
        {
            return Err(StatusCode::FORBIDDEN.into_response());
        }
        let id: String = row.get(2);
        return Ok(UploadAccess {
            subject,
            actor: format!("source:{id}"),
            grant: WriteGrant::Source { hash, id },
        });
    }
    let (principal, subject, _) = identity(state, peer, headers).await?;
    let access = Access {
        authenticator: &state.authenticator,
        pool: &state.pool,
        principal: &principal,
        subject: Some(&subject),
    };
    let (allowed, grant) = access
        .call(Policy::DomainWrite, domain)
        .await
        .map_err(internal)?;
    if !allowed
        || crate::sharing::restricted(&state.pool, &subject, &principal.client_id, domain)
            .await
            .map_err(internal)?
            .is_some()
    {
        return Err(StatusCode::FORBIDDEN.into_response());
    }
    let grant = grant.ok_or_else(|| StatusCode::FORBIDDEN.into_response())?;
    Ok(UploadAccess {
        subject,
        actor: principal.actor_id,
        grant: WriteGrant::Oidc {
            client: principal.client_id,
            grant: grant.grant_id,
        },
    })
}

async fn identity(
    state: &FileState,
    peer: SocketAddr,
    headers: &HeaderMap,
) -> HttpResult<(Principal, String, store::AccountBindings)> {
    origin(headers)?;
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or_default();
    let principal = state
        .authenticator
        .authenticate(token, peer.ip())
        .await
        .map_err(internal)?
        .ok_or_else(|| unauthorized(&state.authenticator))?;
    let identity = principal
        .identity
        .as_ref()
        .ok_or_else(|| StatusCode::FORBIDDEN.into_response())?;
    let mapping = store::resolve_identity(&state.pool, identity)
        .await
        .map_err(internal)?
        .ok_or_else(|| StatusCode::FORBIDDEN.into_response())?;
    Ok((principal, mapping.subject_id, mapping.bindings))
}

async fn reserve(
    State(state): State<FileState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Path(encoded): Path<String>,
    headers: HeaderMap,
    Json(req): Json<Reservation>,
) -> HttpResult<Response> {
    let domain = segment(&encoded, 160)?;
    let access = writer(&state, peer, &headers, &domain).await?;
    if !text_field(&req.record_type, 160)
        || !text_field(&req.request_key, 160)
        || !text_field(&req.filename, 255)
        || req.filename.contains(['/', '\\'])
        || !req.media_type.contains('/')
        || req.media_type.len() > 127
        || !req
            .media_type
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/+.-_".contains(&b))
        || !(1..=record_files::MAX_BYTES).contains(&req.byte_count)
        || !record_files::hex_string(&req.sha256, 64)
    {
        return Err((StatusCode::BAD_REQUEST, "invalid file reservation").into_response());
    }
    let mut db = state.pool.get().await.map_err(internal)?;
    let tx = db.transaction().await.map_err(internal)?;
    access
        .lock(&tx, &domain, &req.record_type)
        .await
        .map_err(forbidden)?;
    let registered: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM watch_tower.timetable_record_type
        WHERE (domain_id,id)=($1,$2))",
            &[&domain, &req.record_type],
        )
        .await
        .map_err(internal)?
        .get(0);
    if !registered {
        return Err(StatusCode::NOT_FOUND.into_response());
    }
    let parent: Option<String> = match (
        req.original_file_id.as_deref(),
        req.variant_role.as_deref(),
    ) {
        (None, None) if req.variant_version.is_none() => None,
        (Some(original), Some(role))
            if record_files::hex_string(original, 48)
                && req.variant_version.is_none_or(|version| version > 0)
                && match role {
                    "pdf_preview" | "video_poster" | "model_thumbnail" => matches!(
                        req.media_type.as_str(),
                        "image/png" | "image/jpeg" | "image/webp"
                    ),
                    "playback" => matches!(req.media_type.as_str(), "video/mp4" | "video/webm"),
                    _ => false,
                } =>
        {
            let record = tx.query_opt(
                "SELECT f.record_id FROM watch_tower.record_file f
                 JOIN watch_tower.record r ON (r.subject_id,r.domain_id,r.id)=(f.subject_id,f.domain_id,f.record_id)
                 WHERE (f.id,f.subject_id,f.domain_id,f.record_type,f.uploader)=($1,$2,$3,$4,$5)
                   AND f.ready_at IS NOT NULL AND f.original_file_id IS NULL
                   AND EXISTS (SELECT 1 FROM watch_tower.retained_record visible
                       WHERE (visible.subject_id,visible.domain_id,visible.id)=(r.subject_id,r.domain_id,r.id))
                 FOR SHARE OF f,r",
                &[&original,&access.subject,&domain,&req.record_type,&access.actor],
            ).await.map_err(internal)?.ok_or_else(|| StatusCode::NOT_FOUND.into_response())?;
            Some(record.get(0))
        }
        _ => return Err((StatusCode::BAD_REQUEST, "invalid file variant").into_response()),
    };
    let version = parent.as_ref().map(|_| req.variant_version.unwrap_or(1));
    let mut random = [0u8; 24];
    SystemRandom::new()
        .fill(&mut random)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE.into_response())?;
    let id = hex(&random);
    let row = tx.query_opt("INSERT INTO watch_tower.record_file AS file
        (id,subject_id,domain_id,record_type,uploader,request_key,filename,media_type,byte_count,sha256,
         record_id,original_file_id,variant_role,variant_version)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
        ON CONFLICT(subject_id,domain_id,uploader,request_key) DO UPDATE SET request_key=EXCLUDED.request_key
        WHERE (file.record_type,file.filename,file.media_type,file.byte_count,file.sha256)=
          (EXCLUDED.record_type,EXCLUDED.filename,EXCLUDED.media_type,EXCLUDED.byte_count,EXCLUDED.sha256)
          AND file.original_file_id IS NOT DISTINCT FROM EXCLUDED.original_file_id
          AND file.variant_role IS NOT DISTINCT FROM EXCLUDED.variant_role
          AND file.variant_version IS NOT DISTINCT FROM EXCLUDED.variant_version
          AND ((file.record_id IS NOT NULL AND file.ready_at IS NOT NULL) OR file.expires_at>clock_timestamp())
          AND (file.record_id IS NULL OR EXISTS (SELECT 1 FROM watch_tower.retained_record visible
               WHERE (visible.subject_id,visible.domain_id,visible.id)=(file.subject_id,file.domain_id,file.record_id)))
        RETURNING file.id,file.ready_at IS NOT NULL,file.expires_at,file.committed_offset",
        &[&id,&access.subject,&domain,&req.record_type,&access.actor,&req.request_key,
          &req.filename,&req.media_type,&req.byte_count,&req.sha256,&parent,&req.original_file_id,&req.variant_role,&version])
        .await.map_err(|error| {
            if error.code() == Some(&tokio_postgres::error::SqlState::UNIQUE_VIOLATION) {
                StatusCode::CONFLICT.into_response()
            } else {
                internal(error)
            }
        })?
        .ok_or_else(|| (StatusCode::CONFLICT, "file request key conflicts or expired").into_response())?;
    tx.commit().await.map_err(internal)?;
    let id: String = row.get(0);
    let ready: bool = row.get(1);
    Ok(private(
        Json(
            json!({"file_id":id,"status":if ready {"ready"} else {"reserved"},
        "expires_at":row.get::<_, chrono::DateTime<chrono::Utc>>(2),
        "upload_offset":row.get::<_,i64>(3),
        "upload_path":format!("/files/v1/uploads/{encoded}/{id}")}),
        )
        .into_response(),
    ))
}

async fn upload(
    State(state): State<FileState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Path((encoded, id)): Path<(String, String)>,
    headers: HeaderMap,
    method: Method,
    body: Body,
) -> HttpResult<Response> {
    let domain = segment(&encoded, 160)?;
    let access = writer(&state, peer, &headers, &domain).await?;
    if !record_files::hex_string(&id, 48) {
        return Err(StatusCode::NOT_FOUND.into_response());
    }
    let _permit = state
        .uploads
        .try_acquire()
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS.into_response())?;
    let mut db = state.pool.get().await.map_err(internal)?;
    let tx = db.transaction().await.map_err(internal)?;
    let row = tx
        .query_opt(
            "SELECT record_type FROM watch_tower.record_file
        WHERE (id,subject_id,domain_id,uploader)=($1,$2,$3,$4)",
            &[&id, &access.subject, &domain, &access.actor],
        )
        .await
        .map_err(internal)?
        .ok_or_else(|| StatusCode::NOT_FOUND.into_response())?;
    let kind: String = row.get(0);
    access.lock(&tx, &domain, &kind).await.map_err(forbidden)?;
    let row = tx
        .query_opt(
            "SELECT f.byte_count,f.sha256,f.committed_offset FROM watch_tower.record_file f
        WHERE f.id=$1 AND ((f.record_id IS NOT NULL AND f.ready_at IS NOT NULL) OR f.expires_at>clock_timestamp())
          AND (f.record_id IS NULL OR EXISTS (SELECT 1 FROM watch_tower.retained_record visible
            WHERE (visible.subject_id,visible.domain_id,visible.id)=(f.subject_id,f.domain_id,f.record_id)))
        FOR UPDATE OF f",
            &[&id],
        )
        .await
        .map_err(internal)?
        .ok_or_else(|| StatusCode::NOT_FOUND.into_response())?;
    let size: i64 = row.get(0);
    let offset: i64 = row.get(2);
    if method == Method::HEAD {
        return Ok(upload_status(
            StatusCode::NO_CONTENT.into_response(),
            offset,
            size,
        ));
    }
    if method == Method::PATCH {
        let supplied = headers
            .get("upload-offset")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<i64>().ok())
            .filter(|value| *value >= 0)
            .ok_or_else(|| StatusCode::BAD_REQUEST.into_response())?;
        if supplied != offset || offset == size {
            return Err(upload_status(
                StatusCode::CONFLICT.into_response(),
                offset,
                size,
            ));
        }
    } else if offset != 0 && offset != size {
        return Err(upload_status(
            StatusCode::CONFLICT.into_response(),
            offset,
            size,
        ));
    }
    let mut next = offset;
    if offset != size {
        let checksum: String = row.get(1);
        let path = state.root.join(&id);
        next = tokio::time::timeout(Duration::from_secs(600), async {
            let mut file = tokio::fs::OpenOptions::new()
                .create(offset == 0)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&path)
                .await
                .map_err(internal)?;
            let offset = offset as u64;
            if file.metadata().await.map_err(internal)?.len() < offset {
                return Err(StatusCode::SERVICE_UNAVAILABLE.into_response());
            }
            file.set_len(offset).await.map_err(internal)?;
            file.seek(SeekFrom::Start(offset)).await.map_err(internal)?;
            let next = receive(body, &mut file, offset, size as u64).await? as i64;
            if (method == Method::PUT && next != size)
                || (next == size && {
                    file.seek(SeekFrom::Start(0)).await.map_err(internal)?;
                    record_files::checksum(file.take(size as u64))
                        .await
                        .map_err(internal)?
                        != checksum
                })
            {
                return Err((
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "file size or checksum differs from reservation",
                )
                    .into_response());
            }
            record_files::sync_directory(&state.root)
                .await
                .map_err(internal)?;
            Ok(next)
        })
        .await
        .map_err(|_| StatusCode::REQUEST_TIMEOUT.into_response())??;
        tx.execute(
            "UPDATE watch_tower.record_file SET committed_offset=$2,
               ready_at=CASE WHEN $2=byte_count THEN clock_timestamp() END WHERE id=$1",
            &[&id, &next],
        )
        .await
        .map_err(internal)?;
    }
    tx.commit().await.map_err(internal)?;
    let response = if method == Method::PATCH {
        StatusCode::NO_CONTENT.into_response()
    } else {
        Json(json!({"file_id":id,"status":"ready"})).into_response()
    };
    Ok(upload_status(response, next, size))
}

fn upload_status(mut response: Response, offset: i64, size: i64) -> Response {
    response
        .headers_mut()
        .insert("upload-offset", HeaderValue::from(offset));
    response
        .headers_mut()
        .insert("upload-length", HeaderValue::from(size));
    private(response)
}

async fn receive(body: Body, file: &mut File, mut offset: u64, size: u64) -> HttpResult<u64> {
    use futures_util::StreamExt;
    let mut stream = body.into_data_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| StatusCode::BAD_REQUEST.into_response())?;
        offset += chunk.len() as u64;
        if offset > size {
            return Err(StatusCode::PAYLOAD_TOO_LARGE.into_response());
        }
        file.write_all(&chunk).await.map_err(internal)?;
    }
    file.sync_all().await.map_err(internal)?;
    Ok(offset)
}

async fn download(
    State(state): State<FileState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Path((domain, record, revision, id)): Path<(String, String, i64, String)>,
    headers: HeaderMap,
) -> HttpResult<Response> {
    if !record_files::hex_string(&id, 48) {
        return Err(StatusCode::NOT_FOUND.into_response());
    }
    let (principal, subject, bindings) = identity(&state, peer, &headers).await?;
    let access = Access {
        authenticator: &state.authenticator,
        pool: &state.pool,
        principal: &principal,
        subject: Some(&subject),
    };
    let uri = format!("watchtower://record/{domain}/{record}/{revision}");
    let target = resources::parse(&uri).map_err(|_| StatusCode::NOT_FOUND.into_response())?;
    let metadata = resources::read(&access, &bindings, target)
        .await
        .map_err(internal)?
        .and_then(|result| {
            serde_json::from_str::<Value>(result["contents"][0]["text"].as_str()?).ok()
        })
        .and_then(|result| {
            result["attachments"].as_array()?.iter().find_map(|file| {
                if file["id"] == id {
                    Some(file.clone())
                } else {
                    file["variants"]
                        .as_array()?
                        .iter()
                        .find(|variant| variant["id"] == id)
                        .cloned()
                }
            })
        })
        .ok_or_else(|| StatusCode::NOT_FOUND.into_response())?;
    let mut file = File::open(state.root.join(&id)).await.map_err(internal)?;
    let size = metadata["byte_count"]
        .as_u64()
        .ok_or_else(|| StatusCode::SERVICE_UNAVAILABLE.into_response())?;
    if file.metadata().await.map_err(internal)?.len() != size {
        return Err(StatusCode::SERVICE_UNAVAILABLE.into_response());
    }
    let etag = format!(
        "\"{}\"",
        metadata["sha256"]
            .as_str()
            .ok_or_else(|| StatusCode::SERVICE_UNAVAILABLE.into_response())?
    );
    let range = headers
        .get(header::RANGE)
        .and_then(|value| value.to_str().ok())
        .filter(|_| {
            headers
                .get(header::IF_RANGE)
                .is_none_or(|value| value.as_bytes() == etag.as_bytes())
                && headers.get_all(header::RANGE).iter().count() == 1
        })
        .and_then(|value| byte_range(value, size));
    let (start, length, content_range) = match range {
        Some(Ok((start, end))) => (
            start,
            end - start + 1,
            Some(format!("bytes {start}-{end}/{size}")),
        ),
        Some(Err(())) => {
            let mut response = private(StatusCode::RANGE_NOT_SATISFIABLE.into_response());
            response.headers_mut().insert(
                header::CONTENT_RANGE,
                HeaderValue::from_str(&format!("bytes */{size}")).map_err(internal)?,
            );
            response
                .headers_mut()
                .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            return Ok(response);
        }
        None => (0, size, None),
    };
    file.seek(SeekFrom::Start(start)).await.map_err(internal)?;
    let source = futures_util::stream::try_unfold(file.take(length), |mut file| async move {
        let mut chunk = vec![0; 64 * 1024];
        let count = file.read(&mut chunk).await?;
        chunk.truncate(count);
        Ok::<_, std::io::Error>((count != 0).then_some((chunk, file)))
    });
    let mut response = private(Body::from_stream(source).into_response());
    if content_range.is_some() {
        *response.status_mut() = StatusCode::PARTIAL_CONTENT;
    }
    let headers = response.headers_mut();
    if let Some(value) = content_range {
        headers.insert(
            header::CONTENT_RANGE,
            HeaderValue::from_str(&value).map_err(internal)?,
        );
    }
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    headers.insert(
        header::ETAG,
        HeaderValue::from_str(&etag).map_err(internal)?,
    );
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(if metadata["role"].is_string() {
            metadata["media_type"]
                .as_str()
                .unwrap_or("application/octet-stream")
        } else {
            "application/octet-stream"
        })
        .map_err(internal)?,
    );
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(length));
    let name = metadata["filename"].as_str().unwrap_or("file");
    let escaped = name
        .as_bytes()
        .iter()
        .map(|byte| format!("%{byte:02X}"))
        .collect::<String>();
    headers.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&format!("attachment; filename*=UTF-8''{escaped}"))
            .map_err(internal)?,
    );
    headers.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    Ok(response)
}

fn byte_range(header: &str, size: u64) -> Option<std::result::Result<(u64, u64), ()>> {
    fn decimal(input: &str) -> Option<u64> {
        if input.is_empty() || !input.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        Some(input.bytes().fold(0u64, |n, byte| {
            n.saturating_mul(10).saturating_add(u64::from(byte - b'0'))
        }))
    }

    let (start, end) = header.strip_prefix("bytes=")?.split_once('-')?;
    if start.is_empty() {
        let suffix = decimal(end)?;
        return Some(if suffix == 0 || size == 0 {
            Err(())
        } else {
            Ok((size.saturating_sub(suffix), size - 1))
        });
    }
    let start = decimal(start)?;
    let last = size.saturating_sub(1);
    let end = if end.is_empty() { last } else { decimal(end)? };
    Some(if start >= size || end < start {
        Err(())
    } else {
        Ok((start, end.min(last)))
    })
}

fn origin(headers: &HeaderMap) -> HttpResult<()> {
    if headers.contains_key(header::ORIGIN) {
        return Err(StatusCode::FORBIDDEN.into_response());
    }
    Ok(())
}

fn segment(value: &str, max: usize) -> HttpResult<String> {
    if value.len() > max * 2 {
        return Err(StatusCode::BAD_REQUEST.into_response());
    }
    URL_SAFE_NO_PAD
        .decode(value)
        .ok()
        .and_then(|data| String::from_utf8(data).ok())
        .filter(|text| text_field(text, max))
        .ok_or_else(|| StatusCode::BAD_REQUEST.into_response())
}

fn text_field(value: &str, max: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max && !value.chars().any(char::is_control)
}

fn hex(input: &[u8]) -> String {
    input.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn private(mut response: Response) -> Response {
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    response
}

fn forbidden(_: anyhow::Error) -> Response {
    StatusCode::FORBIDDEN.into_response()
}

fn internal(_: impl std::fmt::Display) -> Response {
    StatusCode::SERVICE_UNAVAILABLE.into_response()
}
