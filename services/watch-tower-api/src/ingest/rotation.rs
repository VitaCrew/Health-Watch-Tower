use axum::{
    extract::{Path, State},
    http::{header::CACHE_CONTROL, HeaderMap, StatusCode},
    Json,
};
use base64::Engine;
use ring::digest;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{admin, ensure_identifier, internal, StateData};
type HttpError = (StatusCode, String);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    subject_id: String,
    domain_id: String,
    next_token: String,
    operation: Operation,
    overlap_seconds: Option<i32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Operation {
    Stage,
    Finalize,
    Cancel,
}

pub(super) async fn change(
    State(state): State<StateData>,
    Path(source): Path<String>,
    headers: HeaderMap,
    Json(args): Json<Request>,
) -> Result<([(axum::http::HeaderName, &'static str); 1], Json<Value>), HttpError> {
    admin(&state, &headers)?;
    ensure_identifier(&source, "source_id")?;
    ensure_identifier(&args.subject_id, "subject_id")?;
    ensure_identifier(&args.domain_id, "domain_id")?;
    let subject = args.subject_id;
    let domain = args.domain_id;
    let token = base64::Engine::decode(&super::URL_SAFE_NO_PAD, &args.next_token)
        .ok()
        .filter(|value| value.len() == 32)
        .ok_or((
            StatusCode::BAD_REQUEST,
            "next_token must be 32 random bytes encoded as unpadded base64url".into(),
        ))?;
    if super::URL_SAFE_NO_PAD.encode(token) != args.next_token {
        return Err((StatusCode::BAD_REQUEST, "invalid token encoding".into()));
    }
    let digest = digest::digest(&digest::SHA256, args.next_token.as_bytes());
    let hash = digest.as_ref();
    let conflict = |message: &str| (StatusCode::CONFLICT, message.to_owned());
    let mut db = state.pool.get().await.map_err(internal)?;
    let tx = db.transaction().await.map_err(internal)?;
    let row = tx.query_opt(
        "SELECT s.token_hash=$4,s.completed_rotation_hash=$4,s.next_token_hash=$4,s.rotation_expires_at,
                coalesce(s.rotation_expires_at>clock_timestamp(),false),
                EXISTS(SELECT FROM watch_tower.mqtt_source_binding b WHERE b.source_hash=s.token_hash)
         FROM watch_tower.ingest_source s
         WHERE (subject_id,domain_id,source_id)=($1,$2,$3) AND watch_tower.ingest_source_active(s)
         FOR UPDATE OF s",&[&subject,&domain,&source,&hash],
    ).await.map_err(internal)?.ok_or((StatusCode::NOT_FOUND,"active source not found".into()))?;
    if row.get::<_, bool>(5) {
        return Err(conflict(
            "MQTT publisher credentials use their dedicated lifecycle",
        ));
    }
    let current: bool = row.get(0);
    let completed = row.get::<_, Option<bool>>(1) == Some(true);
    let same = row.get::<_, Option<bool>>(2) == Some(true);
    let open: bool = row.get(4);
    let reply = match args.operation {
        Operation::Stage => {
            let seconds = args.overlap_seconds.unwrap_or(3600);
            if !(60..=86400).contains(&seconds) {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "overlap_seconds must be between 60 and 86400".into(),
                ));
            }
            if current {
                return Err(conflict("next token is already active"));
            }
            let expiry: chrono::DateTime<chrono::Utc> = if same && open {
                row.get(3)
            } else {
                if open {
                    return Err(conflict("another rotation is pending"));
                }
                tx.query_one("SELECT pg_advisory_xact_lock(67001236)", &[])
                    .await
                    .map_err(internal)?;
                let reused: bool = tx.query_one(
                    "SELECT EXISTS(SELECT FROM watch_tower.ingest_source
                        WHERE token_hash=$1 OR next_token_hash=$1 OR completed_rotation_hash=$1)
                        OR EXISTS(SELECT FROM watch_tower.source_rotation_receipt WHERE token_hash=$1)
                        OR EXISTS(SELECT FROM watch_tower.ingest_event_key WHERE rotation_token_hash=$1)",
                    &[&hash],
                ).await.map_err(internal)?.get(0);
                if reused {
                    return Err(conflict("supply a fresh next token"));
                }
                tx.query_one("UPDATE watch_tower.ingest_source
                    SET next_token_hash=$4,rotation_expires_at=clock_timestamp()+make_interval(secs=>$5::int)
                    WHERE (subject_id,domain_id,source_id)=($1,$2,$3) RETURNING rotation_expires_at",
                    &[&subject,&domain,&source,&hash,&seconds],
                ).await.map_err(internal)?.get(0)
            };
            json!({"status":"staged","source_id":source,"expires_at":expiry})
        }
        Operation::Finalize => {
            if !current || !completed {
                if !(same && open) {
                    return Err(conflict("rotation is unavailable or expired"));
                }
                let proof: bool = tx
                    .query_one(
                        "SELECT EXISTS(SELECT FROM watch_tower.source_rotation_receipt
                       WHERE (subject_id,domain_id,source_id,token_hash)=($1,$2,$3,$4))
                     OR EXISTS(SELECT FROM watch_tower.ingest_event_key WHERE persisted
                       AND (subject_id,domain_id,source_id,rotation_token_hash)=($1,$2,$3,$4))",
                        &[&subject, &domain, &source, &hash],
                    )
                    .await
                    .map_err(internal)?
                    .get(0);
                if !proof {
                    return Err(conflict("new token has no committed write receipt"));
                }
                let changed = tx.execute("UPDATE watch_tower.ingest_source SET token_hash=$4,
                     completed_rotation_hash=$4,next_token_hash=NULL,rotation_expires_at=NULL
                     WHERE (subject_id,domain_id,source_id)=($1,$2,$3) AND rotation_expires_at>clock_timestamp()",
                     &[&subject,&domain,&source,&hash]).await.map_err(internal)?;
                if changed == 0 {
                    return Err(conflict("rotation expired"));
                }
            }
            json!({"status":"finalized","source_id":source})
        }
        Operation::Cancel => {
            if current || open && !same {
                return Err(conflict("token does not match a cancellable rotation"));
            }
            tx.execute(
                "UPDATE watch_tower.ingest_source SET next_token_hash=NULL,rotation_expires_at=NULL
                WHERE (subject_id,domain_id,source_id,next_token_hash)=($1,$2,$3,$4)",
                &[&subject, &domain, &source, &hash],
            )
            .await
            .map_err(internal)?;
            json!({"status":"cancelled","source_id":source})
        }
    };
    tx.commit().await.map_err(internal)?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(reply)))
}

pub(crate) async fn confirm_write(
    tx: &tokio_postgres::Transaction<'_>,
    subject: &str,
    domain: &str,
    hash: &[u8],
) -> Result<(), tokio_postgres::Error> {
    tx.execute(
        "INSERT INTO watch_tower.source_rotation_receipt(subject_id,domain_id,source_id,token_hash)
        SELECT s.subject_id,s.domain_id,s.source_id,$3 FROM watch_tower.ingest_source s
        WHERE (s.subject_id,s.domain_id,s.next_token_hash)=($1,$2,$3)
          AND s.rotation_expires_at>clock_timestamp()
        ON CONFLICT DO NOTHING",
        &[&subject, &domain, &hash],
    )
    .await?;
    Ok(())
}
