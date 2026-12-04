use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use deadpool_postgres::Pool;
use serde_json::{json, Value};
use std::{collections::BTreeMap, io::ErrorKind, path::Path};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_postgres::{GenericClient, Transaction};

pub(crate) const MAX_BYTES: i64 = 1024 * 1024 * 1024;

pub(crate) async fn storage_root() -> Result<Option<std::path::PathBuf>> {
    let Some(configured) =
        std::env::var_os("WATCH_TOWER_FILES_DIR").filter(|path| !path.is_empty())
    else {
        return Ok(None);
    };
    let root = tokio::fs::canonicalize(configured)
        .await
        .context("open WATCH_TOWER_FILES_DIR")?;
    ensure!(
        tokio::fs::metadata(&root).await?.is_dir(),
        "WATCH_TOWER_FILES_DIR must be a directory"
    );
    Ok(Some(root))
}

pub(crate) async fn sync_directory(_root: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    tokio::fs::File::open(_root).await?.sync_all().await?;
    Ok(())
}

pub(crate) fn hex_string(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

pub(crate) fn attachment_ids(args: &Value) -> Result<Option<Vec<String>>> {
    let Some(input) = args.get("attachment_ids") else {
        return Ok(None);
    };
    let mut ids: Vec<String> = serde_json::from_value(input.clone())
        .context("attachment_ids must be an array of file IDs")?;
    ensure!(
        ids.len() <= 20 && ids.iter().all(|id| hex_string(id, 48)),
        "expected up to 20 valid attachment IDs"
    );
    ids.sort_unstable();
    ensure!(
        !ids.windows(2).any(|pair| pair[0] == pair[1]),
        "duplicate attachment ID"
    );
    Ok(Some(ids))
}

pub(crate) async fn check(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    kind: &str,
    record: Option<&str>,
    uploader: Option<&str>,
    ids: &[String],
) -> Result<()> {
    for id in ids {
        let row = tx.query_opt(
            "SELECT 1 FROM watch_tower.record_file
              WHERE id=$1 AND subject_id=$2 AND domain_id=$3 AND record_type=$4 AND ready_at IS NOT NULL
                AND original_file_id IS NULL
                AND (record_id=$5 OR (record_id IS NULL AND expires_at>clock_timestamp()
                     AND ($6::text IS NULL OR uploader=$6))) FOR UPDATE",
            &[&id,&subject,&domain,&kind,&record,&uploader],
        ).await?;
        ensure!(row.is_some(), "attachment is unavailable for this record");
    }
    Ok(())
}

pub(crate) async fn apply(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    record: &str,
    revision: i64,
    ids: &[String],
) -> Result<()> {
    tx.execute(
        "DELETE FROM watch_tower.record_revision_file
        WHERE (subject_id,domain_id,record_id,revision)=($1,$2,$3,$4)",
        &[&subject, &domain, &record, &revision],
    )
    .await?;
    tx.execute(
        "UPDATE watch_tower.record_file SET record_id=$3
        WHERE subject_id=$1 AND domain_id=$2 AND id=ANY($4) AND record_id IS NULL",
        &[&subject, &domain, &record, &ids],
    )
    .await?;
    tx.execute(
        "INSERT INTO watch_tower.record_revision_file
        (subject_id,domain_id,record_id,revision,file_id)
        SELECT $1,$2,$3,$4,id FROM unnest($5::text[]) ids(id)",
        &[&subject, &domain, &record, &revision, &ids],
    )
    .await?;
    Ok(())
}

pub(crate) async fn restore_ids(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    record: &str,
    revision: i64,
    bindings: &crate::store::AccountBindings,
) -> Result<Vec<String>> {
    let row = tx.query_opt(
        "SELECT ARRAY(SELECT file_id FROM watch_tower.record_revision_file f
            WHERE (f.subject_id,f.domain_id,f.record_id,f.revision)=(v.subject_id,v.domain_id,v.record_id,v.revision)
            ORDER BY file_id)
         FROM watch_tower.retained_record r
         JOIN watch_tower.retained_record_revision v ON (v.subject_id,v.domain_id,v.record_id)=(r.subject_id,r.domain_id,r.id)
         JOIN watch_tower.record_revision h ON (h.subject_id,h.domain_id,h.record_id,h.revision)=(v.subject_id,v.domain_id,v.record_id,v.revision)
         JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
         WHERE (r.subject_id,r.domain_id,r.id,v.revision)=($1,$2,$3,$4)
           AND h.operation<>'deleted' AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL
           AND watch_tower.record_source_access_allowed(r.subject_id,r.domain_id,r.id,v.snapshot->'payload')
           AND (t.record_change_policy->>'owner_field' IS NULL OR
                (coalesce(r.payload->>(t.record_change_policy->>'owner_field'),r.subject_id)
                  =coalesce($5::jsonb->>(t.record_change_policy->>'owner_binding_type'),r.subject_id)
                 AND coalesce((v.snapshot->'payload')->>(t.record_change_policy->>'owner_field'),r.subject_id)
                  =coalesce($5::jsonb->>(t.record_change_policy->>'owner_binding_type'),r.subject_id)))",
        &[&subject,&domain,&record,&revision,&json!(bindings)],
    ).await?.context("record revision is unavailable")?;
    Ok(row.get(0))
}

pub(crate) async fn check_restore_objects(tx: &Transaction<'_>, ids: &[String]) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    let Some(root) = storage_root().await? else {
        return Ok(());
    };
    let rows = tx
        .query(
            "SELECT id,byte_count FROM watch_tower.record_file WHERE id=ANY($1)",
            &[&ids],
        )
        .await?;
    for row in rows {
        let id: &str = row.get(0);
        let size: i64 = row.get(1);
        let metadata = tokio::fs::symlink_metadata(root.join(id))
            .await
            .context("attachment bytes are unavailable")?;
        ensure!(
            metadata.is_file() && metadata.len() == size as u64,
            "attachment bytes are unavailable"
        );
    }
    Ok(())
}

pub(crate) async fn list(
    db: &impl GenericClient,
    subject: &str,
    domain: &str,
    record: &str,
    revision: i64,
) -> Result<Vec<Value>> {
    let domain_path = URL_SAFE_NO_PAD.encode(domain);
    let record_path = URL_SAFE_NO_PAD.encode(record);
    let rows = db
        .query(
            "SELECT f.id,f.filename,f.media_type,f.byte_count,f.sha256,coalesce((
                SELECT jsonb_agg(jsonb_build_object('id',v.id,'filename',v.filename,'media_type',v.media_type,
                    'byte_count',v.byte_count,'sha256',v.sha256,'role',v.variant_role,'version',v.variant_version)
                    ORDER BY v.variant_role,v.variant_version DESC)
                FROM watch_tower.record_file v WHERE v.original_file_id=f.id AND v.ready_at IS NOT NULL
            ),'[]'::jsonb)
        FROM watch_tower.record_revision_file l
        JOIN watch_tower.record_file f ON f.id=l.file_id
        WHERE (l.subject_id,l.domain_id,l.record_id,l.revision)=($1,$2,$3,$4) ORDER BY f.id",
            &[&subject, &domain, &record, &revision],
        )
        .await?;
    Ok(rows.into_iter().map(|row| {
        let id: String = row.get(0);
        let mut file = json!({"id":id,"filename":row.get::<_,String>(1),"media_type":row.get::<_,String>(2),
            "byte_count":row.get::<_,i64>(3),"sha256":row.get::<_,String>(4),
            "download_path":format!("/files/v1/records/{domain_path}/{record_path}/{revision}/{id}")});
        let mut variants: Value = row.get(5);
        let entries = variants.as_array_mut().expect("file variants array");
        for variant in entries.iter_mut() {
            let variant_id = variant["id"].as_str().expect("file variant ID");
            variant["download_path"] = json!(format!("/files/v1/records/{domain_path}/{record_path}/{revision}/{variant_id}"));
        }
        if !entries.is_empty() {
            file["variants"] = variants;
        }
        file
    }).collect())
}

pub(crate) async fn reap(pool: &Pool, root: &Path) -> Result<()> {
    let mut db = pool.get().await?;
    db.execute(
        "WITH expired AS (
        SELECT id FROM watch_tower.record_file
        WHERE (record_id IS NULL OR (original_file_id IS NOT NULL AND ready_at IS NULL)) AND expires_at<=now()
        ORDER BY expires_at LIMIT 100 FOR UPDATE SKIP LOCKED
      ) DELETE FROM watch_tower.record_file f USING expired e WHERE f.id=e.id",
        &[],
    )
    .await?;
    // A missing volume is a failure, not evidence that its objects were deleted.
    ensure!(
        tokio::fs::metadata(root).await?.is_dir(),
        "file storage is unavailable"
    );
    for _ in 0..100 {
        let tx = db.transaction().await?;
        let Some(row) = tx
            .query_opt(
                "SELECT file_id FROM watch_tower.record_file_deletion
            WHERE retry_at<=now() ORDER BY retry_at,queued_at LIMIT 1 FOR UPDATE SKIP LOCKED",
                &[],
            )
            .await?
        else {
            break;
        };
        let id: String = row.get(0);
        match tokio::fs::remove_file(root.join(&id)).await {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                eprintln!("record file removal failed: {}", error.kind());
                tx.execute(
                    "UPDATE watch_tower.record_file_deletion SET retry_at=now()+interval '1 minute'
                    WHERE file_id=$1",
                    &[&id],
                )
                .await?;
                tx.commit().await?;
                continue;
            }
        }
        sync_directory(root).await?;
        tx.execute(
            "DELETE FROM watch_tower.record_file_deletion WHERE file_id=$1",
            &[&id],
        )
        .await?;
        tx.commit().await?;
    }
    Ok(())
}

pub(crate) async fn pending(
    tx: &Transaction<'_>,
    subject_hash: Option<&str>,
    record_hash: Option<&str>,
) -> Result<i64> {
    Ok(tx.query_one("SELECT count(*) FROM watch_tower.record_file_deletion
        WHERE ($1::text IS NOT NULL AND subject_hash=$1) OR ($2::text IS NOT NULL AND record_hash=$2)",
        &[&subject_hash,&record_hash]).await?.get(0))
}

pub(crate) fn report_pending(result: &mut Value, count: i64) {
    if count > 0 {
        result["erased"] = json!(false);
        result["awaiting_file_deletion"] = json!(true);
        result["pending_files"] = json!(count);
    }
}

pub(crate) async fn checksum(mut file: impl AsyncRead + Unpin) -> std::io::Result<String> {
    let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let count = file.read(&mut buffer).await?;
        if count == 0 {
            return Ok(digest
                .finish()
                .as_ref()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect());
        }
        digest.update(&buffer[..count]);
    }
}

pub(crate) async fn verify(pool: &Pool, root: &Path) -> Result<Value> {
    let mut entries = tokio::fs::read_dir(root).await?;
    let mut physical = BTreeMap::new();
    while let Some(entry) = entries.next_entry().await? {
        let name = entry.file_name();
        let Some(id) = name.to_str().filter(|id| hex_string(id, 48)) else {
            continue;
        };
        physical.insert(id.to_owned(), entry.file_type().await?.is_file());
    }
    let db = pool.get().await?;
    let rows = db.query(
        "SELECT id,byte_count,sha256,CASE WHEN ready_at IS NOT NULL THEN 'ready'
            WHEN expires_at>clock_timestamp() THEN 'active_reservation' ELSE 'expired_reservation' END
         FROM watch_tower.record_file
         UNION ALL SELECT file_id,0,''::text,'pending_delete' FROM watch_tower.record_file_deletion
         ORDER BY 1", &[],
    ).await?;
    let mut findings = Vec::new();
    let mut checked = 0u64;
    let mut errors = 0u64;
    for row in rows {
        let id: &str = row.get(0);
        let expected: i64 = row.get(1);
        let sha: &str = row.get(2);
        let state: &str = row.get(3);
        physical.remove(id);
        if state != "ready" {
            findings.push(json!({"file_id":id,"status":state}));
            continue;
        }
        checked += 1;
        let path = root.join(id);
        let finding = match tokio::fs::symlink_metadata(&path).await {
            Ok(metadata) if !metadata.is_file() => json!({"status":"not_regular_file"}),
            Ok(metadata) if metadata.len() != expected as u64 => {
                json!({"status":"byte_count_mismatch","expected":expected,"actual":metadata.len()})
            }
            Ok(_) => {
                let actual = checksum(tokio::fs::File::open(path).await?).await?;
                if actual == sha {
                    continue;
                }
                json!({"status":"sha256_mismatch","expected":sha,"actual":actual})
            }
            Err(error) if error.kind() == ErrorKind::NotFound => json!({"status":"missing"}),
            Err(error) => return Err(error.into()),
        };
        let mut finding = finding;
        finding["file_id"] = json!(id);
        findings.push(finding);
        errors += 1;
    }
    for (id, regular_file) in physical {
        if tokio::fs::symlink_metadata(root.join(&id)).await.is_ok() {
            findings.push(json!({"file_id":id,"status":"orphan","regular_file":regular_file}));
            errors += 1;
        }
    }
    Ok(json!({"ready_files_checked":checked,"error_count":errors,"findings":findings}))
}
