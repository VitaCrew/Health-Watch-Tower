use super::*;
use crate::auth::tests::{gateway_authenticator, signed_token};
use ring::digest;

#[path = "real_files_http_tests.rs"]
mod real_files;

#[test]
fn byte_range_handles_suffixes_and_oversized_offsets() {
    assert_eq!(byte_range("bytes=-3", 10), Some(Ok((7, 9))));
    assert_eq!(byte_range("bytes=4-", 10), Some(Ok((4, 9))));
    assert_eq!(
        byte_range("bytes=4-1000000000000000000000", 10),
        Some(Ok((4, 9)))
    );
    assert_eq!(
        byte_range("bytes=1000000000000000000000-", 10),
        Some(Err(()))
    );
    assert_eq!(byte_range("bytes=7-4", 10), Some(Err(())));
    assert_eq!(byte_range("bytes=-0", 10), Some(Err(())));
    assert_eq!(byte_range("bytes=0-1,3-4", 10), None);
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn original_files_follow_record_revisions_permissions_and_erasure() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = store::connect(fixture.url()).await?;
    let db = pool.get().await?;
    let subject = "file-owner";
    let domain = "files";
    let client = "chatgpt-watch-tower";
    db.batch_execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ('file-owner','UTC');
        INSERT INTO watch_tower.identity_link(issuer,client_id,external_subject,subject_id)
          VALUES ('https://identity.example/realms/health','chatgpt-watch-tower','person-oidc-42','file-owner');
        INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
          VALUES ('files-read','file-owner','chatgpt-watch-tower','files.read',1,'fixture'),
                 ('files-write','file-owner','chatgpt-watch-tower','files.write',1,'fixture')").await?;
    let kind = "inspection";
    crate::ingest::register_record_type(
        &pool,
        &json!({"domain_id":domain,"kind":kind,"unit":"count",
        "retention_seconds":86400,"schema":{"type":"object"}}),
    )
    .await?;
    let (fga_url, fga) = super::super::test_openfga_allow().await?;
    let auth = Arc::new(gateway_authenticator(
        fga_url,
        "fixture-read",
        "fixture-control",
    ));
    let token = signed_token(client, "records.read records.write");
    let read_token = signed_token(client, "records.read");
    let root = std::env::temp_dir().join(format!(
        "watch-tower-file-{}-{}",
        std::process::id(),
        chrono::Utc::now().timestamp_micros()
    ));
    tokio::fs::create_dir(&root).await?;
    let app = crate::api_router(pool.clone(), auth.clone(), "fixture-control".into(), false)
        .merge(router(pool.clone(), auth.clone(), root.clone()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
    });
    let http = reqwest::Client::new();
    let encoded = URL_SAFE_NO_PAD.encode(domain);
    let reserve_url = format!("{base}/files/v1/uploads/{encoded}");
    let mcp = |name: &'static str, args: Value| {
        let request = http.post(format!("{base}/mcp")).bearer_auth(&token)
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":name,"arguments":args}}));
        async move {
            Ok::<Value, anyhow::Error>(request.send().await?.error_for_status()?.json().await?)
        }
    };
    let reserve_file =
        |key: &'static str, filename: &'static str, media_type: &'static str, bytes: Vec<u8>| {
            let request = http.post(&reserve_url).bearer_auth(&token).json(&json!({
            "record_type":kind,"request_key":key,"filename":filename,"media_type":media_type,
            "byte_count":bytes.len(),"sha256":hex(digest::digest(&digest::SHA256,&bytes).as_ref())
        }));
            async move {
                Ok::<Value, anyhow::Error>(request.send().await?.error_for_status()?.json().await?)
            }
        };
    let now = chrono::Utc::now().to_rfc3339();
    let created = mcp(
        "write_data_record",
        json!({"domain_id":domain,"record_type":kind,"operation":"create_record",
        "request_key":"existing","occurred_at":now,"payload":{"status":"inspected"}}),
    )
    .await?;
    let record = created["result"]["structuredContent"]["id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("record creation failed: {created}"))?;
    let pdf = b"%PDF-1.7\nfirst revision".to_vec();
    let object = reserve_file("one", "inspection.pdf", "application/pdf", pdf.clone()).await?;
    let first = object["file_id"].as_str().unwrap();
    let upload_url = format!("{base}{}", object["upload_path"].as_str().unwrap());
    assert_eq!(
        reserve_file("one", "inspection.pdf", "application/pdf", pdf.clone()).await?["file_id"],
        first
    );
    assert_eq!(
        http.put(&upload_url)
            .bearer_auth(&read_token)
            .body(pdf.clone())
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        http.put(&upload_url)
            .bearer_auth(&token)
            .body(vec![0; pdf.len()])
            .send()
            .await?
            .status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    let update = |revision, ids| {
        json!({"domain_id":domain,"record_type":kind,"operation":"update_record",
        "id":record,"expected_revision":revision,"occurred_at":now,"payload":{"status":"inspected"},"attachment_ids":ids})
    };
    let early = mcp("write_data_record", update(1, json!([first]))).await?;
    assert_eq!(early["result"]["isError"], true);
    http.put(&upload_url)
        .bearer_auth(&token)
        .body(pdf.clone())
        .send()
        .await?
        .error_for_status()?;
    http.put(&upload_url)
        .bearer_auth(&token)
        .body("ignored after commit")
        .send()
        .await?
        .error_for_status()?;
    let attached = mcp("write_data_record", update(1, json!([first]))).await?;
    assert_eq!(
        attached["result"]["structuredContent"]["revision"], 2,
        "{attached}"
    );

    let mut media = vec![7u8; 9 * 1024 * 1024];
    media[..8].copy_from_slice(&[0, 0, 0, 24, b'f', b't', b'y', b'p']);
    let object = reserve_file("two", "video.mp4", "video/mp4", media.clone()).await?;
    let second = object["file_id"].as_str().unwrap();
    let media_upload = format!("{base}{}", object["upload_path"].as_str().unwrap());
    let split = 4 * 1024 * 1024;
    let start = http
        .patch(&media_upload)
        .bearer_auth(&token)
        .header("Upload-Offset", 0)
        .body(media[..split].to_vec())
        .send()
        .await?;
    assert_eq!(start.status(), StatusCode::NO_CONTENT);
    assert_eq!(start.headers()["upload-offset"], split.to_string());
    // A fresh router shares the DB and volume, with no transfer state from the first router.
    let resumed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let resumed_url = format!(
        "http://{}{}",
        resumed_listener.local_addr()?,
        object["upload_path"].as_str().unwrap()
    );
    let resumed_app = router(pool.clone(), auth, root.clone());
    let resumed_server = tokio::spawn(async move {
        axum::serve(
            resumed_listener,
            resumed_app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
    });
    let head = http.head(&resumed_url).bearer_auth(&token).send().await?;
    assert_eq!(head.status(), StatusCode::NO_CONTENT);
    assert_eq!(head.headers()["upload-offset"], split.to_string());
    assert_eq!(
        http.head(&media_upload)
            .bearer_auth(&read_token)
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    let conflict = http
        .patch(&media_upload)
        .bearer_auth(&token)
        .header("Upload-Offset", 0)
        .body("stale retry")
        .send()
        .await?;
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    assert_eq!(conflict.headers()["upload-offset"], split.to_string());
    assert_eq!(
        http.patch(&media_upload)
            .bearer_auth(&token)
            .header("Upload-Offset", split)
            .body(vec![0; media.len() - split])
            .send()
            .await?
            .status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert_eq!(
        http.head(&media_upload)
            .bearer_auth(&token)
            .send()
            .await?
            .headers()["upload-offset"],
        split.to_string()
    );
    let finished = http
        .patch(&resumed_url)
        .header("Upload-Offset", split)
        .bearer_auth(&token)
        .body(media[split..].to_vec())
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(finished.headers()["upload-offset"], media.len().to_string());
    resumed_server.abort();
    let replaced = mcp("write_data_record", update(2, json!([second]))).await?;
    assert_eq!(
        replaced["result"]["structuredContent"]["revision"], 3,
        "{replaced}"
    );
    let mut metadata_only = update(3, json!([]));
    metadata_only
        .as_object_mut()
        .unwrap()
        .remove("attachment_ids");
    metadata_only["payload"] = json!({"status":"signed"});
    metadata_only["items"] = json!([{"payload":{"page":2}}]);
    let advanced = mcp("write_data_record", metadata_only).await?;
    assert_eq!(
        advanced["result"]["structuredContent"]["revision"], 4,
        "{advanced}"
    );
    let list = |revision| {
        mcp(
            "get_record_attachments",
            json!({"domain_id":domain,"record_id":record,"revision":revision}),
        )
    };
    assert_eq!(
        list(1).await?["result"]["structuredContent"]["attachments"],
        json!([])
    );
    let old = list(2).await?;
    let latest = list(4).await?;
    let first_link = old["result"]["structuredContent"]["attachments"][0]["download_path"]
        .as_str()
        .unwrap();
    let second_link = latest["result"]["structuredContent"]["attachments"][0]["download_path"]
        .as_str()
        .unwrap();
    let range = http
        .get(format!("{base}{second_link}"))
        .bearer_auth(&read_token)
        .header("Range", "bytes=4-7")
        .send()
        .await?;
    assert_eq!(range.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        range.headers()["content-range"],
        format!("bytes 4-7/{}", media.len())
    );
    assert_eq!(range.bytes().await?.as_ref(), b"ftyp");
    let unsatisfied = http
        .get(format!("{base}{second_link}"))
        .bearer_auth(&read_token)
        .header("Range", format!("bytes={}-", media.len()))
        .send()
        .await?;
    assert_eq!(unsatisfied.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(
        unsatisfied.headers()["content-range"],
        format!("bytes */{}", media.len())
    );

    let preview_bytes = b"preview test bytes";
    let variant: Value = http.post(&reserve_url).bearer_auth(&token).json(&json!({
        "record_type":kind,"request_key":"preview","filename":"preview.png","media_type":"image/png",
        "byte_count":preview_bytes.len(),"sha256":hex(digest::digest(&digest::SHA256,preview_bytes).as_ref()),
        "original_file_id":first,"variant_role":"pdf_preview"
    })).send().await?.error_for_status()?.json().await?;
    let variant_id = variant["file_id"].as_str().unwrap();
    assert!(list(2).await?["result"]["structuredContent"]["attachments"][0]["variants"].is_null());
    http.put(format!(
        "{base}{}",
        variant["upload_path"].as_str().unwrap()
    ))
    .bearer_auth(&token)
    .body(preview_bytes.to_vec())
    .send()
    .await?
    .error_for_status()?;
    let old_with_variant = list(2).await?;
    let preview_link = old_with_variant["result"]["structuredContent"]["attachments"][0]
        ["variants"][0]["download_path"]
        .as_str()
        .unwrap();
    assert_eq!(
        http.get(format!("{base}{preview_link}"))
            .bearer_auth(&read_token)
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?
            .as_ref(),
        preview_bytes
    );
    assert_eq!(
        http.get(format!("{base}{}", preview_link.replace("/2/", "/4/")))
            .bearer_auth(&read_token)
            .send()
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        mcp("write_data_record", update(4, json!([variant_id]))).await?["result"]["isError"],
        true
    );
    let refreshed: Value = http.post(&reserve_url).bearer_auth(&token).json(&json!({
        "record_type":kind,"request_key":"preview-v2","filename":"preview.png","media_type":"image/png",
        "byte_count":preview_bytes.len(),"sha256":hex(digest::digest(&digest::SHA256,preview_bytes).as_ref()),
        "original_file_id":first,"variant_role":"pdf_preview","variant_version":2
    })).send().await?.error_for_status()?.json().await?;
    let refreshed_id = refreshed["file_id"].as_str().unwrap();
    http.put(format!(
        "{base}{}",
        refreshed["upload_path"].as_str().unwrap()
    ))
    .bearer_auth(&token)
    .body(preview_bytes.to_vec())
    .send()
    .await?
    .error_for_status()?;
    let compare = mcp(
        "get_record_attachments",
        json!({"domain_id":domain,"record_id":record,
        "revision":4,"restore_attachments_from":2}),
    )
    .await?;
    let before = &compare["result"]["structuredContent"]["attachments"];
    let after = &compare["result"]["structuredContent"]["restore_preview"]["attachments"];
    assert_eq!(before[0]["id"], second);
    assert_eq!(after[0]["id"], first);
    assert_eq!(
        after[0]["sha256"],
        hex(digest::digest(&digest::SHA256, &pdf).as_ref())
    );
    assert_eq!(after[0]["variants"][0]["id"], refreshed_id);
    assert_eq!(after[0]["variants"][0]["version"], 2);
    assert_eq!(after[0]["variants"][1]["id"], variant_id);

    let restore = |expected_revision| {
        json!({"domain_id":domain,"record_type":kind,"operation":"update_record",
        "id":record,"expected_revision":expected_revision,"restore_attachments_from":2})
    };
    let restored = mcp("write_data_record", restore(4)).await?;
    assert_eq!(
        restored["result"]["structuredContent"]["revision"], 5,
        "{restored}"
    );
    assert_eq!(
        mcp("write_data_record", restore(4)).await?["result"]["isError"],
        true
    );
    let restored_files = list(5).await?;
    assert_eq!(
        restored_files["result"]["structuredContent"]["attachments"][0]["id"],
        first
    );
    assert_eq!(
        restored_files["result"]["structuredContent"]["attachments"][0]["variants"][0]["id"],
        refreshed_id
    );
    let snapshot = |revision: i64| {
        let db = &db;
        async move {
            Ok::<Value, anyhow::Error>(
                db.query_one(
                    "SELECT snapshot FROM watch_tower.record_revision
            WHERE (subject_id,domain_id,record_id,revision)=($1,$2,$3,$4)",
                    &[&subject, &domain, &record, &revision],
                )
                .await?
                .get(0),
            )
        }
    };
    let retained: Value = snapshot(4i64).await?;
    let copied = snapshot(5i64).await?;
    for field in ["payload", "occurred_at", "started_at", "ended_at", "items"] {
        assert_eq!(retained[field], copied[field], "{field}");
    }
    assert_eq!(copied["items"][0]["payload"]["page"], 2);

    db.execute(
        "UPDATE watch_tower.timetable_record_type
         SET record_change_policy='{\"owner_field\":\"owner\",\"owner_binding_type\":\"files.owner\"}'
         WHERE (domain_id,id)=($1,$2)",
        &[&domain, &kind],
    ).await?;
    db.execute(
        "UPDATE watch_tower.record SET payload=payload||'{\"owner\":\"other-owner\"}'
         WHERE (subject_id,domain_id,id)=($1,$2,$3)",
        &[&subject, &domain, &record],
    ).await?;
    let history_clock = db.query_one(
        "SELECT changed_at FROM watch_tower.record_revision
         WHERE (subject_id,domain_id,record_id,revision)=($1,$2,$3,2)",
        &[&subject, &domain, &record],
    ).await?.get::<_, chrono::DateTime<chrono::Utc>>(0);
    let event_time = chrono::DateTime::parse_from_rfc3339(&now)?.to_utc();
    let history = json!({"domain_id":domain,"record_type":kind,
        "start":event_time-chrono::Duration::hours(1),"end":event_time+chrono::Duration::hours(1),
        "known_at":history_clock});
    assert_eq!(list(2).await?["result"]["isError"], true);
    let owner_binding = store::AccountBindings::from([("files.owner".into(), "other-owner".into())]);
    assert_eq!(crate::historical_records::read(&pool, subject, &owner_binding, &history).await?["count"], 0);
    let mut check_db = pool.get().await?;
    let check_tx = check_db.transaction().await?;
    let error = record_files::restore_ids(&check_tx, subject, domain, record, 2, &owner_binding)
        .await.expect_err("current owner must also match the historical snapshot");
    assert!(error.to_string().contains("record revision is unavailable"));
    check_tx.rollback().await?;
    db.execute(
        "UPDATE watch_tower.record SET payload=payload-'owner' WHERE (subject_id,domain_id,id)=($1,$2,$3)",
        &[&subject, &domain, &record],
    ).await?;
    db.execute(
        "UPDATE watch_tower.timetable_record_type SET record_change_policy='{}' WHERE (domain_id,id)=($1,$2)",
        &[&domain, &kind],
    ).await?;
    assert_eq!(crate::historical_records::read(&pool, subject, &Default::default(), &history).await?["count"], 1);

    let orphan = "b".repeat(48);
    tokio::fs::write(root.join(&orphan), b"orphan").await?;
    tokio::fs::write(root.join(second), vec![0; media.len()]).await?;
    tokio::fs::write(root.join(variant_id), b"short").await?;
    tokio::fs::remove_file(root.join(first)).await?;
    let reservation =
        reserve_file("active", "active.bin", "application/octet-stream", vec![1]).await?;
    let report = record_files::verify(&pool, &root).await?;
    assert_eq!(report["error_count"], 4, "{report}");
    for (id, status) in [
        (first, "missing"),
        (second, "sha256_mismatch"),
        (variant_id, "byte_count_mismatch"),
        (&orphan, "orphan"),
        (
            reservation["file_id"].as_str().unwrap(),
            "active_reservation",
        ),
    ] {
        assert!(
            report["findings"]
                .as_array()
                .unwrap()
                .iter()
                .any(|f| f["file_id"] == id && f["status"] == status),
            "{report}"
        );
    }
    tokio::fs::remove_file(root.join(&orphan)).await?;
    tokio::fs::write(root.join(first), &pdf).await?;
    tokio::fs::write(root.join(second), &media).await?;
    tokio::fs::write(root.join(variant_id), preview_bytes).await?;
    assert_eq!(record_files::verify(&pool, &root).await?["error_count"], 0);
    assert_eq!(
        http.get(format!("{base}{first_link}"))
            .bearer_auth(&read_token)
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?
            .as_ref(),
        pdf.as_slice()
    );
    assert_eq!(
        http.get(format!("{base}{second_link}"))
            .bearer_auth(&read_token)
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?
            .as_ref(),
        media.as_slice()
    );
    assert_eq!(
        http.get(format!("{base}{}", second_link.replace("/4/", "/2/")))
            .bearer_auth(&read_token)
            .send()
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        http.get(format!("{base}{second_link}"))
            .bearer_auth(&read_token)
            .header("Range", "bytes=0-1")
            .send()
            .await?
            .status(),
        StatusCode::PARTIAL_CONTENT
    );
    let pending = mcp(
        "begin_data_connection",
        json!({"domain_id":domain,"source_id":"model-worker",
        "mode":"managed","allowed_record_types":[kind]}),
    )
    .await?;
    let claim_code = pending["result"]["structuredContent"]["claim_code"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("managed source reservation failed: {pending}"))?;
    let claimed: Value = http
        .post(format!("{base}/ingest/v1/connections/claim"))
        .bearer_auth(claim_code)
        .json(&json!({"mode":"managed"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let source_token = claimed["token"].as_str().unwrap();
    let glb = b"glTF\x02\0\0\0\x0c\0\0\0".to_vec();
    let object: Value = http.post(&reserve_url).bearer_auth(source_token)
        .header("X-Watch-Tower-Managed-Source","1").json(&json!({
            "record_type":kind,"request_key":"model","filename":"model.glb","media_type":"model/gltf-binary",
            "byte_count":glb.len(),"sha256":hex(digest::digest(&digest::SHA256,&glb).as_ref())
        })).send().await?.error_for_status()?.json().await?;
    let model = object["file_id"].as_str().unwrap();
    let model_upload = format!("{base}{}", object["upload_path"].as_str().unwrap());
    http.put(&model_upload)
        .bearer_auth(source_token)
        .header("X-Watch-Tower-Managed-Source", "1")
        .body(glb.clone())
        .send()
        .await?
        .error_for_status()?;
    let wrongly_owned = mcp("write_data_record", update(5, json!([model]))).await?;
    assert_eq!(wrongly_owned["result"]["isError"], true);
    let model_record: Value = http
        .post(format!("{base}/ingest/v1/connections/records/write"))
        .bearer_auth(source_token)
        .json(
            &json!({"domain_id":domain,"record_type":kind,"operation":"create_record",
            "request_key":"managed-model","occurred_at":now,"payload":{},"attachment_ids":[model],
            "source_identity":{"source_id":"model-worker","source_record_id":"scan"}}),
        )
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let model_record_id = model_record["id"].as_str().unwrap();
    let other_parent = mcp("write_data_record", update(5, json!([model]))).await?;
    assert_eq!(other_parent["result"]["isError"], true);
    let model_list = mcp(
        "get_record_attachments",
        json!({"domain_id":domain,"record_id":model_record_id,"revision":1}),
    )
    .await?;
    let model_link = model_list["result"]["structuredContent"]["attachments"][0]["download_path"]
        .as_str()
        .unwrap();
    assert_eq!(
        http.get(format!("{base}{model_link}"))
            .bearer_auth(&read_token)
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?
            .as_ref(),
        glb.as_slice()
    );
    let erased_model = crate::provision::erase_record(fixture.url(),serde_json::from_value(json!({
        "subject_id":subject,"domain_id":domain,"record_id":model_record_id,"actor_identity":"fixture",
        "confirmation":format!("ERASE {subject}/{domain}/{model_record_id}")
    }))?).await?;
    assert_eq!(erased_model["pending_files"], 1, "{erased_model}");

    let wait_for_block = |pid: i32| {
        let db = &db;
        tokio::time::timeout(Duration::from_secs(5), async move {
            loop {
                let waiting: bool = db.query_one(
                    "SELECT EXISTS(SELECT FROM pg_stat_activity a WHERE a.datname=current_database()
                        AND $1=ANY(pg_blocking_pids(a.pid)))",
                    &[&pid],
                ).await?.get(0);
                if waiting {
                    return Ok::<(), anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };
    let mut policy_db = pool.get().await?;
    let policy = policy_db.transaction().await?;
    let policy_pid: i32 = policy.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    policy.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended(
            jsonb_build_array('data-sharing-policy',$1::text,$2::text,$3::text)::text,0))",
        &[&subject, &domain, &client],
    ).await?;
    policy.execute(
        "INSERT INTO watch_tower.data_sharing_policy(subject_id,domain_id,client_id,policy)
         VALUES ($1,$2,$3,'{}')",
        &[&subject, &domain, &client],
    ).await?;
    let request = http.post(&reserve_url).bearer_auth(&token).json(&json!({
        "record_type":kind,"request_key":"during-policy-change","filename":"inspection.pdf",
        "media_type":"application/pdf","byte_count":pdf.len(),
        "sha256":hex(digest::digest(&digest::SHA256,&pdf).as_ref())
    }));
    let reservation = tokio::spawn(request.send());
    wait_for_block(policy_pid).await??;
    policy.commit().await?;
    assert_eq!(reservation.await??.status(), StatusCode::FORBIDDEN);
    assert_eq!(http.get(format!("{base}{first_link}")).bearer_auth(&read_token).send().await?.status(),
        StatusCode::NOT_FOUND);
    db.execute("DELETE FROM watch_tower.data_sharing_policy WHERE (subject_id,domain_id,client_id)=($1,$2,$3)",
        &[&subject,&domain,&client]).await?;

    let revoke = policy_db.transaction().await?;
    revoke.batch_execute("LOCK TABLE watch_tower.mcp_audit IN ACCESS EXCLUSIVE MODE").await?;
    let revoke_pid: i32 = revoke.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    let download = tokio::spawn(http.get(format!("{base}{first_link}")).bearer_auth(&read_token).send());
    wait_for_block(revoke_pid).await??;
    revoke.execute(
        "UPDATE watch_tower.consent_grant SET revoked_at=now() WHERE grant_id='files-read'",
        &[],
    )
    .await?;
    revoke.commit().await?;
    assert_eq!(download.await??.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        http.get(format!("{base}{first_link}"))
            .bearer_auth(&read_token)
            .send()
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );

    assert_eq!(
        http.get(format!("{base}{second_link}"))
            .bearer_auth(&read_token)
            .header("Range", "bytes=0-1")
            .send()
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        mcp("write_data_record", restore(5)).await?["result"]["isError"],
        true
    );
    let erase = || {
        serde_json::from_value(
            json!({"subject_id":subject,"domain_id":domain,"record_id":record,
        "actor_identity":"fixture","confirmation":format!("ERASE {subject}/{domain}/{record}")}),
        )
    };
    let result = crate::provision::erase_record(fixture.url(), erase()?).await?;
    assert_eq!(result["pending_files"], 4, "{result}");
    assert_eq!(result["erased"], false);
    assert!(record_files::verify(&pool, &root).await?["findings"]
        .as_array()
        .unwrap()
        .iter()
        .any(|f| f["file_id"] == variant_id && f["status"] == "pending_delete"));
    record_files::reap(&pool, &root).await?;
    assert!(
        !root.join(first).exists()
            && !root.join(second).exists()
            && !root.join(model).exists()
            && !root.join(variant_id).exists()
            && !root.join(refreshed_id).exists()
    );
    assert_eq!(
        crate::provision::erase_record(fixture.url(), erase()?).await?["erased"],
        true
    );
    tokio::fs::remove_dir(root).await?;
    server.abort();
    fga.abort();
    Ok(())
}
