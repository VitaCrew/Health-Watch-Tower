use super::*;
use anyhow::Context;

#[tokio::test]
#[ignore = "requires disposable PostgreSQL and SUPER_TOWER_REAL_FILE_DIR with originals and downloaded directories"]
async fn real_originals_round_trip_through_an_existing_record() -> Result<()> {
    let artifacts = PathBuf::from(
        std::env::var_os("SUPER_TOWER_REAL_FILE_DIR").context("set SUPER_TOWER_REAL_FILE_DIR")?,
    );
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = store::connect(fixture.url()).await?;
    let domain = "files";
    let kind = "inspection";
    let client = "chatgpt-watch-tower";
    pool.get().await?.batch_execute(
        "INSERT INTO watch_tower.subject(id,timezone) VALUES ('file-owner','UTC');
         INSERT INTO watch_tower.identity_link(issuer,client_id,external_subject,subject_id)
           VALUES ('https://identity.example/realms/health','chatgpt-watch-tower','person-oidc-42','file-owner');
         INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
           VALUES ('files-read','file-owner','chatgpt-watch-tower','files.read',1,'fixture'),
                  ('files-write','file-owner','chatgpt-watch-tower','files.write',1,'fixture')",
    ).await?;
    crate::ingest::register_record_type(
        &pool,
        &json!({"domain_id":domain,"kind":kind,"unit":"count",
        "retention_seconds":86400,"schema":{"type":"object"}}),
    )
    .await?;
    let (fga_url, fga) = super::super::super::test_openfga_allow().await?;
    let auth = Arc::new(gateway_authenticator(
        fga_url,
        "fixture-read",
        "fixture-control",
    ));
    let write_token = signed_token(client, "records.read records.write");
    let read_token = signed_token(client, "records.read");
    let volume = std::env::temp_dir().join(format!(
        "watch-tower-real-files-{}-{}",
        std::process::id(),
        chrono::Utc::now().timestamp_micros()
    ));
    tokio::fs::create_dir(&volume).await?;
    let app = crate::api_router(pool.clone(), auth.clone(), "fixture-control".into(), false)
        .merge(router(pool.clone(), auth, volume.clone()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
    });
    let result = async {
        let http = reqwest::Client::new();
        let rpc = |token: &str, method: &str, params: Value| {
            let request = http.post(format!("{base}/mcp")).bearer_auth(token)
                .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}));
            async move {
                let value: Value = request.send().await?.error_for_status()?.json().await?;
                ensure!(value["error"].is_null() && value["result"]["isError"] != true, "MCP failure: {value}");
                Ok::<Value,anyhow::Error>(value["result"].clone())
            }
        };
        let occurred_at = (chrono::Utc::now() - chrono::Duration::hours(2)).to_rfc3339();
        let payload = json!({"title":"Site inspection","state":"recorded"});
        let created = rpc(&write_token,"tools/call",json!({"name":"write_data_record","arguments":{
            "domain_id":domain,"record_type":kind,"operation":"create_record","request_key":"site-inspection",
            "occurred_at":occurred_at,"payload":payload
        }})).await?;
        let record = created["structuredContent"]["id"].as_str().context("missing record ID")?;
        assert_eq!(created["structuredContent"]["revision"],1);
        let list = |revision| rpc(&read_token,"tools/call",json!({"name":"get_record_attachments","arguments":{
            "domain_id":domain,"record_id":record,"revision":revision
        }}));
        assert_eq!(list(1).await?["structuredContent"]["attachments"],json!([]));

        let encoded_domain = URL_SAFE_NO_PAD.encode(domain);
        let encoded_record = URL_SAFE_NO_PAD.encode(record);
        let mut upload_ids = Vec::new();
        let mut originals = Vec::new();
        for (filename, media_type) in [
            ("inspection-model.glb","model/gltf-binary"),
            ("inspection-video.mp4","video/mp4"),
            ("inspection-report.pdf","application/pdf"),
        ] {
            let bytes = tokio::fs::read(artifacts.join("originals").join(filename)).await?;
            let sha = hex(digest::digest(&digest::SHA256,&bytes).as_ref());
            let reservation: Value = http.post(format!("{base}/files/v1/uploads/{encoded_domain}"))
                .bearer_auth(&write_token).json(&json!({"record_type":kind,"request_key":filename,"filename":filename,
                    "media_type":media_type,"byte_count":bytes.len(),"sha256":sha}))
                .send().await?.error_for_status()?.json().await?;
            let path = reservation["upload_path"].as_str().context("missing upload path")?;
            let ready: Value = http.put(format!("{base}{path}")).bearer_auth(&write_token)
                .body(bytes.clone()).send().await?.error_for_status()?.json().await?;
            assert_eq!(ready["status"],"ready");
            assert_eq!(ready["file_id"],reservation["file_id"]);
            upload_ids.push(ready["file_id"].clone());
            originals.push((filename,media_type,bytes,sha));
        }

        let attached = rpc(&write_token,"tools/call",json!({"name":"write_data_record","arguments":{
            "domain_id":domain,"record_type":kind,"operation":"update_record","id":record,
            "expected_revision":1,"occurred_at":occurred_at,"payload":payload,"attachment_ids":upload_ids
        }})).await?;
        assert_eq!(attached["structuredContent"]["id"],record);
        assert_eq!(attached["structuredContent"]["revision"],2);
        assert_eq!(list(1).await?["structuredContent"]["attachments"],json!([]));
        let located = list(2).await?;
        let metadata = located["structuredContent"]["attachments"].as_array().context("missing MCP attachments")?;
        assert_eq!(metadata.len(),3);
        let uri = format!("watchtower://record/{encoded_domain}/{encoded_record}/2");
        let resource = rpc(&read_token,"resources/read",json!({"uri":uri})).await?;
        let snapshot: Value = serde_json::from_str(resource["contents"][0]["text"].as_str().context("missing MCP resource")?)?;
        assert_eq!(snapshot["payload"],payload);
        assert_eq!(snapshot["attachments"].as_array(),Some(metadata));

        let mut files = Vec::new();
        for (filename, media_type, original, sha) in originals {
            let entry = metadata.iter().find(|file| file["filename"] == filename).context("MCP did not find uploaded file")?;
            assert_eq!(entry["media_type"],media_type);
            assert_eq!(entry["byte_count"],original.len());
            assert_eq!(entry["sha256"],sha);
            let path = entry["download_path"].as_str().context("missing MCP download path")?;
            let response = http.get(format!("{base}{path}")).bearer_auth(&read_token).send().await?;
            assert_eq!(response.status(),StatusCode::OK);
            let downloaded = response.bytes().await?;
            assert_eq!(downloaded.as_ref(),original);
            let downloaded_sha = hex(digest::digest(&digest::SHA256,&downloaded).as_ref());
            assert_eq!(sha,downloaded_sha);
            tokio::fs::write(artifacts.join("downloaded").join(filename),downloaded).await?;
            files.push(json!({"filename":filename,"media_type":media_type,"byte_count":original.len(),
                "original_sha256":sha,"downloaded_sha256":downloaded_sha,"mcp_download_path":path,"http_status":200}));
        }
        let evidence = json!({"record_id":record,"revision_before":1,"revision_after":2,
            "prior_revision_attachment_count":0,"resource_uri":uri,"files":files});
        let video = metadata.iter().find(|file| file["media_type"] == "video/mp4")
            .context("missing uploaded video")?;
        let reserve_variant = |version| http.post(format!("{base}/files/v1/uploads/{encoded_domain}"))
            .bearer_auth(&write_token).json(&json!({
                "record_type":kind, "request_key":format!("playback-{version}"), "filename":"playback.mp4",
                "media_type":"video/mp4", "byte_count":video["byte_count"], "sha256":video["sha256"],
                "original_file_id":video["id"], "variant_role":"playback", "variant_version":version
            }));
        let variant: Value = reserve_variant(1).send().await?.error_for_status()?.json().await?;
        let upload = variant["upload_path"].as_str().context("missing variant upload path")?;
        let head = || http.head(format!("{base}{upload}")).bearer_auth(&write_token);
        assert_eq!(head().send().await?.status(), StatusCode::NO_CONTENT);

        let db = pool.get().await?;
        db.execute("UPDATE watch_tower.timetable_record_type SET retention=interval '1 hour'
            WHERE (domain_id,id)=($1,$2)", &[&domain, &kind]).await?;
        assert_eq!(reserve_variant(2).send().await?.status(), StatusCode::NOT_FOUND);
        assert_eq!(head().send().await?.status(), StatusCode::NOT_FOUND);
        let resumed = http.patch(format!("{base}{upload}")).bearer_auth(&write_token)
            .header("upload-offset", "0").body(vec![0u8]).send().await?;
        assert_eq!(resumed.status(), StatusCode::NOT_FOUND);
        let downloaded = http.get(format!("{base}{}", video["download_path"].as_str().context("missing download path")?))
            .bearer_auth(&read_token).send().await?;
        assert_eq!(downloaded.status(), StatusCode::NOT_FOUND);
        tokio::fs::write(artifacts.join("evidence.json"),serde_json::to_vec_pretty(&evidence)?).await?;
        println!("{evidence}");
        Ok::<(),anyhow::Error>(())
    }.await;
    server.abort();
    fga.abort();
    if let Err(error) = tokio::fs::remove_dir_all(volume).await {
        eprintln!("temporary file volume cleanup failed: {error}");
    }
    result
}
