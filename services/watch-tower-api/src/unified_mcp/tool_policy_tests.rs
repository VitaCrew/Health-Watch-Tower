use super::*;
use chrono::Timelike;

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn followup_dispatch_checks_the_stored_domain_even_when_adapters_match() -> anyhow::Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let url = fixture.url().to_owned();
    let pool = store::connect(&url).await?;
    let subject = "followup-dispatch-test";
    let issuer = "https://identity.example";
    let reviewer = "reviewer";
    pool.get().await?.execute(
        "INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')", &[&subject],
    ).await?;
    pool.get().await?.execute(
        "INSERT INTO watch_tower.identity_link
            (issuer,client_id,external_subject,subject_id)
         VALUES ($1,'fixture',$2,$3)",
        &[&issuer,&reviewer,&subject],
    ).await?;
    pool.get().await?.execute(
        "INSERT INTO watch_tower.external_subject_binding(subject_id,binding_type,authority,external_id,confirmed_by)
         VALUES ($3,'workflow.recipient',watch_tower.identity_link_authority($1,'fixture',$2),'authorized-writer','fixture'),
                ($3,'library.mailbox',watch_tower.identity_link_authority($1,'fixture',$2),'library-reviewer','fixture')",
        &[&issuer,&reviewer,&subject],
    ).await?;
    let expected_user = store::fga_user_key(issuer,reviewer);
    let notes_object = crate::auth::review_role_object("notes", subject, "writer");
    let library_object = crate::auth::review_role_object("library", subject, "writer");
    let mock = axum::Router::new().route("/stores/fixture/read",axum::routing::post(
        move |axum::Json(request): axum::Json<Value>| {
            let user = expected_user.clone();
            let notes_object = notes_object.clone();
            let library_object = library_object.clone();
            async move {
                let object = &request["tuple_key"]["object"];
                let allowed = (object == &notes_object || object == &library_object)
                    && request["tuple_key"]["relation"] == "assignee";
                axum::Json(if allowed { json!({"tuples":[{"key":{"user":user}}]}) }
                           else { json!({"tuples":[]}) })
            }
        }
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let auth = Authenticator::from_env("dispatch-read".into(),"dispatch-write".into(),true)?
        .with_test_openfga(format!("http://{}",listener.local_addr()?));
    let server = tokio::spawn(async move { axum::serve(listener,mock).await });
    pool.get().await?.execute(
        "INSERT INTO watch_tower.followup_role(domain_id,role,recipient_binding_types)
         VALUES ('notes','writer',ARRAY['workflow.recipient']),
                ('connector','writer',ARRAY['workflow.recipient']),
                ('library','writer',ARRAY['library.mailbox'])", &[],
    ).await?;
    for domain in ["notes","connector","library"] {
        let request = watch_tower_core::followups::FollowupRequest {
            idempotency_key: format!("followup-test-{domain}"),
            subject_id: subject.into(),
            adapter_id: "connector".into(),
            record_id: "same-record".into(),
            record_revision: 1,
            reason_code: "scope_test".into(),
            role: "writer".into(),
            urgency: "routine".into(),
        };
        store::create_followup(&pool,&request,domain,&["unverified-fixture".into()]).await?;
    }
    let dispatched = claim_authorized_followups(&pool,&auth,"fixture-worker",10).await?;
    let items = dispatched["items"].as_array().expect("claimed follow-ups");
    assert_eq!(items.len(),2);
    assert_eq!(items[0]["idempotency_key"],"followup-test-notes");
    assert_eq!(items[0]["assignees"],json!(["authorized-writer"]));
    assert_eq!(items[0]["adapter_id"],"connector");
    assert_eq!(items[0]["domain_id"],"notes");
    assert_eq!(items[1]["domain_id"],"library");
    assert_eq!(items[1]["assignees"],json!(["library-reviewer"]));
    let denied = store::claim_followups(&pool,"fixture-next",10).await?;
    assert_eq!(denied.len(),1);
    assert_eq!(denied[0]["domain_id"],"connector");
    server.abort();
    Ok(())
}

#[test]
fn every_domain_tool_has_an_explicit_policy() {
    for definition in crate::ingest::mcp_tools()
        .into_iter()
        .chain(crate::state_machine::tools())
    {
        let name = definition["name"].as_str().expect("tool name").to_owned();
        assert!(
            Tool::domain(definition).is_some(),
            "missing policy for {name}"
        );
    }
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn listing_and_calls_share_domain_consent_and_revocation() -> anyhow::Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let url = fixture.url().to_owned();
    let pool = store::connect(&url).await?;
    let subject = "policy-subject";
    let (fga_url, fga) = test_openfga_allow().await?;
    let authenticator = Arc::new(crate::auth::tests::gateway_authenticator(
        fga_url, "policy-read", "policy-write",
    ));
    let read_jwt = crate::auth::tests::signed_token("chatgpt-watch-tower", "records.read");
    let write_jwt = crate::auth::tests::signed_token("chatgpt-watch-tower", "records.read records.write");
    let rpc_scoped = |bearer: &'static str, method: &'static str, params: Value, source: Option<String>| {
        let (pool, auth) = (pool.clone(), authenticator.clone());
        let token = match bearer {
            "policy-read" => read_jwt.clone(),
            "unbound" => "policy-write".to_owned(),
            _ => write_jwt.clone(),
        };
        async move {
            let mut headers = HeaderMap::new();
            headers.insert("Authorization", HeaderValue::from_str(&format!("Bearer {token}"))?);
            if let Some(source) = source {
                headers.insert("X-Watch-Tower-Source-Token", HeaderValue::from_str(&source)?);
            }
            if bearer == "unbound" {
                headers.insert("X-OpenHuman-User-Id", HeaderValue::from_static("person-oidc-42"));
            }
            if matches!(bearer,"subject-match" | "subject-mismatch") {
                let expected = if bearer=="subject-match" {subject} else {"different-subject"};
                headers.insert("x-watch-tower-expected-subject", HeaderValue::from_str(&URL_SAFE_NO_PAD.encode(expected))?);
            }
            let response = Box::pin(handle(
                pool,
                auth,
                "127.0.0.1:11200".parse()?,
                headers,
                json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}),
            ))
            .await;
            assert!(matches!(response.status(), StatusCode::OK | StatusCode::FORBIDDEN));
            let body = axum::body::to_bytes(response.into_body(), 2_000_000).await?;
            Ok::<Value, anyhow::Error>(serde_json::from_slice(&body)?)
        }
    };
    let rpc = |bearer, method, params| rpc_scoped(bearer, method, params, None);
    let list = || rpc("policy-write", "tools/list", json!({}));
    let call = |name, arguments| {
        rpc(
            "policy-write",
            "tools/call",
            json!({"name":name,"arguments":arguments}),
        )
    };
    let listed = |response: &Value, name: &str| {
        response["result"]["tools"]
            .as_array()
            .expect("tools list")
            .iter()
            .any(|tool| tool["name"] == name)
    };
    let domain = "policy-test";
    let other_domain = "policy-other";
    let kind = "sensor.sample";
    let event_type = |domain| {
        json!({
            "domain_id":domain,"kind":kind,"unit":"count","retention_seconds":86400,
            "schema":{"type":"object"}
        })
    };
    for domain in [domain, other_domain] {
        crate::ingest::register_type_mcp(&pool, &event_type(domain), "fixture").await?;
    }
    let client = pool.get().await?;
    client.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')", &[&subject]).await?;
    client.execute(
        "INSERT INTO watch_tower.identity_link(issuer,client_id,external_subject,subject_id)
         VALUES ('https://identity.example/realms/health','chatgpt-watch-tower','person-oidc-42',$1)", &[&subject],
    ).await?;
    client.execute(
        "INSERT INTO watch_tower.followup_role(domain_id,role) VALUES ($1,'writer')", &[&domain],
    ).await?;
    client.execute(
        "INSERT INTO watch_tower.consent_grant (grant_id,subject_id,client_id,scope,version,granted_by_identity)
         VALUES ('policy-other-read',$1,'chatgpt-watch-tower','policy-other.read',1,'fixture'),
                ('policy-test-write',$1,'chatgpt-watch-tower','policy-test.write',1,'fixture')",
        &[&subject],
    ).await?;
    let machine = json!({
        "domain_id":domain,"machine_id":"policy-fixture","initial_state":"waiting",
        "transitions":[{"kind":kind,"from_state":"waiting","to_state":"done","when_cel":"true"}]
    });
    let timetable = |domain| json!({"domain_id":domain,"start":"2026-11-23","end":"2026-11-29"});

    let split = list().await?;
    let unbound = rpc("unbound", "tools/list", json!({})).await?;
    assert!(!listed(&unbound, "import_workout_csv"));
    assert!(!listed(&unbound, "get_data_timetable"));
    assert!(listed(&unbound, "claim_followups"));
    assert!(rpc("unbound", "tools/call", json!({
        "name":"get_data_timetable", "arguments":timetable(other_domain)
    })).await?["error"].is_object());
    for removed in ["bind_fhir_patient", "import_fhir_bundle", "get_clinical_records", "submit_followup", "review_record_overlap", "timetable_write",
        "record_manual_workout", "create_training_plan", "create_recurring_action",
        "record_medication_response_v1", "health_status_v1", "medication_candidates", "check_dur", "get_workout_day", "get_training_context", "get_training_progress", "change_personal_health_record", "store_sleep_session",
        "confirm_diary_entry", "change_diary_entry", "sleep_sessions", "diary_entries", "diary_water_today", "nutrition_daily", "connector_state_v1", "import_workout_csv", "food_catalog", "medication_catalog",
        "sync_cloud_device", "connect_cloud_oauth", "wearable_series", "commit_health_connect_snapshot",
    ] {
        assert!(!listed(&split, removed));
        assert!(call(removed, json!({})).await?["error"].is_object());
    }
    assert!(!listed(&split, "submit_data_followup"));
    assert!(listed(&split, "get_data_timetable"));
    assert!(listed(&split, "register_event_type"));
    assert!(listed(&split, "register_record_type"));
    let record_type = call("register_record_type", event_type(domain)).await?;
    let record_type = record_type["result"]["structuredContent"]["record_type"]
        .as_str().with_context(|| format!("missing registered record type: {record_type}"))?;
    assert!(!listed(&split, "claim_followups"));
    assert!(!listed(&split, "register_state_machine"));
    assert!(call("register_state_machine", machine.clone()).await?["error"].is_object());
    assert!(call("get_data_timetable", timetable(domain)).await?["error"].is_object());
    assert!(
        call("get_data_timetable", timetable(other_domain)).await?["result"]["structuredContent"]
            .is_object()
    );
    let read_only = rpc("policy-read", "tools/list", json!({})).await?;
    assert!(listed(&read_only, "get_data_timetable"));
    assert!(!listed(&read_only, "register_event_type"));
    assert!(!listed(&read_only, "register_record_type"));
    assert!(!listed(&read_only, "register_state_machine"));
    assert!(!listed(&read_only, "claim_followups"));
    assert!(!listed(&read_only, "import_workout_csv"));
    assert!(rpc(
        "policy-read",
        "tools/call",
        json!({"name":"register_event_type","arguments":event_type(domain)})
    )
    .await?["error"]
        .is_object());

    client.execute(
        "INSERT INTO watch_tower.consent_grant (grant_id,subject_id,client_id,scope,version,granted_by_identity)
         VALUES ('policy-test-read',$1,'chatgpt-watch-tower','policy-test.read',2,'fixture')",
        &[&subject],
    ).await?;
    let read_write = list().await?;
    let scoped_read = json!({"name":"get_data_records","arguments":{"domain_id":domain,"record_type":record_type}});
    let match_result = rpc("subject-match","tools/call",scoped_read.clone()).await?;
    assert!(match_result["result"]["structuredContent"]["records"].is_array(),"{match_result}");
    let mismatched = rpc("subject-mismatch","tools/call",scoped_read).await?;
    assert_eq!(mismatched["error"]["message"],"Authenticated subject does not match expected scope");
    assert!(listed(&read_write, "register_state_machine"));
    assert!(listed(&read_write, "submit_data_followup"));
    assert!(listed(&read_write, "review_data_record_overlap"));
    let record = call("write_data_record", json!({
        "domain_id":domain,"record_type":record_type,"operation":"create_record",
        "request_key":"policy-followup-record",
        "occurred_at":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros,true),
        "payload":{"items":[{"label":"record-data-only"}]}
    })).await?;
    assert_eq!(record["result"]["structuredContent"]["status"], "created", "{record}");
    let record = &record["result"]["structuredContent"];
    let record_id = record["id"].as_str().context("expected a shared record ID")?;
    let stored = client.query_one(
        "SELECT r.payload->'items', NOT EXISTS (
            SELECT FROM watch_tower.timetable_record_item i
            WHERE (i.subject_id,i.domain_id,i.record_id)=(r.subject_id,r.domain_id,r.id))
         FROM watch_tower.record r WHERE (r.subject_id,r.domain_id,r.id)=($1,$2,$3)",
        &[&subject,&domain,&record_id],
    ).await?;
    assert_eq!(stored.get::<_,Value>(0),json!([{"label":"record-data-only"}]));
    assert!(stored.get::<_,bool>(1));
    let source_registration = call("register_record_type", json!({
        "domain_id":domain,"kind":"normalized.observation","unit":"count","retention_seconds":86400,
        "schema":{"type":"object","required":["value","provenance"],"additionalProperties":false,
            "properties":{"value":{"type":"integer"},"provenance":{"type":"object",
                "required":["source_id","source_version"],"additionalProperties":false,
                "properties":{"source_id":{"type":"string"},"source_version":{"type":"string"}}}}}
    })).await?;
    let source_type = source_registration["result"]["structuredContent"]["record_type"]
        .as_str().context("expected an agent-registered record type")?;
    let intake_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let public_origin = format!("http://{}", intake_listener.local_addr()?);
    let intake_root = format!("{public_origin}/ingest/v1");
    let intake = crate::api_router(pool.clone(), authenticator.clone(), "fixture-intake-control".into(), true);
    let intake_server = tokio::spawn(async move {
        axum::serve(intake_listener, intake.into_make_service_with_connect_info::<std::net::SocketAddr>()).await
    });
    if let Ok(python) = std::env::var("WATCH_TOWER_TEST_PROVIDER_WORKER_PYTHON") {
        let config = json!({"origin":public_origin,"bearer":write_jwt,"subject":subject,"domain":domain});
        tokio::task::spawn_blocking(move || run_provider_worker_fixture(&python, &config)).await??;
    }
    let http = reqwest::Client::new();
    let catalog: Value = http.post(format!("{public_origin}/mcp"))
        .bearer_auth(&write_jwt)
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}))
        .send().await?.error_for_status()?.json().await?;
    assert_eq!(catalog["result"]["tools"],list().await?["result"]["tools"]);
    for (method, path) in [
        (reqwest::Method::GET,"/wearables/connect"),
        (reqwest::Method::GET,"/wearables/oauth/google_health/callback"),
        (reqwest::Method::GET,"/wearables/fit/garmin/fixture"),
        (reqwest::Method::GET,"/wearables/tcx/google_health/fixture"),
        (reqwest::Method::POST,"/wearables/webhooks/garmin/fixture"),
        (reqwest::Method::POST,"/wearables/webhooks/google_health"),
        (reqwest::Method::POST,"/mcp/connectors"),
    ] {
        let response = http.request(method,format!("{public_origin}{path}"))
            .bearer_auth(&write_jwt).send().await?;
        assert_eq!(response.status(),StatusCode::NOT_FOUND,"retired path {path}");
    }
    let register_source = |source, record_type| http.post(format!("{intake_root}/sources"))
        .bearer_auth("fixture-intake-control")
        .json(&json!({
            "subject_id":subject,"domain_id":domain,"source_id":source,"allowed_record_types":[record_type]
        })).send();
    assert_eq!(register_source("fixture-origin","unknown").await?.status(),StatusCode::BAD_REQUEST);
    let sibling: Value = register_source("sibling-origin",source_type).await?.error_for_status()?.json().await?;
    assert!(listed(&read_write,"register_data_source"));
    assert!(!listed(&read_only,"register_data_source"));
    let grant_input = json!({"domain_id":domain,"source_id":"fixture-origin","allowed_record_types":[source_type]});
    let read_denied = rpc("policy-read","tools/call",json!({
        "name":"register_data_source","arguments":grant_input,
    })).await?;
    assert!(read_denied["error"].is_object(),"{read_denied}");
    let mut subject_override = grant_input.clone();
    subject_override["subject_id"] = json!("other-owner");
    assert_eq!(call("register_data_source",subject_override).await?["result"]["isError"],true);
    let mut existing = grant_input.clone();
    existing["source_id"] = json!("sibling-origin");
    assert_eq!(call("register_data_source",existing).await?["result"]["content"][0]["text"],
        "ingestion source ID is already registered");
    let registered = call("register_data_source",grant_input.clone()).await?;
    let origin = &registered["result"]["structuredContent"];
    assert_eq!(origin["subject_id"],subject,"record source must use the authenticated subject");
    assert_eq!(call("register_data_source",grant_input).await?["result"]["content"][0]["text"],
        "ingestion source ID is already registered");
    let origin_token = origin["token"].as_str().context("missing source grant")?;
    let sibling_token = sibling["token"].as_str().context("missing sibling grant")?;
    let with_source = |token: &str, name, arguments| rpc_scoped("policy-write","tools/call",
        json!({"name":name,"arguments":arguments}),Some(token.to_owned()));
    let connection_scope = json!({"domain_id":domain,"source_id":"managed-fixture",
        "mode":"managed","allowed_record_types":[source_type]});
    let mut invalid_scope = connection_scope.clone();
    invalid_scope["allowed_record_types"] = json!(["unregistered-type"]);
    let rejected_scope = call("begin_data_connection", invalid_scope).await?;
    assert_eq!(rejected_scope["result"]["content"][0]["text"],
        "all allowed event, series, and record kinds must already be registered for this domain");
    let pending = call("begin_data_connection", connection_scope.clone()).await?;
    let code = pending["result"]["structuredContent"]["claim_code"]
        .as_str().context("expected a pending connection")?;
    let claim = |mode: &str| http.post(format!("{intake_root}/connections/claim"))
        .bearer_auth(code).json(&json!({"mode":mode})).send();
    assert_eq!(claim("external").await?.status(), StatusCode::UNAUTHORIZED);
    let (first, second) = tokio::try_join!(claim("managed"), claim("managed"))?;
    let (accepted, rejected) = if first.status().is_success() {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);
    let claimed: Value = accepted.error_for_status()?.json().await?;
    let managed_token = claimed["token"].as_str().context("missing managed source token")?;
    assert_eq!(claim("managed").await?.status(), StatusCode::UNAUTHORIZED);
    let reference = json!({"domain_id":domain,"source_id":"managed-fixture"});
    let status = call("get_data_connection",reference.clone()).await?;
    assert_eq!(status["result"]["structuredContent"]["status"],"active");
    let managed = |token: &str, path: &str, body: &Value| http
        .post(format!("{intake_root}/connections/records/{path}"))
        .bearer_auth(token).json(body).send();
    let managed_record = json!({
        "domain_id":domain,"record_type":source_type,"operation":"create_record",
        "request_key":"managed-connection-parity",
        "source_identity":{"source_id":"managed-fixture","source_record_id":"managed-observation"},
        "occurred_at":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros,true),
        "payload":{"value":9,"provenance":{"source_id":"managed-fixture","source_version":"1"}}
    });
    assert_eq!(managed(origin_token,"write",&managed_record).await?.status(),StatusCode::UNAUTHORIZED);
    let written: Value = managed(managed_token,"write",&managed_record).await?.error_for_status()?.json().await?;
    let replay = with_source(managed_token,"write_data_record",managed_record.clone()).await?;
    assert!(written["id"].is_string(), "{written}");
    assert_eq!(written["id"], replay["result"]["structuredContent"]["id"]);
    assert_eq!(replay["result"]["structuredContent"]["status"], "replayed");
    let filter = json!({"domain_id":domain,"record_type":source_type,
        "payload_contains":{"provenance":{"source_id":"managed-fixture"}}});
    let queried: Value = managed(managed_token,"query",&filter).await?.error_for_status()?.json().await?;
    assert_eq!(queried["records"][0]["id"],written["id"]);
    assert!(queried["records"][0]["payload"]["value"].is_null());
    let revoked = call("revoke_data_connection",reference.clone()).await?;
    assert_eq!(revoked["result"]["structuredContent"]["status"],"revoked");
    assert_eq!(managed(managed_token,"query",&filter).await?.status(),StatusCode::UNAUTHORIZED);
    let pending = call("begin_data_connection",connection_scope.clone()).await?;
    let new_code = pending["result"]["structuredContent"]["claim_code"]
        .as_str().context("expected a reconnect code")?;
    let connected: Value = http.post(format!("{intake_root}/connections/claim"))
        .bearer_auth(new_code).json(&json!({"mode":"managed"})).send().await?
        .error_for_status()?.json().await?;
    let new_token = connected["token"].as_str().context("missing reconnected source token")?;
    assert_ne!(managed_token,new_token);
    let queried: Value = managed(new_token,"query",&filter).await?.error_for_status()?.json().await?;
    assert_eq!(queried["records"][0]["id"],written["id"]);
    let correction = json!({"domain_id":domain,"record_type":source_type,
        "operation":"update_record","id":written["id"],"expected_revision":1,
        "occurred_at":managed_record["occurred_at"],
        "payload":{"value":10,"provenance":{"source_id":"managed-fixture","source_version":"2"}}});
    let updated: Value = managed(new_token,"write",&correction).await?.error_for_status()?.json().await?;
    assert_eq!(updated["revision"],2);
    call("revoke_data_connection",reference.clone()).await?;
    let managed_record_id = written["id"].as_str().context("managed record ID")?;
    let erased = crate::provision::erase_record(&url,serde_json::from_value(json!({
        "subject_id":subject,"domain_id":domain,"record_id":managed_record_id,"actor_identity":"fixture",
        "confirmation":format!("ERASE {subject}/{domain}/{managed_record_id}")
    }))?).await?;
    assert_eq!(erased["erased"],true);
    let pending = call("begin_data_connection",connection_scope).await?;
    let code = pending["result"]["structuredContent"]["claim_code"]
        .as_str().context("expected a reconnect code after erasure")?;
    let connected: Value = http.post(format!("{intake_root}/connections/claim"))
        .bearer_auth(code).json(&json!({"mode":"managed"})).send().await?
        .error_for_status()?.json().await?;
    let fresh_token = connected["token"].as_str().context("missing reconnected token after erasure")?;
    let queried: Value = managed(fresh_token,"query",&filter).await?.error_for_status()?.json().await?;
    assert_eq!(queried["records"],json!([]));
    assert_eq!(managed(fresh_token,"write",&managed_record).await?.status(),StatusCode::GONE);
    let mut stale = managed_record;
    stale["request_key"] = json!("managed-old-source-new-key");
    stale["occurred_at"] = json!("2000-01-01T00:00:00Z");
    assert_eq!(managed(fresh_token,"write",&stale).await?.status(),StatusCode::GONE);
    call("revoke_data_connection",reference).await?;
    let imported = json!({
        "domain_id":domain,"record_type":source_type,"operation":"create_record",
        "request_key":"agent-source-fixture-001",
        "source_identity":{"source_id":"fixture-origin","source_record_id":"fixture-observation-1"},
        "occurred_at":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros,true),
        "payload":{"value":7,"provenance":{"source_id":"fixture-observation-1","source_version":"1"}}
    });
    assert_eq!(with_source(sibling_token,"write_data_record",imported.clone()).await?["result"]["content"][0]["text"],
        "record source identity does not match its grant");
    let created = with_source(origin_token,"write_data_record",imported.clone()).await?;
    let created = &created["result"]["structuredContent"];
    let source_id = created["id"].as_str().context("expected an imported record ID")?;
    assert_eq!(created["status"],"created");
    let replay = with_source(origin_token,"write_data_record",imported.clone()).await?;
    assert_eq!(replay["result"]["structuredContent"]["id"],source_id);
    assert_eq!(replay["result"]["structuredContent"]["status"],"replayed");
    let mut conflicting = imported.clone();
    conflicting["source_identity"]["source_record_id"] = json!("different");
    assert_eq!(
        call("write_data_record",conflicting).await?["result"]["content"][0]["text"],
        "request key already used for a different source identity"
    );
    let mut duplicate = imported.clone();
    duplicate["request_key"] = json!("agent-source-fixture-002");
    assert_eq!(
        call("write_data_record",duplicate).await?["result"]["content"][0]["text"],
        "source identity is already registered"
    );
    let correction = json!({
        "domain_id":domain,"record_type":source_type,"operation":"update_record",
        "id":source_id,"expected_revision":1,"occurred_at":imported["occurred_at"],
        "payload":{"value":8,"provenance":{"source_id":"fixture-observation-1","source_version":"2"}}
    });
    assert_eq!(with_source(sibling_token,"write_data_record",correction.clone()).await?["result"]["isError"],true);
    let corrected = with_source(origin_token,"write_data_record",correction).await?;
    assert_eq!(corrected["result"]["structuredContent"]["revision"],2,"{corrected}");
    let versions = client.query_one(
        "SELECT array_agg(snapshot#>>'{payload,provenance,source_version}' ORDER BY revision)
           FROM watch_tower.record_revision WHERE (subject_id,domain_id,record_id)=($1,$2,$3)",
        &[&subject,&domain,&source_id],
    ).await?.get::<_,Vec<String>>(0);
    assert_eq!(versions,["1","2"]);
    assert!(listed(&read_write, "get_data_records"));
    let lookup = json!({
        "domain_id":domain,"record_type":source_type,
        "payload_contains":{"provenance":{"source_id":"fixture-observation-1"}}
    });
    let found = call("get_data_records",lookup.clone()).await?;
    assert_eq!(found["result"]["structuredContent"]["records"][0]["id"],source_id,"{found}");
    assert_eq!(found["result"]["structuredContent"]["records"][0]["revision"],2);
    assert_eq!(found["result"]["structuredContent"]["records"][0]["payload"]["value"],8);
    let found = with_source(origin_token,"get_data_records",lookup.clone()).await?;
    assert_eq!(found["result"]["structuredContent"]["records"][0]["id"],source_id);
    let filtered = with_source(sibling_token,"get_data_records",lookup.clone()).await?;
    assert_eq!(filtered["result"]["structuredContent"]["records"],json!([]));
    let denied = with_source(origin_token,"get_data_records",json!({"domain_id":domain,"record_type":record_type})).await?;
    assert_eq!(denied["result"]["content"][0]["text"],"record source is unavailable or not permitted for this scope");
    let erased = crate::provision::erase_record(&url,serde_json::from_value(json!({
        "subject_id":subject,"domain_id":domain,"record_id":source_id,"actor_identity":"fixture",
        "confirmation":format!("ERASE {subject}/{domain}/{source_id}")
    }))?).await?;
    assert_eq!(erased["erased"],true);
    let found = call("get_data_records",lookup.clone()).await?;
    assert_eq!(found["result"]["structuredContent"]["records"],json!([]),"{found}");
    let mut reimport = imported;
    reimport["request_key"] = json!("agent-source-new-import");
    reimport["payload"]["provenance"]["source_version"] = json!("3");
    assert_eq!(
        with_source(origin_token,"write_data_record",reimport).await?["result"]["content"][0]["text"],
        "erased record source identity cannot be reused"
    );
    // The agent maps the synthetic upstream resource before sending the common record.
    let event_time = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros,true);
    let mut observation = json!({
        "domain_id":domain,"record_type":source_type,"operation":"create_record",
        "request_key":"external-fhir-observation-demo",
        "source_identity":{"source_id":"fixture-origin","source_record_id":"Observation/demo"},
        "occurred_at":event_time,
        "payload":{"value":12,"provenance":{"source_id":"Observation/demo","source_version":"original-a"}}
    });
    let mut raw_write = observation.clone();
    raw_write["payload"] = json!({"resourceType":"Observation","id":"demo"});
    let rejected = with_source(origin_token,"write_data_record",raw_write).await?;
    assert!(rejected["result"]["content"][0]["text"].as_str()
        .is_some_and(|message| message.contains("registered JSON Schema")), "{rejected}");
    let created = with_source(origin_token,"write_data_record",observation.clone()).await?;
    let observation_id = created["result"]["structuredContent"]["id"]
        .as_str().with_context(|| format!("missing normalized clinical record: {created}"))?;
    let revised = with_source(origin_token,"write_data_record",json!({
        "domain_id":domain,"record_type":source_type,"operation":"update_record",
        "id":observation_id,"expected_revision":1,"occurred_at":event_time,
        "payload":{"value":14,"provenance":{"source_id":"Observation/demo","source_version":"amended-b"}}
    })).await?;
    assert_eq!(revised["result"]["structuredContent"]["revision"],2,"{revised}");
    let provenance_query = json!({"domain_id":domain,"record_type":source_type,
        "payload_contains":{"provenance":{"source_id":"Observation/demo"}}});
    let found = with_source(origin_token,"get_data_records",provenance_query.clone()).await?;
    let latest = &found["result"]["structuredContent"]["records"][0];
    assert_eq!(latest["id"],observation_id);
    assert_eq!(latest["payload"]["provenance"]["source_version"],"amended-b");
    let sibling = with_source(sibling_token,"get_data_records",provenance_query).await?;
    assert_eq!(sibling["result"]["structuredContent"]["records"],json!([]));
    let erased = crate::provision::erase_record(&url,serde_json::from_value(json!({
        "subject_id":subject,"domain_id":domain,"record_id":observation_id,"actor_identity":"fixture",
        "confirmation":format!("ERASE {subject}/{domain}/{observation_id}")
    }))?).await?;
    assert_eq!(erased["erased"],true);
    observation["request_key"] = json!("external-fhir-observation-after-erasure");
    let retry = with_source(origin_token,"write_data_record",observation).await?;
    assert_eq!(retry["result"]["content"][0]["text"],"erased record source identity cannot be reused");
    http.post(format!("{intake_root}/sources/fixture-origin/revoke"))
        .bearer_auth("fixture-intake-control")
        .json(&json!({"subject_id":subject,"domain_id":domain}))
        .send().await?.error_for_status()?;
    assert_eq!(with_source(origin_token,"get_data_records",lookup).await?["result"]["content"][0]["text"],
        "record source is unavailable or not permitted for this scope");
    intake_server.abort();
    let workout_type = call("register_record_type", json!({
        "domain_id":domain,"kind":"workout.session","unit":"count","retention_seconds":86400,
        "schema":{"type":"object","required":["timezone","provenance"]},
        "item_schema":{"type":"object","required":["exercise_id","reps"]}
    })).await?;
    assert_eq!(workout_type["result"]["structuredContent"]["record_type"],"workout.session","{workout_type}");
    let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs,true);
    let strong = format!(
        "Date,Workout Name,Exercise Name,Set Order,Weight,Reps\n{timestamp},Fixture,Squat (Barbell),1,40,8\n"
    );
    let hevy = format!(
        "title,start_time,exercise_title,set_index,set_type,reps,weight_kg\nFixture,{timestamp},Barbell Squat,0,normal,8,40\n"
    );
    for (source, csv, unit) in [("strong",strong,Some("kg")),("hevy",hevy,None)] {
        let normalized = watch_tower_workout_csv::parse(&csv,"UTC",unit,true)?
            .record_writes(domain,"workout.session")?;
        let args = normalized["writes"][0].clone();
        let saved = call("write_data_record",args.clone()).await?;
        let id = saved["result"]["structuredContent"]["id"].as_str()
            .with_context(|| format!("missing normalized workout: {saved}"))?;
        let replay = call("write_data_record",args).await?;
        assert_eq!(replay["result"]["structuredContent"]["id"],id,"{replay}");
        assert_eq!(replay["result"]["structuredContent"]["status"],"replayed");
        let found = call("get_data_records",json!({
            "domain_id":domain,"record_type":"workout.session","payload_contains":{"provenance":{"source_id":source}}
        })).await?;
        assert_eq!(found["result"]["structuredContent"]["records"][0]["id"],id,"{found}");
        let item: Value = client.query_one(
            "SELECT payload FROM watch_tower.timetable_record_item WHERE (subject_id,domain_id,record_id)=($1,$2,$3)",
            &[&subject,&domain,&id],
        ).await?.get(0);
        assert_eq!(item["load_kg"].as_f64(),Some(40.0));
        assert_eq!(item["reps"],8);
    }
    let reference_type = call("register_record_type",json!({
        "domain_id":domain,"kind":"reference.entry","unit":"entry","retention_seconds":86400,
        "schema":{"type":"object","required":["entry","provenance"]}
    })).await?;
    assert_eq!(reference_type["result"]["structuredContent"]["record_type"],"reference.entry");
    let catalog_time = chrono::Utc::now()
        .with_nanosecond(0).context("invalid catalog fixture time")?;
    let normalize_reference = |quantity| -> anyhow::Result<Value> {
        use watch_tower_reference_catalog::{normalize, record_writes, Provider};
        let response = json!({"foods":[{"fdcId":12345,"description":"Fixture",
            "foodNutrients":[{"nutrientId":1003,"value":quantity,"unitName":"G"}]}]});
        let entries = normalize(Provider::Usda,"fixture",&response,catalog_time)?;
        Ok(record_writes(domain,"reference.entry",entries)?["writes"][0].clone())
    };
    let initial = normalize_reference(12)?;
    let created = call("write_data_record",initial.clone()).await?;
    let reference_id = created["result"]["structuredContent"]["id"].as_str()
        .with_context(|| format!("missing normalized reference entry: {created}"))?;
    let replay = call("write_data_record",initial.clone()).await?;
    assert_eq!(replay["result"]["structuredContent"]["status"],"replayed");
    let changed = normalize_reference(13)?;
    assert_eq!(initial["source_identity"],changed["source_identity"]);
    assert_ne!(initial["payload"]["provenance"]["source_version"],changed["payload"]["provenance"]["source_version"]);
    let corrected = call("write_data_record",json!({
        "domain_id":domain,"record_type":"reference.entry","operation":"update_record",
        "id":reference_id,"expected_revision":1,"occurred_at":changed["occurred_at"],"payload":changed["payload"]
    })).await?;
    assert_eq!(corrected["result"]["structuredContent"]["revision"],2,"{corrected}");
    let lookup_reference = || call("get_data_records",json!({
        "domain_id":domain,"record_type":"reference.entry","payload_contains":{"provenance":{"source_id":"usda","source_record_id":"12345"}}
    }));
    let found = lookup_reference().await?;
    let reference = &found["result"]["structuredContent"]["records"][0];
    assert_eq!(reference["id"],reference_id);
    assert_eq!(reference["payload"]["entry"]["license_id"],"CC0-1.0");
    assert_eq!(reference["payload"]["entry"]["food_nutrients"][0]["value"],13);
    let erased = crate::provision::erase_record(&url,serde_json::from_value(json!({
        "subject_id":subject,"domain_id":domain,"record_id":reference_id,"actor_identity":"fixture",
        "confirmation":format!("ERASE {subject}/{domain}/{reference_id}")
    }))?).await?;
    assert_eq!(erased["erased"],true);
    assert_eq!(lookup_reference().await?["result"]["structuredContent"]["records"],json!([]));
    assert_eq!(
        call("write_data_record",changed).await?["result"]["content"][0]["text"],
        "erased record source identity cannot be reused"
    );
    let registered = call("register_data_series",json!({
        "domain_id":domain,"kind":"watch.heart_rate","unit":"bpm","retention_seconds":86400,
        "schema":{"type":"object","required":["value","unit","provenance"]}
    })).await?;
    assert_eq!(registered["result"]["structuredContent"]["kind"],"watch.heart_rate","{registered}");
    let observed = chrono::Utc::now()-chrono::Duration::seconds(5);
    let at = observed.to_rfc3339_opts(chrono::SecondsFormat::Secs,true);
    let export = format!(r#"<HealthData><Record
        type="HKQuantityTypeIdentifierHeartRate" sourceName="Fixture Watch" unit="count/min" value="70"
        startDate="{at}" endDate="{at}"/></HealthData>"#);
    let temp = std::env::temp_dir().join(format!("watch-tower-mcp-apple-{}-{}.xml",
        std::process::id(),observed.timestamp_micros()));
    {
        use std::io::Write;
        std::fs::File::create_new(&temp)?.write_all(export.as_bytes())?;
    }
    let mut calls = Vec::new();
    let converted = watch_tower_apple_health_export::convert(
        &temp,
        &watch_tower_apple_health_export::ExportMapping {
            domain,source:"watch-01",prefix:"watch",include_routes:false,
        },
        |output| { calls.push(output); Ok(()) },
    );
    std::fs::remove_file(&temp)?;
    assert_eq!(converted?.observations,1);
    let sample = &calls[0]["arguments"];
    let saved = call("write_data_series",sample.clone()).await?;
    assert_eq!(saved["result"]["structuredContent"]["status"],"accepted","{saved}");
    let replay = call("write_data_series",sample.clone()).await?;
    assert_eq!(replay["result"]["structuredContent"]["status"],"replayed","{replay}");
    let stored = call("get_data_series",json!({
        "domain_id":domain,"kind":"watch.heart_rate","source_id":"watch-01",
        "start":(observed-chrono::Duration::minutes(1)).to_rfc3339(),
        "end":(observed+chrono::Duration::minutes(1)).to_rfc3339()
    })).await?;
    let samples = stored["result"]["structuredContent"]["samples"].as_array()
        .with_context(||format!("missing normalized watch series: {stored}"))?;
    assert_eq!(samples.len(),1);
    assert_eq!(samples[0]["value"]["provenance"]["upstream_app"],"Fixture Watch");
    assert_eq!(samples[0]["value"]["value"].as_f64(),Some(70.0));

    let activity = call("register_record_type",json!({
        "domain_id":domain,"kind":"activity","unit":"entry","retention_seconds":86400,
        "schema":{"type":"object"}
    })).await?;
    assert_eq!(activity["result"]["structuredContent"]["record_type"],"activity");
    let route_type = call("register_data_series",json!({
        "domain_id":domain,"kind":"activity.route","unit":"point","retention_seconds":86400,
        "schema":{"type":"object"},"requires_record":true
    })).await?;
    assert_eq!(route_type["result"]["structuredContent"]["requires_record"],true);
    let parent_input = |key| json!({
        "domain_id":domain,"record_type":"activity","operation":"create_record","request_key":key,
        "occurred_at":at,"payload":{},"source_identity":{"source_id":"watch-01","source_record_id":key}
    });
    let parent = call("write_data_record",parent_input("walk-01")).await?;
    let parent_id = parent["result"]["structuredContent"]["id"].as_str()
        .with_context(||format!("missing activity: {parent}"))?;
    let sibling = call("write_data_record",parent_input("walk-02")).await?;
    let sibling_id = sibling["result"]["structuredContent"]["id"].as_str().context("missing sibling activity")?;
    let batch = |key,parent| json!({
        "domain_id":domain,"kind":"activity.route","source_id":"watch-01","request_key":key,
        "samples":[{"occurred_at":at,"sample_key":key,"value":{"point":"fixture"}}],
        "parent_source_identity":{"source_id":"watch-01","source_record_id":parent}
    });
    let mut unlinked = batch("track-01","walk-01");
    unlinked.as_object_mut().unwrap().remove("parent_source_identity");
    let missing = call("write_data_series",unlinked.clone()).await?;
    assert_eq!(missing["result"]["content"][0]["text"],"series requires a parent record");
    for (key,id) in [("track-01","walk-01"),("track-02","walk-02")] {
        let saved = call("write_data_series",batch(key,id)).await?;
        assert_eq!(saved["result"]["structuredContent"]["status"],"accepted","{saved}");
    }
    let replay = call("write_data_series",batch("track-01","walk-01")).await?;
    assert_eq!(replay["result"]["structuredContent"]["status"],"replayed","{replay}");
    let mut rebind = batch("track-01","walk-02");
    rebind["request_key"] = json!("attempt-rebind");
    assert_eq!(call("write_data_series",rebind).await?["result"]["isError"],true);
    let bounds = json!({
        "domain_id":domain,"kind":"activity.route",
        "start":(observed-chrono::Duration::minutes(1)).to_rfc3339(),
        "end":(observed+chrono::Duration::minutes(1)).to_rfc3339()
    });
    let read = || crate::series::query(&pool,subject,domain,"activity.route",&bounds);
    assert_eq!(read().await?["samples"].as_array().map(Vec::len),Some(2));
    client.execute(
        "UPDATE watch_tower.record SET erasure_requested_at=now() WHERE (subject_id,domain_id,id)=($1,$2,$3)",
        &[&subject,&domain,&parent_id],
    ).await?;
    let visible = read().await?;
    assert_eq!(visible["samples"].as_array().map(Vec::len),Some(1));
    assert_eq!(visible["samples"][0]["parent_record_id"],sibling_id);
    let erased = crate::provision::erase_record(&url,serde_json::from_value(json!({
        "subject_id":subject,"domain_id":domain,"record_id":parent_id,"actor_identity":"fixture",
        "confirmation":format!("ERASE {subject}/{domain}/{parent_id}")
    }))?).await?;
    assert_eq!(erased["erased"],true,"{erased}");
    let counts = client.query_one(
        "SELECT (SELECT count(*) FROM watch_tower.series_sample WHERE subject_id=$1 AND domain_id=$2 AND parent_record_id=$3),
                (SELECT count(*) FROM watch_tower.series_batch WHERE subject_id=$1 AND domain_id=$2 AND parent_record_id=$3)",
        &[&subject,&domain,&parent_id],
    ).await?;
    assert_eq!((counts.get::<_,i64>(0),counts.get::<_,i64>(1)),(0,0));
    assert_eq!(read().await?["samples"].as_array().map(Vec::len),Some(1));
    let blocked = call("write_data_series",batch("track-03","walk-01")).await?;
    assert_eq!(blocked["result"]["content"][0]["text"],"parent record is unavailable","{blocked}");
    let reimport = call("write_data_record",parent_input("walk-01")).await?;
    assert_eq!(reimport["result"]["content"][0]["text"],"erased record source identity cannot be reused","{reimport}");

    let mut fit_calls = Vec::new();
    watch_tower_fit::convert(
        watch_tower_fit::test_fixtures::activity_file(true),
        &watch_tower_fit::Mapping {
            domain, source:"watch-01", upstream_id:"fit-test-42", prefix:"fit", activity_time:None,
        },
        |output| { fit_calls.push(output); Ok(()) },
    )?;
    let contract = call("register_record_type",json!({
        "domain_id":domain,"kind":"fit.activity","unit":"activity","retention_seconds":315360000,
        "schema":{"type":"object"},"item_schema":{"type":"object"}
    })).await?;
    assert_eq!(contract["result"]["structuredContent"]["record_type"],"fit.activity");
    let kinds: std::collections::BTreeSet<&str> = fit_calls[1..].iter()
        .filter_map(|call|call["arguments"]["kind"].as_str()).collect();
    for kind in kinds {
        let registered = call("register_data_series",json!({
            "domain_id":domain,"kind":kind,"unit":"entry","retention_seconds":315360000,
            "schema":{"type":"object"},"requires_record":true
        })).await?;
        assert_eq!(registered["result"]["structuredContent"]["kind"],kind);
    }
    let saved = call("write_data_record",fit_calls[0]["arguments"].clone()).await?;
    let fit_parent = saved["result"]["structuredContent"]["id"].as_str()
        .with_context(||format!("missing FIT activity record: {saved}"))?;
    for batch in &fit_calls[1..] {
        let accepted = call("write_data_series",batch["arguments"].clone()).await?;
        assert_eq!(accepted["result"]["structuredContent"]["status"],"accepted","{accepted}");
    }
    let telemetry = fit_calls[1..].iter().find(|entry|entry["arguments"]["kind"]=="fit.telemetry")
        .context("missing FIT telemetry")?;
    let retried = call("write_data_series",telemetry["arguments"].clone()).await?;
    assert_eq!(retried["result"]["structuredContent"]["status"],"replayed","{retried}");
    let imported = client.query_one(
        "SELECT (SELECT count(*) FROM watch_tower.timetable_record_item WHERE (subject_id,domain_id,record_id)=($1,$2,$3)),
                (SELECT count(*) FROM watch_tower.series_read WHERE (subject_id,domain_id,parent_record_id)=($1,$2,$3))",
        &[&subject,&domain,&fit_parent],
    ).await?;
    assert_eq!(imported.get::<_,i64>(0),2);
    assert!(imported.get::<_,i64>(1)>0);
    let erased = crate::provision::erase_record(&url,serde_json::from_value(json!({
        "subject_id":subject,"domain_id":domain,"record_id":fit_parent,"actor_identity":"fixture",
        "confirmation":format!("ERASE {subject}/{domain}/{fit_parent}")
    }))?).await?;
    assert_eq!(erased["erased"],true);
    let replay = call("write_data_series",telemetry["arguments"].clone()).await?;
    assert_eq!(replay["result"]["content"][0]["text"],"parent record is unavailable","{replay}");

    let followup = call("submit_data_followup", json!({
        "domain_id":domain,"record_id":record_id,"record_revision":record["revision"],
        "idempotency_key":"policy-record-followup","reason_code":"test_review","role":"writer","urgency":"routine"
    })).await?;
    assert_eq!(followup["result"]["structuredContent"]["record_id"], record_id, "{followup}");
    let registration = call("register_state_machine", machine.clone()).await?;
    assert_eq!(
        registration["result"]["structuredContent"]["version"], 1,
        "{registration}"
    );

    client.execute("UPDATE watch_tower.consent_grant SET revoked_at=now() WHERE grant_id='policy-test-read'", &[]).await?;
    let read_revoked = list().await?;
    assert!(listed(&read_revoked, "register_event_type"));
    assert!(!listed(&read_revoked, "register_state_machine"));
    assert!(!listed(&read_revoked, "submit_data_followup"));
    assert!(!store::claim_followups(&pool, "policy-test-worker", 10).await?
        .iter().any(|item|item["idempotency_key"]=="policy-record-followup"));
    assert!(call("register_state_machine", machine).await?["error"].is_object());
    assert!(call("get_data_records",json!({
        "domain_id":domain,"record_type":source_type,"record_id":source_id
    })).await?["error"].is_object());
    let registration = call("register_event_type", event_type(domain)).await?;
    assert!(
        registration["result"]["structuredContent"]["schema_version"].is_number(),
        "{registration}"
    );

    client.execute("UPDATE watch_tower.consent_grant SET revoked_at=now() WHERE grant_id='policy-test-write'", &[]).await?;
    let write_revoked = list().await?;
    assert!(!listed(&write_revoked, "register_event_type"));
    assert!(listed(&write_revoked, "get_data_timetable"));
    assert!(call("register_event_type", event_type(domain)).await?["error"].is_object());
    assert!(
        call("get_data_timetable", timetable(other_domain)).await?["result"]["structuredContent"]
            .is_object()
    );
    client.execute("UPDATE watch_tower.consent_grant SET revoked_at=now() WHERE grant_id='policy-other-read'", &[]).await?;
    let no_domain = list().await?;
    assert!(!listed(&no_domain, "get_data_timetable"));
    assert!(listed(&no_domain, "list_data_types"));
    assert_eq!(
        call("list_data_types", json!({})).await?["result"]["structuredContent"],
        json!([])
    );
    client.execute(
        "INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
         VALUES ('exercise-read',$1,'chatgpt-watch-tower','policy-plan.read',1,'fixture'),
                ('exercise-write',$1,'chatgpt-watch-tower','policy-plan.write',1,'fixture')",
        &[&subject],
    ).await?;
    let plan_type = call("register_record_type",json!({
        "domain_id":"policy-plan","kind":"exercise","unit":"count","retention_seconds":86400,
        "schema":{"type":"object"},"plan_schema":{"type":"object"},
        "plan_item_policy":{"match_fields":["exercise_id","variant_id"],"positive_quantity_field":"reps"}
    })).await?;
    assert_eq!(plan_type["result"]["structuredContent"]["record_type"],"exercise","{plan_type}");
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs,true);
    let planned = call("write_data_plan",json!({
        "domain_id":"policy-plan","record_type":"exercise","operation":"create_plan",
        "request_key":"fixture-exercise-plan","planned_at":now,
        "payload":{"targets":[
            {"exercise_id":"bench_press","variant_id":"barbell"},
            {"exercise_id":"bench_press","variant_id":"barbell"}
        ]}
    })).await?;
    let plan_id = planned["result"]["structuredContent"]["id"].as_str()
        .with_context(||format!("missing exercise plan: {planned}"))?;
    let connected = call("register_data_source",json!({
        "domain_id":"policy-plan","source_id":"strong","allowed_record_types":["exercise"]
    })).await?;
    let workout_token = connected["result"]["structuredContent"]["token"].as_str()
        .with_context(||format!("missing exercise source token: {connected}"))?;
    let csv = format!("Date,Workout Name,Exercise Name,Set Order,Weight,Reps\n{now},Fixture,Bench Press (Barbell),1,40,10\n{now},Fixture,Bench Press (Barbell),2,40,10\n");
    let export = watch_tower_workout_csv::parse(&csv,"UTC",Some("kg"),true)?
        .record_writes("policy-plan","exercise")?;
    let mut actual = export["writes"][0].clone();
    let set = actual["items"][0]["payload"].clone();
    actual["payload"]["items"] = json!([{"label":"annotation"}]);
    actual["items"][0]["plan_target"] = json!({"plan_id":plan_id,"plan_revision":1,"position":1});
    actual["items"][1]["plan_target"] = json!({"plan_id":plan_id,"plan_revision":2,"position":2});
    let invalid = with_source(workout_token,"write_data_record",actual.clone()).await?;
    assert_eq!(invalid["result"]["isError"],true,"{invalid}");
    assert!(invalid["result"]["content"][0]["text"].as_str().unwrap_or_default()
        .contains("target plan revision is unavailable"),"{invalid}");
    actual["items"][1]["plan_target"]["plan_revision"] = json!(1);
    let saved = with_source(workout_token,"write_data_record",actual.clone()).await?;
    let session_id = saved["result"]["structuredContent"]["id"].as_str()
        .with_context(||format!("missing exercise record: {saved}"))?;
    let replay = with_source(workout_token,"write_data_record",actual.clone()).await?;
    assert_eq!(replay["result"]["structuredContent"]["id"],session_id,"{replay}");
    assert_eq!(replay["result"]["structuredContent"]["status"],"replayed");
    client.execute(
        "INSERT INTO watch_tower.subject(id,timezone) VALUES ('policy-isolation-sibling','UTC')",
        &[],
    ).await?;
    crate::ingest::write_registered_record(
        &pool,"policy-isolation-sibling","fixture",
        &json!({"domain_id":"policy-plan","record_type":"exercise","operation":"create_record",
            "request_key":"sibling-exercise","occurred_at":now,"payload":{"timezone":"UTC"},
            "items":[{"payload":set}]}),
        &store::AccountBindings::new(),
    ).await?;
    let date = &now[..10];
    let timeline = |date: &str| call("get_data_timetable",json!({"domain_id":"policy-plan","start":date,"end":date}));
    let before = timeline(date).await?;
    let plan_links = |response: &Value| {
        response["result"]["structuredContent"]["plans"].as_array()
            .and_then(|plans| plans.iter().find(|plan|plan["id"]==plan_id))
            .map(|plan|plan["actuals"].clone())
    };
    let links = plan_links(&before).with_context(||format!("missing plan: {before}"))?;
    assert_eq!(links.as_array().map(Vec::len),Some(2),"{before}");
    let retained_item = &links[0]["record_id"];
    let tomorrow = chrono::NaiveDate::parse_from_str(date,"%Y-%m-%d")?
        .succ_opt().context("missing next date")?;
    let progress = || call("summarize_data_records",json!({
        "domain_id":"policy-plan","record_types":["exercise"],"input":"item",
        "start":format!("{date}T00:00:00Z"),"end":format!("{tomorrow}T00:00:00Z"),
        "daily_timezone":"UTC",
        "filter":"data.exercise_id == 'bench_press' && data.variant_id == 'barbell' && data.set_type == 'work' && data.reps > 0",
        "metrics":{
            "volume":{"operation":"sum","expression":"double(data.load_kg) * double(data.reps)"},
            "best":{"operation":"max","expression":"data.load_kg"}
        }
    }));
    let totals = progress().await?;
    let summary = &totals["result"]["structuredContent"];
    assert_eq!(summary["total"]["matched_count"],2,"{totals}");
    assert_eq!(summary["days"][date]["metrics"]["volume"]["value"].as_f64(),Some(800.0),"{totals}");
    assert_eq!(summary["total"]["metrics"]["best"]["item_id"],*retained_item,"{totals}");
    let mut remaining = actual["items"][0].clone();
    remaining["payload"]["reps"] = json!(9);
    let corrected = with_source(workout_token,"write_data_record",json!({
        "domain_id":"policy-plan","record_type":"exercise","operation":"update_record",
        "id":session_id,"expected_revision":1,"occurred_at":now,"payload":{},"items":[remaining]
    })).await?;
    assert_eq!(corrected["result"]["structuredContent"]["revision"],2,"{corrected}");
    let after = timeline(date).await?;
    let links = plan_links(&after).with_context(||format!("missing plan: {after}"))?;
    assert_eq!(links.as_array().map(Vec::len),Some(1),"{after}");
    assert_eq!(links[0]["record_id"],*retained_item);
    assert_eq!(links[0]["revision"],2);
    let exercise_in = |response: &Value| {
        response["result"]["structuredContent"]["items"].as_array()
            .and_then(|items| items.iter().find(|item| item["id"] == session_id)).cloned()
    };
    let recorded = exercise_in(&before).with_context(|| format!("missing exercise: {before}"))?;
    assert_eq!(recorded["payload"]["timezone"], "UTC");
    assert_eq!(recorded["details"].as_array().map(Vec::len), Some(2), "{recorded}");
    let corrected = exercise_in(&after).with_context(|| format!("missing corrected exercise: {after}"))?;
    let details = corrected["details"].as_array().context("missing exercise details")?;
    assert_eq!(details.len(), 1);
    assert_eq!(details[0]["payload"]["reps"], 9);

    let totals = progress().await?;
    let summary = &totals["result"]["structuredContent"];
    assert_eq!(summary["total"]["matched_count"],1,"{totals}");
    assert_eq!(summary["total"]["metrics"]["volume"]["value"].as_f64(),Some(360.0),"{totals}");
    let removed = with_source(workout_token,"write_data_record",json!({
        "domain_id":"policy-plan","record_type":"exercise","operation":"delete_record",
        "id":session_id,"expected_revision":2
    })).await?;
    assert_eq!(removed["result"]["structuredContent"]["status"],"deleted","{removed}");
    let after_deletion = timeline(date).await?;
    assert_eq!(plan_links(&after_deletion),Some(json!([])),"{after_deletion}");
    let cleared = progress().await?;
    assert_eq!(cleared["result"]["structuredContent"]["total"]["matched_count"],0,"{cleared}");
    fga.abort();
    Ok(())
}

fn run_provider_worker_fixture(python: &str, config: &Value) -> anyhow::Result<()> {
    use std::{io::Write, process::{Command, Stdio}};

    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../collectors/http-intake/worker_integration_fixture.py");
    let mut child = Command::new(python)
        .arg(script)
        .stdin(Stdio::piped())
        .spawn()?;
    child.stdin.take().context("fixture stdin missing")?
        .write_all(&serde_json::to_vec(config)?)?;
    anyhow::ensure!(child.wait()?.success(), "provider worker integration fixture failed");
    Ok(())
}
