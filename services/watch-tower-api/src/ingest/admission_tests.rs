use super::*;
use futures_util::StreamExt;

#[tokio::test]
#[ignore = "requires disposable TimescaleDB and JetStream in TIMETABLE_TEST_DATABASE_URL and WATCH_TOWER_NATS_URL"]
async fn event_admission_preserves_transport_responses_and_retry_safety() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let database = fixture.url().to_owned();
    let nats = std::env::var("WATCH_TOWER_NATS_URL")?;
    let pool = crate::store::connect(&database).await?;
    let subject = format!("admission-fixture-{}", Utc::now().timestamp_micros());
    pool.get()
        .await?
        .execute(
            "INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')",
            &[&subject],
        )
        .await?;
    crate::jetstream::start_writer_with_limits(pool.clone(), 2, std::time::Duration::from_millis(80)).await?;
    let mut stream = async_nats::jetstream::new(async_nats::connect(&nats).await?)
        .get_stream("WATCH_TOWER_INGEST")
        .await?;
    let original_sequence = stream.info().await?.state.last_sequence;
    let mut consumer = stream
        .get_consumer::<async_nats::jetstream::consumer::pull::Config>(
            "watch_tower_postgres_writer",
        )
        .await
        .map_err(anyhow::Error::from_boxed)?;

    let admin_token = "admission-test-admin";
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/ingest/v1", listener.local_addr()?);
    let app = router(pool.clone(), admin_token.into(), true);
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let http = reqwest::Client::new();
    let kind = "reading.session";
    let registration: Value = http
        .post(format!("{url}/types"))
        .bearer_auth(admin_token)
        .json(&json!({
            "domain_id":subject,"kind":kind,"unit":"minutes","retention_seconds":86400,
            "schema":{"type":"object","required":["minutes"],"properties":{"minutes":{"type":"integer"}}}
        }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let version = registration["schema_version"]
        .as_i64()
        .context("schema version")?;
    let device = "fixture-device";
    let other_kind = "reading.summary";
    register_type_mcp(&pool,&json!({
        "domain_id":subject,"kind":other_kind,"unit":"minutes","retention_seconds":86400,
        "schema":{"type":"object"}
    }),"fixture").await?;
    let source: Value = http
        .post(format!("{url}/sources"))
        .bearer_auth(admin_token)
        .json(&json!({
            "domain_id":subject,"subject_id":subject,"source_id":device,"allowed_kinds":[kind,other_kind]
        }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let token = source["token"].as_str().context("source token")?;
    let occurred_at = DateTime::<Utc>::from_timestamp_millis(Utc::now().timestamp_millis())
        .context("millisecond timestamp")?;
    let mcp_event = |key, minutes| {
        json!({
            "domain_id":subject,"source_id":device,"kind":kind,"event_key":key,
            "schema_version":version,"occurred_at":occurred_at,"payload":{"minutes":minutes}
        })
    };
    let event = |key, minutes| {
        json!({
            "kind":kind,"event_key":key,"schema_version":version,
            "occurred_at":occurred_at,"payload":{"minutes":minutes}
        })
    };
    let http_event = |key, minutes| {
        http.post(format!("{url}/events"))
            .bearer_auth(token)
            .json(&event(key, minutes))
    };
    let http_batch = |events| {
        http.post(format!("{url}/events"))
            .bearer_auth(token)
            .json(&json!({"events":events}))
    };

    let rejected = write_mcp_event(&pool, &subject, &mcp_event("bad-mcp", json!("invalid")))
        .await
        .expect_err("MCP must reject invalid payload");
    assert_eq!(
        rejected.to_string(),
        "payload does not match registered JSON Schema"
    );
    let rejected = http_event("bad-http", json!("invalid")).send().await?;
    assert_eq!(rejected.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        rejected.text().await?,
        "payload does not match registered JSON Schema"
    );
    let mut valid = event("valid-metric-in-rejected-batch",json!(12));
    valid["kind"] = json!(other_kind);
    let rejected = http_batch(vec![
        valid,
        event("bad-mqtt", json!("invalid")),
    ])
    .send()
    .await?;
    assert_eq!(rejected.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        rejected.text().await?,
        "payload does not match registered JSON Schema"
    );
    assert_eq!(stream.info().await?.state.last_sequence, original_sequence);
    let failures = pool.get().await?.query(
        "SELECT type_id,http_status,reason_code,impact FROM watch_tower.ingest_source_failure
         WHERE (subject_id,domain_id,source_id,storage)=($1,$1,$2,'event') ORDER BY type_id",
        &[&subject,&device],
    ).await?;
    let observed: Vec<(&str,i32,&str,&str)> = failures.iter()
        .map(|row| (row.get(0),row.get(1),row.get(2),row.get(3))).collect();
    assert_eq!(observed,[(kind,422,"event_payload_invalid","direct"),
        (other_kind,422,"batch_aborted","batch_aborted")]);

    let conflict = http_batch(vec![event("duplicate-key",json!(1)),event("duplicate-key",json!(2))])
        .send().await?;
    assert_eq!(conflict.status(),StatusCode::UNPROCESSABLE_ENTITY);
    assert!(conflict.text().await?.contains("event key was replayed"));
    assert_eq!(stream.info().await?.state.last_sequence, original_sequence);

    let db = pool.get().await?;
    let plan_record_type = registration["event_plan_record_type"].as_str().context("event plan record type")?;
    let planned = json!({"response_window":{
        "opens_at":occurred_at-chrono::Duration::minutes(1),"closes_at":occurred_at
    }});
    db.execute(
        "INSERT INTO watch_tower.timetable_plan(subject_id,domain_id,record_type,id,request_key,planned_at,payload)
         VALUES($1,$1,$2,'closed-plan','closed-plan',$3,$4)",
        &[&subject,&plan_record_type,&occurred_at,&planned],
    ).await?;
    let mut late = mcp_event("late-mcp", json!(12));
    late["plan_id"] = json!("closed-plan");
    let error = write_mcp_event(&pool, &subject, &late)
        .await
        .expect_err("MCP must reject a closed plan");
    assert!(
        error
            .to_string()
            .contains("outside the plan response window"),
        "{error:#}"
    );
    let response = http
        .post(format!("{url}/events"))
        .bearer_auth(token)
        .json(&json!({
            "kind":kind,"event_key":"late-http","schema_version":version,
            "occurred_at":occurred_at,"payload":{"minutes":12},"plan_id":"closed-plan"
        }))
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert!(response
        .text()
        .await?
        .contains("outside the plan response window"));
    let mut late_metric = event("late-mqtt", json!(12));
    late_metric["plan_id"] = json!("closed-plan");
    let response = http_batch(vec![event("otherwise-valid", json!(12)), late_metric])
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert!(response
        .text()
        .await?
        .contains("outside the plan response window"));
    assert_eq!(stream.info().await?.state.last_sequence, original_sequence);
    db.execute(
        "INSERT INTO watch_tower.timetable_plan(subject_id,domain_id,record_type,id,request_key,planned_at,payload)
         VALUES($1,$1,$2,'shared-plan','shared-plan',$3,'{}')",
        &[&subject,&plan_record_type,&occurred_at],
    ).await?;
    let mut first = event("plan-first",json!(1));
    first["plan_id"] = json!("shared-plan");
    let mut second = event("plan-second",json!(2));
    second["plan_id"] = json!("shared-plan");
    let conflict = http_batch(vec![first,second]).send().await?;
    assert_eq!(conflict.status(),StatusCode::UNPROCESSABLE_ENTITY);
    assert!(conflict.text().await?.contains("target the same plan"));
    assert_eq!(stream.info().await?.state.last_sequence, original_sequence);

    drop(db);

    let expected = json!({"status":"queued","stream":"WATCH_TOWER_INGEST","event_key":"retry"});
    for _ in 0..2 {
        assert_eq!(
            write_mcp_event(&pool, &subject, &mcp_event("retry", json!(12))).await?,
            expected
        );
        let response = http_event("retry", json!(12)).send().await?;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        assert_eq!(response.json::<Value>().await?, expected);
        let response = http_batch(vec![
            event("retry", json!(12)), event("retry", json!(12)), event("other", json!(5)),
        ])
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        assert_eq!(
            response.json::<Value>().await?,
            json!({"status":"queued","accepted":3})
        );
    }
    let last_sequence = stream.info().await?.state.last_sequence;
    assert_eq!(last_sequence, original_sequence + 10);
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            if consumer.info().await?.ack_floor.stream_sequence == last_sequence {
                return Ok::<(), anyhow::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .context("writer did not acknowledge all retries")??;
    let queued_and_stored: i64 = pool.get().await?.query_one(
        "SELECT count(*) FROM watch_tower.ingest_event_key
         WHERE (subject_id,domain_id,source_id)=($1,$1,$2) AND event_key IN ('retry','other')
           AND queued_at IS NOT NULL AND persisted",
        &[&subject, &device],
    ).await?.get(0);
    assert_eq!(queued_and_stored, 2);
    let conflict = http_batch(vec![event("would-publish",json!(5)),event("retry",json!(13))])
        .send().await?;
    assert_eq!(conflict.status(),StatusCode::UNPROCESSABLE_ENTITY);
    assert!(conflict.text().await?.contains("event key was replayed"));
    assert_eq!(stream.info().await?.state.last_sequence,last_sequence);

    let data = read_events(
        &pool,
        &subject,
        &json!({
            "domain_id":subject,"kind":kind,"start":occurred_at - chrono::Duration::seconds(1),
            "end":occurred_at + chrono::Duration::seconds(1)
        }),
    )
    .await?;
    let items = data["events"].as_array().context("expected events")?;
    assert_eq!(items.len(), 2, "{data}");
    assert!(items
        .iter()
        .any(|event| event["event_key"] == "retry" && event["payload"]["minutes"] == 12));
    assert!(items
        .iter()
        .any(|event| event["event_key"] == "other" && event["payload"]["minutes"] == 5));

    let db = pool.get().await?;
    db.batch_execute(
        "CREATE SEQUENCE public.event_retry_attempts;
         CREATE FUNCTION public.reject_test_event() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
            IF NEW.event_key='transient' AND nextval('public.event_retry_attempts')=1 THEN
                RAISE serialization_failure USING MESSAGE='retry fixture';
            ELSIF NEW.event_key='exhausted' THEN
                RAISE serialization_failure USING MESSAGE='retry exhaustion fixture';
            ELSIF NEW.event_key='permanent' THEN
                RAISE check_violation USING MESSAGE='terminal fixture';
            END IF;
            RETURN NEW;
         END $$;
         CREATE TRIGGER reject_test_event BEFORE INSERT ON watch_tower.ingest_event
         FOR EACH ROW EXECUTE FUNCTION public.reject_test_event();",
    )
    .await?;
    let broker = async_nats::connect(&nats).await?;
    let mut terminated = broker.subscribe(
        "$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED.WATCH_TOWER_INGEST.watch_tower_postgres_writer",
    ).await?;
    broker.flush().await?;
    let jetstream = async_nats::jetstream::new(broker);
    let mut admitted_conflict = mcp_event("retry", json!(13));
    admitted_conflict["subject_id"] = json!(subject);
    assert!(write_mcp_event(&pool,&subject,&admitted_conflict).await.is_err());
    // A direct broker delivery still cannot replace the original event.
    let admitted_conflict: Event = serde_json::from_value(admitted_conflict)?;
    crate::jetstream::enqueue(&pool, &admitted_conflict).await?;
    let conflict_sequence = stream.info().await?.state.last_sequence;
    let malformed_sequence = jetstream
        .publish("watch_tower.ingest.event", "invalid JSON".into())
        .await?
        .await?
        .sequence;
    write_mcp_event(&pool, &subject, &mcp_event("permanent", json!(11))).await?;
    let permanent_sequence = stream.info().await?.state.last_sequence;
    let mut terminal_sequences = Vec::new();
    for _ in 0..3 {
        let advisory = tokio::time::timeout(std::time::Duration::from_secs(10), terminated.next())
            .await?
            .context("consumer termination advisory")?;
        let advisory: Value = serde_json::from_slice(&advisory.payload)?;
        terminal_sequences.push(advisory["stream_seq"].as_u64().context("stream sequence")?);
        assert_eq!(advisory["deliveries"], 1, "{advisory}");
    }
    terminal_sequences.sort_unstable();
    assert_eq!(
        terminal_sequences,
        [conflict_sequence, malformed_sequence, permanent_sequence]
    );

    write_mcp_event(&pool, &subject, &mcp_event("transient", json!(9))).await?;
    let transient_sequence = stream.info().await?.state.last_sequence;
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let saved: bool = db
                .query_one(
                    "SELECT EXISTS(SELECT FROM watch_tower.ingest_event
                   WHERE subject_id=$1 AND event_key='transient')",
                    &[&subject],
                )
                .await?
                .get(0);
            if saved && consumer.info().await?.ack_floor.stream_sequence == transient_sequence {
                return Ok::<(), anyhow::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .context("temporary failure did not recover on redelivery")??;
    let attempts: i64 = db
        .query_one("SELECT last_value FROM public.event_retry_attempts", &[])
        .await?
        .get(0);
    assert_eq!(attempts, 2);
    assert!(db
        .query_one(
            "SELECT count(*)=3 AND count(*) FILTER
                 (WHERE event_key='retry' AND payload->>'minutes'='12')=1
         FROM watch_tower.ingest_event WHERE subject_id=$1",
            &[&subject],
        )
        .await?
        .get::<_, bool>(0));
    let mut registry = pool.get().await?;
    let tx = registry.transaction().await?;
    crate::timetable::goal_followups::lock_domain(&tx, &subject, &subject).await?;
    write_mcp_event(&pool, &subject, &mcp_event("disabled-after-queue", json!(7))).await?;
    let disabled_sequence = stream.info().await?.state.last_sequence;
    tx.execute(
        "UPDATE watch_tower.ingest_type SET enabled=false
           WHERE domain_id=$1 AND kind=$2 AND schema_version=$3::bigint",
        &[&subject, &kind, &version],
    ).await?;
    tx.commit().await?;
    let advisory = tokio::time::timeout(std::time::Duration::from_secs(10), terminated.next())
        .await?
        .context("disabled type should terminate at storage")?;
    let advisory: Value = serde_json::from_slice(&advisory.payload)?;
    assert_eq!(advisory["stream_seq"], disabled_sequence);
    assert_eq!(advisory["deliveries"], 1);
    let response = crate::store::list_followup_delivery_alerts(&pool,&json!({})).await?;
    let alerts = response["processing_alerts"].as_array().context("operator processing alerts")?;
    assert_eq!(alerts.len(),4);
    for (sequence, reason) in [
        (conflict_sequence,"event_replay_conflict"),
        (malformed_sequence,"event_message_invalid"),
        (permanent_sequence,"event_storage_failed"),
        (disabled_sequence,"event_type_unavailable"),
    ] {
        let mut matching = alerts.iter().filter(|alert| alert["stream_sequence"]==sequence);
        let alert = matching.next().context("terminal event must be listed")?;
        assert!(matching.next().is_none());
        assert_eq!(alert["stage"],"event_storage");
        assert_eq!(alert["status"],"failed");
        assert_eq!(alert["attempts"],1);
        assert_eq!(alert["last_error_code"],reason);
        if sequence == malformed_sequence {
            assert!(alert["subject_id"].is_null());
        } else {
            assert_eq!(alert["subject_id"],subject);
        }
    }
    assert!(!alerts.iter().any(|alert| alert["stream_sequence"]==transient_sequence));
    assert!(response["rule_processing_alerts"].as_array().context("rule alerts")?.is_empty());

    assert!(!db.query_one(
        "SELECT EXISTS(SELECT FROM watch_tower.ingest_event
           WHERE subject_id=$1 AND event_key='disabled-after-queue')",
        &[&subject],
    ).await?.get::<_, bool>(0));
    db.execute(
        "UPDATE watch_tower.ingest_type SET enabled=true
           WHERE domain_id=$1 AND kind=$2 AND schema_version=$3::bigint",
        &[&subject, &kind, &version],
    ).await?;
    drop(registry);

    let bridge_token = "admission-fixture-bridge";
    let bridge = StateData {
        pool: pool.clone(),
        admin_token: Arc::new(admin_token.into()),
        mqtt_bridge_token: Some(Arc::new(bridge_token.into())),
        mqtt_broker: None,
    };
    let bearer = |token: &str| {
        let mut headers = HeaderMap::new();
        headers.insert("Authorization", format!("Bearer {token}").parse().unwrap());
        headers
    };
    let topic = mqtt_http::fixture_topic(&pool, token, "event").await?;
    let credential = mqtt_http::test_bearer(bridge_token, &topic);
    let event_body = |minutes: Value| serde_json::from_value(json!({
        "kind":kind,"event_key":"scoped-mqtt","schema_version":version,
        "occurred_at":occurred_at,"payload":{"minutes":minutes}
    }));
    let invalid = ingest_event(
        State(bridge.clone()), bearer(&credential), Json(event_body(json!("invalid"))?),
    ).await.expect_err("shared event route must reject an invalid MQTT payload");
    assert_eq!(invalid.0, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(stream.info().await?.state.last_sequence, disabled_sequence);
    let response = ingest_event(
        State(bridge), bearer(&credential), Json(event_body(json!(7))?),
    ).await.map_err(|(_, message)| anyhow::anyhow!(message))?;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let mqtt_sequence = stream.info().await?.state.last_sequence;
    assert_eq!(mqtt_sequence, disabled_sequence + 1);
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while consumer.info().await?.ack_floor.stream_sequence < mqtt_sequence {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        Ok::<(), anyhow::Error>(())
    }).await??;
    assert_eq!(db.query_one(
        "SELECT count(*) FROM watch_tower.ingest_event
           WHERE subject_id=$1 AND event_key='scoped-mqtt'",
        &[&subject],
    ).await?.get::<_, i64>(0), 1);

    let identity = watch_tower_core::policy::ExternalIdentity {
        issuer: "https://issuer.example".into(),
        subject: "external-fixture".into(),
        client_id: "source-agent".into(),
    };
    db.execute(
        "INSERT INTO watch_tower.identity_link(issuer,client_id,external_subject,subject_id)
         VALUES ($1,$2,$3,$4)",
        &[&identity.issuer,&identity.client_id,&identity.subject,&subject],
    ).await?;
    db.execute(
        "INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
         VALUES ('source-grant',$1,$2,$3,1,'fixture')",
        &[&subject,&identity.client_id,&format!("{subject}.write")],
    ).await?;
    crate::series::register(&pool, &json!({
        "domain_id":subject,"kind":"delegated.sample","unit":"count",
        "retention_seconds":86400,"schema":{"type":"integer"}
    })).await?;
    let delegated = register_data_source(&pool,&subject,&identity,"source-grant",&json!({
        "domain_id":subject,"source_id":"delegated-source","allowed_kinds":[kind],
        "allowed_series_kinds":["delegated.sample"]
    })).await?;
    let delegated = delegated["token"].as_str().context("expected delegated token")?;
    let send_series = || http.post(format!("{url}/series")).bearer_auth(delegated).json(&json!({
        "kind":"delegated.sample","request_key":"delegated-sample-attempt","samples":[
            {"sample_key":"one","occurred_at":occurred_at,"value":7}
        ]
    })).send();
    let send_batch = || http.post(format!("{url}/events")).bearer_auth(delegated)
        .json(&json!({"events":[event("delegated-batch",json!(7))]})).send();
    let send_event = |key| http.post(format!("{url}/events")).bearer_auth(delegated)
        .json(&json!({"kind":kind,"event_key":key,"schema_version":version,
                     "occurred_at":occurred_at,"payload":{"minutes":7}})).send();
    assert_eq!(send_event("delegated-http").await?.status(),StatusCode::ACCEPTED);
    assert_eq!(send_batch().await?.status(),StatusCode::ACCEPTED);
    assert_eq!(send_series().await?.status(),StatusCode::OK);
    assert_eq!(db.execute("UPDATE watch_tower.consent_grant SET expires_at=now()
        WHERE grant_id='source-grant'",&[]).await?,1);
    assert_eq!(send_event("delegated-after-expiry").await?.status(),StatusCode::UNAUTHORIZED);
    assert_eq!(send_batch().await?.status(),StatusCode::UNAUTHORIZED);
    assert_eq!(send_series().await?.status(),StatusCode::UNAUTHORIZED);
    assert_eq!(http.get(format!("{url}/source")).bearer_auth(delegated).send().await?.status(),StatusCode::UNAUTHORIZED);
    assert!(!db.query_one(
        "SELECT watch_tower.series_source_access_allowed($1,$1,'delegated.sample','delegated-source',
            '{\"authority\":\"registered_source\"}')",
        &[&subject],
    ).await?.get::<_,bool>(0));

    // The original request is valid again, while a newer actual owns the plan.
    let plan_kind = registration["event_plan_record_type"].as_str().context("event plan type")?;
    let old = occurred_at - chrono::Duration::hours(2);
    let plan = write_plan(&pool,&subject,"fixture",&json!({
        "domain_id":subject,"record_type":plan_kind,"operation":"create_plan",
        "request_key":"retained-replay-plan","planned_at":old,"payload":{}
    }),&Default::default()).await?;
    let plan_id = plan["id"].as_str().context("event plan ID")?;
    let original = Event {
        subject_id:subject.clone(),domain_id:subject.clone(),kind:kind.into(),schema_version:version.try_into()?,
        source_id:device.into(),event_key:"retained-replay".into(),occurred_at:old,
        payload:json!({"minutes":30}),plan_id:Some(plan_id.into()),
    };
    crate::jetstream::persist(&pool,&original).await?;
    let original_body = serde_json::to_value(&original)?;
    let mut original_upload = event("retained-replay",json!(30));
    original_upload["occurred_at"] = json!(old);
    original_upload["plan_id"] = json!(plan_id);
    let send_original = |body: Value| http.post(format!("{url}/events")).bearer_auth(token).json(&body).send();
    db.execute("UPDATE watch_tower.ingest_type SET retention='1 hour' WHERE domain_id=$1",&[&subject]).await?;
    let sequence_before_expired = stream.info().await?.state.last_sequence;
    let expired = write_mcp_event(&pool,&subject,&original_body).await.expect_err("expired replay");
    assert_eq!(expired.downcast_ref::<admission::RejectedEvent>().context("typed rejection")?.code,
        "event_timestamp_outside_window");
    assert_eq!(send_original(original_upload.clone()).await?.status(),StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(send_original(json!({"events":[original_upload]})).await?.status(),StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(stream.info().await?.state.last_sequence,sequence_before_expired);
    let replacement = Event { event_key:"retained-replacement".into(), occurred_at, ..original.clone() };
    crate::jetstream::persist(&pool,&replacement).await?;
    db.execute("UPDATE watch_tower.ingest_type SET retention='1 day' WHERE domain_id=$1",&[&subject]).await?;
    let queued = write_mcp_event(&pool,&subject,&original_body).await?;
    assert_eq!(queued["status"],"queued");
    assert_eq!(send_original(original_upload.clone()).await?.status(),StatusCode::ACCEPTED);
    assert_eq!(send_original(json!({"events":[original_upload]})).await?.status(),StatusCode::ACCEPTED);
    let replay_sequence = stream.info().await?.state.last_sequence;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while consumer.info().await?.ack_floor.stream_sequence < replay_sequence {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        Ok::<(), anyhow::Error>(())
    }).await??;
    assert!(db.query_one(
        "SELECT c.actual_event_key='retained-replacement'
         AND (SELECT count(*) FROM watch_tower.ingest_event
               WHERE subject_id=$1 AND event_key='retained-replay')=1
         AND NOT EXISTS (SELECT FROM watch_tower.ingest_event_failure WHERE stream_sequence=$3)
         FROM watch_tower.timetable_plan_completion c
         WHERE (c.subject_id,c.domain_id,c.plan_id)=($1,$1,$2)",
        &[&subject,&plan_id,&i64::try_from(replay_sequence)?],
    ).await?.get::<_,bool>(0));

    write_mcp_event(&pool,&subject,&mcp_event("exhausted",json!(42))).await?;
    let sequence = stream.info().await?.state.last_sequence;
    let exhaustion = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let page = crate::store::list_followup_delivery_alerts(&pool,&json!({})).await?;
            if let Some(item) = page["processing_alerts"].as_array().context("alerts")?.iter()
                .find(|item| item["stream_sequence"]==sequence)
            {
                return Ok::<_,anyhow::Error>(item.clone());
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }).await??;
    assert_eq!(exhaustion["last_error_code"],"event_retry_exhausted");
    assert_eq!(exhaustion["attempts"],2);
    assert_eq!(exhaustion["subject_id"],subject);
    assert!(db.query_one(
        "SELECT (SELECT count(*) FROM watch_tower.ingest_event_failure WHERE stream_sequence=$1)=1
            AND NOT EXISTS (SELECT FROM watch_tower.ingest_event WHERE subject_id=$2 AND event_key='exhausted')",
        &[&i64::try_from(sequence)?,&subject],
    ).await?.get::<_,bool>(0));

    assert!(db.query_one("SELECT count(*)=2 AND bool_and(NOT persisted AND storage_failed_at IS NOT NULL)
        FROM watch_tower.ingest_event_key WHERE subject_id=$1 AND event_key IN ('exhausted','permanent')",
        &[&subject]).await?.get::<_,bool>(0));
    db.batch_execute("DROP TRIGGER reject_test_event ON watch_tower.ingest_event").await?;
    assert_eq!(http_event("exhausted",json!(41)).send().await?.status(),StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(http_event("exhausted",json!(42)).send().await?.status(),StatusCode::ACCEPTED);
    write_mcp_event(&pool,&subject,&mcp_event("permanent",json!(11))).await?;
    let retried_sequence = stream.info().await?.state.last_sequence;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while consumer.info().await?.ack_floor.stream_sequence < retried_sequence {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        Ok::<(),anyhow::Error>(())
    }).await??;
    assert!(db.query_one("SELECT count(*)=2 AND bool_and(k.persisted AND k.storage_failed_at IS NULL)
        FROM watch_tower.ingest_event_key k JOIN watch_tower.ingest_event e
          USING(subject_id,domain_id,kind,source_id,event_key,occurred_at)
        WHERE k.subject_id=$1 AND k.event_key IN ('exhausted','permanent')",
        &[&subject]).await?.get::<_,bool>(0));

    let mut gate = pool.get().await?;
    let hold = gate.transaction().await?;
    crate::timetable::goal_followups::lock_domain(&hold,&subject,&subject).await?;
    let first = http_batch(vec![event("pending-conflict",json!(1))]).send().await?;
    assert_eq!(first.status(),StatusCode::ACCEPTED);
    let reserved_sequence = stream.info().await?.state.last_sequence;
    let second = http_batch(vec![event("pending-conflict",json!(2)),event("unpublished",json!(3))]).send().await?;
    assert_eq!(second.status(),StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(http_event("pending-conflict",json!(2)).send().await?.status(),StatusCode::UNPROCESSABLE_ENTITY);
    let conflict = write_mcp_event(&pool,&subject,&mcp_event("pending-conflict",json!(2))).await
        .expect_err("MCP must reject a conflicting event before publication");
    assert_eq!(conflict.downcast_ref::<admission::RejectedEvent>().context("typed rejection")?.code,
        "event_replay_conflict");
    assert_eq!(stream.info().await?.state.last_sequence,reserved_sequence);
    assert_eq!(http_batch(vec![event("pending-conflict",json!(1))]).send().await?.status(),StatusCode::ACCEPTED);
    assert_eq!(http_event("pending-conflict",json!(1)).send().await?.status(),StatusCode::ACCEPTED);
    write_mcp_event(&pool,&subject,&mcp_event("pending-conflict",json!(1))).await?;
    assert!(db.query_one("SELECT NOT persisted FROM watch_tower.ingest_event_key
        WHERE subject_id=$1 AND event_key='pending-conflict'",&[&subject]).await?.get::<_,bool>(0));
    hold.commit().await?;
    let replay_sequence = stream.info().await?.state.last_sequence;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while consumer.info().await?.ack_floor.stream_sequence < replay_sequence {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        Ok::<(),anyhow::Error>(())
    }).await??;
    assert!(db.query_one("SELECT count(*)=1 AND bool_and(payload->>'minutes'='1') FROM watch_tower.ingest_event
        WHERE subject_id=$1 AND event_key='pending-conflict'",&[&subject]).await?.get::<_,bool>(0));

    server.abort();
    Ok(())
}
