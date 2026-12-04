use anyhow::{ensure, Context, Result};
use deadpool_postgres::Pool;
use serde_json::{json, Value};

pub(super) fn tools() -> Vec<Value> {
    vec![
        json!({
            "name": "describe_data_type",
            "description": "Describe one registered record, event, or series type, including its schema and write contract. For an event without a requested version, return its highest active schema version.",
            "annotations": {"readOnlyHint": true},
            "inputSchema": {
                "type": "object",
                "properties": {
                    "domain_id": {"type": "string", "minLength": 1, "maxLength": 160},
                    "storage": {"enum": ["record", "event", "series"]},
                    "type_id": {"type": "string", "minLength": 1, "maxLength": 160},
                    "schema_version": {"type": "integer", "minimum": 1, "maximum": 2147483647},
                    "contract_version": {"type": "integer", "minimum": 1}
                },
                "required": ["domain_id", "storage", "type_id"]
            }
        }),
        json!({
            "name": "get_data_source_overview",
            "description": "List scoped collector connections, allowed types, latest retained storage evidence, and event storage failures. Potential overlap means more than one active source is configured for the same type.",
            "annotations": {"readOnlyHint": true},
            "inputSchema": {
                "type": "object",
                "properties": {
                    "domain_id": {"type": "string", "minLength": 1, "maxLength": 160},
                    "after_source_id": {"type": "string", "minLength": 1, "maxLength": 160}
                },
                "required": ["domain_id"]
            }
        }),
    ]
}

pub(super) async fn describe_type(pool: &Pool, args: &Value) -> Result<Value> {
    let domain = required(args, "domain_id")?;
    let storage = required(args, "storage")?;
    let type_id = required(args, "type_id")?;
    let version = args
        .get("schema_version")
        .map(|value| {
            let version = value
                .as_i64()
                .context("schema_version must be an integer")?;
            ensure!(
                storage == "event" && (1..=i64::from(i32::MAX)).contains(&version),
                "schema_version must be a positive event schema version"
            );
            Ok::<_, anyhow::Error>(i32::try_from(version)?)
        })
        .transpose()?;
    let tool = crate::ingest::write_tool(storage).context("unsupported storage")?;
    let mut entry = crate::ingest::describe_type(pool, domain, storage, type_id, version).await?;
    if let Some(contract_version) = args.get("contract_version") {
        ensure!(storage != "event", "events use schema_version");
        let contract_version = contract_version.as_i64().filter(|version| *version>0)
            .context("contract_version must be a positive integer")?;
        let row = pool.get().await?.query_opt(
            "SELECT definition FROM watch_tower.data_contract_version
             WHERE (domain_id,storage,type_id,version)=($1,$2,$3,$4)",
            &[&domain,&storage,&type_id,&contract_version],
        ).await?.context("contract version not found")?;
        let definition: Value = row.get(0);
        let mut historical = json!({"storage":storage,"type_id":type_id,"domain_id":domain,
            "contract_version":contract_version,"active":entry["contract_version"]==contract_version,
            "unit":definition["unit"],"retention":definition["retention"]});
        if storage=="record" {
            historical["schema"] = definition["record_schema"].clone();
            historical["plan_schema"] = definition["plan_schema"].clone();
            historical["item_schema"] = definition["item_schema"].clone();
        } else {
            historical["schema"] = definition["sample_schema"].clone();
            historical["requires_record"] = definition["requires_record"].clone();
        }
        return Ok(historical);
    }
    let schema = &tool["inputSchema"];
    let mut contract = json!({
        "tool": tool["name"],
        "input_schema": schema,
        "required_fields": schema["required"]
    });
    match storage {
        "record" => {
            contract["operations"] = schema["properties"]["operation"]["enum"].clone();
            contract["optional_create_source_identity"] =
                schema["properties"]["source_identity"]["required"].clone();
            contract["correction_requires"] = json!(["id", "expected_revision"]);
            if entry["correction_requires_approval"] == true {
                contract["operations"]
                    .as_array_mut()
                    .context("record operations are required")?
                    .retain(|operation| operation != "update_record");
                contract["input_schema"]["properties"]["operation"]["enum"] =
                    contract["operations"].clone();
                let correction = super::correction_approval::tools()
                    .into_iter()
                    .find(|tool| tool["name"] == "propose_record_correction")
                    .context("missing correction tool definition")?;
                contract["correction_tool"] = correction["name"].clone();
                contract["correction_input_schema"] = correction["inputSchema"].clone();
                contract["correction_requires"] = correction["inputSchema"]["required"].clone();
            }
        }
        "event" => contract["retry_matches_original"] = json!(true),
        "series" => {
            contract["parent_fields_when_required"] =
                json!(["parent_record_id", "parent_source_identity"])
        }
        _ => unreachable!("storage has a registered write tool"),
    }
    entry["write_contract"] = contract;
    Ok(entry)
}

pub(super) async fn source_overview(pool: &Pool, subject: &str, args: &Value) -> Result<Value> {
    let domain = required(args, "domain_id")?;
    let after = args
        .get("after_source_id")
        .map(|_| required(args, "after_source_id"))
        .transpose()?;
    let mut db = pool.get().await?;
    let tx = db
        .build_transaction()
        .read_only(true)
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .start()
        .await?;
    let rows = tx.query(
        "WITH sources AS (
            SELECT source_id,mode,status,events,series,records
            FROM watch_tower.data_source_status WHERE (subject_id,domain_id)=($1,$2)
        ), types AS (
            SELECT source_id,status,t.storage,t.type_id FROM sources
            CROSS JOIN LATERAL (
                SELECT 'event' AS storage,unnest(events) AS type_id
                UNION SELECT 'series',unnest(series)
                UNION SELECT 'record',unnest(records)
            ) t
        ), overlap AS (
            SELECT storage,type_id,count(*) AS active_sources FROM types WHERE status='active'
            GROUP BY storage,type_id
        ), page AS (
            SELECT source_id,mode,status FROM sources
            WHERE ($3::text IS NULL OR source_id>$3) ORDER BY source_id LIMIT 51
        )
        SELECT p.source_id,p.mode,p.status,coalesce(jsonb_agg(jsonb_build_object(
            'storage',t.storage,'type_id',t.type_id,
            'active_source_count',coalesce(o.active_sources,0),
            'potential_overlap',t.status='active' AND coalesce(o.active_sources,0)>1,
            'last_confirmed_sync_window_end',CASE WHEN t.storage='event' THEN
                (SELECT max(window_end) FROM watch_tower.current_source_event_coverage w
                 WHERE (w.subject_id,w.domain_id,w.source_id,w.kind)=($1,$2,t.source_id,t.type_id))
                END,
            'last_event_queued_at',CASE WHEN t.storage='event' THEN
                (SELECT max(queued_at) FROM watch_tower.ingest_event_key k
                 WHERE (k.subject_id,k.domain_id,k.source_id,k.kind)=($1,$2,t.source_id,t.type_id))
                END,
            'last_stored_at',a.stored_at,
            'awaiting_event_storage',t.storage='event' AND EXISTS(
                SELECT FROM watch_tower.pending_ingest_event_storage k
                WHERE (k.subject_id,k.domain_id,k.source_id,k.kind)=($1,$2,t.source_id,t.type_id)),
            'last_event_storage_failure_at',CASE WHEN t.storage='event' THEN
                (SELECT max(storage_failed_at) FROM watch_tower.retained_event_receipt_status k
                 WHERE (k.subject_id,k.domain_id,k.source_id,k.kind)=($1,$2,t.source_id,t.type_id)
                   AND k.status='storage_failed')
                END,
            'event_quality_held_count',CASE WHEN t.storage='event' THEN
                (SELECT count(*) FROM watch_tower.retained_event_receipt_status k
                 WHERE (k.subject_id,k.domain_id,k.source_id,k.kind)=($1,$2,t.source_id,t.type_id)
                   AND k.status='quality_held' AND k.quality_expires_at>now()) END,
            'event_quality_expired_count',CASE WHEN t.storage='event' THEN
                (SELECT count(*) FROM watch_tower.retained_event_receipt_status k
                 WHERE (k.subject_id,k.domain_id,k.source_id,k.kind)=($1,$2,t.source_id,t.type_id)
                   AND k.status='quality_expired') END,
            'last_source_request_failure',CASE WHEN f.failed_at IS NOT NULL THEN jsonb_build_object(
                'at',f.failed_at,'http_status',f.http_status,'reason_code',f.reason_code,'impact',f.impact,
                'since_last_store',a.stored_at IS NULL OR f.failed_at>=a.stored_at) END
        ) ORDER BY t.storage,t.type_id) FILTER(WHERE t.type_id IS NOT NULL),'[]'::jsonb)
        FROM page p LEFT JOIN types t USING(source_id) LEFT JOIN overlap o USING(storage,type_id)
        LEFT JOIN LATERAL watch_tower.source_retained_activity($1,$2,t.source_id,t.storage,t.type_id) a ON true
        LEFT JOIN watch_tower.ingest_source_failure f
          ON (f.subject_id,f.domain_id,f.source_id,f.storage,f.type_id)=($1,$2,t.source_id,t.storage,t.type_id)
        GROUP BY p.source_id,p.mode,p.status ORDER BY p.source_id",
        &[&subject, &domain, &after],
    ).await?;
    let more = rows.len() > 50;
    let mut items: Vec<_> = rows
        .iter()
        .take(50)
        .map(|row| {
            json!({
                "source_id": row.get::<_, String>(0),
                "mode": row.get::<_, Option<String>>(1),
                "status": row.get::<_, String>(2),
                "types": row.get::<_, Value>(3)
            })
        })
        .collect();
    crate::data_flow::enrich(&*tx,subject,domain,&mut items).await?;
    tx.commit().await?;
    for source in &mut items {
        let active = source["status"] == "active";
        if let Some(types) = source["types"].as_array_mut() {
            for entry in types {
                let status = if !active {
                    "connection_inactive"
                } else if entry["last_source_request_failure"]["reason_code"]
                    == "provider_reauthentication_required"
                {
                    "reauthentication_required"
                } else if !entry["last_event_storage_failure_at"].is_null() {
                    "storage_failed"
                } else if entry["event_quality_held_count"].as_u64().unwrap_or_default() > 0 {
                    "quality_review_pending"
                } else if entry["event_quality_expired_count"].as_u64().unwrap_or_default() > 0 {
                    "quality_review_expired"
                } else if entry["last_source_request_failure"]["since_last_store"] == true {
                    "source_request_failed"
                } else if entry["awaiting_event_storage"] == true {
                    "awaiting_storage"
                } else if let Some(status) = entry["freshness"]["status"].as_str() {
                    status
                } else if !entry["last_stored_at"].is_null() {
                    "storage_observed"
                } else if !entry["last_confirmed_sync_window_end"].is_null() {
                    "coverage_observed"
                } else {
                    "no_storage_evidence"
                };
                entry["diagnosis"] = json!({"status": status});
            }
        }
    }
    let next = if more {
        items.last().map(|item| &item["source_id"])
    } else {
        None
    };
    Ok(json!({"items": items, "next_after_source_id": next}))
}

pub(super) fn required<'a>(args: &'a Value, name: &str) -> Result<&'a str> {
    args[name]
        .as_str()
        .filter(|value| {
            !value.is_empty() && value.len() <= 160 && !value.chars().any(char::is_control)
        })
        .with_context(|| format!("invalid {name}"))
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn data_contract_and_source_evidence_follow_writes_and_retention() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let (subject, domain, source) = ("catalog-owner", "catalog-test", "collector");
    let mut db = pool.get().await?;
    db.batch_execute(
        "INSERT INTO watch_tower.subject(id,timezone) VALUES ('catalog-owner','UTC');
         INSERT INTO watch_tower.ingest_source(
            token_hash,subject_id,domain_id,source_id,allowed_kinds,allowed_series_kinds)
         VALUES ('test'::bytea,'catalog-owner','catalog-test','collector',ARRAY['reading'],ARRAY['samples']);",
    ).await?;
    for _ in 0..2 {
        crate::ingest::register_type_mcp(&pool,&json!({
            "domain_id":domain,"kind":"reading","unit":"entry","schema":{"type":"object"},"retention_seconds":86400
        }),"fixture").await?;
    }
    for (version, expected) in [(None, 2), (Some(1), 1)] {
        let mut args = json!({"domain_id":domain,"storage":"event","type_id":"reading"});
        if let Some(version) = version {
            args["schema_version"] = json!(version);
        }
        assert_eq!(
            describe_type(&pool, &args).await?["schema_version"],
            expected
        );
    }
    crate::series::register(
        &pool,
        &json!({"domain_id":domain,"kind":"samples","unit":"count",
        "schema":{"type":"integer"},"retention_seconds":86400,"requires_record":true}),
    )
    .await?;
    crate::ingest::register_record_type(
        &pool,
        &json!({"domain_id":domain,"kind":"parent","unit":"entry",
        "schema":{"type":"object"},"retention_seconds":86400}),
    )
    .await?;
    let description = describe_type(
        &pool,
        &json!({"domain_id":domain,"storage":"series","type_id":"samples"}),
    )
    .await?;
    let contract = &description["write_contract"];
    assert_eq!(
        contract["required_fields"],
        json!(["domain_id", "kind", "source_id", "request_key", "samples"])
    );
    assert_eq!(
        contract["input_schema"],
        crate::ingest::write_tool("series").unwrap()["inputSchema"]
    );

    let (now, past): (chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>) = {
        let row = db
            .query_one("SELECT now(),now()-interval '2 hours'", &[])
            .await?;
        (row.get(0), row.get(1))
    };
    let parent = crate::ingest::write_record(&pool,subject,"fixture",&json!({
        "domain_id":domain,"record_type":"parent","operation":"create_record","request_key":"parent",
        "occurred_at":past,"payload":{}
    })).await?;
    let mut write = json!({"parent_record_id":parent["id"]});
    for (field, value) in [
        ("domain_id", json!(domain)),
        ("kind", json!("samples")),
        ("source_id", json!(source)),
        ("request_key", json!("upload")),
        (
            "samples",
            json!([{"occurred_at":now,"sample_key":"one","value":1}]),
        ),
    ] {
        assert!(contract["required_fields"]
            .as_array()
            .context("required fields")?
            .contains(&json!(field)));
        write[field] = value;
    }
    let tx = db.transaction().await?;
    crate::series::ingest(
        &tx,
        subject,
        "fixture",
        domain,
        "samples",
        &write,
        crate::series::WriteOrigin::Mcp,
    )
    .await?;
    tx.commit().await?;
    crate::jetstream::persist(
        &pool,
        &crate::jetstream::Event {
            subject_id: subject.into(),
            domain_id: domain.into(),
            kind: "reading".into(),
            schema_version: 1,
            source_id: source.into(),
            event_key: "old".into(),
            occurred_at: past,
            payload: json!({}),
            plan_id: None,
        },
    )
    .await?;
    let query = json!({"domain_id":domain});
    let before = source_overview(&pool, subject, &query).await?;
    assert_eq!(before["items"][0]["status"], "active");
    assert!(before["items"][0]["types"][0]["last_stored_at"].is_string());
    assert!(before["items"][0]["types"][1]["last_stored_at"].is_string());
    assert_eq!(before["items"][0]["types"][0]["diagnosis"]["status"], "storage_observed");

    let tx = db.transaction().await?;
    let pending = crate::jetstream::Event {
        subject_id: subject.into(),
        domain_id: domain.into(),
        kind: "reading".into(),
        schema_version: 1,
        source_id: source.into(),
        event_key: "awaiting-expiry".into(),
        occurred_at: now - chrono::Duration::minutes(90),
        payload: json!({}),
        plan_id: None,
    };
    crate::ingest::admission::admit(&*tx, &[pending]).await
        .map_err(|failure| failure.rejection.into_error("pending receipt was rejected"))?;
    tx.execute(
        "UPDATE watch_tower.ingest_event_key SET queued_at=now()
         WHERE (subject_id,domain_id,kind,source_id,event_key)=($1,$2,'reading',$3,'awaiting-expiry')",
        &[&subject,&domain,&source],
    ).await?;
    tx.execute(
        "INSERT INTO watch_tower.source_freshness_policy
          (subject_id,domain_id,source_id,storage,type_id,max_age_seconds,effective_at)
         VALUES($1,$2,$3,'event','reading',6000,now()-interval '1 day')",
        &[&subject,&domain,&source],
    ).await?;
    tx.commit().await?;
    let queued = source_overview(&pool, subject, &query).await?;
    let event = &queued["items"][0]["types"][0];
    assert_eq!(event["awaiting_event_storage"], true);
    assert_eq!(event["freshness"]["status"], "awaiting_storage");
    assert_eq!(event["diagnosis"]["status"], "awaiting_storage");

    db.batch_execute(
        "UPDATE watch_tower.ingest_type SET retention='1 hour' WHERE domain_id='catalog-test';
         UPDATE watch_tower.timetable_record_type SET retention='1 hour' WHERE domain_id='catalog-test';",
    ).await?;
    let after = source_overview(&pool, subject, &query).await?;
    assert!(after["items"][0]["types"][0]["last_stored_at"].is_null());
    assert!(after["items"][0]["types"][1]["last_stored_at"].is_null());
    let event = &after["items"][0]["types"][0];
    assert_eq!(event["awaiting_event_storage"], false);
    assert_eq!(event["freshness"]["status"], "source_delayed");
    assert_eq!(event["diagnosis"]["status"], "source_delayed");
    assert!(db
        .query_one(
            "SELECT EXISTS(SELECT FROM watch_tower.ingest_event WHERE domain_id=$1)
            AND EXISTS(SELECT FROM watch_tower.series_sample WHERE domain_id=$1)
            AND EXISTS(SELECT FROM watch_tower.ingest_event_key
                WHERE domain_id=$1 AND event_key='awaiting-expiry' AND NOT persisted)",
            &[&domain],
        )
        .await?
        .get::<_, bool>(0));

    let identity = watch_tower_core::policy::ExternalIdentity {
        issuer: "https://fixture.example".into(),
        subject: "fixture-user".into(),
        client_id: "fixture-client".into(),
    };
    db.batch_execute(
        "INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
         VALUES ('fixture-write','catalog-owner','fixture-client','catalog-test.write',1,'fixture');
         INSERT INTO watch_tower.data_connection(
             subject_id,domain_id,source_id,mode,issuer,issuer_client_id,issuer_subject,write_grant_id,scope,expires_at)
         VALUES ('catalog-owner','catalog-test','pending','external','https://fixture.example','fixture-client',
             'fixture-user','fixture-write',jsonb_build_object('allowed_kinds',ARRAY['reading']),now()-interval '1 second');",
    ).await?;
    let status = crate::ingest::connections::call(
        &pool,
        "get_data_connection",
        subject,
        &identity,
        "fixture-write",
        &json!({"domain_id":domain,"source_id":"pending"}),
    )
    .await?;
    let overview = source_overview(&pool, subject, &query).await?;
    assert_eq!(status["status"], "expired");
    assert_eq!(overview["items"][1]["status"], status["status"]);
    Ok(())
}
