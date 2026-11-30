use super::*;

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn registered_external_series_checks_provenance_and_dispatches_changes() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let url = fixture.url().to_owned();
    let pool = crate::store::connect(&url).await?;
    let subject = "library-series-reader";
    let domain = "library-series";
    let kind = "catalog-updates";
    let db = pool.get().await?;
    register(
        &pool,
        &json!({"domain_id":domain,"kind":kind,"unit":"book",
        "schema":{"type":"integer"},"retention_seconds":3600}),
    )
    .await?;
    db.batch_execute(r#"
        CREATE TABLE public.catalog_series_grant(subject_id text,series_key text,allowed boolean);
        CREATE TABLE public.catalog_series_refresh(subject_id text,series_key text,occurred_at timestamptz);
        CREATE FUNCTION public.catalog_series_access(text,text,text,jsonb) RETURNS boolean LANGUAGE sql STABLE AS $$
            SELECT allowed FROM public.catalog_series_grant
            WHERE (subject_id,series_key)=($1,$4->'provenance'->>'catalog');
        $$;
        CREATE FUNCTION public.catalog_series_refresh(text,text,text,timestamptz,jsonb)
        RETURNS void LANGUAGE sql AS $$
            INSERT INTO public.catalog_series_refresh VALUES ($1,$5->>'catalog',$4);
        $$;
        CREATE FUNCTION public.catalog_series_write_allowed(text,text,text,jsonb)
        RETURNS boolean LANGUAGE sql STABLE AS $$
            SELECT $4->'provenance'->>'external_document' IS DISTINCT FROM 'withdrawn';
        $$;
        INSERT INTO watch_tower.subject(id,timezone) VALUES ('library-series-reader','UTC');
        INSERT INTO public.catalog_series_grant VALUES ('library-series-reader','library-feed',true);
        UPDATE watch_tower.series_profile SET write_adapter='external'
          WHERE (domain_id,kind)=('library-series','catalog-updates');
        INSERT INTO watch_tower.series_source_policy(domain_id,kind,read_check,change_handler,write_check)
        VALUES ('library-series','catalog-updates','public.catalog_series_access(text,text,text,jsonb)',
            'public.catalog_series_refresh(text,text,text,timestamptz,jsonb)',
            'public.catalog_series_write_allowed(text,text,text,jsonb)');
        INSERT INTO watch_tower.series_source_connection_policy(domain_id,kind,connection_type,provenance_key)
        VALUES ('library-series','catalog-updates','catalog-feed','catalog');
        INSERT INTO watch_tower.source_connection(subject_id,connection_type,connection_key)
        VALUES ('library-series-reader','catalog-feed','library-feed'),
               ('library-series-reader','catalog-feed','other-library-feed'),
               ('library-series-reader','unrelated-feed','library-feed');
    "#).await?;
    let time =
        DateTime::<Utc>::from_timestamp(Utc::now().timestamp() - 10, 0).context("sample time")?;
    let samples = json!([{"occurred_at":time,"sample_key":"catalog-sample","value":4}]);
    let provenance = json!({
        "catalog":"library-feed","external_document":"public-feed","provider":"not-a-wearable-provider"
    });
    db.query_one(
        "SELECT watch_tower.write_series_samples($1,$2,$3,'catalog-source',$4,$5)",
        &[&subject, &domain, &kind, &samples, &provenance],
    )
    .await?;
    let denied = json!({"catalog":"library-feed","external_document":"withdrawn"});
    assert_eq!(
        db.query_one(
            "SELECT watch_tower.write_series_samples($1,$2,$3,'catalog-source',$4,$5)",
            &[&subject, &domain, &kind, &json!([]), &denied],
        )
        .await?
        .get::<_, i64>(0),
        0
    );
    for (catalog, code) in [
        (
            "unknown-feed",
            tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION,
        ),
        (
            "other-library-feed",
            tokio_postgres::error::SqlState::CHECK_VIOLATION,
        ),
    ] {
        let invalid = json!({"catalog":catalog});
        let error = db
            .query_one(
                "SELECT watch_tower.write_series_samples($1,$2,$3,'catalog-source',$4,$5)",
                &[&subject, &domain, &kind, &json!([]), &invalid],
            )
            .await
            .expect_err("only the registered owner can replace samples");
        assert_eq!(error.code(), Some(&code));
    }
    let range = json!({"start":time-Duration::seconds(1),"end":time+Duration::seconds(1)});
    let readable = query(&pool, subject, domain, kind, &range).await?;
    assert_eq!(readable["samples"][0]["value"], 4);
    assert_eq!(readable["samples"][0]["provenance"], provenance);
    db.execute(
        "UPDATE public.catalog_series_grant SET allowed=false WHERE (subject_id,series_key)=($1,'library-feed')",
        &[&subject],
    ).await?;
    assert_eq!(
        query(&pool, subject, domain, kind, &range).await?["samples"],
        json!([])
    );
    let denied = db
        .query_one(
            "SELECT watch_tower.write_series_samples($1,$2,$3,'catalog-source',$4,$5)",
            &[&subject, &domain, &kind, &json!([]), &provenance],
        )
        .await
        .expect_err("revocation must also block replacing a connector source");
    assert_eq!(
        denied.code(),
        Some(&tokio_postgres::error::SqlState::CHECK_VIOLATION)
    );
    assert_eq!(db.query_one(
        "SELECT count(*) FROM watch_tower.series_sample WHERE (subject_id,domain_id,kind)=($1,$2,$3)",
        &[&subject,&domain,&kind],
    ).await?.get::<_,i64>(0),1);
    let changes = db.query_one(
        "SELECT count(*) FROM public.catalog_series_refresh WHERE (subject_id,series_key,occurred_at)=($1,'library-feed',$2)",
        &[&subject,&time],
    ).await?.get::<_,i64>(0);
    assert_eq!(changes, 1);
    assert_eq!(
        db.execute(
            "DELETE FROM watch_tower.source_connection
         WHERE (subject_id,connection_type,connection_key)=($1,'catalog-feed','library-feed')",
            &[&subject],
        )
        .await?,
        1
    );
    assert!(
        db.query_one(
            "SELECT EXISTS(SELECT FROM watch_tower.source_connection
         WHERE (subject_id,connection_type,connection_key)=($1,'unrelated-feed','library-feed'))",
            &[&subject],
        )
        .await?
        .get::<_, bool>(0)
    );
    assert!(!db.query_one(
        "SELECT EXISTS(SELECT FROM watch_tower.series_sample WHERE (subject_id,domain_id,kind)=($1,$2,$3))",
        &[&subject,&domain,&kind],
    ).await?.get::<_,bool>(0));
    assert_eq!(
        db.query_one(
            "SELECT count(*) FROM public.catalog_series_refresh WHERE subject_id=$1",
            &[&subject],
        )
        .await?
        .get::<_, i64>(0),
        2
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn shared_series_policy_uses_the_same_boundary_for_reads_and_deletion() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let url = fixture.url().to_owned();
    let pool = crate::store::connect(&url).await?;
    let subject = "series-retention-owner";
    let domain = "library";
    let kind = "shelf.count";
    register(
        &pool,
        &json!({
            "domain_id":domain,"kind":kind,"unit":"book","schema":{"type":"integer"},
            "retention_seconds":7200
        }),
    )
    .await?;
    let mut db = pool.get().await?;
    db.execute(
        "INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')",
        &[&subject],
    )
    .await?;
    db.execute(
        "INSERT INTO watch_tower.ingest_source(token_hash,subject_id,domain_id,source_id,allowed_kinds,allowed_series_kinds)
         SELECT sha256(convert_to(source_id,'UTF8')),$1,$2,source_id,ARRAY[]::text[],ARRAY[$3]
         FROM unnest(ARRAY['counter','sibling']) AS sources(source_id)",
        &[&subject,&domain,&kind],
    ).await?;
    let clock = db.query_one(
        "WITH fixture AS (SELECT timestamptz '2026-01-01 12:00:00+00' AS reference)
         SELECT watch_tower.ingestion_time_allows(reference-interval '1 hour',reference+interval '5 minutes',interval '1 hour',reference)
            AND NOT watch_tower.ingestion_time_allows(reference-interval '1 hour 1 microsecond',reference,interval '1 hour',reference)
            AND NOT watch_tower.ingestion_time_allows(reference,reference+interval '5 minutes 1 microsecond',interval '1 hour',reference)
         FROM fixture", &[],
    ).await?;
    assert!(clock.get::<_,bool>(0));
    let authority = json!({"authority":"registered_source"});
    let tx = db.transaction().await?;
    tx.query_one(
        "SELECT watch_tower.write_series_samples(
            $1,$2,$3,'counter',
            (SELECT jsonb_agg(jsonb_build_object('occurred_at',now()+age,'sample_key',key,'value',75))
             FROM (VALUES ('old',interval '-1 hour -1 microsecond'),
                 ('boundary',interval '-1 hour'),('fresh',interval '-1 hour +1 microsecond')) sample(key,age)),
            $4)",
        &[&subject,&domain,&kind,&authority],
    ).await?;
    tx.execute(
        "INSERT INTO watch_tower.series_batch
            (subject_id,domain_id,kind,source_id,request_key,actor_id,fingerprint,sample_count,recorded_at)
         VALUES ($1,$2,$3,'counter','expired','fixture','expired',1,now()-interval '26 hours'),
                ($1,$2,$3,'counter','current','fixture','current',1,now())",
        &[&subject,&domain,&kind],
    ).await?;
    tx.execute(
        "UPDATE watch_tower.series_profile SET retention=interval '1 hour'
                WHERE (domain_id,kind)=($1,$2)",
        &[&domain, &kind],
    )
    .await?;
    let keys = |table| {
        format!(
            "SELECT array(SELECT sample_key FROM watch_tower.{table}
        WHERE (subject_id,domain_id,kind,source_id)=($1,$2,$3,'counter') ORDER BY occurred_at)"
        )
    };
    let visible: Vec<String> = tx
        .query_one(&keys("series_read"), &[&subject, &domain, &kind])
        .await?
        .get(0);
    assert_eq!(visible, ["boundary", "fresh"]);
    let raw: Vec<String> = tx
        .query_one(&keys("series_sample"), &[&subject, &domain, &kind])
        .await?
        .get(0);
    assert_eq!(raw, ["old", "boundary", "fresh"]);
    watch_tower_core::database::purge_expired_series(&*tx).await?;
    let raw: Vec<String> = tx
        .query_one(&keys("series_sample"), &[&subject, &domain, &kind])
        .await?
        .get(0);
    assert_eq!(raw, visible);
    let receipts: Vec<String> = tx.query_one(
        "SELECT array(SELECT request_key FROM watch_tower.series_batch WHERE subject_id=$1 ORDER BY request_key)",
        &[&subject],
    ).await?.get(0);
    assert_eq!(receipts, ["current"]);
    tx.commit().await?;

    db.execute(
        "UPDATE watch_tower.series_profile SET retention=interval '2 hours'
                WHERE (domain_id,kind)=($1,$2)",
        &[&domain, &kind],
    )
    .await?;
    let now = Utc::now();
    let request = json!({"start":now-Duration::hours(2),"end":now+Duration::seconds(1)});
    assert_eq!(
        query(&pool, subject, domain, kind, &request).await?["samples"]
            .as_array()
            .map(Vec::len),
        Some(2)
    );
    db.execute(
        "UPDATE watch_tower.series_profile SET retention=interval '30 minutes'
                WHERE (domain_id,kind)=($1,$2)",
        &[&domain, &kind],
    )
    .await?;
    assert_eq!(
        query(&pool, subject, domain, kind, &request).await?["samples"],
        json!([])
    );
    assert_eq!(
        db.query_one(&keys("series_sample"), &[&subject, &domain, &kind])
            .await?
            .get::<_, Vec<String>>(0),
        visible
    );
    db.execute(
        "UPDATE watch_tower.series_profile SET retention=interval '2 hours'
                WHERE (domain_id,kind)=($1,$2)",
        &[&domain, &kind],
    )
    .await?;
    db.query_one(
        "SELECT watch_tower.write_series_samples($1,$2,$3,'sibling',$4,$5)",
        &[
            &subject,
            &domain,
            &kind,
            &json!([{"occurred_at":now,"sample_key":"sibling","value":1}]),
            &authority,
        ],
    )
    .await?;
    db.execute(
        "UPDATE watch_tower.ingest_source SET enabled=false
                WHERE (subject_id,domain_id,source_id)=($1,$2,'counter')",
        &[&subject, &domain],
    )
    .await?;
    let readable = query(&pool, subject, domain, kind, &request).await?;
    let samples = readable["samples"]
        .as_array()
        .context("missing series samples")?;
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0]["sample_key"], "sibling");
    let denied = db
        .query_one(
            "SELECT watch_tower.write_series_samples($1,$2,$3,'counter','[]',$4)",
            &[&subject, &domain, &kind, &authority],
        )
        .await
        .expect_err("revoked source must be denied");
    assert_eq!(
        denied.as_db_error().context("missing denial")?.message(),
        "series source grant is inactive"
    );
    assert_eq!(
        db.query_one(&keys("series_sample"), &[&subject, &domain, &kind])
            .await?
            .get::<_, Vec<String>>(0),
        visible
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn normalized_source_revision_history_stays_in_its_domain() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let url = fixture.url().to_owned();
    let pool = crate::store::connect(&url).await?;
    let db = pool.get().await?;
    let subject = "source-history-owner";
    let kind = "source.snapshot";
    for domain in ["library", "archive"] {
        crate::ingest::register_record_type(
            &pool,
            &json!({
                "domain_id":domain,"kind":kind,"unit":"entry","retention_seconds":86400,
                "schema":{"type":"object"}
            }),
        )
        .await?;
    }
    db.batch_execute(r#"
        INSERT INTO watch_tower.subject(id,timezone) VALUES ('source-history-owner','UTC');
        CREATE TABLE public.source_history_probe(input jsonb);
        CREATE FUNCTION public.probe_source_history(p_input jsonb) RETURNS jsonb LANGUAGE sql AS $$
            INSERT INTO public.source_history_probe VALUES (p_input) RETURNING 'null'::jsonb;
        $$;
        INSERT INTO watch_tower.record_lifecycle_consumer(id,journal_handler)
        VALUES ('source-history-probe','public.probe_source_history(jsonb)');
        INSERT INTO watch_tower.record_journal_subscription(domain_id,record_type,operation,consumer)
        SELECT domain,'source.snapshot',operation,'source-history-probe'
        FROM unnest(ARRAY['library','archive']) AS domains(domain)
        CROSS JOIN unnest(ARRAY['corrected','deleted']) AS actions(operation);
    "#).await?;
    let bindings = crate::store::AccountBindings::new();
    for (domain, other_domain) in [("library", "archive"), ("archive", "library")] {
        let source_hash: Vec<u8> = db
            .query_one(
                "INSERT INTO watch_tower.ingest_source
                (token_hash,subject_id,domain_id,source_id,allowed_kinds,allowed_record_types)
             VALUES (sha256(convert_to($2,'UTF8')),$1,$2,'publisher',ARRAY[]::text[],ARRAY[$3])
             RETURNING token_hash",
                &[&subject, &domain, &kind],
            )
            .await?
            .get(0);
        let time = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
        let payload = |version| json!({"provenance":{"source_version":version}});
        let create = json!({
            "domain_id":domain,"record_type":kind,"operation":"create_record",
            "request_key":"snapshot-1","source_identity":{"source_id":"publisher","source_record_id":"1"},
            "occurred_at":time,"payload":payload("1")
        });
        let write = |args| {
            crate::ingest::write_registered_record_from_source(
                &pool,
                subject,
                "source:publisher",
                args,
                &bindings,
                Some(&source_hash),
            )
        };
        let mut outside_domain = create.clone();
        outside_domain["domain_id"] = json!(other_domain);
        assert!(write(&outside_domain).await.is_err());
        let created = write(&create).await?;
        let id = created["id"]
            .as_str()
            .context("missing imported record ID")?;
        let replay = write(&create).await?;
        assert_eq!(replay["status"], "replayed");
        assert_eq!(replay["id"], id);
        let correction = json!({
            "domain_id":domain,"record_type":kind,"operation":"update_record",
            "id":id,"expected_revision":1,"occurred_at":time,"payload":payload("2")
        });
        assert_eq!(write(&correction).await?["revision"], 2);
        assert!(write(&correction).await.is_err());
        assert_eq!(write(&json!({
            "domain_id":domain,"record_type":kind,"operation":"delete_record","id":id,"expected_revision":2
        })).await?["status"],"deleted");
        let history = db
            .query(
                "SELECT operation,snapshot,actor_id FROM watch_tower.record_revision
             WHERE (subject_id,domain_id,record_id)=($1,$2,$3) ORDER BY revision",
                &[&subject, &domain, &id],
            )
            .await?;
        assert_eq!(
            history
                .iter()
                .map(|row| row.get::<_, &str>(0))
                .collect::<Vec<_>>(),
            ["created", "corrected", "deleted"]
        );
        assert!(
            history
                .iter()
                .all(|row| row.get::<_, &str>(2) == "source:publisher")
        );
        assert_eq!(
            history[0].get::<_, Value>(1)["payload"]["provenance"]["source_version"],
            "1"
        );
        assert_eq!(
            history[1].get::<_, Value>(1)["payload"]["provenance"]["source_version"],
            "2"
        );
        let readable = crate::timetable::domain_records::query(
            &pool,
            subject,
            &json!({"domain_id":domain,"record_type":kind}),
            Some(&source_hash),
        )
        .await?;
        assert_eq!(readable["records"], json!([]));
        let events = db
            .query(
                "SELECT input FROM public.source_history_probe WHERE input->>'domain_id'=$1
             ORDER BY (input->>'revision')::bigint",
                &[&domain],
            )
            .await?;
        assert_eq!(events.len(), 2);
        for (index, row) in events.iter().enumerate() {
            let event: Value = row.get(0);
            let deleted = index == 1;
            assert_eq!(event["record_id"], id);
            assert_eq!(event["revision"], if deleted { 3 } else { 2 });
            assert_eq!(
                event["operation"],
                if deleted { "deleted" } else { "corrected" }
            );
            assert_eq!(event["record_deleted"], deleted);
            assert_eq!(event["actor_id"], "source:publisher");
            if deleted {
                assert_eq!(event["payload"], json!({}));
            } else {
                assert_eq!(event["payload"]["provenance"]["source_version"], "2");
            }
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn linked_series_erasure_preserves_the_other_imported_record() -> Result<()> {
    use reqwest::StatusCode;
    use ring::digest::{SHA256, digest};

    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let url = fixture.url().to_owned();
    let pool = crate::store::connect(&url).await?;
    let db = pool.get().await?;
    let (subject, domain, source) = ("linked-series-owner", "field-notes", "scanner");
    let (kind, series_kind) = ("survey", "survey.route");
    let token = "a".repeat(43);
    let hash = digest(&SHA256, token.as_bytes());
    db.execute(
        "INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')",
        &[&subject],
    )
    .await?;
    crate::ingest::register_record_type(&pool,&json!({
        "domain_id":domain,"kind":kind,"unit":"entry","retention_seconds":86400,"schema":{"type":"object"}
    })).await?;
    register(
        &pool,
        &json!({
            "domain_id":domain,"kind":series_kind,"unit":"point","retention_seconds":3600,
            "requires_record":true,"schema":{"type":"object","required":["x","y"],
                "properties":{"x":{"type":"number"},"y":{"type":"number"}}}
        }),
    )
    .await?;
    db.execute(
        "INSERT INTO watch_tower.ingest_source
            (token_hash,subject_id,domain_id,source_id,allowed_kinds,allowed_series_kinds,allowed_record_types)
         VALUES ($1,$2,$3,$4,ARRAY[]::text[],ARRAY[$5],ARRAY[$6])",
        &[&hash.as_ref(),&subject,&domain,&source,&series_kind,&kind],
    ).await?;
    let observed = DateTime::<Utc>::from_timestamp_micros(Utc::now().timestamp_micros())
        .context("fixture timestamp")?;
    let input = |id: &str| {
        json!({
            "domain_id":domain,"record_type":kind,"operation":"create_record","request_key":format!("record-{id}"),
            "source_identity":{"source_id":source,"source_record_id":id},"occurred_at":observed,
            "payload":{"provenance":{"source_version":"1"}}
        })
    };
    let bindings = crate::store::AccountBindings::new();
    let write_record = |args| {
        crate::ingest::write_registered_record_from_source(
            &pool,
            subject,
            "source:scanner",
            args,
            &bindings,
            Some(hash.as_ref()),
        )
    };
    let remove_input = input("erase");
    let keep_input = input("keep");
    let removed = write_record(&remove_input).await?;
    let removed_id = removed["id"].as_str().context("missing first record")?;
    let sibling = write_record(&keep_input).await?;
    let sibling_id = sibling["id"].as_str().context("missing sibling record")?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}/ingest/v1/series", listener.local_addr()?);
    let app = crate::ingest::router(pool.clone(), "fixture-control".into(), false);
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let http = reqwest::Client::new();
    let batch = |parent: &str, key: &str| {
        json!({
            "kind":series_kind,"request_key":key,"parent_source_record_id":parent,
            "samples":[{"occurred_at":observed,"sample_key":key,"value":{"x":1.25,"y":9.5}}]
        })
    };
    let post = |payload: Value| {
        http.post(&endpoint)
            .bearer_auth(&token)
            .json(&payload)
            .send()
    };
    let original = batch("erase", "route-a");
    let a: Value = post(original.clone())
        .await?
        .error_for_status()?
        .json()
        .await?;
    let b: Value = post(batch("keep", "route-b"))
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(a["status"], "accepted");
    assert_eq!(b["status"], "accepted");
    let replay: Value = post(original.clone())
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(replay["status"], "replayed");
    let rebind = post(batch("keep", "route-a")).await?;
    assert_eq!(rebind.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert!(
        rebind
            .text()
            .await?
            .contains("request key already used for a different batch")
    );
    let bounds = json!({"start":observed-Duration::seconds(1),"end":observed+Duration::seconds(1)});
    let read = || query(&pool, subject, domain, series_kind, &bounds);
    assert_eq!(read().await?["samples"].as_array().map(Vec::len), Some(2));
    let mut snapshot = batch("erase", "snapshot-1");
    snapshot["snapshot_revision"] = json!(1);
    snapshot["samples"][0]["value"] = json!({"x": 8, "y": 3});
    let result: Value = post(snapshot.clone()).await?.error_for_status()?.json().await?;
    assert_eq!(result["inserted_count"], 1);
    let result: Value = post(snapshot.clone()).await?.error_for_status()?.json().await?;
    assert_eq!(result["status"], "replayed");
    let visible = read().await?;
    let samples = visible["samples"].as_array().context("missing series samples")?;
    assert_eq!(samples.len(), 2);
    assert!(samples.iter().any(|sample| sample["parent_record_id"] == removed_id
        && sample["sample_key"] == "snapshot-1" && sample["value"] == json!({"x": 8, "y": 3})));
    assert!(samples.iter().all(|sample| sample["sample_key"] != "route-a"));
    let mut conflicting = snapshot.clone();
    conflicting["request_key"] = json!("second-snapshot-at-revision-1");
    assert_eq!(post(conflicting).await?.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(post(batch("erase", "append-after-snapshot")).await?.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let corrected = json!({
        "domain_id":domain,"record_type":kind,"operation":"update_record","id":removed_id,
        "expected_revision":1,"occurred_at":observed,"payload":{"note":"corrected"}
    });
    assert_eq!(write_record(&corrected).await?["revision"], 2);
    assert_eq!(post(snapshot).await?.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let mut cleared = batch("erase", "clear-snapshot");
    cleared["snapshot_revision"] = json!(2);
    cleared["samples"] = json!([]);
    let receipt: Value = post(cleared.clone()).await?.error_for_status()?.json().await?;
    assert_eq!(receipt["sample_count"], 0);
    let retry: Value = post(cleared).await?.error_for_status()?.json().await?;
    assert_eq!(retry["status"], "replayed");
    assert_eq!(read().await?["samples"].as_array().map(Vec::len), Some(1));
    db.execute(
        "UPDATE watch_tower.record SET erasure_requested_at=now() WHERE (subject_id,domain_id,id)=($1,$2,$3)",
        &[&subject,&domain,&removed_id],
    ).await?;
    let visible = read().await?;
    assert_eq!(visible["samples"].as_array().map(Vec::len), Some(1));
    assert_eq!(visible["samples"][0]["parent_record_id"], sibling_id);
    let erase = crate::provision::erase_record(&url,serde_json::from_value(json!({
        "subject_id":subject,"domain_id":domain,"record_id":removed_id,"actor_identity":"fixture",
        "confirmation":format!("ERASE {subject}/{domain}/{removed_id}")
    }))?).await?;
    assert_eq!(erase["erased"], true);
    let replay = post(original).await?;
    assert!(!replay.status().is_success());
    let retry = post(batch("erase", "another-key")).await?;
    assert!(!retry.status().is_success());
    let mut recreated = input("erase");
    recreated["request_key"] = json!("reimport-with-new-key");
    let denied = write_record(&recreated)
        .await
        .expect_err("erased parent cannot be imported");
    assert_eq!(
        denied.to_string(),
        crate::timetable::domain_records::ERASED_SOURCE_IDENTITY
    );
    let remaining = read().await?;
    assert_eq!(remaining["samples"].as_array().map(Vec::len), Some(1));
    assert_eq!(remaining["samples"][0]["parent_record_id"], sibling_id);
    assert_eq!(remaining["samples"][0]["value"], json!({"x":1.25,"y":9.5}));
    let count = db.query_one(
        "SELECT (SELECT count(*) FROM watch_tower.series_sample WHERE (subject_id,domain_id,parent_record_id)=($1,$2,$3)),
                (SELECT count(*) FROM watch_tower.series_batch WHERE (subject_id,domain_id,parent_record_id)=($1,$2,$3)),
                (SELECT count(*) FROM watch_tower.series_batch WHERE (subject_id,domain_id,parent_record_id)=($1,$2,$4))",
        &[&subject,&domain,&removed_id,&sibling_id],
    ).await?;
    assert_eq!(
        (
            count.get::<_, i64>(0),
            count.get::<_, i64>(1),
            count.get::<_, i64>(2)
        ),
        (0, 0, 1)
    );
    server.abort();
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
async fn linked_series_rejects_expired_parent_before_cleanup() -> Result<()> {
    let scratch = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(scratch.url()).await?;
    let (subject, domain, series_kind) = ("review-series", "review-domain", "reading-points");
    let db = pool.get().await?;
    db.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')", &[&subject]).await?;
    crate::ingest::register_record_type(&pool, &json!({
        "domain_id":domain,"kind":"reading","unit":"entry","retention_seconds":86400,
        "schema":{"type":"object"}
    })).await?;
    crate::series::register(&pool, &json!({
        "domain_id":domain,"kind":series_kind,"unit":"page","retention_seconds":86400,
        "requires_record":true,"schema":{"type":"integer"}
    })).await?;
    let now = DateTime::<Utc>::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();
    let created = crate::ingest::write_record(&pool,subject,"review",&json!({
        "domain_id":domain,"record_type":"reading","operation":"create_record",
        "request_key":"parent","occurred_at":now-Duration::hours(2),"payload":{}
    })).await?;
    let parent = created["id"].as_str().context("parent ID")?;
    let batch = |key| json!({
        "source_id":"review-source","request_key":key,"parent_record_id":parent,
        "samples":[{"occurred_at":now,"sample_key":key,"value":7}]
    });
    let mut writer = pool.get().await?;
    let tx = writer.transaction().await?;
    crate::series::ingest(&tx,subject,"review",domain,series_kind,&batch("first"),crate::series::WriteOrigin::Mcp).await?;
    tx.commit().await?;
    db.execute("UPDATE watch_tower.timetable_record_type SET retention='1 hour' WHERE domain_id=$1", &[&domain]).await?;
    let records = crate::timetable::domain_records::query(&pool,subject,&json!({
        "domain_id":domain,"record_type":"reading"
    }),None).await?;
    assert_eq!(records["records"],json!([]));
    let bounds = json!({"start":now-Duration::seconds(1),"end":now+Duration::seconds(1)});
    assert_eq!(crate::series::query(&pool,subject,domain,series_kind,&bounds).await?["samples"],json!([]));
    let tx = writer.transaction().await?;
    for key in ["first","second"] {
        let error = crate::series::ingest(
            &tx,subject,"review",domain,series_kind,&batch(key),crate::series::WriteOrigin::Mcp,
        ).await.expect_err("expired parent blocks both a replay and a new write");
        assert!(error.to_string().contains("parent record is unavailable"));
    }
    tx.rollback().await?;
    let error = db.query_one(
        "SELECT watch_tower.write_series_samples($1,$2,$3,'review-source',$4,NULL,$5)",
        &[&subject,&domain,&series_kind,&batch("direct")["samples"],&parent],
    ).await.expect_err("direct SQL writes obey the same parent check");
    assert_eq!(error.code(), Some(&tokio_postgres::error::SqlState::CHECK_VIOLATION));
    assert_eq!(db.query_one(
        "SELECT count(*) FROM watch_tower.series_sample WHERE parent_record_id=$1",&[&parent],
    ).await?.get::<_,i64>(0),1);
    Ok(())
}
