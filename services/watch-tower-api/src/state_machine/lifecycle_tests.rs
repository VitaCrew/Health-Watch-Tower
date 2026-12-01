use super::*;
use crate::storage_failure::MAX_RULE_ATTEMPTS;

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn record_rule_queue_retries_transient_failures_and_safely_skips_terminal_revisions(
) -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let url = fixture.url().to_owned();
    let pool = crate::store::connect(&url).await?;
    let subject = "state-queue-owner";
    let domain = "state-queue-fixture";
    let kind = crate::ingest::register_record_type(
        &pool,
        &json!({
            "domain_id":domain,"kind":"reading","unit":"page","retention_seconds":86400,
        "schema":{"type":"object","required":["book"],"properties":{"book":{"type":"string"}}}
        }),
    )
    .await?["record_type"]
        .clone();
    let db = pool.get().await?;
    db.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')", &[&subject]).await?;
    db.execute(
        "INSERT INTO watch_tower.consent_grant
            (grant_id,subject_id,client_id,scope,version,granted_by_identity)
         VALUES ('queue-read',$1,'queue-fixture','state-queue-fixture.read',1,'fixture'),
                ('queue-write',$1,'queue-fixture','state-queue-fixture.write',1,'fixture')",
        &[&subject],
    )
    .await?;
    let principal = crate::auth::Principal {
        actor_id: "fixture".into(),
        client_id: "queue-fixture".into(),
        can_write: true,
        identity: None,
        scopes: vec![],
        enforce_oauth_scopes: false,
    };
    for (machine, expression) in [
        ("a-safe", "{'pages': state.pages + data.pages}"),
        (
            "z-limited",
            "{'pages': state.pages + data.pages + data.samples.map(x,x).size()}",
        ),
    ] {
        register(&pool,&principal,subject,None,&json!({
            "domain_id":domain,"machine_id":machine,"entity_key_field":"book",
            "initial_state":{"pages":0},
            "transitions":[
                {"kind":kind,"input_kind":"record","record_operation":"created","when_cel":"true",
                    "to_state_cel":"{'pages': data.pages}"},
                {"kind":kind,"input_kind":"record","record_operation":"corrected","when_cel":"true",
                    "to_state_cel":expression},
                {"kind":kind,"input_kind":"record","record_operation":"deleted","when_cel":"data == null",
                    "to_state":{"pages":0}}
            ]
        })).await?;
    }
    let read =
        |machine, entity| json!({"domain_id":domain,"machine_id":machine,"entity_id":entity});
    let at: chrono::DateTime<chrono::Utc> = db
        .query_one("SELECT date_trunc('second',now())", &[])
        .await?
        .get(0);
    let mut record_id = String::new();
    for (book, pages) in [("other", 3), ("failed", 4)] {
        let created = crate::ingest::write_record(&pool,subject,"fixture",&json!({
            "domain_id":domain,"record_type":kind,"operation":"create_record","request_key":book,
            "occurred_at":at,"payload":{"book":book,"pages":pages,"samples":[]}
        })).await?;
        record_id = created["id"].as_str().context("record ID")?.to_owned();
    }
    process_record_queue(&pool).await?;
    assert_eq!(
        get_state(&pool, subject, &read("z-limited", "failed")).await?["state"]["pages"],
        4
    );
    let correct = |revision, pages, samples| {
        json!({
            "domain_id":domain,"record_type":kind,"operation":"update_record","id":record_id,
            "expected_revision":revision,"occurred_at":at,"payload":{"book":"failed","pages":pages,"samples":samples}
        })
    };
    crate::ingest::write_record(&pool, subject, "fixture", &correct(1, 9, vec![0; 1500])).await?;
    process_record_queue(&pool).await?;
    let failure = db
        .query_one(
            "SELECT reason_code,sqlstate,attempts FROM watch_tower.record_rule_failure
         WHERE (subject_id,domain_id,record_id,revision)=($1,$2,$3,2)",
            &[&subject, &domain, &record_id],
        )
        .await?;
    assert_eq!(failure.get::<_, &str>(0), "rule_evaluation_limit");
    assert!(failure.get::<_, Option<String>>(1).is_none());
    assert_eq!(failure.get::<_, i64>(2), 1);
    assert!(db
        .query_one(
            "SELECT NOT EXISTS(SELECT FROM watch_tower.record_rule_queue WHERE domain_id=$1)
            AND NOT EXISTS(SELECT FROM watch_tower.state_machine_transition
                           WHERE domain_id=$1 AND event_key=$2||':2')",
            &[&domain, &record_id],
        )
        .await?
        .get::<_, bool>(0));
    for machine in ["a-safe", "z-limited"] {
        assert_eq!(
            get_state(&pool, subject, &read(machine, "failed")).await?["state"]["pages"],
            0
        );
        assert_eq!(
            get_state(&pool, subject, &read(machine, "other")).await?["state"]["pages"],
            3
        );
    }

    db.batch_execute(
        "CREATE SEQUENCE public.fixture_record_attempt;
         CREATE FUNCTION public.defer_record_transition() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF NEW.event_key LIKE '%:3' AND NEW.machine_id='z-limited' THEN
             IF nextval('public.fixture_record_attempt')=1 THEN RAISE serialization_failure; END IF;
           END IF;
           RETURN NEW;
         END $$;
         CREATE TRIGGER defer_record_transition BEFORE INSERT ON watch_tower.state_machine_transition
         FOR EACH ROW WHEN (NEW.domain_id='state-queue-fixture')
         EXECUTE FUNCTION public.defer_record_transition();",
    ).await?;
    crate::ingest::write_record(&pool, subject, "fixture", &correct(2, 8, vec![])).await?;
    process_record_queue(&pool).await?;
    assert_eq!(
        db.query_one(
            "SELECT attempts FROM watch_tower.record_rule_queue WHERE domain_id=$1 AND revision=3",
            &[&domain],
        )
        .await?
        .get::<_, i32>(0),
        1
    );
    assert_eq!(
        get_state(&pool, subject, &read("a-safe", "failed")).await?["state"]["pages"],
        0
    );
    db.execute(
        "UPDATE watch_tower.record_rule_queue SET next_attempt_at=now() WHERE domain_id=$1",
        &[&domain],
    )
    .await?;
    process_record_queue(&pool).await?;
    assert_eq!(
        db.query_one("SELECT last_value FROM public.fixture_record_attempt", &[])
            .await?
            .get::<_, i64>(0),
        2
    );
    for machine in ["a-safe", "z-limited"] {
        assert_eq!(
            get_state(&pool, subject, &read(machine, "failed")).await?["state"]["pages"],
            8
        );
    }
    crate::ingest::write_record(&pool,subject,"fixture",&json!({
        "domain_id":domain,"record_type":kind,"operation":"delete_record","id":record_id,"expected_revision":3
    })).await?;
    process_record_queue(&pool).await?;
    for machine in ["a-safe", "z-limited"] {
        assert_eq!(
            get_state(&pool, subject, &read(machine, "failed")).await?["state"]["pages"],
            0
        );
        assert_eq!(
            get_state(&pool, subject, &read(machine, "other")).await?["state"]["pages"],
            3
        );
    }
    assert!(db
        .query_one(
            "SELECT NOT EXISTS(SELECT FROM watch_tower.record_rule_queue WHERE domain_id=$1)
          AND (SELECT count(*) FROM watch_tower.record_rule_failure WHERE domain_id=$1)=1
          AND (SELECT count(*) FROM watch_tower.state_machine_transition
               WHERE domain_id=$1 AND event_key=$2||':4' AND applied)=2",
            &[&domain, &record_id],
        )
        .await?
        .get::<_, bool>(0));
    let other: String = db.query_one(
        "SELECT id FROM watch_tower.record WHERE (subject_id,domain_id)=($1,$2) AND payload->>'book'='other'",
        &[&subject,&domain],
    ).await?.get(0);
    db.batch_execute(
        "CREATE OR REPLACE FUNCTION public.defer_record_transition() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF NEW.event_key LIKE '%:2' AND NEW.machine_id='z-limited' AND NEW.entity_id='other' THEN
             RAISE serialization_failure;
           END IF;
           RETURN NEW;
         END $$;",
    ).await?;
    for (revision,pages) in [(1,5),(2,6)] {
        crate::ingest::write_record(&pool,subject,"fixture",&json!({
            "domain_id":domain,"record_type":kind,"operation":"update_record","id":other,
            "expected_revision":revision,"occurred_at":at,"payload":{"book":"other","pages":pages,"samples":[]}
        })).await?;
    }
    let queue_sql = "SELECT revision,attempts FROM watch_tower.record_rule_queue
                     WHERE (subject_id,domain_id,record_id)=($1,$2,$3) ORDER BY revision";
    for attempt in 1..=MAX_RULE_ATTEMPTS {
        db.execute(
            "UPDATE watch_tower.record_rule_queue SET next_attempt_at=now()
             WHERE (subject_id,domain_id,record_id,revision)=($1,$2,$3,2)",
            &[&subject,&domain,&other],
        ).await?;
        process_record_queue(&pool).await?;
        let pending: Vec<(i64,i32)> = db.query(queue_sql,&[&subject,&domain,&other]).await?
            .iter().map(|row| (row.get(0),row.get(1))).collect();
        if attempt < MAX_RULE_ATTEMPTS {
            assert_eq!(pending,[(2,attempt),(3,0)]);
        } else {
            assert!(pending.is_empty());
        }
    }
    let alerts = crate::store::list_followup_delivery_alerts(&pool,&json!({})).await?;
    let exhausted = alerts["processing_alerts"].as_array().context("processing alerts")?.iter()
        .find(|row| row["record_id"]==other && row["record_revision"]==2)
        .context("retry exhaustion alert")?;
    assert_eq!(exhausted["stage"],"state_application");
    assert_eq!(exhausted["failure_reason"],"rule_retry_exhausted");
    assert_eq!(exhausted["last_error_code"],"40001");
    assert_eq!(exhausted["sqlstate"],"40001");
    assert_eq!(exhausted["attempts"],MAX_RULE_ATTEMPTS);
    for machine in ["a-safe","z-limited"] {
        assert_eq!(get_state(&pool,subject,&read(machine,"other")).await?["state"]["pages"],6);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn journal_redaction_replays_without_touching_another_domain() -> Result<()> {
    use watch_tower_core::state_journal::{Journal, StateEvent, REDACTED_EVENT_TYPE};

    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let url = fixture.url().to_owned();
    let pool = crate::store::connect(&url).await?;
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    tx.batch_execute(r#"
        INSERT INTO watch_tower.subject(id,timezone) VALUES ('journal-owner','UTC');
        CREATE FUNCTION public.fixture_journal_visibility(input jsonb) RETURNS jsonb
        LANGUAGE sql STABLE AS $$ SELECT input->'state' $$;
        INSERT INTO watch_tower.state_machine_definition(
            domain_id,machine_id,version,entity_key_field,initial_state,transitions,registered_by,visibility_handler
        ) SELECT domain,'journal-fixture',1,'','{"count":0}','[]','fixture',
                 'public.fixture_journal_visibility(jsonb)'::regprocedure
            FROM unnest(ARRAY['library','study']) AS scopes(domain);
    "#).await?;
    let machine = |domain| Journal {
        subject: "journal-owner",
        domain,
        machine: "journal-fixture",
        definition_version: 1,
        reduce: |state, _, event| {
            let count = state["count"].as_u64().context("missing count")?;
            Ok(json!({"count":count + u64::from(event.event_type != REDACTED_EVENT_TYPE)}))
        },
    };
    let library = machine("library");
    let study = machine("study");
    let event = |sequence| StateEvent {
        event_id: format!("fixture-event-{sequence}"),
        event_type: "fixture-observation".into(),
        event_version: 1,
        actor_id: "fixture".into(),
        occurred_at: chrono::DateTime::UNIX_EPOCH,
        source_ref: Some(format!("fixture-source-{sequence}")),
        correlation_id: None,
        causation_id: None,
        consent_version: None,
        rule_version: None,
        payload: json!({"private":"fixture"}),
    };
    for sequence in 1..=101 {
        assert_eq!(
            library
                .append(&tx, &event(sequence), Some(sequence - 1))
                .await?,
            sequence
        );
    }
    assert_eq!(study.append(&tx, &event(1), Some(0)).await?, 1);
    assert_eq!(library.replay(&tx).await?, (101, json!({"count":101})));
    assert_eq!(
        library
            .redact(&tx, &["fixture-source-1".into()], &[])
            .await?,
        vec![1]
    );
    assert!(library.redact(&tx, &[], &[1]).await?.is_empty());
    assert_eq!(library.replay(&tx).await?, (101, json!({"count":100})));
    assert_eq!(study.replay(&tx).await?, (1, json!({"count":1})));
    let scoped: bool = tx
        .query_one(
            "SELECT NOT EXISTS(SELECT FROM watch_tower.state_machine_checkpoint
                   WHERE (domain_id,machine_id)=('library','journal-fixture'))
            AND EXISTS(SELECT FROM watch_tower.state_machine_journal
                   WHERE (domain_id,machine_id,sequence)=('library','journal-fixture',1)
                     AND payload='{\"redacted\":true}' AND source_ref NOT LIKE 'fixture-%')
            AND EXISTS(SELECT FROM watch_tower.state_machine_journal
                   WHERE (domain_id,machine_id,sequence)=('study','journal-fixture',1)
                     AND event_id='fixture-event-1')",
            &[],
        )
        .await?
        .get(0);
    assert!(scoped);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn registered_record_source_checks_protect_reads_state_and_followups() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let url = fixture.url().to_owned();
    let pool = crate::store::connect(&url).await?;
    let subject = "catalog-owner";
    let domain = "library-access-fixture";
    let kind = crate::ingest::register_record_type(
        &pool,
        &json!({
            "domain_id":domain,"kind":"reading","unit":"page","retention_seconds":86400,
            "schema":{"type":"object","required":["book"],"properties":{"book":{"type":"string"}}}
        }),
    )
    .await?["record_type"]
        .as_str()
        .context("record type")?
        .to_owned();
    let mut db = pool.get().await?;
    db.batch_execute(r#"
        INSERT INTO watch_tower.subject(id,timezone) VALUES ('catalog-owner','UTC');
        CREATE TABLE public.catalog_fixture_grant(
            subject_id text,domain_id text,source_key text,allowed boolean,
            PRIMARY KEY(subject_id,domain_id,source_key)
        );
        CREATE FUNCTION public.catalog_fixture_access(text,text,text,jsonb) RETURNS boolean
        LANGUAGE sql STABLE AS $$
            SELECT allowed FROM public.catalog_fixture_grant WHERE (subject_id,domain_id,source_key)=($1,$2,$4->>'catalog');
        $$;
        CREATE FUNCTION public.catalog_fixture_lock(text,text,text,jsonb) RETURNS boolean
        LANGUAGE sql VOLATILE AS $$
            SELECT allowed FROM public.catalog_fixture_grant
            WHERE (subject_id,domain_id,source_key)=($1,$2,$4->>'catalog') FOR SHARE;
        $$;
        CREATE FUNCTION public.catalog_fixture_disposal_lock(text,text,text,jsonb) RETURNS boolean
        LANGUAGE plpgsql AS $$
        DECLARE source_key text := $4->'payload'->>'catalog';
        BEGIN
            IF ($4->>'wait')::boolean THEN
                PERFORM pg_advisory_xact_lock(hashtext($1),hashtext(source_key));
                RETURN true;
            END IF;
            RETURN pg_try_advisory_xact_lock(hashtext($1),hashtext(source_key));
        END $$;
        CREATE TABLE public.catalog_fixture_derivative (
            subject_id text, domain_id text, record_id text,
            PRIMARY KEY(subject_id,domain_id,record_id)
        );
        CREATE FUNCTION public.catalog_fixture_identity(entry watch_tower.record)
        RETURNS text LANGUAGE sql STABLE AS $$
            SELECT 'catalog-lineage:'||(entry.payload->>'catalog')||':'||(entry.payload->>'book');
        $$;
        CREATE FUNCTION public.catalog_fixture_dispose(entry watch_tower.record)
        RETURNS void LANGUAGE sql AS $$
            DELETE FROM public.catalog_fixture_derivative
            WHERE (subject_id,domain_id,record_id)=(entry.subject_id,entry.domain_id,entry.id);
        $$;
        INSERT INTO watch_tower.record_source_access_policy
            (domain_filter,record_id_prefix,read_check,lock_check,lock_group_field,disposal_lock,
             erasure_identity,dispose_source)
        VALUES ('library-access-fixture','catalog:','public.catalog_fixture_access(text,text,text,jsonb)',
                'public.catalog_fixture_lock(text,text,text,jsonb)','catalog',
                'public.catalog_fixture_disposal_lock(text,text,text,jsonb)',
                'public.catalog_fixture_identity(watch_tower.record)',
                'public.catalog_fixture_dispose(watch_tower.record)');
        INSERT INTO public.catalog_fixture_grant VALUES ('catalog-owner','library-access-fixture','books',true);
        INSERT INTO watch_tower.followup_role(domain_id,role)
        VALUES ('library-access-fixture','catalog_reviewer');
        INSERT INTO watch_tower.consent_grant
            (grant_id,subject_id,client_id,scope,version,granted_by_identity)
        VALUES ('catalog-read','catalog-owner','catalog-test','library-access-fixture.read',1,'fixture'),
               ('catalog-write','catalog-owner','catalog-test','library-access-fixture.write',1,'fixture');
    "#).await?;
    let principal = crate::auth::Principal {
        actor_id: "fixture".into(),
        client_id: "catalog-test".into(),
        can_write: true,
        identity: None,
        scopes: vec![],
        enforce_oauth_scopes: false,
    };
    register(&pool,&principal,subject,None,&json!({
        "domain_id":domain,"machine_id":"reading","entity_key_field":"book",
        "initial_state":"empty","transitions":[{
            "kind":kind,"input_kind":"record","from_state":"empty","to_state":"ready","when_cel":"true",
            "follow_up":{"role":"catalog_reviewer","reason_code":"review_catalog","urgency":"routine"}
        }]
    })).await?;
    db.query_one(
        "SELECT id FROM watch_tower.create_record($1,$2,$3,'catalog:book','catalog:book',now(),
            '{\"book\":\"one\",\"catalog\":\"books\"}',NULL,NULL,'manual','fixture')",
        &[&subject, &domain, &kind],
    )
    .await?;
    assert!(db.query_one(
        "SELECT identity_hash=watch_tower.record_source_scope_hash($1,$2,'catalog-lineage:books:one')
         FROM watch_tower.record_source_erasure_identity
         WHERE (subject_id,domain_id,record_id)=($1,$2,'catalog:book')",
        &[&subject,&domain],
    ).await?.get::<_,bool>(0));
    db.execute(
        "INSERT INTO public.catalog_fixture_derivative
         VALUES ($1,$2,'catalog:book'),($1,'other-domain','catalog:book')",
        &[&subject, &domain],
    )
    .await?;
    let state = json!({"domain_id":domain,"machine_id":"reading","entity_id":"one"});
    process_record_queue(&pool).await?;
    assert_eq!(get_state(&pool, subject, &state).await?["state"], "ready");
    assert_eq!(db.query_one(
        "SELECT role FROM watch_tower.followup_request WHERE domain_id=$1 AND reason_code='review_catalog'",
        &[&domain],
    ).await?.get::<_,&str>(0),"catalog_reviewer");
    let mut manual = json!({
        "domain_id":domain,"record_id":"catalog:book","record_revision":1,
        "idempotency_key":"manual-catalog-review","reason_code":"manual_check",
        "role":"unregistered","urgency":"routine"
    });
    assert!(crate::store::submit_record_followup(
        &pool,
        subject,
        "catalog-test",
        "catalog-write",
        &manual
    )
    .await
    .is_err());
    manual["role"] = json!("catalog_reviewer");
    assert_eq!(
        crate::store::submit_record_followup(
            &pool,
            subject,
            "catalog-test",
            "catalog-write",
            &manual,
        )
        .await?["role"],
        "catalog_reviewer"
    );
    let scope_sql = "SELECT
        EXISTS(SELECT FROM watch_tower.readable_record WHERE (subject_id,domain_id,id)=($1,$2,'catalog:book')),
        watch_tower.lock_record_source_access($1,$2,'catalog:book'),
        watch_tower.record_followup_invalid_reason($1,$2,'catalog:book',1)";
    let tx = db.transaction().await?;
    let allowed = tx.query_one(scope_sql, &[&subject, &domain]).await?;
    assert!(allowed.get::<_, bool>(0) && allowed.get::<_, bool>(1));
    assert!(allowed.get::<_, Option<String>>(2).is_none());

    let mut revoke = pool.get().await?;
    let revocation = revoke.transaction().await?;
    revocation
        .batch_execute("SET LOCAL lock_timeout='100ms'")
        .await?;
    let update = "UPDATE public.catalog_fixture_grant SET allowed=false WHERE subject_id=$1";
    let blocked = revocation
        .execute(update, &[&subject])
        .await
        .expect_err("source grant cannot change while a decision is using it");
    assert_eq!(
        blocked.code(),
        Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE)
    );
    revocation.rollback().await?;
    tx.commit().await?;
    revoke.execute(update, &[&subject]).await?;
    let denied = db.query_one(scope_sql, &[&subject, &domain]).await?;
    assert!(!denied.get::<_, bool>(0) && !denied.get::<_, bool>(1));
    assert_eq!(
        denied.get::<_, Option<String>>(2).as_deref(),
        Some("consent_revoked")
    );
    assert_eq!(get_state(&pool, subject, &state).await?["state"], "empty");
    assert!(db.query_one(
        "SELECT watch_tower.record_source_access_allowed($1,'other-domain','catalog:book','{}')",&[&subject],
    ).await?.get::<_,bool>(0));
    db.execute(
        "UPDATE watch_tower.record SET occurred_at=now()-interval '2 days'
         WHERE (subject_id,domain_id,id)=($1,$2,'catalog:book')",
        &[&subject, &domain],
    )
    .await?;
    let ingest = revoke.transaction().await?;
    ingest
        .query_one(
            "SELECT pg_advisory_xact_lock(hashtext($1),hashtext('books'))",
            &[&subject],
        )
        .await?;
    assert_eq!(
        crate::timetable::domain_records::purge_expired(&pool).await?,
        0
    );
    ingest.commit().await?;
    assert_eq!(
        crate::timetable::domain_records::purge_expired(&pool).await?,
        1
    );
    assert!(db.query_one(
        "SELECT NOT EXISTS(SELECT FROM watch_tower.record WHERE (subject_id,domain_id,id)=($1,$2,'catalog:book'))",
        &[&subject,&domain],
    ).await?.get::<_,bool>(0));
    let derived = db
        .query(
            "SELECT domain_id FROM public.catalog_fixture_derivative",
            &[],
        )
        .await?;
    assert_eq!(derived.len(), 1);
    assert_eq!(derived[0].get::<_, &str>(0), "other-domain");
    Ok(())
}

#[test]
fn calculated_state_can_retain_selected_fields() -> Result<()> {
    let context = expression_context(
        &json!({"value":4}),
        &json!({"total":2,"label":"reading"}),
        &json!({"revision":3}),
    )
    .context("JSON context")?;
    let mut rule: Transition = serde_json::from_value(json!({
        "kind":"reading", "from_state":null, "when_cel":"true",
        "to_state_cel":"{'total': state.total + data.value, 'label': state.label, 'revision': input.revision}"
    }))?;
    assert_eq!(rule.from_state, Some(Value::Null));
    assert_eq!(
        rule.next_state(&context)?,
        Some(json!({"total":6,"label":"reading","revision":3}))
    );
    rule.to_state_cel = Some("{1: 'invalid JSON key'}".into());
    assert_eq!(rule.next_state(&context)?, None);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn registered_state_machine_processes_record_lifecycle_and_erasure() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let url = fixture.url().to_owned();
    let pool = crate::store::connect(&url).await?;
    let subject = "state-lifecycle-owner";
    let domain = "state-fixture";
    let kind = crate::ingest::register_record_type(
        &pool,
        &json!({
            "domain_id":domain,"kind":"reading","unit":"page","retention_seconds":86400,
            "schema":{"type":"object","required":["book","pages"],"properties":{
                "book":{"type":"string"},"pages":{"type":"integer"}
            }}
        }),
    )
    .await?["record_type"]
        .clone();
    let db = pool.get().await?;
    db.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')", &[&subject]).await?;
    db.execute(
        "INSERT INTO watch_tower.consent_grant
            (grant_id,subject_id,client_id,scope,version,granted_by_identity)
         VALUES ('state-fixture-read',$1,'lifecycle-test','state-fixture.read',1,'fixture'),
                ('state-fixture-write',$1,'lifecycle-test','state-fixture.write',1,'fixture')",
        &[&subject],
    )
    .await?;
    let principal = crate::auth::Principal {
        actor_id: "fixture".into(),
        client_id: "lifecycle-test".into(),
        can_write: true,
        identity: None,
        scopes: vec![],
        enforce_oauth_scopes: false,
    };
    let state = |machine| json!({"domain_id":domain,"machine_id":machine,"entity_id":"one"});
    register(&pool, &principal, subject, None, &json!({
        "domain_id":domain,"machine_id":"reading","entity_key_field":"book",
        "initial_state":{"created":0,"pages":0,"revision":0},
        "transitions":[
            {"kind":kind,"input_kind":"record","record_operation":"created","when_cel":"true",
             "to_state_cel":"{'created': state.created + 1, 'pages': data.pages, 'revision': input.revision}"},
            {"kind":kind,"input_kind":"record","record_operation":"corrected","when_cel":"input.revision > 1",
             "to_state_cel":"{'created': state.created, 'pages': data.pages, 'revision': input.revision}"},
            {"kind":kind,"input_kind":"record","record_operation":"deleted","when_cel":"data == null",
             "to_state_cel":"{'created': state.created, 'pages': 0, 'revision': input.revision}"}
        ]
    })).await?;
    register(
        &pool,
        &principal,
        subject,
        None,
        &json!({
            "domain_id":domain,"machine_id":"fixed","entity_key_field":"book",
            "initial_state":null,"transitions":[{"kind":kind,"input_kind":"record",
                "from_state":null,"to_state":"ready","when_cel":"data.pages > 0"}]
        }),
    )
    .await?;
    let occurred_at = chrono::DateTime::<chrono::Utc>::from_timestamp_micros(
        chrono::Utc::now().timestamp_micros(),
    )
    .context("fixture timestamp")?;
    let create = |key, pages| {
        json!({
            "domain_id":domain,"record_type":kind,"operation":"create_record",
            "request_key":key,"occurred_at":occurred_at,"payload":{"book":"one","pages":pages}
        })
    };
    crate::ingest::write_record(&pool, subject, "fixture", &create("base", 2)).await?;
    process_record_queue(&pool).await?;
    assert_eq!(
        get_state(&pool, subject, &state("fixed")).await?["state"],
        "ready"
    );
    assert_eq!(
        get_state(&pool, subject, &state("reading")).await?["state"],
        json!({"created":1,"pages":2,"revision":1})
    );

    let create_second = create("second", 4);
    let record = crate::ingest::write_record(&pool, subject, "fixture", &create_second).await?;
    let record_id = record["id"].as_str().context("record ID")?;
    assert_eq!(
        crate::ingest::write_record(&pool, subject, "fixture", &create_second).await?["id"],
        record_id
    );
    for (operation, revision) in [("update_record", 1), ("delete_record", 2)] {
        crate::ingest::write_record(
            &pool,
            subject,
            "fixture",
            &json!({
                "domain_id":domain,"record_type":kind,"operation":operation,
                "id":record_id,"expected_revision":revision,"occurred_at":occurred_at,
                "payload":{"book":"one","pages":8}
            }),
        )
        .await?;
    }
    process_record_queue(&pool).await?;
    process_record_queue(&pool).await?;
    assert_eq!(
        get_state(&pool, subject, &state("reading")).await?["state"],
        json!({"created":2,"pages":0,"revision":3})
    );
    let stored = db
        .query_one(
            "SELECT r.payload, array_agg(hist.snapshot->'payload' ORDER BY hist.revision)
           FROM watch_tower.record r
           JOIN watch_tower.record_revision hist
             ON (hist.subject_id,hist.domain_id,hist.record_id)=(r.subject_id,r.domain_id,r.id)
          WHERE (r.subject_id,r.domain_id,r.id)=($1,$2,$3)
          GROUP BY r.payload",
            &[&subject, &domain, &record_id],
        )
        .await?;
    assert_eq!(stored.get::<_, Value>(0), json!({}));
    assert_eq!(
        stored.get::<_, Vec<Value>>(1),
        vec![
            json!({"book":"one","pages":4}),
            json!({"book":"one","pages":8}),
            json!({})
        ]
    );
    let revision_states: Vec<Value> = db
        .query(
            "SELECT current_state FROM watch_tower.state_machine_transition
         WHERE (subject_id,domain_id,machine_id)=($1,$2,'reading')
           AND event_key IN ($3||':1',$3||':2',$3||':3') ORDER BY event_key",
            &[&subject, &domain, &record_id],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        revision_states
            .iter()
            .map(|state| state["pages"].as_i64())
            .collect::<Vec<_>>(),
        vec![Some(4), Some(8), Some(0)]
    );
    crate::ingest::write_record(&pool, subject, "fixture", &create("later", 12)).await?;
    process_record_queue(&pool).await?;
    db.query_one(
        "SELECT watch_tower.dispose_record($1,$2,$3)",
        &[&subject, &domain, &record_id],
    )
    .await?;
    assert_eq!(
        get_state(&pool, subject, &state("reading")).await?["state"],
        json!({"created":1,"pages":2,"revision":1})
    );
    assert_eq!(
        get_state(&pool, subject, &state("fixed")).await?["state"],
        "ready"
    );
    let mut expired = create("expired-input", 50);
    expired["occurred_at"] = json!(occurred_at - chrono::Duration::hours(2));
    let saved = crate::ingest::write_record(&pool, subject, "fixture", &expired).await?;
    let expired_id = saved["id"].as_str().context("expired fixture record")?;
    db.execute(
        "UPDATE watch_tower.timetable_record_type SET retention=interval '1 hour'
         WHERE domain_id=$1", &[&domain],
    ).await?;
    process_record_queue(&pool).await?;
    assert_eq!(
        get_state(&pool, subject, &state("reading")).await?["state"],
        json!({"created":1,"pages":2,"revision":1})
    );
    assert!(db.query_one(
        "SELECT EXISTS(SELECT FROM watch_tower.record WHERE id=$1)
            AND NOT EXISTS(SELECT FROM watch_tower.record_rule_queue WHERE record_id=$1)",
        &[&expired_id],
    ).await?.get::<_,bool>(0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn expired_event_rewinds_calculated_state_without_replaying_side_effects() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let db = pool.get().await?;
    let (subject,domain,machine) = ("expiration-owner","expiration","counter");
    db.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')",&[&subject]).await?;
    for kind in ["retained","expiring"] {
        crate::ingest::register_type_mcp(&pool,&json!({
            "domain_id":domain,"kind":kind,"unit":"entry","retention_seconds":86400,"schema":{"type":"object"}
        }),"fixture").await?;
    }
    db.batch_execute(
        "INSERT INTO watch_tower.followup_role(domain_id,role) VALUES ('expiration','reviewer');
         INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
         VALUES ('expiry-read','expiration-owner','fixture','expiration.read',1,'fixture'),
                ('expiry-write','expiration-owner','fixture','expiration.write',1,'fixture');",
    ).await?;
    let transitions = json!(["retained","expiring"].into_iter().map(|kind| json!({
        "kind":kind,"when_cel":"true","to_state_cel":"{'total': state.total + data.value}",
        "follow_up":{"role":"reviewer","reason_code":"review_expiry","urgency":"routine"}
    })).collect::<Vec<_>>());
    db.execute(
        "INSERT INTO watch_tower.state_machine_definition(subject_id,domain_id,machine_id,version,entity_key_field,
            initial_state,transitions,registered_by,consent_client_id,consent_read_grant,consent_write_grant)
         VALUES ($5,$1,$2,1,'entity',$3,$4,'fixture','fixture','expiry-read','expiry-write')",
        &[&domain,&machine,&json!({"total":0}),&transitions,&subject],
    ).await?;
    let now: chrono::DateTime<chrono::Utc> = db.query_one("SELECT now()",&[]).await?.get(0);
    let event = |key: &str, kind: &str, entity: &str, value, at| crate::jetstream::Event {
        subject_id:subject.into(),domain_id:domain.into(),kind:kind.into(),source_id:"fixture".into(),
        event_key:key.into(),schema_version:1,occurred_at:at,plan_id:None,payload:json!({"entity":entity,"value":value}),
    };
    let past=now-chrono::Duration::hours(2);
    for input in [
        event("prefix","retained","mixed",2,past),event("expiry","expiring","mixed",10,past),
        event("suffix","retained","mixed",5,now),event("only","expiring","fallback",10,past),
    ] {
        crate::jetstream::persist(&pool,&input).await?;
    }
    let mixed=json!({"domain_id":domain,"machine_id":machine,"entity_id":"mixed"});
    let fallback=json!({"domain_id":domain,"machine_id":machine,"entity_id":"fallback"});
    assert_eq!(get_state(&pool,subject,&mixed).await?["state"]["total"],17);
    let key: String = db.query_one(
        "SELECT idempotency_key FROM watch_tower.state_rule_followup WHERE input_key='suffix'", &[],
    ).await?.get(0);
    db.execute(
        "UPDATE watch_tower.followup_request SET dispatch_state='dispatched',workflow_run_id='running'
         WHERE idempotency_key=$1",&[&key],
    ).await?;
    assert!(crate::store::heartbeat_followup_workflow(&pool,&key,"running").await?);
    db.execute("UPDATE watch_tower.ingest_type SET retention='1 hour' WHERE domain_id=$1 AND kind='expiring'",&[&domain]).await?;
    assert_eq!(get_state(&pool,subject,&mixed).await?["state"]["total"],2);
    assert_eq!(get_state(&pool,subject,&fallback).await?["state"]["total"],0);
    let invalid: String = db.query_one(
        "SELECT watch_tower.followup_invalid_reason($1)", &[&key],
    ).await?.get(0);
    assert_eq!(invalid,"state_input_invalidated");
    assert!(!crate::store::heartbeat_followup_workflow(&pool,&key,"running").await?);
    assert!(db.query_one(
        "SELECT dispatch_state='dispatched' AND cancellation_requested_at IS NULL
         FROM watch_tower.followup_request WHERE idempotency_key=$1",&[&key],
    ).await?.get::<_,bool>(0));

    crate::jetstream::persist(&pool,&event("new","retained","mixed",3,now)).await?;
    assert_eq!(get_state(&pool,subject,&mixed).await?["state"]["total"],5);
    assert!(db.query_one(
        "SELECT EXISTS(SELECT FROM watch_tower.ingest_event WHERE event_key='expiry')
          AND EXISTS(SELECT FROM watch_tower.followup_request WHERE idempotency_key=$1
            AND dispatch_state='cancelled' AND cancellation_reason='state_input_invalidated'
            AND cancellation_acknowledged_at IS NULL)",
        &[&key],
    ).await?.get::<_,bool>(0));
    assert!(crate::store::acknowledge_followup_cancellation(&pool,&key,Some("running"),"compensation_required").await?);
    let alerts=crate::store::list_followup_delivery_alerts(&pool,&json!({})).await?;
    assert!(alerts["alerts"].as_array().context("operator alerts")?.iter().any(|alert|
        alert["idempotency_key"]==key && alert["cancellation_outcome"]=="compensation_required"));
    assert!(crate::store::acknowledge_followup_cancellation(&pool,&key,Some("running"),"compensation_completed").await?);

    crate::jetstream::purge_expired(&pool).await?;
    assert_eq!(get_state(&pool,subject,&mixed).await?["state"]["total"],5);
    assert_eq!(get_state(&pool,subject,&fallback).await?["state"]["total"],0);
    assert!(db.query_one(
        "SELECT EXISTS(SELECT FROM watch_tower.state_rule_followup s
           JOIN watch_tower.followup_request f USING(idempotency_key)
           WHERE s.input_key='only' AND f.dispatch_state='cancelled'
             AND f.cancellation_outcome='cancelled' AND f.cancellation_reason='state_input_invalidated')
          AND NOT EXISTS(SELECT FROM watch_tower.followup_request f
            WHERE f.idempotency_key=$1 AND watch_tower.followup_cancellation_pending(
               f.cancellation_requested_at,f.cancellation_acknowledged_at,f.cancellation_outcome))",
        &[&key],
    ).await?.get::<_,bool>(0));
    let count: i64 = db.query_one(
        "SELECT count(*) FROM watch_tower.state_machine_transition WHERE subject_id=$1", &[&subject],
    ).await?.get(0);
    assert_eq!(count,2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn expired_input_invalidates_conditional_fixed_transitions() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let db = pool.get().await?;
    let (subject,domain) = ("fixed-transition-owner","fixed-transition");
    db.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')",&[&subject]).await?;
    for kind in ["short","long","reset","after"] {
        crate::ingest::register_type_mcp(&pool,&json!({
            "domain_id":domain,"kind":kind,"unit":"entry","retention_seconds":86400,"schema":{"type":"object"}
        }),"fixture").await?;
    }
    for (machine, condition) in [
        ("from-state",json!({"from_state":"armed","when_cel":"true"})),
        ("cel-guard",json!({"when_cel":"state == 'armed'"})),
        ("independent",json!({"when_cel":"true"})),
        ("reset-chain",json!({"from_state":"armed","when_cel":"true"})),
    ] {
        let mut next=json!({"kind":"long","to_state":"done"});
        next.as_object_mut().unwrap().extend(condition.as_object().unwrap().clone());
        let mut transitions=vec![json!({"kind":"short","when_cel":"true","to_state":"armed"}),next];
        if machine=="reset-chain" {
            transitions.extend([
                json!({"kind":"reset","when_cel":"true","to_state":"fresh"}),
                json!({"kind":"after","from_state":"fresh","when_cel":"true","to_state":"final"}),
            ]);
        }
        let transitions=json!(transitions);
        db.execute(
            "INSERT INTO watch_tower.state_machine_definition(domain_id,machine_id,version,entity_key_field,initial_state,transitions,registered_by)
             VALUES ($1,$2,1,'',$3,$4,'fixture')",
            &[&domain,&machine,&json!("initial"),&transitions],
        ).await?;
    }
    let now: chrono::DateTime<chrono::Utc> = db.query_one("SELECT now()",&[]).await?.get(0);
    for (kind,occurred_at) in [("short",now-chrono::Duration::hours(2)),("long",now),("reset",now),("after",now)] {
        crate::jetstream::persist(&pool,&crate::jetstream::Event {
            subject_id:subject.into(),domain_id:domain.into(),kind:kind.into(),source_id:"fixture".into(),
            event_key:kind.into(),schema_version:1,occurred_at,plan_id:None,payload:json!({}),
        }).await?;
    }
    let args = |machine| json!({"domain_id":domain,"machine_id":machine});
    for machine in ["from-state","cel-guard","independent"] {
        assert_eq!(get_state(&pool,subject,&args(machine)).await?["state"],"done");
    }
    db.execute("UPDATE watch_tower.ingest_type SET retention='1 hour' WHERE domain_id=$1 AND kind='short'",&[&domain]).await?;
    for sweep in [false,true] {
        if sweep {
            crate::jetstream::purge_expired(&pool).await?;
        }
        for machine in ["from-state","cel-guard"] {
            assert_eq!(get_state(&pool,subject,&args(machine)).await?["state"],"initial");
        }
        assert_eq!(get_state(&pool,subject,&args("independent")).await?["state"],"done");
        assert_eq!(get_state(&pool,subject,&args("reset-chain")).await?["state"],"final");
    }
    assert_eq!(db.query_one(
        "SELECT array_agg(machine_id ORDER BY machine_id) FROM watch_tower.state_machine_transition WHERE domain_id=$1",
        &[&domain],
    ).await?.get::<_,Vec<String>>(0),["independent","reset-chain","reset-chain"]);
    Ok(())
}
