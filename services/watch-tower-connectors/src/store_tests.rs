use super::*;
use serde_json::{json, Value};
use tokio_postgres::Client;

async fn insert_test_schedule(
    db: &Client,subject: &str,id: &str,scheduled: DateTime<Utc>,eligible: DateTime<Utc>,expires: DateTime<Utc>,
) -> Result<()> {
    db.execute(
        "INSERT INTO watch_tower.timetable_plan
            (id,subject_id,domain_id,request_key,record_type,planned_at,payload)
         VALUES ($1,$2,'health',$1,'medication',$3,
                 jsonb_build_object('item_seq','SYNTH-A10','response_window',
                    jsonb_build_object('opens_at',$4::timestamptz,'closes_at',$5::timestamptz)))",
        &[&id,&subject,&scheduled,&eligible,&expires],
    ).await?;
    Ok(())
}

async fn confirm_test_response(
    pool: &Pool, subject: &str, plan: &str, response: &str, at: DateTime<Utc>,
) -> Result<Value> {
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    let actor = "fixture:medication";
    let row = tx.query_opt(
        "SELECT revision,occurred_at,payload,replayed FROM watch_tower.confirm_plan_response(
            $1,'health','medication',$2,$2,$2,$3,$4,'fixture',$5,NULL)",
        &[&subject,&plan,&at,&json!({"response":response}),&actor],
    ).await?.context("response conflicts with the fixture record")?;
    let occurred_at: DateTime<Utc> = row.get(1);
    let payload: Value = row.get(2);
    if !row.get::<_,bool>(3) {
        crate::projection_fixtures::append_record_change(
            &tx,subject,"health",plan,"medication",row.get(0),false,payload.clone(),occurred_at,actor,
        ).await?;
    }
    tx.commit().await?;
    Ok(payload)
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database"]
async fn scheduled_responses_are_idempotent_and_terminal_in_the_shared_store() -> Result<()>
{
    let pool = connect_fixture(&std::env::var("WATCH_TOWER_CONNECTORS_TEST_DATABASE_URL")?).await?;
    let db = pool.get().await?;
    let now = Utc::now();
    let id = format!(
        "health-status-v1-{}",
        now.timestamp_nanos_opt().unwrap_or_default()
    );
    let scheduled = now - chrono::Duration::minutes(10);
    let eligible = now - chrono::Duration::minutes(5);
    let expires = now + chrono::Duration::hours(1);
    insert_test_schedule(&db,SUBJECT,&id,scheduled,eligible,expires).await?;

    let accepted_at = now - chrono::Duration::minutes(1);
    let taken = confirm_test_response(&pool,SUBJECT,&id,"taken",accepted_at).await?;
    assert_eq!(taken["response"], "taken");
    let link = db.query_one(
        "SELECT r.timetable_plan_id,r.plan_revision,
            to_regclass('watch_tower_connectors.dose') IS NULL
         FROM watch_tower.record r
         JOIN watch_tower.timetable_plan p ON (p.subject_id,p.domain_id,p.id)=(r.subject_id,r.domain_id,r.timetable_plan_id)
         WHERE (r.subject_id,r.domain_id,r.id)=($1,'health',$2)",
        &[&SUBJECT,&id],
    ).await?;
    assert_eq!(link.get::<_, &str>(0), id);
    assert_eq!(link.get::<_, i64>(1), 1);
    assert!(link.get::<_, bool>(2));
    assert_eq!(
        confirm_test_response(&pool,SUBJECT,&id,"taken",now).await?,
        taken
    );
    assert!(confirm_test_response(&pool,SUBJECT,&id,"skipped",now).await.is_err());
    assert!(confirm_test_response(&pool,SUBJECT,&id,"not_yet",now).await.is_err());
    let events = db.query(
        "SELECT event_id,event_type,source_ref FROM watch_tower.state_machine_journal
         WHERE subject_id=$1 AND actor_id='fixture:medication'",
        &[&SUBJECT],
    ).await?;
    assert_eq!(events.len(),1);
    assert_eq!(events[0].get::<_,&str>(1),"record_revision_applied");
    assert_eq!(events[0].get::<_,&str>(2),crate::projection_fixtures::record_reference("health",&id));
    let view = crate::projection_fixtures::replay_state(&pool,SUBJECT,"health").await?.1;
    let notice = &view["streams"]["record_revision_applied:6865616c7468"];
    assert_eq!(notice["source_ref"],crate::projection_fixtures::record_reference("health",&id));
    assert_eq!(notice["fact"]["fact"]["response"],"taken");
    assert_eq!(notice["event_id"],events[0].get::<_,&str>(0));

    let linked_id = format!("{id}-separate-plan");
    let actual_id = format!("{id}-separate-record");
    let cutoff = now - chrono::Duration::minutes(1);
    insert_test_schedule(&db,SUBJECT,&linked_id,scheduled+chrono::Duration::seconds(1),eligible,cutoff).await?;
    assert!(confirm_test_response(&pool,SUBJECT,&linked_id,"taken",cutoff).await.is_err());
    let confirmed_at = cutoff - chrono::Duration::seconds(1);
    let missing_plan = db.execute(
        "INSERT INTO watch_tower.record(subject_id,domain_id,id,record_type,occurred_at,payload)
         VALUES($1,'health',$2,'medication',$3,'{\"response\":\"skipped\"}')",
        &[&SUBJECT,&linked_id,&confirmed_at],
    ).await.expect_err("matching IDs must not infer the plan link");
    assert_eq!(
        missing_plan.as_db_error().map(|error|error.message()),
        Some("this record type requires a Timetable plan"),
    );
    db.query_one(
        "SELECT id FROM watch_tower.confirm_plan_response($1,'health','medication',$2,$3,$3,$4,
            $5,'fixture','fixture',NULL)",
        &[&SUBJECT,&linked_id,&actual_id,&confirmed_at,
          &json!({"response":"skipped"})],
    ).await?;
    let linked = db.query_one(
        "SELECT id,payload->>'response' FROM watch_tower.readable_record
         WHERE (subject_id,domain_id,timetable_plan_id,record_type)=($1,'health',$2,'medication')",
        &[&SUBJECT,&linked_id],
    ).await?;
    assert_eq!(linked.get::<_,&str>(0),actual_id);
    assert_eq!(linked.get::<_,&str>(1),"skipped");

    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    let at = DateTime::from_timestamp_micros(now.timestamp_micros()).unwrap();
    let fact = json!({"confirmed":true});
    let reference = crate::projection_fixtures::record_reference("health",&id);
    let seq = crate::projection_fixtures::append_record_change(
        &tx,SUBJECT,"health",&id,"medication",2,false,fact.clone(),at,"fixture",
    ).await?;
    let retry = crate::projection_fixtures::append_record_change(
        &tx,SUBJECT,"health",&id,"medication",2,false,fact,at,"fixture",
    ).await?;
    assert_eq!(seq,retry);
    let original = tx.query_one(
        "SELECT event_id,source_ref FROM watch_tower.state_machine_journal WHERE (subject_id,sequence)=($1,$2)",
        &[&SUBJECT,&seq],
    ).await?;
    assert_eq!(original.get::<_,&str>(0),format!("{reference}:2"));
    assert_eq!(original.get::<_,&str>(1),reference);
    let first = tx.query_one(
        "SELECT source_ref FROM watch_tower.state_machine_journal WHERE (subject_id,event_id)=($1,$2)",
        &[&SUBJECT,&format!("{reference}:1")],
    ).await?;
    assert_eq!(first.get::<_,&str>(0),reference);

    for domain in ["study:reading","study:exercise"] {
        crate::projection_fixtures::append_record_change(
            &tx,SUBJECT,domain,&id,"activity",1,false,json!({"value":1}),at,"fixture",
        ).await?;
    }
    crate::projection_fixtures::append_record_change(
        &tx,SUBJECT,"study:reading",&id,"activity",2,false,json!({"value":2}),at,"fixture",
    ).await?;
    let (_, state) = crate::projection_fixtures::replay(&tx,SUBJECT).await?;
    assert!(state.get("personal_health_records").is_none());
    assert_eq!(state["records"][&reference]["revision"],2);
    assert_eq!(state["records"][&crate::projection_fixtures::record_reference("study:reading",&id)]["revision"],2);
    tx.commit().await?;
    let visible = crate::projection_fixtures::current_state(&pool,SUBJECT,"health").await?.unwrap().1;
    assert_eq!(visible["records"][&reference]["revision"],2);
    assert_eq!(visible["records"][&reference]["source_ref"],reference);
    assert!(visible.get("personal_health_records").is_none());
    let custom = crate::projection_fixtures::current_state(&pool,SUBJECT,"study:reading").await?.unwrap().1;
    assert!(custom["records"].get(&reference).is_none());
    assert!(custom["records"].get(crate::projection_fixtures::record_reference("study:exercise",&id)).is_none());
    assert_eq!(custom["records"][crate::projection_fixtures::record_reference("study:reading",&id)]["revision"],2);

    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database"]
async fn request_scoped_connector_records_do_not_cross_subjects() -> Result<()> {
    let pool = connect_fixture(&std::env::var("WATCH_TOWER_CONNECTORS_TEST_DATABASE_URL")?).await?;
    let client = pool.get().await?;
    let suffix = Utc::now().timestamp_nanos_opt().unwrap_or_default();
    let subject_a = format!("scope-a-{suffix}");
    let subject_b = format!("scope-b-{suffix}");
    let shared_record_id = format!("scope-dose-{suffix}");
    let now = Utc::now();
    let scheduled = now - chrono::Duration::minutes(10);
    let eligible = now - chrono::Duration::minutes(5);
    let expires = now + chrono::Duration::hours(1);

    client
        .execute(
            "INSERT INTO watch_tower.subject(id,timezone) VALUES($1,'UTC'),($2,'UTC')",
            &[&subject_a, &subject_b],
        )
        .await?;
    for subject in [&subject_a,&subject_b] {
        insert_test_schedule(&client,subject,&shared_record_id,scheduled,eligible,expires).await?;
    }

    confirm_test_response(&pool,&subject_a,&shared_record_id,"taken",now).await?;
    let responses = client.query(
        "SELECT subject_id,payload->>'response' FROM watch_tower.readable_record
         WHERE subject_id=ANY($1) AND (domain_id,record_type,timetable_plan_id)=('health','medication',$2)",
        &[&vec![&subject_a,&subject_b],&shared_record_id],
    ).await?;
    assert_eq!(responses.len(),1);
    assert_eq!(responses[0].get::<_,&str>(0),subject_a);
    assert_eq!(responses[0].get::<_,&str>(1),"taken");

    let diary_id = format!("scope-diary-{suffix}");
    for (subject, ml) in [(&subject_a, 300), (&subject_b, 500)] {
        client.query_one(
            "SELECT id FROM watch_tower.create_record($1,'health','water',$2,$2,$3,
                    $4,NULL,NULL,'fixture','fixture')",
            &[subject, &diary_id, &now, &json!({"kind":"water","ml":ml})],
        ).await?;
    }
    for (subject, expected_ml) in [(&subject_a, 300_i64), (&subject_b, 500)] {
        let ml: i64 = client.query_one(
            "SELECT (payload->>'ml')::bigint FROM watch_tower.readable_record
             WHERE (subject_id,domain_id,id)=($1,'health',$2)",
            &[subject,&diary_id],
        ).await?.get(0);
        assert_eq!(ml, expected_ml);
    }

    let start_a = now - chrono::Duration::hours(8);
    let end_a = now - chrono::Duration::hours(1);
    let start_b = start_a - chrono::Duration::hours(2);
    let end_b = end_a - chrono::Duration::hours(2);
    let sleep_id = format!("scope-sleep-{suffix}");
    let mut writer = pool.get().await?;
    let tx = writer.transaction().await?;
    for (subject, start, end) in [(&subject_a, start_a, end_a), (&subject_b, start_b, end_b)] {
        let row = tx.query_one(
            "SELECT occurred_at FROM watch_tower.create_record($1,'health','sleep',$2,$2,$4,
                '{}',NULL,NULL,'fixture','fixture:sleep',$3,$4)",
            &[subject,&sleep_id,&start,&end],
        ).await?;
        crate::projection_fixtures::append_record_change(
            &tx,subject,"health",&sleep_id,"sleep",1,false,json!({}),row.get(0),"fixture:sleep",
        ).await?;
    }
    tx.commit().await?;
    let first_revisions = client.query_one(
        "SELECT count(*) FROM watch_tower.record_revision
         WHERE subject_id=$1 AND domain_id='health' AND record_id IN ($2,$3)
           AND revision=1 AND operation='created'",
        &[&subject_a,&diary_id,&sleep_id],
    ).await?.get::<_,i64>(0);
    assert_eq!(first_revisions,2);
    let sequence = client.query_one(
        "SELECT count(*) FROM watch_tower.state_machine_journal WHERE subject_id=$1 AND actor_id='fixture:sleep'",
        &[&subject_a],
    ).await?.get::<_,i64>(0);
    assert_eq!(sequence,1);
    let visible_a = crate::projection_fixtures::replay_state(&pool,&subject_a,"health").await?.1;
    assert_eq!(visible_a["streams"]["record_revision_applied:6865616c7468"]["source_ref"],
        crate::projection_fixtures::record_reference("health",&sleep_id));
    for (subject, expected_start) in [(&subject_a, start_a), (&subject_b, start_b)] {
        let stored: chrono::DateTime<Utc> = client.query_one(
            "SELECT started_at FROM watch_tower.readable_record
             WHERE (subject_id,domain_id,id)=($1,'health',$2)",
            &[subject,&sleep_id],
        ).await?.get(0);
        assert_eq!(stored.timestamp_micros(), expected_start.timestamp_micros());
    }
    client.execute(
        "INSERT INTO watch_tower_connectors.device_connection(subject_id,provider,state,grants)
         VALUES ($1,'health_connect','synced',ARRAY['sleep'])",
        &[&subject_a],
    ).await?;
    client.execute(
        "INSERT INTO watch_tower_connectors.wearable_record(subject_id,provider,kind,source,source_id,started_at,ended_at,modified_at,payload)
         VALUES ($1,'health_connect','sleep','fixture','synced-sleep',$2,$3,$3,'{}')",
        &[&subject_a,&start_a,&end_a],
    ).await?;
    let wearable_id = "wearable:health_connect:sleep:fixture:synced-sleep";
    let check_wearable = "SELECT EXISTS(SELECT FROM watch_tower.readable_record
        WHERE (subject_id,domain_id,id)=($1,'health',$2))";
    assert!(client.query_one(check_wearable,&[&subject_a,&wearable_id]).await?.get::<_,bool>(0));
    assert!(!client.query_one(check_wearable,&[&subject_b,&wearable_id]).await?.get::<_,bool>(0));
    client.execute(
        "UPDATE watch_tower_connectors.device_connection SET state='revoked' WHERE subject_id=$1 AND provider='health_connect'",
        &[&subject_a],
    ).await?;
    assert!(!client.query_one(check_wearable,&[&subject_a,&wearable_id]).await?.get::<_,bool>(0));

    client.execute(
        "UPDATE watch_tower.record SET timetable_plan_id=NULL,plan_revision=NULL
         WHERE subject_id=ANY($1) AND domain_id='health' AND record_type='medication'",
        &[&vec![subject_a.clone(),subject_b.clone()]],
    ).await?;
    client.execute(
        "DELETE FROM watch_tower.timetable_plan
         WHERE subject_id=ANY($1) AND (domain_id,record_type)=('health','medication')",
        &[&vec![subject_a.clone(),subject_b.clone()]],
    ).await?;
    client.execute(
        "DELETE FROM watch_tower.record WHERE subject_id=ANY($1) AND domain_id='health'
           AND record_type IN ('sleep','meal','water','strength')",
        &[&vec![subject_a.clone(),subject_b.clone()]],
    ).await?;
    client.execute("DELETE FROM watch_tower_connectors.wearable_record WHERE subject_id=$1",&[&subject_a]).await?;
    client.execute("DELETE FROM watch_tower_connectors.device_connection WHERE subject_id=$1",&[&subject_a]).await?;
    client
        .execute(
            "DELETE FROM watch_tower.subject WHERE id = ANY($1)",
            &[&vec![subject_a, subject_b]],
        )
        .await?;
    Ok(())
}
