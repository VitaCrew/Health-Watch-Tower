use super::{domain_records, goals};
use anyhow::Context;
use serde_json::{json, Value};

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn common_timetable_combines_plans_records_and_registered_goals() -> anyhow::Result<()>
{
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let url = fixture.url().to_owned();
    let first_pool = crate::store::connect(&url).await?;
    let subject = "synthetic-mvp";
    let bindings = crate::store::AccountBindings::from([
        (crate::store::TEST_OWNER_BINDING.into(), subject.into()),
    ]);
    let wrong_bindings = crate::store::AccountBindings::from([
        (crate::store::TEST_OWNER_BINDING.into(), "unrelated-owner".into()),
    ]);
    let client = first_pool.get().await?;
    client.batch_execute(r#"
        INSERT INTO watch_tower.subject(id,timezone) VALUES ('synthetic-mvp','Asia/Seoul');
        INSERT INTO watch_tower.timetable_record_type
            (domain_id,id,quantity_field,unit,completion_filter,requires_plan,allowed_responses,
             record_schema,retention,deduplicate_interval,plan_change_policy,confirm_once_per_plan,
             plan_item_policy,record_change_policy,record_write_policy,item_schema)
        VALUES
            ('study','study.focus_session','seconds','s','{}',false,NULL,'{"type":"object"}',
             '10 years',false,'require_unlinked',false,NULL,'{}','{}',NULL),
            ('health','water','ml','mL','{}',false,NULL,
             '{"type":"object","required":["ml"],"properties":{"ml":{"type":"integer","minimum":1,"maximum":20000}}}',
             '10 years',false,'preserve_linked_window',false,NULL,'{}','{"allow_multiple_plan_records":true}',NULL),
            ('health','medication',NULL,NULL,'{"response":"taken"}',true,'{taken,skipped}',
             '{"type":"object"}','10 years',false,'preserve_linked_window',true,NULL,'{}','{}',NULL),
            ('health','sleep',NULL,NULL,'{}',false,NULL,'{"type":"object"}',
             '10 years',true,'preserve_linked_window',false,NULL,'{}','{"require_interval":true,"allow_multiple_plan_records":true}',NULL),
            ('health','exercise',NULL,NULL,'{}',false,NULL,'{"type":"object"}',
             '10 years',true,'preserve_linked_window',false,
             '{"item_type":"exercise_set","match_fields":["exercise_id","variant_id"],"optional_targets":true,"positive_quantity_field":"reps"}',
             '{"item_type":"exercise_set","owner_field":"owner_id","owner_binding_type":"health.fitness.owner","align_interval":true,"preserve_payload":true}',
             '{"allow_multiple_plan_records":true}',
             '{"type":"object","required":["exercise_id","variant_id","reps","set_type"],
               "properties":{"reps":{"type":"integer","minimum":0},"load_kg":{"type":["number","null"],"exclusiveMinimum":0}},
               "if":{"properties":{"variant_id":{"const":"barbell"}}},"then":{"required":["load_kg"]},
               "else":{"properties":{"load_kg":{"type":"null"},"load_mode":{"type":"null"}}}}');
        UPDATE watch_tower.timetable_record_type SET plan_schema='{"type":"object"}'
        WHERE (domain_id,id)=('health','water');
    "#).await?;
    client.query_one(
        "SELECT id FROM watch_tower.create_record($1,'health','sleep','standalone-sleep-before-gateway',
            'standalone-sleep-before-gateway','2026-11-20T08:00:00Z','{}',
            NULL,NULL,'fixture','fixture','2026-11-20T01:00:00Z','2026-11-20T08:00:00Z')",
        &[&subject],
    ).await?;
    let standalone = client.query_one(
        "SELECT (SELECT relkind::text FROM pg_class WHERE oid='watch_tower.record'::regclass),
                to_regclass('watch_tower.personal_health_record') IS NULL,
                to_regclass('watch_tower.personal_health_record_revision') IS NULL",
        &[],
    ).await?;
    assert_eq!(standalone.get::<_, &str>(0), "r");
    assert!(standalone.get::<_, bool>(1));
    assert!(standalone.get::<_, bool>(2));
    client.batch_execute(
        "INSERT INTO watch_tower.record(subject_id,domain_id,id,record_type,occurred_at,payload)
         VALUES ('synthetic-mvp','study','standalone-sleep-before-gateway','study.focus_session',
                 '2026-11-20T01:00:00Z','{\"seconds\":300}');
         INSERT INTO watch_tower.record_revision(subject_id,domain_id,record_id,revision,actor_id,operation,snapshot)
         SELECT subject_id,domain_id,id,1,'test','created',to_jsonb(r) FROM watch_tower.record r
          WHERE (subject_id,domain_id,id)=('synthetic-mvp','study','standalone-sleep-before-gateway');
         INSERT INTO watch_tower.timetable_record_item(id,subject_id,domain_id,record_id,position,item_type,payload)
         VALUES ('standalone-study-item','synthetic-mvp','study','standalone-sleep-before-gateway',1,'detail','{}');",
    ).await?;
    let existing_plan: String = client.query_one(
        "SELECT id FROM watch_tower.create_plan($1,'health','exercise','standalone-exercise-plan',
             '2026-11-26T10:00:00+09:00',
             '{\"title\":\"Workout\",\"targets\":[{\"exercise_id\":\"squat\",\"variant_id\":\"barbell\"}]}',
             'fixture')",
        &[&subject],
    ).await?.get(0);
    client.batch_execute(
        "INSERT INTO watch_tower.timetable_plan
            (id,subject_id,domain_id,request_key,record_type,planned_at,payload)
         SELECT id,'synthetic-mvp','health',id,'medication',opens,
            jsonb_build_object('item_seq','SYNTH-A10','response_window',
                               jsonb_build_object('opens_at',opens,'closes_at',closes))
         FROM (VALUES ('dose-test-1','2026-11-29 08:00+09'::timestamptz,'2026-11-29 10:00+09'::timestamptz),
                      ('dose-test-2','2026-11-29 18:00+09'::timestamptz,'2026-11-29 20:00+09'::timestamptz))
              AS fixtures(id,opens,closes);
         INSERT INTO watch_tower.record (id,subject_id,domain_id,record_type,occurred_at,payload,timetable_plan_id)
         VALUES ('exercise-1','synthetic-mvp','health','exercise','2026-11-24 08:00+09','{}',NULL),
                ('exercise-2','synthetic-mvp','health','exercise','2026-11-25 08:00+09','{}',NULL),
                ('exercise-3','synthetic-mvp','health','exercise','2026-11-26 08:00+09','{}',NULL),
                ('water-1','synthetic-mvp','health','water','2026-11-29 08:00+09','{\"ml\":1500}',NULL),
                ('dose-test-1','synthetic-mvp','health','medication','2026-11-29 08:05+09','{\"response\":\"taken\",\"responded_at\":\"2026-11-29T08:05:00+09:00\"}','dose-test-1'),
                ('dose-test-2','synthetic-mvp','health','medication','2026-11-29 18:05+09','{\"response\":\"skipped\",\"responded_at\":\"2026-11-29T18:05:00+09:00\"}','dose-test-2');",
    ).await?;
    let existing_set = "abababababababababababababababab";
    client.execute(
        "INSERT INTO watch_tower.timetable_record_item
             (id,record_id,subject_id,position,domain_id,item_type,payload,revision)
         VALUES($1,'exercise-3',$2,1,'health','exercise_set',
              '{\"exercise_id\":\"squat\",\"variant_id\":\"barbell\",\"reps\":8,\"load_kg\":55,
                \"load_mode\":\"barbell_total\",\"set_type\":\"work\"}',4)",
        &[&existing_set,&subject],
    ).await?;
    client.query_one(
        "SELECT watch_tower.link_plan_item($3,'health','exercise-3',$1,$2,1,1)",
        &[&existing_set,&existing_plan,&subject],
    ).await?;
    let standalone_queue = client.query(
        "UPDATE watch_tower.record_item_outbox
         SET lease_owner='fixture',lease_until=now()+interval '10 minutes',attempts=1
         WHERE item_id IN ($1,'standalone-study-item') RETURNING to_jsonb(record_item_outbox)",
        &[&existing_set],
    ).await?.iter().map(|row|row.get::<_,Value>(0)).collect::<Vec<_>>();
    assert_eq!(standalone_queue.len(),2);
    let subject_relation: i64 = client.query_one(
        "SELECT 'watch_tower.subject'::regclass::oid::bigint", &[],
    ).await?.get(0);
    let pool = crate::store::connect(&url).await?;
    let current = pool.get().await?;
    assert!(current.query_one(
        "SELECT 'watch_tower.subject'::regclass::oid::bigint=$1
            AND to_regclass('watch_tower_connectors.subject') IS NULL
            AND to_regclass('watch_tower_connectors.erased_subject') IS NULL",
        &[&subject_relation],
    ).await?.get::<_,bool>(0));
    let retired_tables_removed: bool = current.query_one(
        "SELECT to_regclass('watch_tower.personal_health_record') IS NULL
            AND to_regclass('watch_tower.personal_health_record_revision') IS NULL",
        &[],
    ).await?.get(0);
    assert!(retired_tables_removed);
    let current_queue = current.query(
        "SELECT to_jsonb(o) FROM watch_tower.record_item_outbox o
         WHERE item_id IN ($1,'standalone-study-item')",
        &[&existing_set],
    ).await?.iter().map(|row|row.get::<_,Value>(0)).collect::<Vec<_>>();
    assert_eq!(current_queue.len(),standalone_queue.len());
    assert!(standalone_queue.iter().all(|row|current_queue.contains(row)));
    let sleep: i64 = current.query_one(
        "SELECT count(*) FROM watch_tower.record_revision
         WHERE (subject_id,domain_id,record_id)=($1,'health','standalone-sleep-before-gateway')",
        &[&subject],
    ).await?.get(0);
    assert_eq!(sleep,1);
    let study: bool = current.query_one(
        "SELECT EXISTS(SELECT FROM watch_tower.record r JOIN watch_tower.record_revision h
              ON (r.subject_id,r.domain_id,r.id,r.revision)=(h.subject_id,h.domain_id,h.record_id,h.revision)
             WHERE (r.subject_id,r.domain_id,r.id)=($1,'study','standalone-sleep-before-gateway')
               AND r.payload->>'seconds'='300' AND h.snapshot->'payload'=r.payload)",
        &[&subject],
    ).await?.get(0);
    assert!(study);
    let sleep_visible: bool = current.query_one(
        "SELECT EXISTS (SELECT FROM watch_tower.record
          WHERE (subject_id,domain_id,record_type,id)=($1,'health','sleep','standalone-sleep-before-gateway'))
          AND to_regclass('watch_tower_connectors.sleep_session') IS NULL
          AND to_regclass('watch_tower_connectors.diary_entry') IS NULL",
        &[&subject],
    ).await?.get(0);
    assert!(sleep_visible);
    let mut input = json!({
        "domain_id":"health","record_type":"sleep","operation":"create_record",
        "request_key":"tracked-sleep","occurred_at":"2026-11-21T08:00:00Z","payload":{}
    });
    assert!(crate::ingest::write_record(&pool,subject,"fixture",&input).await.is_err());
    input["started_at"] = json!("2026-11-21T01:00:00Z");
    input["ended_at"] = json!("2026-11-21T08:00:00Z");
    let tracked_sleep = crate::ingest::write_record(&pool,subject,"fixture",&input).await?;
    let tracked_id = tracked_sleep["id"].as_str().context("missing sleep record")?;
    assert_eq!(crate::ingest::write_record(&pool,subject,"fixture",&input).await?["status"],"replayed");
    input["started_at"] = json!("2026-11-21T02:00:00Z");
    assert!(crate::ingest::write_record(&pool,subject,"fixture",&input).await.is_err());
    input["operation"] = json!("update_record");
    input["id"] = json!(tracked_id);
    input["expected_revision"] = json!(1);
    assert_eq!(crate::ingest::write_record(&pool,subject,"fixture",&input).await?["revision"],2);
    let tracked = domain_records::timeline(
        &pool,subject,"health",&bindings,&json!({"start":"2026-11-21","end":"2026-11-21"}),
    ).await?;
    let sleep = tracked["items"].as_array().context("missing timeline records")?
        .iter().find(|entry| entry["id"]==tracked_id).context("tracked sleep is missing")?;
    assert_eq!(serde_json::from_value::<chrono::DateTime<chrono::Utc>>(sleep["started_at"].clone())?,
        "2026-11-21T02:00:00Z".parse::<chrono::DateTime<chrono::Utc>>()?);
    let layout = current.query_one(
        "SELECT (SELECT revision FROM watch_tower.timetable_record_item WHERE id=$1),
                (SELECT count(*) FROM watch_tower.timetable_plan_item_actual WHERE item_id=$1),
                (SELECT timetable_plan_id FROM watch_tower.record WHERE id='dose-test-1' AND subject_id=$2 AND domain_id='health'),
                to_regclass('fitness.workout_sets') IS NULL,
                to_regclass('watch_tower_connectors.dose') IS NULL,
                (SELECT payload->>'item_seq' FROM watch_tower.timetable_plan
                 WHERE (subject_id,domain_id,id)=($2,'health','dose-test-1')),
                EXISTS (SELECT FROM pg_attribute WHERE attrelid='watch_tower.timetable_plan'::regclass
                  AND attname IN ('legacy_schedule','legacy_product','legacy_subject') AND NOT attisdropped),
                EXISTS (SELECT FROM pg_constraint WHERE conrelid='watch_tower.timetable_plan'::regclass
                  AND confrelid='watch_tower.subject'::regclass),
                to_regclass('watch_tower_connectors.dose_plan_binding') IS NULL",
        &[&existing_set,&subject],
    ).await?;
    assert_eq!(layout.get::<_, i32>(0), 4);
    assert_eq!(layout.get::<_, i64>(1), 1);
    assert_eq!(layout.get::<_, String>(2), "dose-test-1");
    assert!(layout.get::<_, bool>(3));
    assert!(layout.get::<_, bool>(4));
    assert_eq!(layout.get::<_, String>(5), "SYNTH-A10");
    assert!(!layout.get::<_, bool>(6));
    assert!(!layout.get::<_, bool>(7));
    assert!(layout.get::<_, bool>(8));
    current.execute(
        "INSERT INTO watch_tower.timetable_plan
             (subject_id,domain_id,id,request_key,record_type,planned_at,payload)
         SELECT 'another-test-subject',domain_id,'another-subject-plan','different-request',
                record_type,planned_at,payload
         FROM watch_tower.timetable_plan WHERE (subject_id,domain_id,id)=($1,'health',$2)",
        &[&subject,&existing_plan],
    ).await?;
    drop(current);
    let exercise_goal = crate::ingest::create_habit(
        &pool,
        subject,
        &json!({
            "domain_id":"health","record_type":"exercise","aggregation":"plan_completion",
            "title":"Complete training plan","cadence":"daily","target_value":100,
            "timezone":"Asia/Seoul","starts_on":"2026-11-26"
        }),
    ).await?;
    let range = json!({"start":"2026-11-26","end":"2026-11-26"});
    let common = domain_records::timeline(&pool, subject, "health", &bindings, &range).await?;
    let plan = common["plans"].as_array().unwrap().iter()
        .find(|p| p["id"]==existing_plan).context("common exercise plan is missing")?;
    assert_eq!(plan["actuals"][0]["record_id"],existing_set);
    assert_eq!(plan["state"],"completed");
    let habit = common["habits"].as_array().unwrap().iter()
        .find(|h| h["recurring_action_id"]==exercise_goal["recurring_action_id"]).context("plan habit is missing")?;
    assert_eq!(habit["periods"][0]["completed_count"],1);
    assert_eq!(habit["periods"][0]["planned_count"],1);
    assert_eq!(habit["periods"][0]["actual"],100);
    assert!(!common["plans"].as_array().unwrap().iter().any(|plan|plan["id"]=="another-subject-plan"));
    let schedule = domain_records::timeline(&pool,subject,"health",&Default::default(),
        &json!({"start":"2026-11-28","end":"2026-11-29"})).await?;
    for (id,state) in [("dose-test-1","completed"),("dose-test-2","skipped")] {
        let plan = schedule["plans"].as_array().unwrap().iter().find(|plan|plan["id"]==id)
            .context("missing common medication plan")?;
        assert_eq!(plan["actual_id"],id);
        assert_eq!(plan["state"],state);
    }
    let prior_response = schedule["items"].as_array().context("missing common records")?
        .iter().find(|record| record["id"] == "dose-test-1")
        .context("missing medication response record")?;
    assert_eq!(prior_response["payload"]["response"], "taken");
    for (title, aggregation, record_type, field, cadence, target) in [
        ("Exercise sessions", "count", Some("exercise"), None, "weekly", 3),
        ("Water total", "sum", Some("water"), Some("ml"), "daily", 1500),
        ("Completed medication plans", "plan_completion", Some("medication"), None, "daily", 100),
        ("Manual check-in", "checkin", None, None, "daily", 1),
    ] {
        let result = crate::ingest::create_habit(
            &pool,
            subject,
            &json!({
                "domain_id":"health","title":title,"aggregation":aggregation,"record_type":record_type,
                "quantity_field":field,"cadence":cadence,"target_value":target,
                "timezone":"Asia/Seoul","starts_on":"2026-11-23"
            }),
        ).await?;
        if aggregation == "checkin" {
            goals::change(&pool, subject, "health", "fixture", &json!({
                "operation":"check_in","recurring_action_id":result["recurring_action_id"],
                "local_date":"2026-11-29","status":"completed"
            })).await?;
        }
    }
    let filtered_water = crate::ingest::create_habit(
        &pool,
        subject,
        &json!({
            "domain_id":"health","title":"Water entries over a litre","aggregation":"sum",
            "record_type":"water","quantity_field":"ml","cadence":"daily","target_value":1000,
            "timezone":"Asia/Seoul","starts_on":"2026-11-23","filter":"has(data.ml) && data.ml >= 1000"
        }),
    ).await?;
    let range = json!({"start":"2026-11-22","end":"2026-11-29"});
    let read = || domain_records::timeline(&pool,subject,"health",&bindings,&range);
    fn last_period<'a>(response: &'a Value, title: &str) -> &'a Value {
        response["habits"]
            .as_array()
            .unwrap()
            .iter()
            .find(|goal| goal["title"] == title)
            .unwrap()["periods"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()
    }
    let filtered_water_actual = |response: &Value| {
        response["habits"]
            .as_array()
            .unwrap()
            .iter()
            .find(|goal| goal["recurring_action_id"] == filtered_water["recurring_action_id"])
            .unwrap()["periods"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["actual"]
            .as_i64()
            .unwrap()
    };
    let before = read().await?;
    assert_eq!(last_period(&before, "Manual check-in")["actual"], 1);
    assert_eq!(last_period(&before, "Exercise sessions")["actual"], 3);
    assert_eq!(last_period(&before, "Water total")["actual"], 1500);
    assert_eq!(filtered_water_actual(&before), 1500);
    let medication = last_period(&before, "Completed medication plans");
    assert_eq!(medication["completed_count"], 1);
    assert_eq!(medication["planned_count"], 2);
    assert_eq!(medication["actual"], 50);
    assert!(before["plans"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v["record_type"] == "medication"));
    assert!(before["plans"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v["record_type"] == "exercise"));
    for record_type in ["exercise", "water", "medication"] {
        assert!(before["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["record_type"] == record_type));
    }

    client.batch_execute(
        "UPDATE watch_tower.record SET payload='{\"ml\":900}' WHERE id='water-1' AND domain_id='health';
         UPDATE watch_tower.record SET deleted_at=now(), payload='{}' WHERE id='exercise-1' AND domain_id='health';
         DELETE FROM watch_tower.record WHERE id='exercise-2' AND domain_id='health';
         UPDATE watch_tower.record SET erasure_requested_at=now() WHERE id='dose-test-1' AND domain_id='health';",
    ).await?;
    let after = read().await?;
    assert_eq!(last_period(&after, "Exercise sessions")["actual"], 1);
    assert_eq!(last_period(&after, "Water total")["actual"], 900);
    assert_eq!(filtered_water_actual(&after), 0);
    assert_eq!(last_period(&after, "Completed medication plans")["actual"], 0);
    assert_eq!(
        last_period(&after, "Completed medication plans")["planned_count"],
        2
    );
    client
        .execute(
            "DELETE FROM watch_tower.record WHERE id='dose-test-1' AND domain_id='health'",
            &[],
        )
        .await?;
    drop(client);
    let write = |operation: &'static str, kind: &'static str, mut args: Value| {
        let pool = &pool;
        let bindings = &bindings;
        async move {
            args["operation"] = json!(operation);
            args["domain_id"] = json!("health");
            args["record_type"] = json!(kind);
            if operation.ends_with("_plan") {
                crate::ingest::write_plan(pool, subject, "test:synthetic", &args, bindings).await
            } else {
                crate::ingest::write_registered_record(pool, subject, "test:synthetic", &args, bindings).await
            }
        }
    };
    for (kind, payload, updated_payload, goal, expected) in [
        (
            "exercise",
            json!({}),
            json!({}),
            "Exercise sessions",
            2,
        ),
        (
            "water",
            json!({"ml":600}),
            json!({"ml":750}),
            "Water total",
            1650,
        ),
        (
            "medication",
            json!({"response":"taken"}),
            json!({"response":"skipped"}),
            "Completed medication plans",
            0,
        ),
    ] {
        let mut plan_payload = json!({"title":kind});
        if kind == "medication" {
            plan_payload["response_window"] = json!({
                "opens_at":"2026-11-29T12:25:00+09:00",
                "closes_at":"2026-11-29T13:00:00+09:00"
            });
        }
        let plan = write(
            "create_plan", kind,
            json!({
                "record_type":kind,"request_key":format!("plan-{kind}"),
                "planned_at":"2026-11-29T12:00:00+09:00","payload":plan_payload
            }),
        )
        .await?;
        let plan = write(
            "update_plan", kind,
            json!({
                "id":plan["id"],"expected_revision":1,
                "planned_at":"2026-11-29T12:30:00+09:00","payload":plan_payload
            }),
        )
        .await?;
        let exercise_item = |reps| json!({"payload":{
            "exercise_id":"squat","variant_id":"bodyweight","reps":reps,"set_type":"work"
        }});
        let mut args = json!({"record_type":kind,"request_key":format!("record-{kind}"),
            "plan_id":plan["id"],"occurred_at":"2026-11-29T12:35:00+09:00","payload":payload});
        if kind == "exercise" {
            args["items"] = json!([exercise_item(8)]);
        }
        if kind == "medication" {
            let mut late = args.clone();
            late["occurred_at"] = json!("2026-11-29T13:00:00+09:00");
            assert!(write("create_record", kind, late)
                .await
                .unwrap_err()
                .to_string()
                .contains("response window"));
        }
        let record = write("create_record", kind, args.clone()).await?;
        assert_eq!(write("create_record", kind, args).await?["id"], record["id"]);
        let id = record["id"].as_str().context("missing fixture record ID")?;
        let original_item: Option<String> = if kind=="exercise" {
            let db = pool.get().await?;
            let row = db.query_one(
                "SELECT id FROM watch_tower.timetable_record_item
                 WHERE (subject_id,domain_id,record_id)=($1,'health',$2)",
                &[&subject,&id],
            ).await?;
            db.execute(
                "UPDATE watch_tower.record SET source='fixture-import'
                 WHERE (subject_id,domain_id,id)=($1,'health',$2)",
                &[&subject,&id],
            ).await?;
            Some(row.get(0))
        } else { None };
        let timeline = read().await?;
        assert!(timeline["plans"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["id"] == plan["id"]
                && v["actual_id"] == record["id"] && v["state"]=="completed"));
        if kind == "medication" {
            assert_eq!(last_period(&timeline, goal)["completed_count"], 1);
            assert_eq!(last_period(&timeline, goal)["planned_count"], 3);
        }
        let mut update = json!({"id":record["id"],"expected_revision":1,
            "occurred_at":"2026-11-29T12:40:00+09:00","payload":updated_payload});
        if kind == "exercise" {
            update["items"] = json!([exercise_item(10)]);
        }
        assert_eq!(write("update_record", kind, update.clone()).await?["revision"], 2);
        assert!(write("update_record", kind, update).await.is_err());
        let corrected = read().await?;
        assert_eq!(last_period(&corrected, goal)["actual"], expected);
        if kind == "exercise" {
            let entry = corrected["items"]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["id"] == record["id"])
                .unwrap();
            assert_eq!(entry["details"][0]["payload"]["reps"], 10);
            let item = pool.get().await?.query_one(
                "SELECT id,revision FROM watch_tower.timetable_record_item
                 WHERE (subject_id,domain_id,record_id)=($1,'health',$2)",
                &[&subject,&id],
            ).await?;
            assert_eq!(item.get::<_,String>(0),original_item.unwrap());
            assert_eq!(item.get::<_,i32>(1),2);
        }
        write(
            "delete_record", kind,
            json!({"id":record["id"],"expected_revision":2}),
        )
        .await?;
        write(
            "delete_plan", kind,
            json!({"id":plan["id"],"expected_revision":2}),
        )
        .await?;
        let timeline = read().await?;
        assert!(timeline["plans"]
            .as_array()
            .unwrap()
            .iter()
            .all(|v| v["id"] != plan["id"]));
        assert!(timeline["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|v| v["id"] != record["id"]));
        assert_eq!(
            last_period(&timeline, goal)["actual"],
            last_period(&after, goal)["actual"]
        );
    }
    let targets = json!([{"exercise_id":"squat","variant_id":"barbell","target_reps":8}]);
    let planned_at = "2026-11-28T00:00:00+09:00";
    let exercise_plan = write(
        "create_plan", "exercise",
        json!({"request_key":"exercise-plan","planned_at":planned_at,"payload":{"targets":targets}}),
    ).await?;
    let plan_id = exercise_plan["id"].as_str().context("missing exercise plan id")?;
    let mut set_payload = json!({
        "exercise_id":"squat","variant_id":"barbell","reps":8,"load_kg":40,
        "load_mode":"barbell_total","set_type":"work"
    });
    let workout = crate::ingest::write_registered_record(
        &pool, subject, "test:synthetic",
        &json!({
            "domain_id":"health","record_type":"exercise","operation":"create_record",
            "request_key":"exercise-session","occurred_at":"2026-11-28T12:00:00+09:00",
            "payload":{"timezone":"Asia/Seoul"},
            "items":[{"payload":set_payload,"plan_target":{"plan_id":plan_id,"plan_revision":1,"position":1}}]
        }),
        &bindings,
    ).await?;
    let workout_id = &workout["id"];
    let revised = write(
        "update_plan", "exercise",
        json!({"id":plan_id,"expected_revision":1,"planned_at":planned_at,
            "payload":{"title":"Renamed workout plan","targets":targets}}),
    ).await?;
    assert_eq!(revised["revision"], 2);
    let actual = pool.get().await?.query_one(
        "SELECT item_id,plan_revision FROM watch_tower.timetable_plan_item_actual WHERE plan_id=$1",
        &[&plan_id],
    ).await?;
    let workout_set: String = actual.get(0);
    assert_eq!(actual.get::<_, i64>(1), 2);

    write("delete_plan", "exercise", json!({"id":plan_id,"expected_revision":2})).await?;
    let remaining = pool.get().await?.query_one(
        "SELECT EXISTS(SELECT FROM watch_tower.timetable_plan_item_actual WHERE plan_id=$1)",
        &[&plan_id],
    ).await?.get::<_, bool>(0);
    assert!(!remaining);
    set_payload["reps"] = json!(10);
    let workout_update = json!({
        "domain_id":"health","record_type":"exercise","operation":"update_record",
        "id":workout_id,"expected_revision":1,"occurred_at":"2026-11-28T13:00:00+09:00",
        "payload":{},"items":[{"payload":set_payload}]
    });
    assert!(crate::ingest::write_registered_record(
        &pool, subject, "test:synthetic", &workout_update, &wrong_bindings,
    ).await.is_err());
    let edited = crate::ingest::write_registered_record(
        &pool, subject, "test:synthetic", &workout_update, &bindings,
    ).await?;
    assert_eq!(edited["revision"], 2);
    let timeline = read().await?;
    let workout = timeline["items"].as_array().unwrap().iter()
        .find(|item| item["id"] == *workout_id).context("missing exercise record")?;
    assert_eq!(workout["details"][0]["id"], workout_set);
    assert_eq!(workout["details"][0]["payload"]["reps"], 10);
    write("delete_record", "exercise", json!({"id":workout_id,"expected_revision":2})).await?;

    let edited_plan = crate::ingest::write_plan(&pool, subject, "test", &json!({
        "operation":"update_plan","domain_id":"health","record_type":"medication",
        "id":"dose-test-1","expected_revision":1,"planned_at":"2026-11-25T08:00:00+09:00",
        "payload":{"item_seq":"SYNTH-A10","response_window":{"opens_at":"2026-11-25T08:01:00+09:00","closes_at":"2026-11-25T09:00:00+09:00"}}
    }), &Default::default()).await?;
    assert_eq!(edited_plan["revision"], 2);
    let write_registered = |args: Value| {
        let pool = &pool;
        let bindings = &bindings;
        async move {
            crate::ingest::write_registered_record(
                pool, subject, "test:synthetic", &args, bindings,
            ).await
        }
    };
    let mut response = json!({
        "domain_id":"health","record_type":"medication","operation":"create_record",
        "plan_id":"dose-test-1","request_key":"retry-from-common-mcp",
        "occurred_at":"2026-11-25T08:05:00+09:00","payload":{"response":"taken"}
    });
    assert_eq!(
        write_registered(response.clone()).await?,
        json!({"id":"plan-response:dose-test-1","revision":1,"status":"created"})
    );
    response["occurred_at"] = json!("2026-11-25T08:06:00+09:00");
    assert_eq!(write_registered(response.clone()).await?,
        json!({"id":"plan-response:dose-test-1","revision":1,"status":"replayed"}));
    let saved = pool.get().await?.query_one(
        "SELECT r.occurred_at,r.source,r.plan_revision,count(h.revision)
         FROM watch_tower.record r JOIN watch_tower.record_revision h
           ON (r.subject_id,r.domain_id,r.id)=(h.subject_id,h.domain_id,h.record_id)
         WHERE (r.subject_id,r.domain_id,r.id)=($1,'health','plan-response:dose-test-1')
         GROUP BY r.occurred_at,r.source,r.plan_revision",
        &[&subject],
    ).await?;
    assert_eq!(
        json!(saved.get::<_, chrono::DateTime<chrono::Utc>>(0)),
        json!("2026-11-24T23:05:00Z")
    );
    assert_eq!(saved.get::<_, &str>(1),"manual");
    assert_eq!(saved.get::<_, i64>(2),2);
    assert_eq!(saved.get::<_, i64>(3),1);
    response["payload"]["response"] = json!("skipped");
    assert!(write_registered(response.clone()).await.is_err());
    response["occurred_at"] = json!("2026-11-25T09:00:00+09:00");
    assert!(write_registered(response.clone()).await
        .expect_err("the close of the response window is exclusive").to_string().contains("response window"));
    assert!(write("create_plan", "medication", json!({
        "request_key":"missing-window","planned_at":"2026-11-25T10:00:00+09:00",
        "payload":{"item_seq":"SYNTH-A10"}
    })).await.is_err());
    let second_plan = write("create_plan", "medication", json!({
        "request_key":"second-medication-plan","planned_at":"2026-11-25T10:00:00+09:00",
        "payload":{"item_seq":"SYNTH-A10","response_window":{
            "opens_at":"2026-11-25T10:01:00+09:00","closes_at":"2026-11-25T11:00:00+09:00"
        }}
    })).await?;
    let second_id = second_plan["id"].as_str().context("missing second medication plan")?;
    let second_record = format!("plan-response:{second_id}");
    response["plan_id"] = json!(second_id);
    response["request_key"] = json!("second-medication-response");
    response["occurred_at"] = json!("2026-11-25T10:01:00+09:00");
    assert_eq!(write_registered(response.clone()).await?["id"], second_record);
    response["occurred_at"] = json!("2026-11-25T10:02:00+09:00");
    assert_eq!(write_registered(response.clone()).await?["status"], "replayed");
    let events = pool.get().await?.query(
        "SELECT record_id,operation FROM watch_tower.record_revision
         WHERE (subject_id,domain_id,actor_id)=($1,'health','test:synthetic') AND revision=1
           AND record_id IN ('plan-response:dose-test-1',$2) ORDER BY changed_at,record_id",
        &[&subject,&second_record],
    ).await?;
    assert_eq!(events.len(),2);
    assert!(events.iter().all(|row| row.get::<_,&str>(1)=="created"));
    assert_eq!(events[0].get::<_,&str>(0),"plan-response:dose-test-1");
    assert_eq!(events[1].get::<_,&str>(0),second_record);
    assert!(write(
        "update_record", "medication",
        json!({
            "id":"plan-response:dose-test-1","expected_revision":1,"occurred_at":"2026-11-25T10:00:00+09:00",
            "payload":{"response":"skipped"}
        })
    )
    .await
    .is_err());
    let unsupported_response = write("update_record", "medication", json!({
        "id":"plan-response:dose-test-1","expected_revision":1,"occurred_at":"2026-11-25T08:10:00+09:00",
        "payload":{"response":"declined"}
    })).await.expect_err("correction must respect registered responses");
    assert!(unsupported_response.to_string().contains("unsupported record response"));
    let edited_dose = write(
        "update_record", "medication",
        json!({
            "id":"plan-response:dose-test-1","expected_revision":1,"occurred_at":"2026-11-25T08:10:00+09:00",
            "payload":{"response":"skipped"}
        }),
    )
    .await?;
    assert_eq!(edited_dose["revision"], 2);
    let corrected = pool.get().await?.query_one(
        "SELECT occurred_at,payload->>'response' FROM watch_tower.record
         WHERE (subject_id,domain_id,id)=($1,'health','plan-response:dose-test-1')",
        &[&subject],
    ).await?;
    assert_eq!(json!(corrected.get::<_,chrono::DateTime<chrono::Utc>>(0)),"2026-11-24T23:10:00Z");
    assert_eq!(corrected.get::<_,&str>(1),"skipped");
    response["plan_id"] = json!("dose-test-1");
    response["request_key"] = json!("retry-from-common-mcp");
    response["occurred_at"] = json!("2026-11-25T08:11:00+09:00");
    assert!(write_registered(response.clone()).await.is_err());
    response["payload"]["response"] = json!("taken");
    assert_eq!(write_registered(response).await?,
        json!({"id":"plan-response:dose-test-1","revision":1,"status":"replayed"}));
    let events_after = pool.get().await?.query_one(
        "SELECT count(*) FROM watch_tower.record_revision
         WHERE (subject_id,domain_id,actor_id)=($1,'health','test:synthetic')
           AND record_id IN ('plan-response:dose-test-1',$2)
           AND operation='created' AND revision=1",
        &[&subject,&second_record],
    ).await?.get::<_,i64>(0);
    assert_eq!(events_after,2);
    write(
        "delete_record", "medication",
        json!({"id":"plan-response:dose-test-1","expected_revision":2}),
    )
    .await?;
    write(
        "delete_plan", "medication",
        json!({"id":"dose-test-1","expected_revision":2}),
    )
    .await?;
    let result = read().await?;
    assert!(result["plans"]
        .as_array()
        .unwrap()
        .iter()
        .all(|p| p["id"] != "dose-test-1"
            && p["id"] != exercise_plan["id"]));
    let retention = pool.get().await?;
    retention.batch_execute(
        "UPDATE watch_tower.timetable_record_type
         SET retention=interval '1 second'
         WHERE (domain_id,id)=('health','exercise');
         INSERT INTO watch_tower.record_retention_hold
            (subject_id,domain_id,record_id,authority_reference,created_by)
         VALUES ('synthetic-mvp','health','exercise-3','test-hold','test:synthetic');",
    ).await?;
    domain_records::purge_expired(&pool).await?;
    let retained = retention.query_one(
        "SELECT EXISTS(SELECT FROM watch_tower.timetable_plan
                       WHERE (subject_id,domain_id,id)=($1,'health',$2)),
                EXISTS(SELECT FROM watch_tower.timetable_plan_item_actual WHERE item_id=$3)",
        &[&subject,&existing_plan,&existing_set],
    ).await?;
    assert!(retained.get::<_, bool>(0));
    assert!(retained.get::<_, bool>(1));
    let queued: bool = retention.query_one(
        "SELECT EXISTS(SELECT FROM watch_tower.record_item_outbox WHERE subject_id=$1 AND item_id=$2)",
        &[&subject,&workout_set],
    ).await?.get(0);
    assert!(!queued,"expired workout set still has a Fitness projection receipt");
    drop(retention);
    let db = pool.get().await?;
    db.execute(
        "INSERT INTO watch_tower.record_source_priority(source_prefix,priority)
         VALUES ('fixture-a',10),('fixture-b',20),('fixture-c',30)",
        &[],
    ).await?;
    let create = |source: &str, start: &str, end: &str| {
        json!({"operation":"create_record","domain_id":"health","record_type":"sleep",
            "request_key":format!("import-{source}"),"occurred_at":end,"started_at":start,"ended_at":end,
            "source_identity":{"source_id":source,"source_record_id":"fixture-sleep"},
            "payload":{"detail":source}})
    };
    let a = crate::ingest::write_record(&pool,subject,"external-fixture",
        &create("fixture-a","2026-11-29T02:00:00Z","2026-11-29T02:30:00Z")).await?;
    let b = crate::ingest::write_record(&pool,subject,"external-fixture",
        &create("fixture-b","2026-11-29T02:00:00Z","2026-11-29T02:30:00Z")).await?;
    let c = crate::ingest::write_record(&pool,subject,"external-fixture",
        &create("fixture-c","2026-11-29T02:05:00Z","2026-11-29T02:35:00Z")).await?;
    let canonical = a["id"].as_str().context("missing canonical record")?;
    let duplicate = b["id"].as_str().context("missing duplicate record")?;
    let approximate = c["id"].as_str().context("missing overlapping record")?;
    let provenance: Value = db.query_one(
        "SELECT jsonb_build_array(snapshot->'source',snapshot->'source_record_id')
         FROM watch_tower.record_revision WHERE (subject_id,domain_id,record_id,revision)=($1,'health',$2,1)",
        &[&subject,&canonical],
    ).await?.get(0);
    assert_eq!(provenance, json!(["fixture-a", "fixture-sleep"]));
    let range = json!({"start":"2026-11-29","end":"2026-11-29"});
    let visible_imports = |timeline: &Value| {
        timeline["items"].as_array().unwrap().iter()
            .filter_map(|item| item["id"].as_str())
            .filter(|id| [canonical,duplicate,approximate].contains(id))
            .map(str::to_owned).collect::<Vec<_>>()
    };
    let exact = domain_records::timeline(&pool,subject,"health",&bindings,&range).await?;
    assert_eq!(visible_imports(&exact),vec![canonical,approximate]);
    crate::store::review_record_overlap(
        &pool,subject,"health","import-review",canonical,1,approximate,1,"duplicate","test:synthetic",
    ).await?;
    let reviewed = domain_records::timeline(&pool,subject,"health",&bindings,&range).await?;
    assert_eq!(visible_imports(&reviewed),vec![canonical]);
    crate::ingest::write_record(&pool,subject,"test:synthetic",&json!({
        "operation":"delete_record","domain_id":"health","record_type":"sleep",
        "id":canonical,"expected_revision":1
    })).await?;
    let after = domain_records::timeline(&pool,subject,"health",&bindings,&range).await?;
    assert_eq!(visible_imports(&after),vec![duplicate,approximate]);
    Ok(())
}
