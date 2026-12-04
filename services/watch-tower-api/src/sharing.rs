use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sharing {
    subject_id: String,
    domain_id: String,
    client_id: String,
    records: BTreeMap<String, View>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct View {
    max_age_days: i32,
    fields: BTreeSet<String>,
    #[serde(default)]
    metadata: bool,
    #[serde(default)]
    aggregates: bool,
}

fn identifier(value: &str) -> bool {
    !value.is_empty() && value.len() <= 160 && !value.chars().any(char::is_control)
}

async fn lock_policy(
    tx: &tokio_postgres::Transaction<'_>,
    subject: &str,
    domain: &str,
    client: &str,
    shared: bool,
) -> Result<()> {
    tx.query_one(
        "SELECT CASE WHEN $4 THEN pg_advisory_xact_lock_shared(scope)
                           ELSE pg_advisory_xact_lock(scope) END
         FROM (SELECT hashtextextended(
             jsonb_build_array('data-sharing-policy',$1::text,$2::text,$3::text)::text,0) AS scope) AS policy",
        &[&subject,&domain,&client,&shared],
    ).await?;
    Ok(())
}

pub(crate) async fn configure(database_url: &str, input: &[u8]) -> Result<Value> {
    let share: Sharing = serde_json::from_slice(input)?;
    let raw: Value = serde_json::from_slice(input)?;
    let Sharing {
        subject_id,
        domain_id,
        client_id,
        records,
    } = share;
    ensure!(
        [&subject_id, &domain_id, &client_id]
            .iter()
            .all(|s| identifier(s))
            && records.len() <= 32,
        "invalid sharing scope"
    );
    let pool = crate::store::connect(database_url).await?;
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    ensure!(
        crate::store::lock_active_subject(&*tx, &subject_id).await?,
        "subject is unavailable"
    );
    for (kind, view) in &records {
        ensure!(
            identifier(kind)
                && (1..=366).contains(&view.max_age_days)
                && view.fields.len() <= 32
                && view.fields.iter().all(|field| identifier(field)),
            "invalid record view"
        );
        let row=tx.query_opt("SELECT record_schema FROM watch_tower.timetable_record_type WHERE (domain_id,id)=($1,$2)",
            &[&domain_id,kind]).await?.context("unknown record type in sharing policy")?;
        let schema: Option<Value> = row.get(0);
        ensure!(
            view.fields.is_empty()
                || schema
                    .and_then(|schema| schema["properties"].as_object().cloned())
                    .is_some_and(|properties| view
                        .fields
                        .iter()
                        .all(|field| properties.contains_key(field))),
            "unknown shared payload field"
        );
    }
    lock_policy(&tx, &subject_id, &domain_id, &client_id, false).await?;
    let changed=tx.execute("INSERT INTO watch_tower.data_sharing_policy(subject_id,domain_id,client_id,policy) VALUES($1,$2,$3,$4)
        ON CONFLICT(subject_id,domain_id,client_id) DO UPDATE SET
           policy=excluded.policy,policy_version=watch_tower.data_sharing_policy.policy_version+1
        WHERE watch_tower.data_sharing_policy.policy IS DISTINCT FROM excluded.policy",
        &[&subject_id,&domain_id,&client_id,&raw["records"]]).await?;
    if changed > 0 {
        tx.execute(
            "UPDATE watch_tower.external_copy SET revoked_at=now(),subject_id=NULL,record_id=NULL,grant_id=NULL
          WHERE (subject_id,domain_id,recipient)=($1,$2,$3) AND revoked_at IS NULL",
            &[&subject_id, &domain_id, &client_id],
        )
        .await?;
    }
    tx.commit().await?;
    Ok(json!({"status":"active","allowed_record_types":records.len()}))
}

pub(crate) async fn restricted(
    pool: &Pool,
    subject: &str,
    client: &str,
    domain: &str,
) -> Result<Option<Value>> {
    let db = pool.get().await?;
    restriction(&**db, subject, client, domain).await
}

pub(crate) async fn restriction(
    db: &impl tokio_postgres::GenericClient,
    subject: &str,
    client: &str,
    domain: &str,
) -> Result<Option<Value>> {
    Ok(db.query_opt("SELECT policy FROM watch_tower.data_sharing_policy WHERE (subject_id,domain_id,client_id)=($1,$2,$3)",
        &[&subject,&domain,&client]).await?.map(|row|row.get(0)))
}

pub(crate) async fn lock_unrestricted(
    tx: &tokio_postgres::Transaction<'_>,
    subject: &str,
    client: &str,
    domain: &str,
) -> Result<()> {
    lock_policy(tx, subject, domain, client, true).await?;
    ensure!(restriction(tx, subject, client, domain).await?.is_none(),
        "this client can only use the scoped record view");
    Ok(())
}

pub(crate) async fn read_consent_is_current(
    tx: &tokio_postgres::Transaction<'_>,
    subject: &str,
    client: &str,
    domain: &str,
    expected_grant: Option<&str>,
) -> Result<bool> {
    Ok(tx.query_one(
        "SELECT EXISTS (SELECT FROM watch_tower.domain_grant($1,$2,$3,'records.read')
          WHERE active AND ($4::text IS NULL OR grant_id=$4))",
        &[&subject,&client,&domain,&expected_grant],
    ).await?.get(0))
}

pub(crate) async fn read(
    pool: &Pool,
    subject: &str,
    client: &str,
    name: &str,
    args: &Value,
    bindings: &crate::store::AccountBindings,
) -> Result<Value> {
    crate::workload::bounded_query(|_| read_shared(pool, subject, client, name, args, bindings)).await
}

async fn read_shared(
    pool: &Pool,
    subject: &str,
    client: &str,
    name: &str,
    args: &Value,
    bindings: &crate::store::AccountBindings,
) -> Result<Value> {
    let domain = args["domain_id"].as_str().context("missing domain_id")?;
    let kind = args["record_type"]
        .as_str()
        .filter(|s| identifier(s))
        .context("shared queries require a record_type")?;
    let mut db = pool.get().await?;
    let tx = db.build_transaction()
        .read_only(true)
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .start().await?;
    tx.batch_execute(crate::workload::QUERY_STATEMENT_TIMEOUT).await?;
    ensure!(read_consent_is_current(&tx, subject, client, domain, None).await?,
        "shared record read consent is unavailable");
    let row = tx
        .query_opt(
            "SELECT policy->$4,policy_version FROM watch_tower.data_sharing_policy
         WHERE (subject_id,domain_id,client_id)=($1,$2,$3)",
            &[&subject, &domain, &client, &kind],
        )
        .await?;
    let row = row.context("record type is outside the sharing scope")?;
    let policy_version: i64 = row.get(1);
    let entry = row.get::<_, Option<Value>>(0)
        .context("record type is outside the sharing scope")?;
    let view: View = serde_json::from_value(entry)?;
    let start = args["start"]
        .as_str()
        .map(str::parse::<DateTime<Utc>>)
        .transpose()?;
    let end = args["end"]
        .as_str()
        .map(str::parse::<DateTime<Utc>>)
        .transpose()?;
    ensure!(
        start.zip(end).is_none_or(|(start, end)| start < end),
        "invalid shared time range"
    );
    ensure!(
        args.get("payload_contains").is_none() && args.get("record_id").is_none(),
        "shared views accept time filters only"
    );
    let aggregate = name == "summarize_shared_records";
    let export = name == "export_shared_records";
    ensure!(
        !export || start.is_some() && end.is_some(),
        "shared exports require a time range"
    );
    ensure!(
        !aggregate || view.aggregates,
        "aggregates are outside the sharing scope"
    );
    let limit = if aggregate {
        10001
    } else if export {
        1001
    } else {
        args["limit"].as_i64().unwrap_or(50).clamp(1, 100) + 1
    };
    let fields: Vec<_> = view.fields.iter().collect();
    let rows = tx
        .query(
            "SELECT r.id,r.occurred_at,r.revision,
          coalesce((SELECT jsonb_object_agg(data.key,data.value) FROM jsonb_each(r.payload) data
                    WHERE data.key=ANY($5)),'{}'::jsonb)
        FROM watch_tower.retained_record r JOIN watch_tower.timetable_record_type t
          ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
        WHERE (r.subject_id,r.domain_id,r.record_type)=($1,$2,$3)
          AND (t.record_change_policy->>'owner_field' IS NULL OR
               coalesce(r.payload->>(t.record_change_policy->>'owner_field'),r.subject_id)=
               coalesce($9::jsonb->>(t.record_change_policy->>'owner_binding_type'),r.subject_id))
          AND watch_tower.shared_record_age_allows(r.occurred_at,$4)
          AND ($6::timestamptz IS NULL OR r.occurred_at>=$6)
          AND ($7::timestamptz IS NULL OR r.occurred_at<$7)
        ORDER BY r.occurred_at DESC,r.id DESC LIMIT $8",
            &[
                &subject,
                &domain,
                &kind,
                &view.max_age_days,
                &fields,
                &start,
                &end,
                &limit,
                &json!(bindings),
            ],
        )
        .await?;
    tx.commit().await?;
    if aggregate {
        ensure!(
            rows.len() < limit as usize,
            "too many records; shorten the requested period"
        );
        let field = args["sum_field"].as_str();
        ensure!(
            field.is_none_or(|field| view.fields.contains(field)),
            "metric is outside the sharing scope"
        );
        let mut values = 0usize;
        let mut sum = 0.0f64;
        let mut evidence = Vec::new();
        let include_evidence = view.metadata && args["include_evidence"] == true;
        for row in &rows {
            if let Some(field) = field {
                let payload: Value = row.get(3);
                if let Some(value) = payload[field].as_f64() {
                    sum += value;
                    values += 1;
                }
            }
            if include_evidence && evidence.len() < 100 {
                evidence.push(json!({"id":row.get::<_,String>(0),"revision":row.get::<_,i64>(2)}));
            }
        }
        ensure!(sum.is_finite(), "shared aggregate overflow");
        return Ok(
            json!({"count":rows.len(),"sum":(values>0).then_some(sum),"values":values,"evidence":evidence}),
        );
    }
    ensure!(
        !export || rows.len() < limit as usize,
        "shared export exceeds 1000 rows; shorten the requested period"
    );
    let records: Vec<_> = rows
        .iter()
        .take((limit - 1) as usize)
        .map(|row| {
            let payload: Value = row.get(3);
            if view.metadata {
                json!({"payload":payload,"id":row.get::<_,String>(0),
            "occurred_at":row.get::<_,DateTime<Utc>>(1),"revision":row.get::<_,i64>(2)})
            } else {
                json!({"payload":payload})
            }
        })
        .collect();
    Ok(json!({"domain_id":domain,"records":records,"truncated":rows.len()>=limit as usize,
        "sharing_policy_version":policy_version}))
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires disposable TimescaleDB in TIMETABLE_TEST_DATABASE_URL"]
async fn shared_reads_use_one_policy_and_record_snapshot() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let observer = pool.get().await?;
    observer.batch_execute(
        "INSERT INTO watch_tower.subject(id,timezone) VALUES('shared-subject','UTC');
         INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
           VALUES('shared-read','shared-subject','recipient','shared-domain.read',1,'fixture');
         INSERT INTO watch_tower.timetable_record_type(domain_id,id,record_schema,retention)
           VALUES('shared-domain','reading','{}','1 day');
         INSERT INTO watch_tower.record(subject_id,domain_id,record_type,occurred_at,payload)
           VALUES('shared-subject','shared-domain','reading',now()-interval '1 minute','{\"minutes\":10}');
         INSERT INTO watch_tower.data_sharing_policy(subject_id,domain_id,client_id,policy)
           VALUES('shared-subject','shared-domain','recipient',
             '{\"reading\":{\"max_age_days\":1,\"fields\":[\"minutes\"]}}');",
    ).await?;
    let mut writer = pool.get().await?;
    let blocker = writer.transaction().await?;
    let pid: i32 = blocker.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    blocker.batch_execute("LOCK TABLE watch_tower.record IN ACCESS EXCLUSIVE MODE").await?;
    let args = json!({"domain_id":"shared-domain","record_type":"reading"});
    let query = {
        let pool = pool.clone();
        let args = args.clone();
        tokio::spawn(async move {
            read(&pool,"shared-subject","recipient","read_shared_records",&args,&Default::default()).await
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            let waiting: bool = observer.query_one(
                "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE datname=current_database()
                   AND $1=ANY(pg_blocking_pids(pid)))", &[&pid],
            ).await?.get(0);
            if waiting { return Ok::<_, tokio_postgres::Error>(()); }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }).await??;
    blocker.batch_execute(
        "UPDATE watch_tower.record SET payload='{\"minutes\":20}';
         UPDATE watch_tower.data_sharing_policy
         SET policy='{\"reading\":{\"max_age_days\":1,\"fields\":[]}}';",
    ).await?;
    blocker.commit().await?;
    assert_eq!(query.await??["records"], json!([{"payload":{"minutes":10}}]));
    let fresh = read(&pool,"shared-subject","recipient","read_shared_records",&args,&Default::default()).await?;
    assert_eq!(fresh["records"], json!([{"payload":{}}]));
    observer.execute("UPDATE watch_tower.consent_grant SET revoked_at=now() WHERE grant_id='shared-read'", &[]).await?;
    let error = read(&pool,"shared-subject","recipient","read_shared_records",&args,&Default::default()).await
        .expect_err("a sharing policy cannot grant access after read consent is revoked");
    assert_eq!(error.to_string(), "shared record read consent is unavailable");
    Ok(())
}

#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
enum CopyRequest {
    Register {
        subject_id: String,
        domain_id: String,
        record_id: String,
        recipient: String,
        copy_id: String,
        sharing_policy_version: Option<i64>,
    },
    List {
        recipient: String,
    },
    Delivered {
        recipient: String,
        copy_id: String,
    },
    Confirmed {
        recipient: String,
        copy_id: String,
    },
    Revoke {
        recipient: String,
        copy_id: String,
    },
}

pub(crate) async fn track_copy(database_url: &str, input: &[u8]) -> Result<Value> {
    let request: CopyRequest = serde_json::from_slice(input)?;
    let pool = crate::store::connect(database_url).await?;
    let mut db = pool.get().await?;
    let result = match request {
        CopyRequest::Register {
            subject_id,
            domain_id,
            record_id,
            recipient,
            copy_id,
            sharing_policy_version,
        } => {
            ensure!(
                [&subject_id, &domain_id, &record_id, &recipient, &copy_id]
                    .iter()
                    .all(|s| identifier(s)),
                "invalid copy identifier"
            );
            let tx = db.transaction().await?;
            ensure!(crate::store::lock_active_subject(&*tx, &subject_id).await?, "subject is unavailable");
            lock_policy(&tx, &subject_id, &domain_id, &recipient, false).await?;
            let row=tx.query_opt(
                "WITH target AS MATERIALIZED (
                    SELECT r.subject_id,r.domain_id,r.id,r.record_type,r.occurred_at FROM watch_tower.record r
                      JOIN watch_tower.retained_record visible USING(subject_id,domain_id,id)
                    WHERE (r.subject_id,r.domain_id,r.id)=($1,$2,$3) FOR UPDATE OF r),
                 grants AS (SELECT consent.grant_id FROM watch_tower.domain_grant($1,$4,$2,'records.read') selected
                     JOIN watch_tower.consent_grant consent USING(grant_id) WHERE selected.active AND watch_tower.consent_is_active(consent)
                     FOR SHARE OF consent)
                 INSERT INTO watch_tower.external_copy AS copy
                    (subject_id,domain_id,record_id,record_hash,grant_id,recipient,copy_id,sharing_policy_version)
                 SELECT t.subject_id,t.domain_id,t.id,watch_tower.record_scope_hash(t.subject_id,t.domain_id,t.id),
                        grants.grant_id,$4,$5,p.policy_version
                 FROM target t CROSS JOIN grants
                 LEFT JOIN watch_tower.data_sharing_policy p
                   ON (p.subject_id,p.domain_id,p.client_id)=(t.subject_id,t.domain_id,$4)
                 WHERE p.policy_version IS NOT DISTINCT FROM $6::bigint
                   AND (p.policy_version IS NULL OR watch_tower.shared_record_age_allows(
                       t.occurred_at,(p.policy->t.record_type->>'max_age_days')::integer))
                 ON CONFLICT(recipient,copy_id) DO UPDATE SET copy_id=excluded.copy_id
                 WHERE copy.record_hash=excluded.record_hash AND copy.grant_id=excluded.grant_id
                   AND copy.sharing_policy_version IS NOT DISTINCT FROM excluded.sharing_policy_version
                   AND copy.revoked_at IS NULL RETURNING copy_id",
                &[&subject_id,&domain_id,&record_id,&recipient,&copy_id,&sharing_policy_version]).await?;
            ensure!(
                row.is_some(),
                "record or recipient is unavailable, sharing policy changed, or copy identifier is already in use"
            );
            tx.commit().await?;
            json!({"status":"registered","copy_id":copy_id})
        }
        CopyRequest::List { recipient } => {
            ensure!(identifier(&recipient), "invalid recipient");
            db.execute("UPDATE watch_tower.external_copy copy SET revoked_at=now(),subject_id=NULL,record_id=NULL,grant_id=NULL
                WHERE recipient=$1 AND revoked_at IS NULL AND (NOT EXISTS (
                    SELECT FROM watch_tower.retained_record r
                    LEFT JOIN watch_tower.data_sharing_policy p
                      ON (p.subject_id,p.domain_id,p.client_id)=(r.subject_id,r.domain_id,copy.recipient)
                    WHERE (r.subject_id,r.domain_id,r.id)=(copy.subject_id,copy.domain_id,copy.record_id)
                      AND p.policy_version IS NOT DISTINCT FROM copy.sharing_policy_version
                      AND (p.policy_version IS NULL OR watch_tower.shared_record_age_allows(
                          r.occurred_at,(p.policy->r.record_type->>'max_age_days')::integer)))
                  OR NOT EXISTS (SELECT FROM watch_tower.domain_grant(copy.subject_id,copy.recipient,copy.domain_id,'records.read') current_grant
                    WHERE active AND current_grant.grant_id=copy.grant_id))",
                &[&recipient]).await?;
            let rows=db.query("SELECT copy_id,revoked_at,delivered_at FROM watch_tower.external_copy
                  WHERE recipient=$1 AND revoked_at IS NOT NULL AND confirmed_at IS NULL ORDER BY delivered_at NULLS FIRST,revoked_at,copy_id LIMIT 100",
                &[&recipient]).await?;
            json!({"pending":rows.iter().map(|row|json!({"copy_id":row.get::<_,String>(0),
                "revoked_at":row.get::<_,DateTime<Utc>>(1),"delivered_at":row.get::<_,Option<DateTime<Utc>>>(2)})).collect::<Vec<_>>()})
        }
        CopyRequest::Delivered { recipient, copy_id } => {
            transition(&db, &recipient, &copy_id, "delivered").await?
        }
        CopyRequest::Confirmed { recipient, copy_id } => {
            transition(&db, &recipient, &copy_id, "confirmed").await?
        }
        CopyRequest::Revoke { recipient, copy_id } => {
            transition(&db, &recipient, &copy_id, "revoked").await?
        }
    };
    Ok(result)
}

async fn transition(
    db: &deadpool_postgres::Client,
    recipient: &str,
    copy: &str,
    status: &str,
) -> Result<Value> {
    ensure!(
        identifier(recipient) && identifier(copy),
        "invalid recipient or copy"
    );
    let sql=match status {
        "delivered"=>"UPDATE watch_tower.external_copy SET delivered_at=coalesce(delivered_at,now())
            WHERE (recipient,copy_id)=($1,$2) AND revoked_at IS NOT NULL",
        "confirmed"=>"UPDATE watch_tower.external_copy SET confirmed_at=coalesce(confirmed_at,now())
            WHERE (recipient,copy_id)=($1,$2) AND delivered_at IS NOT NULL",
        _=>"UPDATE watch_tower.external_copy SET revoked_at=coalesce(revoked_at,now()),subject_id=NULL,record_id=NULL,grant_id=NULL
            WHERE (recipient,copy_id)=($1,$2)",
    };
    ensure!(
        db.execute(sql, &[&recipient, &copy]).await? == 1,
        "copy or transition is unavailable"
    );
    Ok(json!({"status":status,"copy_id":copy}))
}
