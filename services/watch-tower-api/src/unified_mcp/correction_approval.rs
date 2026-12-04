use anyhow::{ensure, Context, Result};
use serde_json::{json, Value};
use tokio_postgres::{Row, Transaction};
use watch_tower_core::policy::{ConsentGrant, ExternalIdentity};

use super::{data_management::required, tool_policy::Access};
use crate::{auth::Principal, store, timetable::domain_records};

pub(super) fn reviewer(principal: &Principal) -> bool {
    principal.identity.is_some()
        && std::env::var("WATCH_TOWER_RECORD_APPROVAL_CLIENT_IDS").is_ok_and(|clients| {
            clients
                .split(',')
                .map(str::trim)
                .any(|client| !client.is_empty() && client == principal.client_id)
        })
}

pub(super) fn tools() -> Vec<Value> {
    let existing = crate::ingest::write_tool("record").expect("record tool is registered");
    let mut proposal = existing["inputSchema"].clone();
    proposal["properties"]["operation"] = json!({"enum":["update_record"]});
    for irrelevant in ["plan_id", "source_identity"] {
        proposal["properties"]
            .as_object_mut()
            .expect("record tool properties")
            .remove(irrelevant);
    }
    proposal["required"] = json!([
        "domain_id",
        "record_type",
        "operation",
        "id",
        "request_key",
        "expected_revision"
    ]);
    vec![
        json!({"name":"propose_record_correction",
            "description":"Propose a correction to an approval-protected record. Returns pendingApproval and an ID for review.",
            "inputSchema":proposal}),
        json!({"name":"get_record_correction_proposal",
            "description":"Get a correction proposal's status and authorized review preview.",
            "annotations":{"readOnlyHint":true},
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"proposal_id":{"type":"string","format":"uuid"}},
                "required":["domain_id","proposal_id"],"additionalProperties":false}}),
        json!({"name":"decide_record_correction",
            "description":"From an authorized review client, approve the exact proposed correction or reject it after user review.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"proposal_id":{"type":"string","format":"uuid"},
                "decision":{"enum":["approve","reject"]}},
                "required":["domain_id","proposal_id","decision"],"additionalProperties":false}}),
    ]
}

pub(super) async fn propose(
    access: &Access<'_>,
    args: &Value,
    grant: &ConsentGrant,
) -> Result<Value> {
    let subject = access
        .subject
        .context("record correction requires a linked identity")?;
    let identity = access
        .principal
        .identity
        .as_ref()
        .context("record correction requires an identity")?;
    let domain = required(args, "domain_id")?;
    let kind = required(args, "record_type")?;
    let record = required(args, "id")?;
    let key = required(args, "request_key")?;
    let revision = expected_revision(args)?;
    ensure!(
        args["operation"] == "update_record",
        "only corrections may be proposed"
    );
    ensure!(
        args.get("source_identity").is_none() && args.get("plan_id").is_none(),
        "a correction cannot set a source identity or plan"
    );
    let mut db = access.pool.get().await?;
    let tx = db.transaction().await?;
    let prior = tx.query_opt(
        "SELECT id::text,status,request,applied_revision FROM watch_tower.record_correction_proposal
         WHERE (subject_id,domain_id,issuer,client_id,identity_subject,request_key)=($1,$2,$3,$4,$5,$6)",
        &[&subject,&domain,&identity.issuer,&identity.client_id,&identity.subject,&key],
    ).await?;
    if let Some(row) = prior {
        ensure!(
            row.get::<_, Value>(2) == *args,
            "request key already used for a different correction"
        );
        return Ok(result(row.get(0), row.get(1), row.get(3)));
    }
    ensure!(store::lock_active_subject(&*tx, subject).await?, "subject is unavailable");
    crate::timetable::goal_followups::lock_domain(&tx,subject,domain).await?;
    let bindings = active_identity(&tx,subject,identity).await?
        .context("proposer identity no longer linked")?;
    store::lock_domain_consent(&tx,subject,&identity.client_id,domain,"records.write",Some(&grant.grant_id)).await?;
    if args.get("restore_attachments_from").is_some() {
        store::lock_domain_consent(&tx,subject,&identity.client_id,domain,"records.read",None).await?;
    }
    ensure!(
        store::lock_record_source_access(&tx, subject, domain, record).await?,
        "record is unavailable"
    );
    let preview = domain_records::write_in(&tx,subject,&access.principal.actor_id,args,&bindings,None,
        domain_records::WritePurpose::PreviewCorrection).await?;
    let row = tx.query_opt(
        "INSERT INTO watch_tower.record_correction_proposal AS p
            (subject_id,domain_id,record_id,record_type,request_key,proposed_by,issuer,client_id,identity_subject,write_grant_id,request,preview)
         SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$13 FROM watch_tower.retained_record r
         JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
         WHERE (r.subject_id,r.domain_id,r.id,r.record_type,r.revision)=($1,$2,$3,$4,$12)
           AND r.deleted_at IS NULL AND t.correction_requires_approval
         ON CONFLICT (subject_id,domain_id,issuer,client_id,identity_subject,request_key)
           DO UPDATE SET request=p.request WHERE p.request=excluded.request
         RETURNING id::text,status,applied_revision",
        &[&subject,&domain,&record,&kind,&key,&access.principal.actor_id,&identity.issuer,
            &identity.client_id,&identity.subject,&grant.grant_id,&args,&revision,&preview],
    ).await?.context("record unavailable, revision changed, approval disabled, or request key conflicts")?;
    let response = result(row.get(0), row.get(1), row.get(2));
    tx.commit().await?;
    Ok(response)
}

pub(super) async fn get(access: &Access<'_>, args: &Value) -> Result<Value> {
    let mut db = access.pool.get().await?;
    let tx = db.transaction().await?;
    let (subject, domain, id) = proposal_scope(access, args)?;
    let row = load(&tx, subject, domain, id, false).await?;
    let author = author(&row);
    ensure!(
        access.principal.identity.as_ref() == Some(&author) || reviewer(access.principal),
        "correction proposal is unavailable"
    );
    let mut response = result(id, row.get("status"), row.get("applied_revision"));
    response["requested_by"] = json!(row.get::<_, &str>("proposed_by"));
    response["decided_by"] = json!(row.get::<_, Option<&str>>("decided_by"));
    response["decided_client_id"] = json!(row.get::<_, Option<&str>>("decided_client_id"));
    response["decided_at"] =
        json!(row.get::<_, Option<chrono::DateTime<chrono::Utc>>>("decided_at"));
    if row.get::<_, &str>("status") == "pendingApproval" {
        let request: Value = row.get("request");
        if let Some(mut before) = current(&tx, subject, domain, &request).await? {
            if let Some(revision) = request["restore_attachments_from"].as_i64() {
                let identity = access.principal.identity.as_ref().context("review requires a linked identity")?;
                let bindings = active_identity(&tx, subject, identity).await?.context("identity no longer linked")?;
                store::lock_domain_consent(&tx, subject, &access.principal.client_id, domain, "records.read", None).await?;
                let record = required(&request, "id")?;
                crate::record_files::restore_ids(&tx, subject, domain, record, revision, &bindings).await?;
                before["attachment_ids"] = json!(crate::record_files::restore_ids(
                    &tx, subject, domain, record, expected_revision(&request)?, &bindings,
                ).await?);
            }
            response["before"] = before;
            response["requested_change"] = request;
            response["preview"] = row.get("preview");
        } else {
            response["status"] = json!("stale");
        }
    }
    tx.commit().await?;
    Ok(response)
}

pub(super) async fn decide(access: &Access<'_>, args: &Value) -> Result<Value> {
    let (subject, domain, id) = proposal_scope(access, args)?;
    let decision = required(args, "decision")?;
    ensure!(
        matches!(decision, "approve" | "reject"),
        "invalid correction decision"
    );
    let mut db = access.pool.get().await?;
    let tx = db.transaction().await?;
    ensure!(
        store::lock_active_subject(&*tx, subject).await?,
        "subject is unavailable"
    );
    crate::timetable::goal_followups::lock_domain(&tx, subject, domain).await?;
    let row = load(&tx, subject, domain, id, true).await?;
    let author = author(&row);
    ensure!(
        author.client_id != access.principal.client_id,
        "use a distinct authorized review client"
    );
    let status: &str = row.get("status");
    if status != "pendingApproval" {
        return Ok(result(id, status, row.get("applied_revision")));
    }
    let request: Value = row.get("request");
    let mut revision = None;
    let status = if decision == "reject" {
        "rejected"
    } else if current(&tx, subject, domain, &request).await?.is_none() {
        "stale"
    } else {
        let reviewer_identity = access
            .principal
            .identity
            .as_ref()
            .context("review requires a linked identity")?;
        ensure!(
            active_identity(&tx, subject, reviewer_identity)
                .await?
                .is_some(),
            "reviewer identity no longer linked"
        );
        ensure!(
            access
                .authenticator
                .has_current_write_relationship(access.principal, subject, domain)
                .await?,
            "reviewer no longer has write access"
        );
        store::lock_domain_consent(
            &tx,
            subject,
            &access.principal.client_id,
            domain,
            "records.read",
            None,
        )
        .await?;
        let proposer = Principal {
            actor_id: row.get("proposed_by"),
            client_id: author.client_id.clone(),
            identity: Some(author.clone()),
            can_write: true,
            scopes: Vec::new(),
            enforce_oauth_scopes: false,
        };
        let grant: &str = row.get("write_grant_id");
        let bindings = active_identity(&tx, subject, &author)
            .await?
            .context("proposer identity no longer linked")?;
        ensure!(
            access
                .authenticator
                .has_current_write_relationship(&proposer, subject, domain)
                .await?,
            "proposer no longer has write access"
        );
        store::lock_domain_consent(
            &tx,
            subject,
            &author.client_id,
            domain,
            "records.write",
            Some(grant),
        )
        .await?;
        let reviewed: Value = row.get("preview");
        if let Some(revision) = request["restore_attachments_from"].as_i64() {
            ensure!(access.authenticator.has_resource_relationship(&proposer,subject,domain,"read").await?,
                "proposer no longer has read access");
            store::lock_domain_consent(&tx,subject,&author.client_id,domain,"records.read",None).await?;
            let reviewer_bindings = active_identity(&tx,subject,reviewer_identity).await?
                .context("reviewer identity no longer linked")?;
            crate::record_files::restore_ids(
                &tx, subject, domain, required(&request, "id")?, revision, &reviewer_bindings,
            ).await?;
        }
        match domain_records::write_in(
            &tx,
            subject,
            &access.principal.actor_id,
            &request,
            &bindings,
            None,
            domain_records::WritePurpose::ApplyCorrection(&reviewed),
        )
        .await {
            Ok(applied) => {
                revision = applied["revision"].as_i64();
                ensure!(revision.is_some(), "missing applied record revision");
                "applied"
            }
            Err(error) if error.is::<domain_records::CorrectionPreviewChanged>() => "stale",
            Err(error) => return Err(error),
        }
    };
    tx.execute(
        "UPDATE watch_tower.record_correction_proposal SET status=$2,decided_at=clock_timestamp(),
            decided_by=$3,applied_revision=$4,decided_client_id=$5 WHERE id=$1::text::uuid",
        &[
            &id,
            &status,
            &access.principal.actor_id,
            &revision,
            &access.principal.client_id,
        ],
    )
    .await?;
    tx.commit().await?;
    Ok(result(id, status, revision))
}

async fn active_identity(
    tx: &Transaction<'_>,
    subject: &str,
    identity: &ExternalIdentity,
) -> Result<Option<store::AccountBindings>> {
    let row = tx.query_opt(
        "SELECT watch_tower.identity_account_bindings(subject_id,issuer,client_id,external_subject)
         FROM watch_tower.identity_link WHERE (subject_id,issuer,client_id,external_subject)=($1,$2,$3,$4)
            AND revoked_at IS NULL FOR SHARE",
        &[&subject,&identity.issuer,&identity.client_id,&identity.subject],
    ).await?;
    row.map(|row| serde_json::from_value(row.get(0)).map_err(Into::into))
        .transpose()
}

async fn current(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    args: &Value,
) -> Result<Option<Value>> {
    let id = required(args, "id")?;
    let kind = required(args, "record_type")?;
    if !store::lock_record_source_access(tx, subject, domain, id).await? {
        return Ok(None);
    }
    let revision = expected_revision(args)?;
    Ok(tx.query_opt(
        "SELECT jsonb_build_object('id',r.id,'revision',r.revision,'payload',r.payload,'occurred_at',r.occurred_at,
            'started_at',r.started_at,'ended_at',r.ended_at,'items',coalesce((
                SELECT h.snapshot->'items' FROM watch_tower.record_revision h
                WHERE (h.subject_id,h.domain_id,h.record_id,h.revision)=(r.subject_id,r.domain_id,r.id,r.revision)
            ),'[]'::jsonb))
         FROM watch_tower.retained_record r WHERE (r.subject_id,r.domain_id,r.id,r.record_type,r.revision)=($1,$2,$3,$4,$5)
             AND r.deleted_at IS NULL",
        &[&subject,&domain,&id,&kind,&revision],
    ).await?.map(|row| row.get(0)))
}

async fn load(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    id: &str,
    lock: bool,
) -> Result<Row> {
    let sql = format!("SELECT p.* FROM watch_tower.record_correction_proposal p
        JOIN watch_tower.retained_record r ON (r.subject_id,r.domain_id,r.id)=(p.subject_id,p.domain_id,p.record_id)
        WHERE (p.subject_id,p.domain_id,p.id)=($1,$2,$3::text::uuid) {}", if lock {"FOR UPDATE OF p"} else {""});
    tx.query_opt(&sql, &[&subject, &domain, &id])
        .await?
        .context("correction proposal is unavailable")
}

fn author(row: &Row) -> ExternalIdentity {
    ExternalIdentity {
        issuer: row.get("issuer"),
        client_id: row.get("client_id"),
        subject: row.get("identity_subject"),
    }
}

fn proposal_scope<'a>(
    access: &'a Access<'_>,
    args: &'a Value,
) -> Result<(&'a str, &'a str, &'a str)> {
    Ok((
        access
            .subject
            .context("correction requires a linked identity")?,
        required(args, "domain_id")?,
        required(args, "proposal_id")?,
    ))
}

fn expected_revision(args: &Value) -> Result<i64> {
    args["expected_revision"]
        .as_i64()
        .filter(|revision| *revision > 0)
        .context("expected_revision must be positive")
}

fn result(id: &str, status: &str, revision: Option<i64>) -> Value {
    json!({"proposal_id":id,"status":status,"applied_revision":revision})
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
async fn registered_types_sources_and_correction_lifecycle() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = store::connect(fixture.url()).await?;
    let db = pool.get().await?;
    db.batch_execute(
        "INSERT INTO watch_tower.subject(id,timezone) VALUES ('subject','UTC'),('other','UTC');
         INSERT INTO watch_tower.identity_link(issuer,client_id,external_subject,subject_id)
           VALUES ('https://example.test','agent','operator','subject'),
                  ('https://example.test','review-ui','operator','subject');
         INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
           VALUES ('agent-write','subject','agent','records.write',1,'fixture'),
                  ('agent-read','subject','agent','records.read',1,'fixture'),
                  ('review-read','subject','review-ui','records.read',1,'fixture');
         INSERT INTO watch_tower.ingest_source(token_hash,subject_id,domain_id,source_id,allowed_kinds)
           VALUES ('\\x01','subject','notes','collector-a',ARRAY['note.event']),
                  ('\\x02','subject','notes','collector-b',ARRAY['note.event']),
                  ('\\x03','other','notes','other-source',ARRAY['note.event']);",
    ).await?;
    let record_type = crate::ingest::register_record_type(
        &pool,
        &json!({
            "domain_id":"notes","kind":"note","unit":"entry","retention_seconds":604800,
            "schema":{"type":"object","required":["body"],"properties":{"body":{"type":"string"}}},
            "correction_requires_approval":true
        }),
    )
    .await?;
    assert_eq!(record_type["correction_requires_approval"], true);
    let detail = super::data_management::describe_type(
        &pool,
        &json!({
            "domain_id":"notes","storage":"record","type_id":"note"
        }),
    )
    .await?;
    assert_eq!(
        detail["write_contract"]["correction_tool"],
        "propose_record_correction"
    );

    db.batch_execute(
        "INSERT INTO watch_tower.ingest_type(domain_id,kind,schema_version,schema,unit,retention)
           VALUES ('notes','note.event',1,'{\"type\":\"object\"}','entry',interval '1 day'),
                  ('notes','note.event',2,'{\"type\":\"object\"}','entry',interval '1 day');
         INSERT INTO watch_tower.ingest_event(subject_id,domain_id,kind,schema_version,source_id,event_key,occurred_at,payload)
           VALUES ('subject','notes','note.event',2,'collector-a','committed',now(),'{}');
         INSERT INTO watch_tower.ingest_event_key(subject_id,domain_id,kind,source_id,event_key,schema_version,occurred_at,payload_hash,persisted,storage_failed_at)
           VALUES ('subject','notes','note.event','collector-b','failed',2,now(),'\\x05',false,now());",
    ).await?;
    let detail = super::data_management::describe_type(
        &pool,
        &json!({
            "domain_id":"notes","storage":"event","type_id":"note.event"
        }),
    )
    .await?;
    assert_eq!(detail["schema_version"], 2);
    let overview =
        super::data_management::source_overview(&pool, "subject", &json!({"domain_id":"notes"}))
            .await?;
    let sources = overview["items"]
        .as_array()
        .context("source overview items")?;
    assert_eq!(sources.len(), 2);
    assert_eq!(sources[0]["types"][0]["active_source_count"], 2);
    assert!(sources[0]["types"][0]["last_stored_at"].is_string());
    assert!(sources[1]["types"][0]["last_stored_at"].is_null());
    assert!(sources[1]["types"][0]["last_event_storage_failure_at"].is_string());

    let mock = axum::Router::new().route(
        "/stores/fixture/check",
        axum::routing::post(|| async { axum::Json(json!({"allowed":true})) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let auth = crate::auth::Authenticator::from_env("read".into(), "control".into(), true)?
        .with_test_openfga(format!("http://{}", listener.local_addr()?));
    let server = tokio::spawn(async move { axum::serve(listener, mock).await });
    let principal = |client: &str| Principal {
        actor_id: format!("actor:{client}"),
        client_id: client.into(),
        can_write: true,
        identity: Some(ExternalIdentity {
            issuer: "https://example.test".into(),
            client_id: client.into(),
            subject: "operator".into(),
        }),
        scopes: Vec::new(),
        enforce_oauth_scopes: false,
    };
    let proposer = principal("agent");
    let approver = principal("review-ui");
    let agent = Access {
        authenticator: &auth,
        pool: &pool,
        principal: &proposer,
        subject: Some("subject"),
    };
    let review = Access {
        authenticator: &auth,
        pool: &pool,
        principal: &approver,
        subject: Some("subject"),
    };
    let (grant, _) =
        store::current_domain_consent(&pool, "subject", "agent", "notes", "records.write")
            .await?
            .context("fixture write consent")?;
    let now = chrono::Utc::now().to_rfc3339();
    let record = domain_records::write(&pool, "subject", "seed", &json!({
        "domain_id":"notes","record_type":"note","operation":"create_record","request_key":"create",
        "occurred_at":now,"payload":{"body":"old"}
    }), &Default::default(), None).await?;
    let mut correction = json!({
        "domain_id":"notes","record_type":"note","operation":"update_record","request_key":"reject",
        "occurred_at":now,"expected_revision":1,"id":record["id"],"payload":{"body":"new"}
    });
    assert!(domain_records::write(
        &pool,
        "subject",
        "agent",
        &correction,
        &Default::default(),
        None
    )
    .await
    .unwrap_err()
    .to_string()
    .contains("requires a correction proposal"));
    let mut invalid = correction.clone();
    invalid["request_key"] = json!("invalid-correction");
    invalid["payload"] = json!({"body":42});
    assert!(propose(&agent,&invalid,&grant).await.is_err());
    assert_eq!(db.query_one("SELECT count(*) FROM watch_tower.record_correction_proposal",&[]).await?
        .get::<_,i64>(0),0);
    let proposal = propose(&agent, &correction, &grant).await?;
    assert_eq!(proposal["status"], "pendingApproval");
    assert_eq!(propose(&agent, &correction, &grant).await?, proposal);
    let mut decision =
        json!({"domain_id":"notes","proposal_id":proposal["proposal_id"],"decision":"reject"});
    let preview = get(&agent, &decision).await?;
    assert_eq!(preview["before"]["payload"]["body"], "old");
    assert_eq!(preview["requested_change"]["payload"]["body"], "new");
    assert_eq!(preview["preview"]["payload"]["body"],"new");
    assert!(decide(&agent, &decision).await.is_err());
    assert_eq!(decide(&review, &decision).await?["status"], "rejected");

    correction["request_key"] = json!("changed-contract");
    let changed_contract = propose(&agent,&correction,&grant).await?;
    db.execute("UPDATE watch_tower.timetable_record_type SET retention=retention+interval '1 day'
        WHERE (domain_id,id)=('notes','note')",&[]).await?;
    assert_eq!(decide(&review,&json!({"domain_id":"notes","decision":"approve",
        "proposal_id":changed_contract["proposal_id"]})).await?["status"],"stale");
    correction["request_key"] = json!("approve");
    let accepted = propose(&agent, &correction, &grant).await?;
    correction["request_key"] = json!("stale");
    let competing = propose(&agent, &correction, &grant).await?;
    decision["decision"] = json!("approve");
    decision["proposal_id"] = accepted["proposal_id"].clone();
    let applied = decide(&review, &decision).await?;
    assert_eq!(applied["applied_revision"], 2);
    assert_eq!(decide(&review, &decision).await?, applied);
    decision["proposal_id"] = competing["proposal_id"].clone();
    assert_eq!(decide(&review, &decision).await?["status"], "stale");

    let original = "a".repeat(48);
    let record_id = required(&record, "id")?;
    db.execute("INSERT INTO watch_tower.record_file
        (id,subject_id,domain_id,record_type,uploader,request_key,filename,media_type,byte_count,sha256,
         committed_offset,ready_at,record_id)
        VALUES ($1,'subject','notes','note','actor:agent','proof','proof.pdf','application/pdf',1,repeat('e',64),1,now(),$2)",
        &[&original,&record_id]).await?;
    db.execute("INSERT INTO watch_tower.record_revision_file (subject_id,domain_id,record_id,revision,file_id)
        VALUES ('subject','notes',$1,1,$2)", &[&record_id,&original]).await?;
    let restore = json!({"domain_id":"notes","record_type":"note","operation":"update_record",
        "request_key":"restore","id":record_id,"expected_revision":2,"restore_attachments_from":1});
    assert!(domain_records::write(&pool,"subject","actor:agent",&restore,&Default::default(),None).await.is_err());
    let proposal = propose(&agent,&restore,&grant).await?;
    decision["proposal_id"] = proposal["proposal_id"].clone();
    let preview = get(&agent,&decision).await?;
    assert_eq!(preview["before"]["attachment_ids"],json!([]));
    assert_eq!(preview["preview"]["attachment_ids"],json!([original]));
    assert_eq!(preview["preview"]["payload"]["body"],"new");
    assert_eq!(decide(&review,&decision).await?["applied_revision"],3);
    let files = crate::record_files::list(&**db,"subject","notes",record_id,3).await?;
    assert_eq!(files[0]["id"],original);

    correction["request_key"] = json!("revoke");
    correction["expected_revision"] = json!(3);
    let revoked = propose(&agent, &correction, &grant).await?;
    decision["proposal_id"] = revoked["proposal_id"].clone();
    db.execute(
        "UPDATE watch_tower.consent_grant SET revoked_at=now() WHERE grant_id='agent-write'",
        &[],
    )
    .await?;
    assert!(decide(&review, &decision).await.is_err());
    let row = db
        .query_one(
            "SELECT revision,payload FROM watch_tower.record WHERE id=$1",
            &[&record["id"].as_str()],
        )
        .await?;
    assert_eq!(row.get::<_, i64>(0), 3);
    assert_eq!(row.get::<_, Value>(1)["body"], "new");
    server.abort();
    Ok(())
}
