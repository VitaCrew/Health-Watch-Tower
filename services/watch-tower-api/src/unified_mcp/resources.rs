use super::{Access, Policy, URL_SAFE_NO_PAD};
use anyhow::{ensure, Context, Result};
use base64::Engine;
use serde_json::{json, Value};

const RECORD: &str = "watchtower://record/";
const CONTRACT: &str = "watchtower://contract/";

pub(super) fn attachment_tool() -> Value {
    json!({"name":"get_record_attachments","description":"List files for a retained record revision. Supply restore_attachments_from to compare its files with an earlier revision before restoring.",
        "annotations":{"readOnlyHint":true},
        "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"record_id":{"type":"string"},
                "revision":{"type":"integer","minimum":1},"restore_attachments_from":{"type":"integer","minimum":1}},
            "required":["domain_id","record_id","revision"],"additionalProperties":false}})
}

pub(super) async fn attachments(
    access: &Access<'_>, bindings: &crate::store::AccountBindings, args: &Value,
) -> Result<Value> {
    let domain = args["domain_id"].as_str().context("domain_id is required")?;
    let record = args["record_id"].as_str().context("record_id is required")?;
    let revision = args["revision"].as_i64().context("revision is required")?;
    let mut result = json!({"record_id":record,"revision":revision,
        "attachments":revision_attachments(access,bindings,domain,record,revision).await?});
    if let Some(from) = args.get("restore_attachments_from") {
        let from = from.as_i64().filter(|from| *from > 0 && *from < revision)
            .context("restore requires an earlier record revision")?;
        result["restore_preview"] = json!({"from_revision":from,"expected_revision":revision,
            "attachments":revision_attachments(access,bindings,domain,record,from).await?});
    }
    Ok(result)
}

async fn revision_attachments(
    access: &Access<'_>, bindings: &crate::store::AccountBindings, domain: &str, record: &str, revision: i64,
) -> Result<Value> {
    let uri = format!("{RECORD}{}/{}/{revision}", URL_SAFE_NO_PAD.encode(domain), URL_SAFE_NO_PAD.encode(record));
    let result = read(access, bindings, parse(&uri)?).await?.context("record revision is unavailable")?;
    let record: Value = serde_json::from_str(result["contents"][0]["text"].as_str().context("record revision is unavailable")?)?;
    Ok(record.get("attachments").cloned().unwrap_or_else(||json!([])))
}

pub(super) async fn restore_attachments(
    access: &Access<'_>,
    bindings: &crate::store::AccountBindings,
    args: &Value,
    grant: &watch_tower_core::policy::ConsentGrant,
) -> Result<Value> {
    use crate::{store, timetable::domain_records};

    let subject = access.subject.context("attachment restore requires a linked user")?;
    let domain = domain_records::field(args, "domain_id")?;
    let record = domain_records::field(args, "id")?;
    let client = &access.principal.client_id;
    let mut db = access.pool.get().await?;
    let tx = db.transaction().await?;
    ensure!(store::lock_active_subject(&*tx, subject).await?, "subject is unavailable");
    crate::timetable::goal_followups::lock_domain(&tx, subject, domain).await?;
    store::lock_domain_consent(&tx, subject, client, domain, "records.write", Some(&grant.grant_id)).await?;
    store::lock_domain_consent(&tx, subject, client, domain, "records.read", None).await?;
    ensure!(store::lock_record_source_access(&tx, subject, domain, record).await?, "record is unavailable");
    let result = domain_records::write_in(
        &tx, subject, &access.principal.actor_id, args, bindings, None, domain_records::WritePurpose::Direct,
    ).await.map_err(domain_records::response_policy_error)?;
    tx.commit().await?;
    Ok(result)
}

pub(super) fn templates() -> Value {
    json!({"resourceTemplates":[{
        "uriTemplate":"watchtower://record/{domain}/{record}/{revision}",
        "name":"record-revision","mimeType":"application/json",
        "description":"Retained Watch Tower record revision. Domain and record path segments are UTF-8 encoded as unpadded base64url."
    },{
        "uriTemplate":"watchtower://contract/{domain}/{storage}/{type}/{version}",
        "name":"data-contract","mimeType":"application/json",
        "description":"Registered schema version for event, record, or series. Domain and type path segments use unpadded base64url."
    }]})
}

pub(super) fn content(name: &str, args: &Value, value: &Value) -> Vec<Value> {
    let mut entries = vec![json!({"type":"text","text":value.to_string()})];
    if name == "describe_data_type" {
        if let (Some(domain), Some(storage), Some(kind)) = (
            args["domain_id"].as_str(),
            args["storage"].as_str(),
            args["type_id"].as_str(),
        ) {
            let field = if storage == "event" {
                "schema_version"
            } else {
                "contract_version"
            };
            if let Some(version) = value[field].as_i64() {
                let uri = format!(
                    "{CONTRACT}{}/{storage}/{}/{version}",
                    URL_SAFE_NO_PAD.encode(domain),
                    URL_SAFE_NO_PAD.encode(kind)
                );
                entries.push(json!({"type":"resource_link","uri":uri,"name":"data-contract","mimeType":"application/json"}));
            }
        }
    }
    entries
}

pub(super) struct ResourceUri<'a> {
    uri: &'a str,
    domain: String,
    id: String,
    version: i64,
    storage: Option<&'a str>,
}

pub(super) fn parse(uri: &str) -> Result<ResourceUri<'_>> {
    ensure!(uri.len() <= 600, "invalid resource URI");
    let suffix = uri
        .strip_prefix(RECORD)
        .or_else(|| uri.strip_prefix(CONTRACT))
        .context("invalid resource URI")?;
    let mut parts = suffix.split('/');
    let decode = |part: Option<&str>| -> Result<String> {
        let bytes = URL_SAFE_NO_PAD.decode(part.context("invalid record URI")?)?;
        let value = String::from_utf8(bytes)?;
        ensure!((1..=160).contains(&value.len()), "invalid record URI");
        Ok(value)
    };
    let domain = decode(parts.next())?;
    let storage = if uri.starts_with(CONTRACT) {
        let storage = parts.next().context("missing contract storage")?;
        ensure!(
            matches!(storage, "event" | "record" | "series"),
            "invalid contract storage"
        );
        Some(storage)
    } else {
        None
    };
    let id = decode(parts.next())?;
    let version: i64 = parts.next().context("invalid resource version")?.parse()?;
    ensure!(
        version > 0
            && parts.next().is_none()
            && (storage != Some("event") || version <= i64::from(i32::MAX)),
        "invalid resource version"
    );
    Ok(ResourceUri {
        uri,
        domain,
        id,
        version,
        storage,
    })
}

pub(super) async fn read(
    access: &Access<'_>,
    bindings: &crate::store::AccountBindings,
    target: ResourceUri<'_>,
) -> Result<Option<Value>> {
    let ResourceUri {
        uri,
        domain,
        id,
        version,
        storage,
    } = target;
    let Some(subject) = access.subject else {
        return Ok(None);
    };
    let (allowed, consent) = access.call(Policy::DomainRead, &domain).await?;
    let restricted =
        crate::sharing::restricted(access.pool, subject, &access.principal.client_id, &domain)
            .await?
            .is_some();
    let allowed = allowed && !restricted;
    let event = watch_tower_core::policy::AuditEvent {
        actor_id: access.principal.actor_id.clone(),
        subject_id: Some(subject.to_owned()),
        operation: "resources/read".into(),
        resource_id: if storage.is_some() {
            "data-contract"
        } else {
            "record-revision"
        }
        .into(),
        allowed,
        consent_version: consent.map(|grant| grant.version),
    };
    let audit = crate::store::begin_audit(access.pool, &event, &access.principal.client_id).await?;
    let result = async {
        if !allowed {
            return Ok(None);
        }
        if let Some(storage) = storage {
            let mut args = json!({"domain_id":domain,"storage":storage,"type_id":id});
            let field = if storage=="event" { "schema_version" } else { "contract_version" };
            args[field] = json!(version);
            return match super::data_management::describe_type(access.pool,&args).await {
                Ok(contract) => Ok(Some(json!({"contents":[{"uri":uri,"mimeType":"application/json","text":contract.to_string()}]}))),
                Err(error) if matches!(error.to_string().as_str(),"registered data type not found"|"contract version not found") => Ok(None),
                Err(error) => Err(error),
            };
        }
        let record = id;
        let revision = version;
        let db = access.pool.get().await?;
        let row = db.query_opt(
            "SELECT v.snapshot->'payload',v.snapshot->>'occurred_at',h.changed_at
               FROM watch_tower.retained_record r
               JOIN watch_tower.retained_record_revision v
                 ON (v.subject_id,v.domain_id,v.record_id)=(r.subject_id,r.domain_id,r.id)
               JOIN watch_tower.record_revision h
                 ON (h.subject_id,h.domain_id,h.record_id,h.revision)=(v.subject_id,v.domain_id,v.record_id,v.revision)
               JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
              WHERE (r.subject_id,r.domain_id,r.id,v.revision)=($1,$2,$3,$4)
                AND h.operation<>'deleted' AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL
                AND watch_tower.record_source_access_allowed(r.subject_id,r.domain_id,r.id,v.snapshot->'payload')
                AND (t.record_change_policy->>'owner_field' IS NULL OR
                    (coalesce(r.payload->>(t.record_change_policy->>'owner_field'),r.subject_id)
                       =coalesce($5::jsonb->>(t.record_change_policy->>'owner_binding_type'),r.subject_id)
                    AND coalesce((v.snapshot->'payload')->>(t.record_change_policy->>'owner_field'),r.subject_id)
                       =coalesce($5::jsonb->>(t.record_change_policy->>'owner_binding_type'),r.subject_id)))",
            &[&subject,&domain,&record,&revision,&json!(bindings)],
        ).await?;
        let Some(row) = row else { return Ok(None) };
        let mut text = json!({"id":record,"revision":revision,"payload":row.get::<_,Value>(0),
            "occurred_at":row.get::<_,String>(1),"revision_recorded_at":row.get::<_,chrono::DateTime<chrono::Utc>>(2)});
        let attachments = crate::record_files::list(&**db, subject, &domain, &record, revision).await?;
        if !attachments.is_empty() { text["attachments"] = json!(attachments); }
        Ok(Some(json!({"contents":[{"uri":uri,"mimeType":"application/json","text":text.to_string()}]})))
    }.await;
    crate::store::finish_audit(
        access.pool,
        audit,
        result.as_ref().is_ok_and(Option::is_some),
    )
    .await?;
    result
}
