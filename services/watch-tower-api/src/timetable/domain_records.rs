use anyhow::{ensure, Context, Result};
use chrono::{DateTime, NaiveDate, Utc};
use deadpool_postgres::Pool;
use serde_json::{json, Value};

pub(crate) const ERASED_SOURCE_IDENTITY: &str = "erased record source identity cannot be reused";

#[derive(Debug)]
pub(crate) struct CorrectionPreviewChanged;

impl std::fmt::Display for CorrectionPreviewChanged {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("record correction no longer matches the reviewed preview")
    }
}

impl std::error::Error for CorrectionPreviewChanged {}

#[derive(Debug)]
pub(crate) struct RecordRevisionUnavailable;

impl std::fmt::Display for RecordRevisionUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("record is unavailable or its revision has changed")
    }
}

impl std::error::Error for RecordRevisionUnavailable {}

pub(crate) fn response_policy_error(error: anyhow::Error) -> anyhow::Error {
    if let Some(db_error) = error
        .downcast_ref::<tokio_postgres::Error>()
        .and_then(tokio_postgres::Error::as_db_error)
        .filter(|error| error.code() == &tokio_postgres::error::SqlState::CHECK_VIOLATION)
    {
        return anyhow::anyhow!(db_error.message().to_owned());
    }
    error
}

pub(crate) fn source_lineage(identity: &Value) -> Result<String> {
    ensure!(identity.as_object().is_some_and(|fields| fields.len() == 2),
        "source identity requires source_id and source_record_id");
    let source = field(identity, "source_id")?;
    let record = field(identity, "source_record_id")?;
    ensure!(!source.chars().any(char::is_control) && !record.chars().any(char::is_control),
        "source identity contains a control character");
    Ok(serde_json::to_string(&("agent", source, record))?)
}

pub(crate) async fn write(
    pool: &Pool,
    subject: &str,
    actor: &str,
    args: &Value,
    bindings: &crate::store::AccountBindings,
    source_hash: Option<&[u8]>,
) -> Result<Value> {
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    let response = write_in(&tx, subject, actor, args, bindings, source_hash, WritePurpose::Direct).await?;
    tx.commit().await?;
    Ok(response)
}

pub(crate) enum WritePurpose<'a> {
    Direct,
    PreviewCorrection,
    ApplyCorrection(&'a Value),
}

pub(crate) async fn write_in(
    tx: &tokio_postgres::Transaction<'_>,
    subject: &str,
    actor: &str,
    args: &Value,
    bindings: &crate::store::AccountBindings,
    source_hash: Option<&[u8]>,
    purpose: WritePurpose<'_>,
) -> Result<Value> {
    let domain = field(args, "domain_id")?;
    let operation = field(args, "operation")?;
    let create = operation == "create_record";
    let deleted = operation == "delete_record";
    let patch = args.get("payload_patch");
    let mut attachments = crate::record_files::attachment_ids(args)?;
    let restore = args.get("restore_attachments_from").map(|value| {
        value.as_i64().filter(|revision| *revision > 0)
            .context("restore_attachments_from must be a positive revision")
    }).transpose()?;
    if restore.is_some() {
        ensure!(operation == "update_record" && source_hash.is_none() && attachments.is_none()
            && ["payload", "payload_patch", "items", "occurred_at", "started_at", "ended_at",
                "plan_id", "source_identity", "source_mapping", "source_order", "source_change_id"]
                .iter().all(|field| args.get(field).is_none()),
            "attachment restore requires a user correction with no record field changes");
    }
    ensure!(attachments.is_none() || (!deleted && patch.is_none()),
        "attachment_ids requires a full create or update");
    ensure!(patch.is_none() || (operation=="update_record" && args.get("payload").is_none() && args.get("items").is_none() && args.get("started_at").is_none() && args.get("ended_at").is_none()), "field patches only change payload fields");
    ensure!(
        create || deleted || operation == "update_record",
        "unsupported record operation"
    );
    let source_identity = args.get("source_identity").map(|identity| {
        ensure!(create, "source identity can only be supplied on record creation");
        source_lineage(identity)
    }).transpose()?;
    ensure!(
        crate::store::lock_active_subject(tx, subject).await?,
        "subject is unavailable"
    );
    super::goal_followups::lock_domain(&tx, subject, domain).await?;

    let kind = field(args, "record_type")?;
    let registered_source = crate::ingest::lock_record_source(&tx, subject, domain, kind, source_hash).await?;
    let change_receipt=crate::data_lineage::ChangeReceipt::new(tx,args,registered_source.as_deref()).await?;
    if let Some(receipt)=&change_receipt {
        if let Some(result)=receipt.replay(tx,subject,domain).await? { return Ok(result); }
    }
    let source_order=crate::data_flow::SourceOrder::read(tx,subject,domain,args,registered_source.as_deref()).await?;
    if let Some(order)=&source_order {
        ensure!(matches!(purpose,WritePurpose::Direct),"source ordering applies to direct source writes");
        if let Some(result)=order.outcome(tx,subject,domain).await? {
            return Ok(result);
        }
        if deleted && args["id"].is_null() && args["expected_revision"].is_null() {
            order.commit(tx,subject,domain,None,true).await?;
            return Ok(json!({"status":"source_deletion_recorded"}));
        }
    }
    if let Some(source) = &registered_source {
        if create {
            ensure!(args["source_identity"]["source_id"].as_str() == Some(source.as_str()),
                "record source identity does not match its grant");
        }
    }
    if let Some(identity) = &source_identity {
        let erased: bool = tx.query_one(
            "SELECT EXISTS(SELECT FROM watch_tower.record_erasure_tombstone
              WHERE record_hash=watch_tower.record_source_scope_hash($1,$2,$3))",
            &[&subject,&domain,&identity],
        ).await?.get(0);
        ensure!(!erased, ERASED_SOURCE_IDENTITY);
        if let Some(linked)=crate::data_lineage::resolve_linked(tx,subject,domain,kind,registered_source.as_deref(),identity,bindings).await? {
            ensure!(attachments.is_none(), "write attachments against the linked record and its revision");
            if let Some(receipt)=&change_receipt { receipt.save(tx,subject,domain,&linked).await?; }
            if let Some(order)=&source_order {
                order.commit(tx,subject,domain,linked["id"].as_str(),false).await?;
            }
            return Ok(linked);
        }
    }
    let mapping=if let Some(reference)=args.get("source_mapping") {
        ensure!(create,"source mapping references apply to imported record creation");
        Some(crate::data_lineage::mapping(tx,domain,kind,reference,
            args["source_identity"]["source_id"].as_str().context("source mapping requires a source identity")?).await?)
    } else {None};
    let current = if create {
        None
    } else {
        ensure!(
            args["plan_id"].is_null(),
            "a record plan can only be set at creation"
        );
        let id = field(args, "id")?;
        let revision = args["expected_revision"]
            .as_i64()
            .filter(|value| *value > 0)
            .context("expected_revision must be positive")?;
        Some(
            tx.query_opt(
                "SELECT r.id,r.revision,r.payload,
                        (SELECT i.item_type FROM watch_tower.timetable_record_item i
                         WHERE (i.subject_id,i.domain_id,i.record_id)=(r.subject_id,r.domain_id,r.id)
                         ORDER BY i.position LIMIT 1),r.occurred_at,r.started_at,r.ended_at
               FROM watch_tower.record r
              WHERE (r.subject_id,r.domain_id,r.id)=($1,$2,$3) AND (r.revision=$4 OR $7::boolean)
                AND r.record_type=$5
                AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL
                AND ($6::text IS NULL OR EXISTS (
                    SELECT FROM watch_tower.record_source_erasure_identity i
                    WHERE (i.subject_id,i.domain_id,i.record_id)=(r.subject_id,r.domain_id,r.id)
                      AND i.registered_source_id=$6
                )) FOR UPDATE",
                &[&subject, &domain, &id, &revision, &kind, &registered_source,&patch.is_some()],
            )
            .await?
            .ok_or(RecordRevisionUnavailable)?,
        )
    };
    let upload_actor = registered_source.as_ref().map(|source| format!("source:{source}"));
    let uploader = upload_actor.as_deref().unwrap_or(actor);
    if let Some(revision) = restore {
        let record = current.as_ref().context("attachment restore requires an existing record")?;
        ensure!(revision < record.get::<_,i64>(1), "restore requires an earlier record revision");
        attachments = Some(crate::record_files::restore_ids(tx, subject, domain, record.get(0), revision, bindings).await?);
    }
    if let Some(ids) = &attachments {
        let parent = current.as_ref().map(|row| row.get::<_, &str>(0));
        if !create {
            // Approval reuses the exact file IDs checked in the author's preview.
            let owner = (!matches!(purpose, WritePurpose::ApplyCorrection(_))).then_some(uploader);
            crate::record_files::check(tx, subject, domain, kind, parent, owner, ids).await?;
            if restore.is_some() {
                crate::record_files::check_restore_objects(tx, ids).await?;
            }
        }
    }
    let time = if deleted || restore.is_some() {
        None
    } else {
        let time: DateTime<Utc> = field(args, "occurred_at")?.parse()?;
        Some(DateTime::from_timestamp_micros(time.timestamp_micros())
            .context("record timestamp is not representable in PostgreSQL")?)
    };
    let registry = tx
        .query_opt(
            "SELECT quantity_field,record_schema,
                coalesce(watch_tower.ingestion_time_allows($3,$3,retention),true),
                write_adapter='external',record_write_policy,record_change_policy,confirm_once_per_plan,item_schema,
                payload_normalizer::oid,correction_requires_approval,contract_version,field_edit_policy
           FROM watch_tower.timetable_record_type WHERE (id,domain_id)=($1,$2) FOR SHARE",
            &[&kind, &domain, &time],
        )
        .await?
        .context("unknown record type for this domain")?;
    if let WritePurpose::ApplyCorrection(reviewed) = purpose {
        ensure!(reviewed["contract_version"].as_i64() == Some(registry.get(10)),
            CorrectionPreviewChanged);
    }
    ensure!(
        operation != "update_record" || !registry.get::<_, bool>(9)
            || !matches!(purpose, WritePurpose::Direct),
        "this record type requires a correction proposal and approval"
    );
    ensure!(
        registry.get::<_, Option<bool>>(3) != Some(true),
        "use the connector that owns this record type"
    );
    let write_policy: super::record_formats::RecordWritePolicy =
        serde_json::from_value(registry.get(4)).context("invalid registered record write policy")?;
    let policy: super::record_formats::RecordChangePolicy =
        serde_json::from_value(registry.get(5)).context("invalid registered record change policy")?;
    let confirm_once: bool = registry.get(6);
    let item_schema: Option<Value> = registry.get(7);
    let registered_item_type = policy.item_type.as_deref().unwrap_or("detail");
    let item_type = current.as_ref().and_then(|row| row.get::<_,Option<&str>>(3))
        .unwrap_or(registered_item_type);
    let native_items = args.get("items").map(|input| {
        ensure!(!deleted && !confirm_once, "record items require an active record without a scheduled response");
        let schema = item_schema.as_ref().filter(|_| item_type == registered_item_type);
        Ok((input, super::record_formats::native_items(input,schema)?, item_type))
    }).transpose()?;
    let native_items = native_items.as_ref().map(|(input,items,item_type)| (*input,items.as_slice(),*item_type));
    let mut plan_ids = std::collections::BTreeSet::new();
    if let Some(plan_id) = args["plan_id"].as_str() {
        plan_ids.insert(plan_id);
    }
    if let Some((_,items,_)) = native_items {
        plan_ids.extend(items.iter().filter_map(|item| item.plan_target.as_ref().map(|target| target.plan_id.as_str())));
    }
    for plan_id in plan_ids {
        super::domain_plans::lock_for_account(&tx, subject, domain, plan_id, bindings).await?;
    }
    ensure!(
        registry.get::<_, bool>(2),
        "record timestamp is outside the registered retention window"
    );
    let schema: Value = registry.get::<_,Option<Value>>(1)
        .context("record type has no registered JSON Schema")?;
    let interval_field = |name: &str| -> Result<Option<DateTime<Utc>>> {
        args.get(name)
            .map(|value| Ok(value.as_str().context("invalid interval timestamp")?.parse()?))
            .transpose()
    };
    let (start, end) = (interval_field("started_at")?, interval_field("ended_at")?);
    let interval = match (start, end) {
        (Some(start), Some(end)) => {
            ensure!(!deleted && !confirm_once && !policy.align_interval && start < end,
                "this operation requires an active record with a positive interval");
            ensure!(start.timestamp_subsec_nanos() % 1000 == 0 && end.timestamp_subsec_nanos() % 1000 == 0,
                "interval timestamp precision exceeds microseconds");
            Some((start, end))
        }
        (None, None) => {
            ensure!(!create || !write_policy.require_interval, "record type requires a start and end time");
            None
        }
        _ => anyhow::bail!("started_at and ended_at must be supplied together"),
    };
    let previous_payload: Option<Value> = current.as_ref().map(|row| row.get(2));
    let scoped_owner = if let Some(field) = &policy.owner_field {
        let caller = policy.owner_binding_type.as_deref()
            .and_then(|key| bindings.get(key)).map_or(subject, String::as_str);
        if let Some(previous) = &previous_payload {
            let expected = previous.get(field)
                .map(|value| value.as_str().context("record owner is invalid"))
                .transpose()?.unwrap_or(subject);
            ensure!(caller == expected, "record owner is unavailable or does not match");
        }
        Some((field, caller))
    } else {
        None
    };
    let preserve_payload = policy.preserve_payload && item_type == registered_item_type;
    let field_policy:Option<Value>=registry.get(11);
    let acting_source = if registered_source.is_some() { "source" } else { "user" };
    ensure!(!deleted || field_policy.is_none() || acting_source=="user","only a user can delete a field-owned record");
    let mut payload = (!deleted && restore.is_none()).then(|| args["payload"].clone());
    if let Some(input)=patch {
        let policy=field_policy.as_ref().context("record type has no field edit policy")?;
        let changes=input.as_object().filter(|fields|!fields.is_empty()).context("payload_patch must be a nonempty object")?;
        let current=current.as_ref().context("field patch requires an existing record")?;
        let active: i64=current.get(1);
        let expected=args["expected_revision"].as_i64().context("field patch requires expected_revision")?;
        ensure!(expected<=active,RecordRevisionUnavailable);
        let previous=previous_payload.as_ref().context("record payload unavailable")?;
        ensure!(args["occurred_at"].as_str().and_then(|s|s.parse::<DateTime<Utc>>().ok()).is_some_and(|value|
            value.timestamp_micros()==current.get::<_,DateTime<Utc>>(4).timestamp_micros()),"field patches cannot change occurred_at");
        let base=if expected==active {previous.clone()} else {
            let id:&str=current.get(0);
            tx.query_opt("SELECT snapshot->'payload' FROM watch_tower.retained_record_revision
                          WHERE (subject_id,domain_id,record_id,revision)=($1,$2,$3,$4)",
                &[&subject,&domain,&id,&expected]).await?.context("field patch base is unavailable")?.get(0)
        };
        let mut updated=previous.clone();
        for (name,value) in changes {
            ensure!(policy[name].as_str()==Some(acting_source),"field {name} is owned by another editor");
            ensure!(previous.get(name)==base.get(name) || previous.get(name)==Some(value),"field {name} changed since the base revision");
            updated[name]=value.clone();
        }
        payload=Some(updated);
    }
    if let Some(value) = &mut payload {
        ensure!(value.is_object(), "record payload must be an object");
        if create || !preserve_payload {
            if let Some((field, expected)) = scoped_owner {
                ensure!(value.get(field).is_none_or(|input| input.as_str()==Some(expected)),
                    "record owner does not match the authenticated scope");
                value[field.as_str()] = json!(expected);
            }
        }
        let validator = jsonschema::validator_for(&schema)?;
        ensure!(
            validator.is_valid(value),
            "record payload does not match its registered JSON Schema"
        );
        if let Some(normalizer) = registry.get::<_, Option<u32>>(8) {
            *value = tx.query_one(
                "SELECT watch_tower.invoke_record_lifecycle_consumer($1::oid::regprocedure,$2,true)",
                &[&normalizer, &*value],
            ).await?.get(0);
            ensure!(value.is_object(), "record normalizer must return an object");
            ensure!(
                validator.is_valid(value),
                "normalized payload does not match its registered JSON Schema"
            );
        }
        if let Some(mapping)=&mapping { mapping.check(value)?; }
        if let Some(policy)=field_policy.as_ref().and_then(Value::as_object) {
            for (name,owner) in policy {
                let old=previous_payload.as_ref().and_then(|p|p.get(name));
                ensure!(old==value.get(name) || owner.as_str()==Some(acting_source),
                    "field {name} is owned by another editor");
            }
        }
        if let Some(field) = registry.get::<_, Option<&str>>(0) {
            ensure!(
                value[field].is_i64() || value[field].is_u64(),
                "record payload must include integer {field}"
            );
        }
    }
    let (response, occurrence) = if let Some(current) = current.as_ref() {
        let id: &str = current.get(0);
        let revision: i64 = current.get(1);
        let operation = if deleted { "deleted" } else { "corrected" };
        let previous = previous_payload.as_ref().context("record payload is unavailable")?;
        if preserve_payload {
            ensure!(payload.as_ref().is_none_or(|value| value == previous || value == &json!({})),
                "record payload is fixed; use record items to edit the details");
            payload = None;
        }
        let (start, end) = interval.map_or_else(
            || {
                let aligned = policy.align_interval.then_some(time).flatten();
                (aligned, aligned)
            },
            |(start, end)| (Some(start), Some(end)),
        );
        if !matches!(purpose, WritePurpose::Direct) {
            let mut preview = json!({
                "contract_version":registry.get::<_,i64>(10),
                "payload":payload.as_ref().unwrap_or(previous),
                "occurred_at":time.unwrap_or_else(|| current.get(4)),
                "started_at":start.or_else(|| current.get::<_,Option<DateTime<Utc>>>(5)),
                "ended_at":end.or_else(|| current.get::<_,Option<DateTime<Utc>>>(6)),
                "items":args.get("items"),
                "preserve_items":args.get("items").is_none()
            });
            if let Some(ids) = &attachments { preview["attachment_ids"] = json!(ids); }
            match purpose {
                WritePurpose::PreviewCorrection => return Ok(preview),
                WritePurpose::ApplyCorrection(reviewed) => ensure!(*reviewed == preview, CorrectionPreviewChanged),
                WritePurpose::Direct => unreachable!(),
            }
        }
        let row = tx.query_opt(
            "SELECT id,revision,occurred_at,payload FROM watch_tower.apply_record_change(
                $1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
            &[&subject,&domain,&id,&revision,&time,&start,&end,&payload,&deleted,&actor],
        ).await.map_err(|error| response_policy_error(error.into()))?
            .ok_or(RecordRevisionUnavailable)?;
        let next = row.get(1);
        let stored_time = row.get(2);
        if let Some((input, items, item_type)) = native_items {
            super::record_formats::write_record_items(&tx, subject, domain, id, next, item_type, input, items).await?;
        } else {
            if deleted || policy.item_type.as_deref() == Some(item_type) {
                tx.query_one("SELECT watch_tower.advance_record_items($1,$2,$3,$4,$5)",
                    &[&subject,&domain,&id,&item_type,&deleted],
                ).await?;
            }
            if !deleted {
                super::record_formats::preserve_record_items(&tx, subject, domain, id, next,item_type).await?;
            }
        }
        let occurrence = (!deleted).then_some(stored_time);
        (result(&row,operation),occurrence)
    } else {
        create_record(
            &tx,
            subject,
            domain,
            kind,
            actor,
            args,
            &write_policy,
            confirm_once,
            native_items,
            time.context("missing occurred_at")?,
            payload.context("missing payload")?,
            interval,
        )
        .await?
    };
    if create {
        let id = field(&response, "id")?;
        if response["status"] == "replayed" {
            let matches: bool = tx.query_one(
                "SELECT (SELECT identity_hash FROM watch_tower.record_source_erasure_identity
                           WHERE (subject_id,domain_id,record_id)=($1,$2,$3) AND client_submitted)
                        IS NOT DISTINCT FROM watch_tower.record_source_scope_hash($1,$2,$4)
                        AND ($5::text IS NULL OR EXISTS (
                            SELECT FROM watch_tower.record_source_erasure_identity
                            WHERE (subject_id,domain_id,record_id,registered_source_id)=($1,$2,$3,$5)
                        ))",
                &[&subject,&domain,&id,&source_identity,&registered_source],
            ).await?.get(0);
            ensure!(matches, "request key already used for a different source identity");
        } else if let Some(identity) = source_identity {
            tx.query_one(
                "SELECT watch_tower.register_record_source_identity($1,$2,$3,$4,true,$5)",
                &[&subject,&domain,&id,&identity,&registered_source],
            ).await.map_err(|error| {
                if error.code() == Some(&tokio_postgres::error::SqlState::UNIQUE_VIOLATION) {
                    return anyhow::anyhow!("source identity is already registered");
                }
                response_policy_error(error.into())
            })?;
        }
    }
    if let Some(ids) = &attachments {
        let record = field(&response, "id")?;
        let revision = response["revision"].as_i64().context("record revision unavailable")?;
        if response["status"] == "replayed" {
            let saved = crate::record_files::list(tx, subject, domain, record, revision).await?;
            ensure!(saved.iter().filter_map(|file| file["id"].as_str()).eq(ids.iter().map(String::as_str)),
                "request key already used with different attachments");
        } else {
            if create {
                crate::record_files::check(tx, subject, domain, kind, Some(record), Some(uploader), ids).await?;
            }
            crate::record_files::apply(tx, subject, domain, record, revision, ids).await?;
        }
    } else if create && response["status"] == "replayed" {
        let record = field(&response, "id")?;
        let revision = response["revision"].as_i64().context("record revision unavailable")?;
        ensure!(crate::record_files::list(tx, subject, domain, record, revision).await?.is_empty(),
            "request key already used with different attachments");
    }
    if let Some(mapping)=mapping {
        mapping.receipt(tx,subject,domain,field(&response,"id")?,response["revision"].as_i64()
            .context("record revision unavailable")?,response["status"]=="replayed").await?;
    }
    if let Some(receipt)=change_receipt { receipt.save(tx,subject,domain,&response).await?; }
    if let Some(order)=&source_order {
        order.commit(tx,subject,domain,response["id"].as_str(),deleted).await?;
    }
    if let Some(hash) = source_hash.filter(|_| response["status"]!="replayed") {
        if matches!(purpose, WritePurpose::Direct) {
            crate::ingest::rotation::confirm_write(tx,subject,domain,hash).await?;
        }
    }
    if deleted || occurrence.is_some() {
        super::goal_followups::reconcile(
            &tx,
            subject,
            domain,
            super::goal_followups::Change::Record(kind, current.as_ref().map(|row| row.get(4)), occurrence),
        )
        .await?;
    }
    Ok(response)
}

async fn create_record(
    tx: &tokio_postgres::Transaction<'_>,
    subject: &str,
    domain: &str,
    kind: &str,
    actor: &str,
    args: &Value,
    policy: &super::record_formats::RecordWritePolicy,
    confirm_once: bool,
    native_items: Option<(&Value, &[super::record_formats::NativeRecordItem], &str)>,
    time: DateTime<Utc>,
    payload: Value,
    interval: Option<(DateTime<Utc>,DateTime<Utc>)>,
) -> Result<(Value, Option<DateTime<Utc>>)> {
    let request = field(args, "request_key")?;
    let source_identity = args["source_identity"]["source_id"].as_str()
        .zip(args["source_identity"]["source_record_id"].as_str());
    let plan = if args["plan_id"].is_null() {
        None
    } else {
        Some(field(args, "plan_id")?)
    };
    let linked_plan = if let Some(plan_id) = plan {
        tx.query_opt(
            "SELECT p.planned_at,a.response_policy,p.source_adapter
               FROM watch_tower.timetable_plan p
               LEFT JOIN watch_tower.plan_source_adapter a ON a.id=p.source_adapter
              WHERE (p.subject_id,p.domain_id,p.record_type,p.id)=($1,$2,$3,$4)
                AND p.deleted_at IS NULL FOR UPDATE OF p",
            &[&subject,&domain,&kind,&plan_id],
        ).await?
    } else {
        None
    };
    if let (Some(plan_id), Some(row)) = (plan, &linked_plan) {
        let response_policy: Option<Value> = row.get(1);
        if confirm_once || response_policy.is_some() {
            ensure!(native_items.is_none(), "plan responses do not accept record items");
            ensure!(interval.is_none(), "plan responses do not accept an interval");
            let response_policy = response_policy
                .map(serde_json::from_value)
                .transpose()
                .context("invalid plan response policy")?
                .unwrap_or_default();
            return super::record_formats::confirm_plan(
                tx, subject, domain, kind, plan_id, request, actor, time, &payload,
                &response_policy, row.get(2), source_identity,
            ).await;
        }
    }
    let item_snapshot = native_items.map(|(input,_,_)|input);
    let (start,end) = interval.map_or((None,None),|(start,end)|(Some(start),Some(end)));
    if let Some(row) = tx.query_opt(
        "SELECT r.id,h.revision,r.record_type=$3 AND h.snapshot->'payload'=$6
            AND (h.snapshot->>'occurred_at')::timestamptz=$5
            AND h.snapshot->'items' IS NOT DISTINCT FROM $8
            AND (h.snapshot->>'started_at')::timestamptz IS NOT DISTINCT FROM $9
            AND (h.snapshot->>'ended_at')::timestamptz IS NOT DISTINCT FROM $10
            AND h.snapshot->>'timetable_plan_id' IS NOT DISTINCT FROM $7
            AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL
         FROM watch_tower.record r JOIN watch_tower.record_revision h
           ON (h.subject_id,h.domain_id,h.record_id)=(r.subject_id,r.domain_id,r.id)
         WHERE (r.subject_id,r.domain_id,r.idempotency_key)=($1,$2,$4) AND h.revision=1",
        &[&subject,&domain,&kind,&request,&time,&payload,&plan,&item_snapshot,&start,&end],
    ).await? {
        ensure!(row.get::<_, bool>(2), "request key already used for different record data");
        return Ok((result(&row,"replayed"),None));
    }
    let planned_at = if let Some(plan_id) = plan {
        let row = linked_plan.context("matching active plan is required")?;
        let scheduled: DateTime<Utc> = row.get(0);
        let available: bool = tx
            .query_one(
                "SELECT watch_tower.plan_actual_available($1,$2,$3,'record',$4)",
            &[&subject, &domain, &plan_id, &policy.allow_multiple_plan_records],
            )
            .await?
            .get(0);
        ensure!(available, "matching active plan is required");
        Some(scheduled)
    } else {
        None
    };
    let (source, source_record_id) = source_identity.map_or(("manual", None), |(source, record_id)| {
        (source, Some(record_id))
    });
    let inserted = tx
        .query_opt(
            "SELECT id,revision,occurred_at FROM watch_tower.create_record(
                $1,$2,$3,NULL,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)",
            &[&subject,&domain,&kind,&request,&time,&payload,&plan,&planned_at,&source,&actor,&start,&end,&source_record_id],
        )
        .await?;
    let row = inserted.context("write conflicts with an existing request or linked record")?;
    let id: &str = row.get(0);
    let occurred_at = row.get(2);
    if let Some((input, items, item_type)) = native_items {
        super::record_formats::write_record_items(tx, subject, domain, id, 1, item_type, input, items).await?;
    }
    Ok((result(&row, "created"), Some(occurred_at)))
}

pub(crate) async fn query(pool: &Pool, subject: &str, args: &Value, source_hash: Option<&[u8]>) -> Result<Value> {
    let domain = field(args, "domain_id")?;
    let kind = field(args, "record_type")?;
    let id = args.get("record_id").map(|_| field(args, "record_id")).transpose()?;
    let filter = args.get("payload_contains");
    if let Some(filter) = filter {
        ensure!(filter.is_object(), "payload_contains must be an object");
        ensure!(serde_json::to_vec(filter)?.len() <= 8192, "payload_contains is too large");
    }
    let limit = match args.get("limit") {
        Some(value) => value.as_i64().filter(|n| (1..=100).contains(n))
            .context("limit must be an integer from 1 to 100")?,
        None => 50,
    };
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    let registered_source = crate::ingest::lock_record_source(&tx, subject, domain, kind, source_hash).await?;
    let rows = tx.query(
        "SELECT jsonb_build_object(
             'id',r.id, 'record_type',r.record_type, 'revision',r.revision,
             'occurred_at',r.occurred_at, 'recorded_at',r.recorded_at,
             'started_at',r.started_at, 'ended_at',r.ended_at,
             'plan_id',r.timetable_plan_id, 'plan_revision',r.plan_revision,
             'payload',r.payload)
           FROM watch_tower.retained_record r
          WHERE (r.subject_id,r.domain_id,r.record_type)=($1,$2,$3)
            AND ($4::text IS NULL OR r.id=$4)
            AND ($5::jsonb IS NULL OR r.payload @> $5)
            AND ($7::text IS NULL OR EXISTS (
                SELECT FROM watch_tower.record_source_erasure_identity i
                WHERE (i.subject_id,i.domain_id,i.record_id)=(r.subject_id,r.domain_id,r.id)
                  AND i.registered_source_id=$7
            ))
          ORDER BY r.occurred_at DESC,r.id DESC LIMIT $6",
        &[&subject, &domain, &kind, &id, &filter, &(limit + 1), &registered_source],
    ).await?;
    tx.commit().await?;
    let truncated = rows.len() > limit as usize;
    let records = rows.into_iter().take(limit as usize)
        .map(|row| row.get::<_, Value>(0)).collect::<Vec<_>>();
    Ok(json!({"domain_id":domain,"records":records,"truncated":truncated}))
}

pub async fn timeline(
    pool: &Pool, subject: &str, domain: &str, bindings: &crate::store::AccountBindings, args: &Value,
) -> Result<Value> {
    let goals = super::goals::timetable_for_domain(pool, subject, domain, args).await?;
    let start: NaiveDate = field(args, "start")?.parse()?;
    let end: NaiveDate = field(args, "end")?.parse()?;
    let range = start.and_hms_opt(0, 0, 0).unwrap().and_utc()
        ..end.succ_opt().context("end date is out of range")?
            .and_hms_opt(0, 0, 0).unwrap().and_utc();
    let db = pool.get().await?;
    let account_bindings = serde_json::to_value(bindings)?;
    let rows = db
        .query(
            "SELECT r.id,r.record_type,r.occurred_at,r.payload,r.revision,
                    r.timetable_plan_id,coalesce(r.plan_revision,p.revision),
                    r.source,r.source_record_id,r.started_at,r.ended_at,r.timezone,
                    CASE WHEN type.record_change_policy->>'owner_field' IS NULL
                           OR coalesce(r.payload->>(type.record_change_policy->>'owner_field'),r.subject_id)
                              =coalesce($5::jsonb->>(type.record_change_policy->>'owner_binding_type'),r.subject_id)
                         THEN watch_tower.record_details(r.subject_id,r.domain_id,r.id)
                         ELSE '[]'::jsonb END,
                    v.reported_sources,v.reported_source_ids,v.overlap_candidates,v.reviewed_duplicates,r.recorded_at
               FROM watch_tower.timeline_records($1,$2,$3,$4,true,501) v
              CROSS JOIN LATERAL (SELECT (v.record_row).*) r
               JOIN watch_tower.timetable_record_type type
                 ON (type.domain_id,type.id)=(r.domain_id,r.record_type)
               LEFT JOIN watch_tower.timetable_plan p
                 ON (p.subject_id,p.domain_id,p.id)=(r.subject_id,r.domain_id,r.timetable_plan_id)
              ORDER BY r.occurred_at,r.id",
            &[&subject,&domain,&range.start,&range.end,&account_bindings],
        )
        .await?;
    let records: Vec<Value> = rows
        .iter()
        .take(500)
        .map(|row| {
            json!({
                "id":row.get::<_,&str>(0), "record_type":row.get::<_,&str>(1),
                "occurred_at":row.get::<_,DateTime<Utc>>(2), "payload":row.get::<_,Value>(3),
                "revision":row.get::<_,i64>(4),"plan_id":row.get::<_,Option<String>>(5),
                "plan_revision":row.get::<_,Option<i64>>(6),"source":row.get::<_,String>(7),
                "source_record_id":row.get::<_,Option<String>>(8),
                "started_at":row.get::<_,Option<DateTime<Utc>>>(9),
                "ended_at":row.get::<_,Option<DateTime<Utc>>>(10),
                "timezone":row.get::<_,Option<String>>(11),"details":row.get::<_,Value>(12),
                "also_reported_by":row.get::<_,Vec<String>>(13),
                "also_reported_source_record_ids":row.get::<_,Vec<Option<String>>>(14),
                "possible_overlap_candidates":row.get::<_,Value>(15),
                "reviewed_duplicates":row.get::<_,Value>(16),"recorded_at":row.get::<_,DateTime<Utc>>(17)
            })
        })
        .collect();
    let (plans, plans_truncated) =
        super::domain_plans::timeline(&db, subject, domain, bindings, args).await?;
    let (events, events_truncated) =
        crate::ingest::event_window(&**db, subject, domain, None, range, 500, 0).await?;
    Ok(
        json!({"domain":domain,"items":records,"truncated":rows.len()>500,"habits":goals["items"],
        "plans":plans,"plans_truncated":plans_truncated,"events":events,"events_truncated":events_truncated}),
    )
}

pub async fn purge_expired(pool: &Pool) -> Result<u64> {
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    let rows = tx.query(
        "SELECT subject_id,domain_id,id FROM watch_tower.lock_expired_record_candidates(2000)
         ORDER BY subject_id,domain_id,id",
        &[],
    ).await?;
    let mut records = 0;
    for row in rows {
        if crate::record_disposal::finish(
            &tx, row.get(0), row.get(1), row.get(2),
        )
            .await?.is_some()
        {
            records += 1;
        }
    }
    tx.execute(
        "WITH expired AS (
            SELECT p.ctid FROM watch_tower.timetable_plan p
            JOIN watch_tower.timetable_record_type t ON (t.id,t.domain_id)=(p.record_type,p.domain_id)
            WHERE p.planned_at<watch_tower.retention_cutoff(t.retention)
              AND NOT EXISTS (SELECT FROM watch_tower.record r WHERE (r.subject_id,r.domain_id,r.timetable_plan_id)=(p.subject_id,p.domain_id,p.id))
              AND NOT EXISTS (SELECT FROM watch_tower.timetable_plan_event_actual e WHERE (e.subject_id,e.domain_id,e.plan_id)=(p.subject_id,p.domain_id,p.id))
              AND NOT EXISTS (SELECT FROM watch_tower.timetable_plan_item_actual i WHERE (i.subject_id,i.domain_id,i.plan_id)=(p.subject_id,p.domain_id,p.id))
            ORDER BY p.planned_at LIMIT 2000 FOR UPDATE OF p SKIP LOCKED
         ) DELETE FROM watch_tower.timetable_plan p USING expired e WHERE p.ctid=e.ctid",
        &[],
    ).await?;
    tx.commit().await?;
    Ok(records)
}

pub(crate) fn field<'a>(args: &'a Value, name: &str) -> Result<&'a str> {
    args[name]
        .as_str()
        .filter(|value| !value.trim().is_empty() && value.len() <= 160)
        .with_context(|| format!("invalid {name}"))
}

pub(super) fn result(row: &tokio_postgres::Row, status: &str) -> Value {
    json!({"id":row.get::<_,&str>(0),"revision":row.get::<_,i64>(1),"status":status})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
    async fn record_and_revision_rollback_together_when_detail_write_fails() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = crate::store::connect(&url).await?;
        let subject = "journal-rollback-owner";
        let domain = "journal-fixture";
        let db = pool.get().await?;
        db.execute(
            "INSERT INTO watch_tower.subject(id,timezone) VALUES($1,'UTC') ON CONFLICT DO NOTHING",
            &[&subject],
        ).await?;
        db.batch_execute(
            "CREATE FUNCTION public.fail_fixture_detail() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                IF NOT EXISTS (SELECT FROM watch_tower.record r JOIN watch_tower.record_revision h
                   ON (h.subject_id,h.domain_id,h.record_id,h.revision)=(r.subject_id,r.domain_id,r.id,r.revision)
                   WHERE (r.subject_id,r.domain_id,r.id)=(NEW.subject_id,NEW.domain_id,NEW.record_id))
                THEN RAISE EXCEPTION 'fixture did not reach the detail write after journaling'; END IF;
                RAISE EXCEPTION 'fixture rejected detail after journaling';
             END $$;
             CREATE TRIGGER reject_fixture_detail BEFORE INSERT OR UPDATE ON watch_tower.timetable_record_item
             FOR EACH ROW WHEN (NEW.domain_id='journal-fixture' AND NEW.payload->>'reject'='true')
             EXECUTE FUNCTION public.fail_fixture_detail();",
        ).await?;
        let kind = crate::ingest::register_record_type(&pool, &json!({
            "domain_id":domain,"kind":"reading-log","unit":"page","retention_seconds":86400,
            "schema":{"type":"object"},"item_schema":{"type":"object"}
        })).await?["record_type"].clone();
        let time: DateTime<Utc> = db.query_one("SELECT date_trunc('second',now())",&[]).await?.get(0);
        let bad_item = json!({"payload":{"page":4,"reject":true}});
        let rejected_detail = |error: &anyhow::Error| {
            error.chain().filter_map(|cause| cause.downcast_ref::<tokio_postgres::Error>())
                .filter_map(tokio_postgres::Error::as_db_error)
                .any(|error| error.message()=="fixture rejected detail after journaling")
        };
        let mut create = json!({
            "domain_id":domain,"record_type":kind,"operation":"create_record",
            "request_key":"atomic-test","occurred_at":time,"payload":{"pages":4},
            "items":[bad_item]
        });
        let failed = crate::ingest::write_record(&pool,subject,"fixture",&create).await
            .expect_err("fixture must reject the detail write");
        assert!(rejected_detail(&failed), "{failed:#}");
        assert!(db.query_one(
            "SELECT NOT EXISTS(SELECT FROM watch_tower.record WHERE domain_id=$1)
                AND NOT EXISTS(SELECT FROM watch_tower.record_revision WHERE domain_id=$1)
                AND NOT EXISTS(SELECT FROM watch_tower.timetable_record_item WHERE domain_id=$1)",
            &[&domain],
        ).await?.get::<_,bool>(0));

        create["items"] = json!(vec![json!({"payload":{"page":4}});31]);
        let created = crate::ingest::write_record(&pool,subject,"fixture",&create).await?;
        let id = created["id"].as_str().context("record ID")?;
        assert_eq!(crate::ingest::write_record(&pool,subject,"retry",&create).await?["status"], "replayed");

        let mut correction = json!({
            "domain_id":domain,"record_type":kind,"operation":"update_record","id":id,
            "expected_revision":1,"occurred_at":time,"payload":{"pages":8},"items":[bad_item]
        });
        let failed = crate::ingest::write_record(&pool,subject,"editor",&correction).await
            .expect_err("fixture must reject the detail correction");
        assert!(rejected_detail(&failed), "{failed:#}");
        assert!(db.query_one(
            "SELECT r.revision=1 AND r.payload->>'pages'='4'
                 AND (SELECT count(*) FROM watch_tower.record_revision WHERE domain_id=$1)=1
                 AND (SELECT count(*)=31 AND bool_and(payload->>'page'='4')
                        FROM watch_tower.timetable_record_item WHERE domain_id=$1)
             FROM watch_tower.record r WHERE r.domain_id=$1 AND r.id=$2",
            &[&domain,&id],
        ).await?.get::<_,bool>(0));
        correction["items"] = json!([{"payload":{"page":8}}]);
        assert_eq!(crate::ingest::write_record(&pool,subject,"editor",&correction).await?["revision"],2);
        assert!(db.query_one(
            "SELECT count(*)=1 AND bool_and(payload->>'page'='8') FROM watch_tower.timetable_record_item
             WHERE (subject_id,domain_id,record_id)=($1,$2,$3) AND deleted_at IS NULL",
            &[&subject,&domain,&id],
        ).await?.get::<_,bool>(0));
        assert_eq!(crate::ingest::write_record(&pool,subject,"eraser",&json!({
            "domain_id":domain,"record_type":kind,"operation":"delete_record","id":id,"expected_revision":2
        })).await?["revision"],3);
        let history: Vec<(String,String)> = db.query(
            "SELECT operation,actor_id FROM watch_tower.record_revision
             WHERE (subject_id,domain_id,record_id)=($1,$2,$3) ORDER BY revision",
            &[&subject,&domain,&id],
        ).await?.into_iter().map(|row| (row.get(0),row.get(1))).collect();
        assert_eq!(history,[("created".into(),"fixture".into()),("corrected".into(),"editor".into()),
            ("deleted".into(),"eraser".into())]);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
    async fn record_corrections_dispatch_registered_projections() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = crate::store::connect(&url).await?;
        let subject = "projection-owner";
        let db = pool.get().await?;
        db.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')", &[&subject]).await?;
        for kind in ["meal", "nutrition.observation"] {
            crate::ingest::register_record_type(&pool, &json!({
                "domain_id":"health","kind":kind,"unit":"entry","retention_seconds":604800,
                "schema":{"type":"object","properties":{"amount":{"type":"number","exclusiveMinimum":0}}}
            })).await?;
        }
        let was: DateTime<Utc> = db.query_one(
            "SELECT date_trunc('second',now()-interval '48 hours')", &[],
        ).await?.get(0);
        let now = was + chrono::Duration::days(1);
        let meal = json!({"name":"fixture","amount":150,"unit":"g",
            "nutrients":{"kcal":195},"unresolved_meal":false,"meal_count":1,
            "nutrient_basis_amount":100,"nutrient_basis_unit":"g",
            "source":"mfds","source_id":"fixture-food"});
        let input = json!({
            "operation":"create_record","domain_id":"health","record_type":"meal",
            "request_key":"fixture-meal","occurred_at":was,"payload":meal
        });
        let created = crate::ingest::write_record(&pool, subject, "fixture", &input).await?;
        let meal_id = created["id"].as_str().context("missing meal record ID")?;
        assert_eq!(crate::ingest::write_record(&pool, subject, "fixture", &input).await?["status"],"replayed");
        let saved: Value = db.query_one(
            "SELECT snapshot->'payload' FROM watch_tower.record_revision
             WHERE (subject_id,domain_id,record_id,revision)=($1,'health',$2,1)",
            &[&subject,&meal_id],
        ).await?.get(0);
        assert_eq!(saved["source_id"],"fixture-food");
        assert_eq!(saved["nutrient_basis_amount"],100);
        let imported = crate::ingest::write_record(&pool, subject, "collector", &json!({
            "operation":"create_record","domain_id":"health","record_type":"nutrition.observation",
            "request_key":"external-nutrition","occurred_at":was,
            "source_identity":{"source_id":"fixture-scanner","source_record_id":"nutrition-source"},
            "payload":{"nutrients":{"kcal":80,"protein_g":5},"meal_count":1}
        })).await?;
        let end = now + chrono::Duration::hours(1);
        let bindings = Default::default();
        let summarize = || super::super::summary::summarize(
            &pool,subject,&bindings,
            json!({"domain_id":"health","record_types":["meal","nutrition.observation"],
                "start":was,"end":end,"input":"record","daily_timezone":"UTC",
                "metrics":{
                    "energy":{"operation":"sum","expression":"data.nutrients.kcal"},
                    "protein":{"operation":"sum","expression":"data.nutrients.protein_g"},
                    "meals":{"operation":"sum","expression":"data.meal_count"}
                }}),
        );
        let initial = summarize().await?;
        assert_eq!(initial["total"]["metrics"]["energy"]["value"].as_f64(),Some(275.0));
        assert_eq!(initial["total"]["metrics"]["protein"]["value"].as_f64(),Some(5.0));
        assert_eq!(initial["total"]["metrics"]["meals"]["value"].as_f64(),Some(2.0));
        assert_eq!(initial["days"].as_object().map(|days| days.len()),Some(1));
        let mut invalid = input.clone();
        invalid["payload"]["amount"] = json!(0);
        assert!(crate::ingest::write_record(&pool, subject, "fixture", &invalid).await.is_err());
        let correction = json!({
            "operation":"update_record","domain_id":"health","record_type":"meal","id":meal_id,
            "expected_revision":1,"occurred_at":now,"payload":meal
        });
        let moved = crate::ingest::write_record(&pool, subject, "fixture", &correction).await?;
        assert_eq!(moved["revision"],2);
        let moved = summarize().await?;
        assert_eq!(moved["days"][&was.date_naive().to_string()]["metrics"]["energy"]["value"].as_f64(),Some(80.0));
        assert_eq!(moved["days"][&now.date_naive().to_string()]["metrics"]["energy"]["value"].as_f64(),Some(195.0));
        db.execute(
            "UPDATE watch_tower.record SET erasure_requested_at=now()
             WHERE (subject_id,domain_id,id)=($1,'health',$2)",
            &[&subject,&meal_id],
        ).await?;
        assert_eq!(summarize().await?["total"]["metrics"]["energy"]["value"].as_f64(),Some(80.0));
        db.execute(
            "UPDATE watch_tower.record SET erasure_requested_at=NULL
             WHERE (subject_id,domain_id,id)=($1,'health',$2)",
            &[&subject,&meal_id],
        ).await?;
        assert_eq!(summarize().await?["total"]["metrics"]["energy"]["value"].as_f64(),Some(275.0));
        crate::ingest::write_record(&pool, subject, "fixture", &json!({
            "operation":"delete_record","domain_id":"health","record_type":"meal",
            "id":meal_id,"expected_revision":2
        })).await?;
        assert_eq!(summarize().await?["total"]["metrics"]["energy"]["value"].as_f64(),Some(80.0));
        db.execute(
            "INSERT INTO watch_tower.record(subject_id,domain_id,id,record_type,occurred_at,payload)
             VALUES ($1,'health','fixture-disposal','meal',$2,$3)",
            &[&subject,&was,&meal],
        ).await?;
        assert!(db.query_one(
            "SELECT watch_tower.dispose_record($1,'health','fixture-disposal')", &[&subject],
        ).await?.get::<_,bool>(0));
        assert_eq!(summarize().await?["total"]["metrics"]["energy"]["value"].as_f64(),Some(80.0));

        crate::ingest::write_record(&pool, subject, "fixture", &json!({
            "operation":"delete_record","domain_id":"health","record_type":"nutrition.observation",
            "id":imported["id"],"expected_revision":1
        })).await?;
        assert_eq!(summarize().await?["total"]["matched_count"],0);

        let library_type = crate::ingest::register_record_type(&pool, &json!({
            "domain_id":"library","kind":"book-note","unit":"note","retention_seconds":259200,
            "schema":{"type":"object"}
        })).await?["record_type"].as_str().context("missing library type")?.to_owned();
        db.batch_execute(r#"
            CREATE TABLE public.fixture_projection(
                subject_id text,domain_id text,record_type text,record_id text,
                was timestamptz, changed_to timestamptz
            );
            CREATE FUNCTION public.capture_record_change(text,text,text,text,timestamptz,timestamptz)
            RETURNS void LANGUAGE sql AS $$
                INSERT INTO public.fixture_projection VALUES ($1,$2,$3,$4,$5,$6);
            $$;
        "#).await?;
        db.execute(
            "INSERT INTO watch_tower.record_change_projection(domain_id,record_type,handler)
             VALUES ('library',$1,'public.capture_record_change(text,text,text,text,timestamptz,timestamptz)')",
            &[&library_type],
        ).await?;
        let created = crate::ingest::write_record(&pool,subject,"fixture",&json!({
            "operation":"create_record","domain_id":"library","record_type":library_type,
            "request_key":"book-note","occurred_at":was,"payload":{}
        })).await?;
        crate::ingest::write_record(&pool,subject,"fixture",&json!({
            "operation":"update_record","domain_id":"library","record_type":library_type,
            "id":created["id"],"expected_revision":1,"occurred_at":now,"payload":{}
        })).await?;
        let projections = db.query(
            "SELECT domain_id,record_id,was,changed_to FROM public.fixture_projection
             WHERE subject_id=$1 ORDER BY was NULLS FIRST",
            &[&subject],
        ).await?;
        assert_eq!(projections.len(),2);
        assert_eq!(projections[0].get::<_,Option<DateTime<Utc>>>(2),None);
        assert_eq!(projections[0].get::<_,DateTime<Utc>>(3),was);
        let projected = &projections[1];
        assert_eq!(projected.get::<_,&str>(0),"library");
        assert_eq!(projected.get::<_,&str>(1),created["id"].as_str().unwrap());
        assert_eq!(projected.get::<_,DateTime<Utc>>(2),was);
        assert_eq!(projected.get::<_,DateTime<Utc>>(3),now);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
    async fn retention_disposes_scoped_dependents_after_workflow_acknowledgement() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = crate::store::connect(&url).await?;
        let db = pool.get().await?;
        db.batch_execute(r#"
            INSERT INTO watch_tower.subject(id,timezone) VALUES ('synthetic-mvp','UTC');
            INSERT INTO watch_tower.timetable_record_type(id,domain_id,record_schema,retention)
            VALUES ('fixture-return','library','{"type":"object"}','1 hour'),
                   ('fixture-note','study','{"type":"object"}','30 days'),
                   ('fixture-session','activity','{"type":"object","required":["seconds"],
                     "properties":{"seconds":{"type":"integer","minimum":1}}}','30 days');
            INSERT INTO watch_tower.timetable_record_type(id,domain_id,record_schema,retention,disposal_policy)
            VALUES ('provider-return','library','{"type":"object"}','1 hour','provider');
            INSERT INTO watch_tower.record(subject_id,domain_id,id,record_type,occurred_at)
            VALUES ('synthetic-mvp','library','same-id','fixture-return',now()-interval '2 hours'),
                   ('synthetic-mvp','library','held-id','fixture-return',now()-interval '2 hours'),
                   ('synthetic-mvp','library','free-id','fixture-return',now()-interval '2 hours'),
                   ('synthetic-mvp','study','same-id','fixture-note',now()),
                   ('synthetic-mvp','library','provider-id','provider-return',now()-interval '2 hours');
            CREATE FUNCTION public.fixture_source_access(text,text,text,jsonb)
            RETURNS boolean LANGUAGE sql STABLE AS $$ SELECT true $$;
            INSERT INTO watch_tower.record_source_access_policy
                (domain_filter,record_id_prefix,read_check,lock_check,connector_owned)
            VALUES ('library','managed-fixture:',
                    'public.fixture_source_access(text,text,text,jsonb)',
                    'public.fixture_source_access(text,text,text,jsonb)',true);
            INSERT INTO watch_tower.record(subject_id,domain_id,id,record_type,occurred_at,source)
            VALUES ('synthetic-mvp','library','managed-fixture:receipt','fixture-return',
                    now()-interval '2 hours','ordinary-import');
            INSERT INTO watch_tower.rule_release(domain_id,rule_id,version,record_types,result_cel,model_sha256,status,created_by)
            VALUES ('library','library-test','1',ARRAY['fixture-return'],'{}',repeat('a',64),'active','test');
            INSERT INTO watch_tower.record_revision(subject_id,domain_id,record_id,revision,actor_id,operation,snapshot)
            SELECT subject_id,domain_id,id,revision,'test','created',to_jsonb(r)
            FROM watch_tower.record r WHERE id IN ('same-id','held-id','free-id');
            INSERT INTO watch_tower.rule_decision_result(domain_id,decision_id,subject_id,record_id,record_revision,
                rule_id,rule_version,model_sha256,engine_version,input_sha256,result,status)
            VALUES ('library','decision-retention','synthetic-mvp','same-id',1,'library-test','1',
                repeat('a',64),'fixture',repeat('b',64),'{"note":"erase"}','active');
            INSERT INTO watch_tower.record_retention_hold(subject_id,domain_id,record_id,authority_reference,created_by)
            VALUES ('synthetic-mvp','library','held-id','test-hold','test');
            INSERT INTO watch_tower.followup_role(domain_id,role) VALUES ('library','writer'),('study','writer');
            INSERT INTO watch_tower.followup_request(idempotency_key,subject_id,adapter_id,domain_id,record_id,
                reason_code,role,urgency,dispatch_state,workflow_run_id,assignees)
            VALUES ('retained-workflow','synthetic-mvp','library','library','same-id',
                    'review','writer','routine','dispatched','fixture-run','["somebody"]'),
                   ('sibling-followup','synthetic-mvp','study','study','same-id',
                    'review','writer','routine','pending',NULL,'[]'),
                   ('managed-source-followup','synthetic-mvp','library','library','managed-fixture:receipt',
                    'review','writer','routine','pending',NULL,'[]');
            INSERT INTO watch_tower.record_followup(idempotency_key,client_id,read_grant,write_grant)
            VALUES ('retained-workflow','fixture-client','read-grant','write-grant');
            INSERT INTO watch_tower.state_machine_definition(domain_id,machine_id,version,
                entity_key_field,initial_state,transitions,registered_by)
            VALUES ('library','fixture-machine',1,'id','{}','[]','test'),
                   ('study','fixture-machine',1,'id','{}','[]','test');
            INSERT INTO watch_tower.state_machine_current(subject_id,domain_id,machine_id,entity_id,
                definition_version,state)
            VALUES ('synthetic-mvp','library','fixture-machine','same-id',1,'{"progress":5}'),
                   ('synthetic-mvp','study','fixture-machine','same-id',1,'{"progress":10}');
            INSERT INTO watch_tower.state_machine_transition(subject_id,domain_id,machine_id,entity_id,
                input_kind,kind,source_id,event_key,schema_version,occurred_at,definition_version,
                previous_state,current_state,applied)
            VALUES ('synthetic-mvp','library','fixture-machine','same-id',
                    'record','fixture-return','record','same-id:1',1,now(),1,'{}','{"progress":5}',true),
                   ('synthetic-mvp','study','fixture-machine','same-id',
                    'record','fixture-note','record','same-id:1',1,now(),1,'{}','{"progress":10}',true);
        "#).await?;
        let mut session_ids = Vec::new();
        for (key, occurred_at) in [
            ("expired-session", Utc::now() - chrono::Duration::hours(2)),
            ("recent-session", Utc::now()),
        ] {
            let saved = crate::ingest::write_record(&pool, "synthetic-mvp","fixture", &json!({
                "operation":"create_record","domain_id":"activity","record_type":"fixture-session",
                "request_key":key,"occurred_at":occurred_at,"payload":{"seconds":200}
            })).await?;
            session_ids.push(saved["id"].as_str().context("missing session record ID")?.to_owned());
        }
        db.execute(
            "UPDATE watch_tower.timetable_record_type SET retention='1 hour'
             WHERE (domain_id,id)=('activity','fixture-session')", &[],
        ).await?;
        let outside_window = crate::ingest::write_record(&pool, "synthetic-mvp", "fixture", &json!({
            "operation":"create_record","domain_id":"activity","record_type":"fixture-session",
            "request_key":"backdated-session","occurred_at":Utc::now()-chrono::Duration::hours(2),
            "payload":{"seconds":200}
        })).await.expect_err("manual writes obey their type retention window");
        assert!(outside_window.to_string().contains("outside the registered retention window"));
        let expired_session = &session_ids[0];
        db.execute(
            "UPDATE watch_tower.record SET source='fixture:external-batch'
             WHERE (subject_id,domain_id,id)=('synthetic-mvp','activity',$1)",
            &[expired_session],
        ).await?;
        db.query_one(
            "SELECT watch_tower.register_record_source_identity(
                'synthetic-mvp','library','managed-fixture:receipt','untrusted-origin',true)",
            &[],
        ).await?;
        let retained = crate::provision::erase_record(&url, serde_json::from_value(json!({
            "subject_id":"synthetic-mvp","domain_id":"library","record_id":"managed-fixture:receipt",
            "actor_identity":"test","confirmation":"ERASE synthetic-mvp/library/managed-fixture:receipt"
        }))?).await.expect_err("a registered connector owns the source");
        assert!(retained.to_string().contains("source owner's erasure workflow"));
        assert_eq!(db.query_one(
            "SELECT watch_tower.followup_invalid_reason('managed-source-followup')", &[],
        ).await?.get::<_,&str>(0),"record_erased");
        assert_eq!(purge_expired(&pool).await?, 2);
        let waiting = db
            .query_one(
                "SELECT dispatch_state,cancellation_reason,cancellation_acknowledged_at IS NULL
             FROM watch_tower.followup_request WHERE idempotency_key='retained-workflow'",
                &[],
            )
            .await?;
        assert_eq!(waiting.get::<_, &str>(0), "cancelled");
        assert_eq!(waiting.get::<_, &str>(1), "record_erased");
        assert!(waiting.get::<_, bool>(2));
        let queue_stopped: bool = db.query_one(
            "SELECT NOT EXISTS(SELECT FROM watch_tower.record_rule_queue WHERE (domain_id,record_id)=('library','same-id'))
                AND EXISTS(SELECT FROM watch_tower.rule_evaluation_queue
                    WHERE (domain_id,record_id,status)=('library','same-id','superseded'))", &[],
        ).await?.get(0);
        assert!(queue_stopped);
        assert_eq!(purge_expired(&pool).await?, 0);
        assert!(crate::store::acknowledge_followup_cancellation(
            &pool, "retained-workflow", Some("fixture-run"), "compensation_required",
        ).await?);
        assert_eq!(purge_expired(&pool).await?, 0);
        assert!(crate::store::acknowledge_followup_cancellation(
            &pool, "retained-workflow", Some("fixture-run"), "compensation_completed",
        ).await?);
        assert!(!crate::store::acknowledge_followup_cancellation(
            &pool, "retained-workflow", Some("fixture-run"), "compensation_required",
        ).await?);
        assert!(!crate::store::acknowledge_followup_cancellation(
            &pool, "retained-workflow", Some("wrong-run"), "compensation_completed",
        ).await?);
        assert!(crate::store::acknowledge_followup_cancellation(
            &pool, "retained-workflow", Some("fixture-run"), "compensation_completed",
        ).await?);
        assert_eq!(purge_expired(&pool).await?, 1);
        let verified: bool = db.query_one(
            "SELECT NOT EXISTS(SELECT FROM watch_tower.record WHERE (domain_id,id)=('library','same-id'))
                AND NOT EXISTS(SELECT FROM watch_tower.record_revision WHERE (domain_id,record_id)=('library','same-id'))
                AND NOT EXISTS(SELECT FROM watch_tower.record_rule_queue WHERE (domain_id,record_id)=('library','same-id'))
                AND NOT EXISTS(SELECT FROM watch_tower.rule_evaluation_queue WHERE (domain_id,record_id)=('library','same-id'))
                AND NOT EXISTS(SELECT FROM watch_tower.rule_decision_result WHERE decision_id='decision-retention')
                AND NOT EXISTS(SELECT FROM watch_tower.state_machine_transition
                    WHERE (domain_id,event_key)=('library','same-id:1'))
                AND NOT EXISTS(SELECT FROM watch_tower.state_machine_current
                    WHERE (domain_id,entity_id)=('library','same-id'))
                AND EXISTS(SELECT FROM watch_tower.state_machine_current
                    WHERE (domain_id,entity_id)=('study','same-id') AND state->>'progress'='10')
                AND NOT EXISTS(SELECT FROM watch_tower.record_followup WHERE idempotency_key='retained-workflow')
                AND EXISTS(SELECT FROM watch_tower.followup_request WHERE idempotency_key='retained-workflow'
                    AND record_id LIKE 'privacy-erased:%' AND assignees='[]')
                AND EXISTS(SELECT FROM watch_tower.followup_request WHERE idempotency_key='sibling-followup'
                    AND record_id='same-id' AND dispatch_state='pending')
                AND EXISTS(SELECT FROM watch_tower.record_revision WHERE (domain_id,record_id)=('study','same-id'))
                AND EXISTS(SELECT FROM watch_tower.record WHERE (domain_id,id)=('library','held-id'))
                AND EXISTS(SELECT FROM watch_tower.record WHERE (domain_id,id)=('library','provider-id'))
                AND EXISTS(SELECT FROM watch_tower.record WHERE (domain_id,id)=('library','managed-fixture:receipt'))
                AND NOT EXISTS(SELECT FROM watch_tower.record WHERE (domain_id,id)=('activity',$1))
                AND EXISTS(SELECT FROM watch_tower.record WHERE (domain_id,id)=('activity',$2))",
            &[expired_session,&session_ids[1]],
        ).await?.get(0);
        assert!(verified);
        db.query_one("SELECT watch_tower.cancel_invalid_state_followups()", &[]).await?;
        assert!(db.query_one(
            "SELECT dispatch_state='cancelled' AND cancellation_reason='record_erased'
               FROM watch_tower.followup_request WHERE idempotency_key='managed-source-followup'", &[],
        ).await?.get::<_,bool>(0));
        Ok(())
    }
}
