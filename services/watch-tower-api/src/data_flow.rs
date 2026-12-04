mod cohort;
mod feed;
mod freshness;
mod imports;
mod positions;
mod rollup;
#[cfg(test)]
mod tests;
mod validity;

pub(crate) use positions::SourceOrder;

use anyhow::{ensure, Context, Result};
use deadpool_postgres::Pool;
use serde_json::{json, Value};

pub(crate) fn tools() -> Vec<Value> {
    vec![
        tool(
            "get_record_changes",
            "Read current record references changed since a scoped cursor.",
            json!({"record_type":{"type":"string"},"cursor":{"type":"string"},"limit":{"type":"integer"}}),
            &["record_type"],
            true,
        ),
        tool(
            "manage_record_import",
            "Stage, inspect, publish or cancel a bounded batch of record mutations.",
            json!({"operation":{"enum":["stage","preview","publish","cancel"]},"batch_id":{"type":"string"},
                    "changes":{"type":"array","maxItems":25,"items":{"type":"object"}},"preview_digest":{"type":"string"}}),
            &["operation", "batch_id"],
            false,
        ),
        tool(
            "set_record_validity",
            "Set actual effective periods for an exact retained record revision.",
            json!({"record_type":{"type":"string"},"record_id":{"type":"string"},"revision":{"type":"integer"},
                    "expected_version":{"type":"integer"},"periods":{"type":"array","items":{"type":"object"}}}),
            &[
                "record_type",
                "record_id",
                "revision",
                "expected_version",
                "periods",
            ],
            false,
        ),
        tool(
            "get_record_validity",
            "Resolve a retained record revision by effective and knowledge timestamps.",
            json!({"record_type":{"type":"string"},"record_id":{"type":"string"},"valid_at":{"type":"string"},"known_at":{"type":"string"}}),
            &["record_type", "record_id", "valid_at"],
            true,
        ),
        tool(
            "get_daily_event_counts",
            "Read opt-in UTC daily event counts with late-data invalidation.",
            json!({"kind":{"type":"string"},"start":{"type":"string","format":"date"},"end":{"type":"string","format":"date"}}),
            &["kind", "start", "end"],
            true,
        ),
        tool(
            "set_private_count_consent",
            "Set the authenticated subject's opt-in for noisy cohort counts.",
            json!({"enabled":{"type":"boolean"}}),
            &["enabled"],
            false,
        ),
    ]
}

pub(crate) fn operator_tools() -> Vec<Value> {
    vec![
        tool(
            "set_source_freshness",
            "Configure a maximum age for a registered source type.",
            json!({"subject_id":{"type":"string"},"source_id":{"type":"string"},"storage":{"enum":["event","series","record"]},
                    "type_id":{"type":"string"},"max_age_seconds":{"type":["integer","null"]}}),
            &[
                "subject_id",
                "source_id",
                "storage",
                "type_id",
                "max_age_seconds",
            ],
            false,
        ),
        tool(
            "get_processing_trace",
            "Look up payload-free processing milestones using an event trace ID.",
            json!({"subject_id":{"type":"string"},"trace_id":{"type":"string"},"state":{"enum":["error","slow"]}}),
            &["subject_id"],
            true,
        ),
        tool(
            "set_daily_event_count_profile",
            "Enable or disable bounded materialization of one event type.",
            json!({"kind":{"type":"string"},"enabled":{"type":"boolean"}}),
            &["kind", "enabled"],
            false,
        ),
        tool(
            "publish_private_event_count",
            "Publish a budgeted noisy count of consenting subjects with an event.",
            json!({"release_id":{"type":"string"},"kind":{"type":"string"},"subjects":{"type":"array","items":{"type":"string"}},
                    "start":{"type":"string"},"end":{"type":"string"}}),
            &["release_id", "kind", "subjects", "start", "end"],
            false,
        ),
    ]
}

fn tool(
    name: &str,
    description: &str,
    mut properties: Value,
    required: &[&str],
    read_only: bool,
) -> Value {
    properties["domain_id"] = json!({"type":"string"});
    let mut required = required.to_vec();
    required.push("domain_id");
    json!({"name":name,"description":description,"inputSchema":{"type":"object","properties":properties,
        "required":required,"additionalProperties":false},"annotations":{"readOnlyHint":read_only}})
}

pub(crate) async fn execute(
    pool: &Pool,
    subject: &str,
    client: &str,
    actor: &str,
    bindings: &crate::store::AccountBindings,
    name: &str,
    args: &Value,
) -> Result<Option<Value>> {
    let result = match name {
        "get_record_changes" => feed::read(pool, subject, client, actor, bindings, args).await?,
        "manage_record_import" => {
            imports::run(pool, subject, client, actor, bindings, args).await?
        }
        "set_record_validity" | "get_record_validity" => {
            validity::run(pool, subject, bindings, args, name == "set_record_validity").await?
        }
        "get_daily_event_counts" => rollup::read(pool, subject, args).await?,
        "set_private_count_consent" => cohort::consent(pool, subject, client, args).await?,
        "set_source_freshness" => freshness::configure(pool, args).await?,
        "get_processing_trace" => processing_trace(pool, args).await?,
        "set_daily_event_count_profile" => rollup::configure(pool, args).await?,
        "publish_private_event_count" => cohort::publish(pool, args).await?,
        _ => return Ok(None),
    };
    Ok(Some(result))
}

pub(crate) use freshness::enrich;

pub(crate) fn field<'a>(args: &'a Value, key: &str) -> Result<&'a str> {
    args[key]
        .as_str()
        .filter(|s| (1..=160).contains(&s.len()) && !s.chars().any(char::is_control))
        .with_context(|| format!("invalid {key}"))
}

pub(crate) fn allowed_fields(args: &Value, fields: &[&str]) -> Result<()> {
    ensure!(
        args.as_object()
            .is_some_and(|object| object.keys().all(|key| fields.contains(&key.as_str()))),
        "unexpected request field"
    );
    Ok(())
}

async fn processing_trace(pool: &Pool, args: &Value) -> Result<Value> {
    let domain = field(args, "domain_id")?;
    let subject = field(args, "subject_id")?;
    let db = pool.get().await?;
    if args.get("trace_id").is_none() {
        let state = args["state"].as_str().unwrap_or("error");
        ensure!(matches!(state, "error" | "slow"), "invalid trace state");
        let rows=db.query("SELECT k.trace_id::text,k.reserved_at,k.queued_at,k.storage_failed_at
            FROM watch_tower.ingest_event_key k JOIN watch_tower.ingest_type t USING(domain_id,kind,schema_version)
            WHERE (k.subject_id,k.domain_id)=($1,$2) AND k.trace_id IS NOT NULL
                AND k.reserved_at>=now()-interval '7 days' AND k.occurred_at>=watch_tower.retention_cutoff(t.retention)
                AND CASE WHEN $3='error' THEN k.storage_failed_at IS NOT NULL
                         ELSE NOT k.persisted AND k.storage_failed_at IS NULL
                           AND coalesce(k.queued_at,k.reserved_at)<now()-interval '5 minutes' END
            ORDER BY coalesce(k.storage_failed_at,k.queued_at,k.reserved_at) DESC,k.trace_id LIMIT 100",
            &[&subject,&domain,&state]).await?;
        let items = rows
            .iter()
            .map(|row| {
                json!({"trace_id":row.get::<_,String>(0),
            "admitted_at":row.get::<_,Option<chrono::DateTime<chrono::Utc>>>(1),
            "broker_confirmed_at":row.get::<_,Option<chrono::DateTime<chrono::Utc>>>(2),
            "storage_failed_at":row.get::<_,Option<chrono::DateTime<chrono::Utc>>>(3)})
            })
            .collect::<Vec<_>>();
        return Ok(json!({"state":state,"items":items}));
    }
    ensure!(args.get("state").is_none(), "select trace ID or state");
    let trace = field(args, "trace_id")?;
    let row=db.query_opt(
        "SELECT k.reserved_at,k.queued_at,e.received_at,k.storage_failed_at,q.state,
            (SELECT min(f.processed_at) FROM watch_tower.state_machine_transition f
               WHERE (f.subject_id,f.domain_id,f.kind,f.source_id,f.event_key)=
                     (k.subject_id,k.domain_id,k.kind,k.source_id,k.event_key) AND f.input_kind='event'),
            (SELECT min(w.created_at) FROM watch_tower.state_rule_followup f
               JOIN watch_tower.followup_request w USING(idempotency_key,subject_id,domain_id)
               WHERE (f.subject_id,f.domain_id,f.kind,f.source_id,f.input_key)=
                     (k.subject_id,k.domain_id,k.kind,k.source_id,k.event_key) AND f.input_kind='event')
          FROM watch_tower.ingest_event_key k
          JOIN watch_tower.ingest_type t USING(domain_id,kind,schema_version)
          LEFT JOIN watch_tower.ingest_event e
            ON (e.subject_id,e.domain_id,e.kind,e.source_id,e.event_key,e.occurred_at)=
               (k.subject_id,k.domain_id,k.kind,k.source_id,k.event_key,k.occurred_at)
          LEFT JOIN watch_tower.event_quality_decision q
            ON (q.subject_id,q.domain_id,q.kind,q.source_id,q.event_key)=
               (k.subject_id,k.domain_id,k.kind,k.source_id,k.event_key)
          WHERE (k.subject_id,k.domain_id,k.trace_id)=($1,$2,$3::text::uuid)
            AND k.occurred_at>=watch_tower.retention_cutoff(t.retention)",
        &[&subject,&domain,&trace],
    ).await?.context("trace unavailable")?;
    let at = |i| row.get::<_, Option<chrono::DateTime<chrono::Utc>>>(i);
    Ok(
        json!({"trace_id":trace,"admitted_at":at(0),"broker_confirmed_at":at(1),"stored_at":at(2),
        "storage_failed_at":at(3),"quality_state":row.get::<_,Option<String>>(4),"state_evaluated_at":at(5),"followup_created_at":at(6)}),
    )
}

pub(crate) async fn maintain(pool: &Pool) -> Result<()> {
    let db = pool.get().await?;
    db.execute("WITH expired AS MATERIALIZED (
            SELECT e.subject_id,e.domain_id,e.record_type,e.position FROM watch_tower.record_feed_entry e
            WHERE e.changed_at<now()-interval '7 days' ORDER BY e.changed_at LIMIT 1000
        ), bounds AS (
            SELECT subject_id,domain_id,record_type,max(position) AS floor FROM expired GROUP BY subject_id,domain_id,record_type
        ), advanced AS (
            UPDATE watch_tower.record_feed_head h SET floor=greatest(h.floor,b.floor)
            FROM bounds b WHERE (h.subject_id,h.domain_id,h.record_type)=(b.subject_id,b.domain_id,b.record_type)
            RETURNING h.subject_id,h.domain_id,h.record_type,h.floor
        )
        DELETE FROM watch_tower.record_feed_entry e USING advanced a
        WHERE (e.subject_id,e.domain_id,e.record_type)=(a.subject_id,a.domain_id,a.record_type) AND e.position<=a.floor", &[]).await?;
    db.execute("DELETE FROM watch_tower.record_import_batch WHERE ctid IN
        (SELECT ctid FROM watch_tower.record_import_batch WHERE expires_at<=now() ORDER BY expires_at LIMIT 1000)", &[]).await?;
    Ok(())
}
