use anyhow::{ensure, Context, Result};
use deadpool_postgres::Pool;
use serde_json::{json, Value};

pub(super) fn tools() -> Vec<Value> {
    vec![json!({
        "name": "describe_data_type",
        "description": "Describe one registered record, event, or series type, including its schema and write contract. For an event without a requested version, return its highest active schema version.",
        "annotations": {"readOnlyHint": true},
        "inputSchema": {
            "type": "object",
            "properties": {
                "domain_id": {"type": "string", "minLength": 1, "maxLength": 160},
                "storage": {"enum": ["record", "event", "series"]},
                "type_id": {"type": "string", "minLength": 1, "maxLength": 160},
                "schema_version": {"type": "integer", "minimum": 1, "maximum": 2147483647}
            },
            "required": ["domain_id", "storage", "type_id"]
        }
    }), json!({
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
    })]
}

pub(super) async fn describe_type(pool: &Pool, args: &Value) -> Result<Value> {
    let domain = required(args, "domain_id")?;
    let storage = required(args, "storage")?;
    let type_id = required(args, "type_id")?;
    let version = args.get("schema_version").map(|value| {
        let version = value.as_i64().context("schema_version must be an integer")?;
        ensure!(storage == "event" && (1..=i64::from(i32::MAX)).contains(&version),
            "schema_version must be a positive event schema version");
        Ok::<_, anyhow::Error>(version)
    }).transpose()?;
    let (id_field, contract) = match storage {
        "record" => ("record_type", json!({
            "tool": "write_data_record",
            "operations": ["create_record", "update_record", "delete_record"],
            "optional_create_source_identity": ["source_id", "source_record_id"],
            "correction_requires": ["id", "expected_revision"]
        })),
        "event" => ("kind", json!({
            "tool": "write_data_event",
            "required_fields": ["source_id", "event_key", "schema_version", "occurred_at", "payload"],
            "retry_matches_original": true
        })),
        "series" => ("kind", json!({
            "tool": "write_data_series",
            "batch_fields": ["source_id", "idempotency_key", "samples"],
            "parent_fields_when_required": ["parent_record_id", "parent_source_identity"]
        })),
        _ => anyhow::bail!("unsupported storage"),
    };
    let entries = crate::ingest::list_types(pool, Some(domain)).await?;
    let mut entry = entries.as_array().context("invalid data type catalog")?
        .iter()
        .filter(|entry| {
            entry["storage"] == storage && entry[id_field] == type_id
                && version.is_none_or(|version| entry["schema_version"].as_i64() == Some(version))
        })
        .max_by_key(|entry| entry["schema_version"].as_i64())
        .cloned()
        .context("registered data type not found")?;
    entry["write_contract"] = contract;
    Ok(entry)
}

pub(super) async fn source_overview(pool: &Pool, subject: &str, args: &Value) -> Result<Value> {
    let domain = required(args, "domain_id")?;
    let after = args.get("after_source_id")
        .map(|_| required(args, "after_source_id")).transpose()?;
    let db = pool.get().await?;
    let rows = db.query(
        "WITH sources AS (
            SELECT coalesce(c.source_id,s.source_id) AS source_id, c.mode,
                CASE WHEN c.revoked_at IS NOT NULL THEN 'revoked'
                     WHEN c.code_hash IS NOT NULL THEN CASE WHEN c.expires_at<=now() THEN 'expired' ELSE 'pending' END
                     WHEN c.source_id IS NOT NULL AND c.claimed_at IS NULL
                       THEN CASE WHEN c.expires_at<=now() THEN 'expired' ELSE 'pending' END
                     WHEN s.source_id IS NOT NULL AND watch_tower.ingest_source_active(s)
                       AND (c.source_id IS NULL OR c.write_grant_id=s.write_grant_id) THEN 'active'
                     ELSE 'inactive' END AS status,
                coalesce(s.allowed_kinds,ARRAY(SELECT jsonb_array_elements_text(c.scope->'allowed_kinds'))) AS events,
                coalesce(s.allowed_series_kinds,ARRAY(SELECT jsonb_array_elements_text(c.scope->'allowed_series_kinds'))) AS series,
                coalesce(s.allowed_record_types,ARRAY(SELECT jsonb_array_elements_text(c.scope->'allowed_record_types'))) AS records
            FROM (SELECT * FROM watch_tower.data_connection WHERE subject_id=$1 AND domain_id=$2) c
            FULL JOIN (SELECT * FROM watch_tower.ingest_source WHERE subject_id=$1 AND domain_id=$2) s USING(source_id)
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
            'last_stored_at', CASE t.storage
                WHEN 'event' THEN (SELECT max(received_at) FROM watch_tower.ingest_event e
                    WHERE (e.subject_id,e.domain_id,e.source_id,e.kind)=($1,$2,t.source_id,t.type_id))
                WHEN 'series' THEN (SELECT max(recorded_at) FROM watch_tower.series_batch b
                    WHERE (b.subject_id,b.domain_id,b.source_id,b.kind)=($1,$2,t.source_id,t.type_id))
                WHEN 'record' THEN (SELECT max(r.updated_at)
                    FROM watch_tower.record_source_erasure_identity i
                    JOIN watch_tower.retained_record r USING (subject_id,domain_id)
                    WHERE r.id=i.record_id
                        AND (i.subject_id,i.domain_id,i.registered_source_id,r.record_type)=($1,$2,t.source_id,t.type_id))
                END,
            'last_event_storage_failure_at',CASE WHEN t.storage='event' THEN
                (SELECT max(storage_failed_at) FROM watch_tower.ingest_event_key k
                 WHERE (k.subject_id,k.domain_id,k.source_id,k.kind)=($1,$2,t.source_id,t.type_id))
                END
        ) ORDER BY t.storage,t.type_id) FILTER(WHERE t.type_id IS NOT NULL),'[]'::jsonb)
        FROM page p LEFT JOIN types t USING(source_id) LEFT JOIN overlap o USING(storage,type_id)
        GROUP BY p.source_id,p.mode,p.status ORDER BY p.source_id",
        &[&subject, &domain, &after],
    ).await?;
    let more = rows.len() > 50;
    let items: Vec<_> = rows.iter().take(50).map(|row| json!({
        "source_id": row.get::<_, String>(0),
        "mode": row.get::<_, Option<String>>(1),
        "status": row.get::<_, String>(2),
        "types": row.get::<_, Value>(3)
    })).collect();
    let next = if more { items.last().map(|item| &item["source_id"]) } else { None };
    Ok(json!({"items": items, "next_after_source_id": next}))
}

fn required<'a>(args: &'a Value, name: &str) -> Result<&'a str> {
    args[name].as_str()
        .filter(|value| !value.is_empty() && value.len() <= 160 && !value.chars().any(char::is_control))
        .with_context(|| format!("invalid {name}"))
}
