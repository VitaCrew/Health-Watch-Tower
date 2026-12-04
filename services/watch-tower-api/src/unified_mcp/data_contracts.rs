use anyhow::{ensure, Context, Result};
use deadpool_postgres::Pool;
use serde_json::{json, Value};

use super::data_management::required;

pub(super) fn tools() -> Vec<Value> {
    ["check_data_contract_change", "activate_data_contract"].into_iter().map(|name| json!({
        "name":name,
        "description": if name=="check_data_contract_change" {
            "Preview compatibility and dependencies for a proposed record or series JSON Schema change."
        } else {
            "Activate a compatible schema only against the contract version and candidate digest returned by the compatibility check."
        },
        "inputSchema":{"type":"object","properties":{
            "domain_id":{"type":"string"},"storage":{"enum":["record","series"]},"type_id":{"type":"string"},
            "schema":{"type":"object"},"expected_contract_version":{"type":"integer","minimum":1},
            "candidate_digest":{"type":"string"}
        },"required":if name=="activate_data_contract" {
            json!(["domain_id","storage","type_id","schema","expected_contract_version","candidate_digest"])
        } else { json!(["domain_id","storage","type_id","schema"]) },"additionalProperties":false}
    })).collect()
}

pub(super) async fn change(
    pool: &Pool,
    subject: &str,
    args: &Value,
    activate: bool,
) -> Result<Value> {
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    let result = change_in(&tx, subject, args, activate).await?;
    tx.commit().await?;
    Ok(result)
}

pub(crate) async fn change_in(
    tx: &tokio_postgres::Transaction<'_>, subject: &str, args: &Value, activate: bool,
) -> Result<Value> {
    let domain = required(args, "domain_id")?;
    let storage = required(args, "storage")?;
    let id = required(args, "type_id")?;
    let schema = args.get("schema").context("missing schema")?;
    ensure!(
        schema.is_object() && !crate::ingest::contains_ref(schema),
        "schema must be self-contained"
    );
    let (table, key, column) = match storage {
        "record" => {
            ensure!(
                schema["type"] == "object",
                "record schema must declare type object"
            );
            ("timetable_record_type", "id", "record_schema")
        }
        "series" => ("series_profile", "kind", "sample_schema"),
        _ => anyhow::bail!("unsupported contract storage"),
    };
    jsonschema::validator_for(schema).context("invalid JSON Schema")?;
    let row = tx
        .query_opt(
            &format!(
                "SELECT {column},contract_version,write_adapter FROM watch_tower.{table}
                  WHERE (domain_id,{key})=($1,$2) FOR UPDATE"
            ),
            &[&domain, &id],
        )
        .await?
        .context("contract not found")?;
    let old: Option<Value> = row.get(0);
    let version: i64 = row.get(1);
    ensure!(
        row.get::<_, Option<&str>>(2).is_none() && !id.starts_with("generic_event_plan:"),
        "this contract is managed by its connector"
    );
    let compatible = old
        .as_ref()
        .is_some_and(|old| compatible_schema(old, schema));
    // PostgreSQL canonicalizes object key order. The digest binds the checked schema to its scope.
    let digest: String = tx.query_one(
        "SELECT encode(sha256(convert_to(jsonb_build_array($1::text,$2::text,$3::text,$4::bigint,$5::jsonb)::text,'UTF8')),'hex')",
        &[&domain,&storage,&id,&version,&schema],
    ).await?.get(0);
    let dependencies: i64 = if storage == "record" {
        tx.query_one(
            "SELECT (SELECT count(*) FROM watch_tower.rule_release WHERE domain_id=$1 AND $2=ANY(record_types) AND status='active')
                + (SELECT count(*) FROM watch_tower.recurring_action h JOIN watch_tower.timetable_goal_rule r
                   ON (r.domain_id,r.id)=(h.domain_id,h.goal_rule_id) WHERE h.domain_id=$1 AND r.record_type=$2
                   AND h.subject_id=$3 AND h.deleted_at IS NULL AND h.cel_filter IS NOT NULL)
                + (SELECT count(*) FROM watch_tower.state_machine_definition m WHERE m.domain_id=$1 AND m.enabled
                   AND m.subject_id IN ('',$3)
                   AND EXISTS(SELECT FROM jsonb_array_elements(m.transitions) t
                              WHERE t->>'input_kind'='record' AND t->>'kind'=$2))",
            &[&domain,&id,&subject],
        ).await?.get(0)
    } else {
        0
    };
    let mut result = json!({"domain_id":domain,"storage":storage,"type_id":id,"contract_version":version,
        "candidate_digest":digest,"compatible":compatible,"dependent_rules":dependencies});
    if storage == "record" && !activate {
        result["field_impact"] = field_impact(tx, domain, id, subject, old.as_ref(),schema).await?;
    }
    if activate {
        ensure!(
            args["expected_contract_version"].as_i64() == Some(version)
                && args["candidate_digest"] == digest,
            "contract version or checked candidate has changed"
        );
        ensure!(
            compatible,
            "schema change requires a new type or an explicit migration"
        );
        tx.query_one(
            "SELECT set_config('watch_tower.activating_data_contract','on',true)",
            &[],
        )
        .await?;
        let updated: i64 = tx
            .query_one(
                &format!(
                    "UPDATE watch_tower.{table} SET {column}=$3,contract_managed=true
                      WHERE (domain_id,{key})=($1,$2) RETURNING contract_version"
                ),
                &[&domain, &id, &schema],
            )
            .await?
            .get(0);
        result["contract_version"] = json!(updated);
    }
    Ok(result)
}

async fn field_impact(tx:&tokio_postgres::Transaction<'_>,domain:&str,kind:&str,subject:&str,
    old:Option<&Value>,new:&Value) -> Result<Value> {
    let rows=tx.query(
        "SELECT * FROM (
            SELECT 'rule' AS consumer,rule_id AS id,version AS version,'result' AS location,result_cel AS expression
              FROM watch_tower.rule_release WHERE domain_id=$1 AND $2=ANY(record_types) AND status='active'
            UNION ALL
            SELECT 'goal',h.id,h.revision::text,'filter',h.cel_filter
              FROM watch_tower.recurring_action h JOIN watch_tower.timetable_goal_rule g
                ON (h.domain_id,h.goal_rule_id)=(g.domain_id,g.id)
             WHERE h.domain_id=$1 AND g.record_type=$2 AND h.subject_id=$3 AND h.deleted_at IS NULL AND h.cel_filter IS NOT NULL
            UNION ALL
            SELECT 'state_machine',m.machine_id,m.version::text,'transition['||(t.ordinal-1)::text||'].'||expr.key,expr.value
              FROM watch_tower.state_machine_definition m
              CROSS JOIN LATERAL jsonb_array_elements(m.transitions) WITH ORDINALITY t(value,ordinal)
              CROSS JOIN LATERAL jsonb_each_text(t.value) expr
             WHERE m.domain_id=$1 AND m.enabled AND m.subject_id IN ('',$3)
               AND t.value->>'input_kind'='record' AND t.value->>'kind'=$2
               AND expr.key IN ('when_cel','to_state_cel')
         ) uses ORDER BY consumer,id,version,location LIMIT 101",&[&domain,&kind,&subject],
    ).await?;
    let mut changed=std::collections::BTreeSet::new();
    let old=old.unwrap_or(&Value::Null);
    for schema in [old,new] {
        if let Some(properties)=schema["properties"].as_object() {
            for field in properties.keys() {
                let required=|schema:&Value|schema["required"].as_array().is_some_and(|keys|keys.iter().any(|key|key.as_str()==Some(field.as_str())));
                if old["properties"].get(field)!=new["properties"].get(field) || required(old)!=required(new) {changed.insert(field);}
            }
        }
    }
    let entries=rows.iter().take(100).map(|row|{
        let (fields,whole)=watch_tower_core::state_machine::Expression::compile(row.get(4))
            .map(|expression|expression.payload_fields()).unwrap_or_else(|_|(Vec::new(),true));
        let affected=fields.iter().filter(|path| path.first().is_some_and(|f|changed.contains(f))).collect::<Vec<_>>();
        json!({"consumer":row.get::<_,&str>(0),"id":row.get::<_,&str>(1),"version":row.get::<_,&str>(2),
            "location":row.get::<_,&str>(3),"fields":fields,"affected_paths":affected,"type_wide":whole})
    }).collect::<Vec<_>>();
    Ok(json!({"changed_fields":changed,"uses":entries,"truncated":rows.len()>100}))
}

fn compatible_schema(old: &Value, new: &Value) -> bool {
    if old == new {
        return true;
    }
    let (Some(old), Some(new)) = (old.as_object(), new.as_object()) else {
        return false;
    };
    if old.keys().chain(new.keys()).any(|key| {
        !matches!(
            key.as_str(),
            "type"
                | "properties"
                | "required"
                | "additionalProperties"
                | "title"
                | "description"
                | "$schema"
        )
    }) || old.get("additionalProperties") != Some(&Value::Bool(false))
        || old
            .iter()
            .filter(|(name, _)| name.as_str() != "properties")
            .ne(new.iter().filter(|(name, _)| name.as_str() != "properties"))
    {
        return false;
    }
    let (Some(old), Some(new)) = (
        old.get("properties").and_then(Value::as_object),
        new.get("properties").and_then(Value::as_object),
    ) else {
        return false;
    };
    old.iter().all(|(key, value)| new.get(key) == Some(value))
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires disposable TimescaleDB in TIMETABLE_TEST_DATABASE_URL"]
async fn checked_activation_preserves_prior_contracts_and_guards_legacy_writes() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let original = json!({"type":"object","properties":{"minutes":{"type":"integer"}},"additionalProperties":false});
    let candidate = json!({"type":"object","properties":{"minutes":{"type":"integer"},"note":{"type":"string"}},"additionalProperties":false});
    let registration = json!({"domain_id":"library","kind":"session","unit":"minute",
        "retention_seconds":86400,"schema":original});
    crate::ingest::register_record_type(&pool, &registration).await?;
    let mut request =
        json!({"domain_id":"library","storage":"record","type_id":"session","schema":candidate});
    let check = change(&pool, "owner", &request, false).await?;
    assert_eq!(check["compatible"], true);
    request["expected_contract_version"] = check["contract_version"].clone();
    request["candidate_digest"] = check["candidate_digest"].clone();
    assert_eq!(
        change(&pool, "owner", &request, true).await?["contract_version"],
        2
    );
    assert!(change(&pool, "owner", &request, true).await.is_err());
    assert!(crate::ingest::register_record_type(&pool, &registration)
        .await
        .is_err());
    let db = pool.get().await?;
    let archived: Value = db
        .query_one(
            "SELECT definition->'record_schema' FROM watch_tower.data_contract_version
         WHERE (domain_id,storage,type_id,version)=('library','record','session',1)",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(archived, original);
    Ok(())
}
