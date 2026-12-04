use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio_postgres::Transaction;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Release {
    manifest: Manifest,
    expected_active_version: Option<String>,
    candidate_digest: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    domain_id: String,
    version: String,
    actor: String,
    #[serde(default)]
    contracts: Vec<Value>,
    #[serde(default)]
    rules: Vec<Rule>,
    #[serde(default)]
    roles: Vec<String>,
    #[serde(default)]
    state_machines: Vec<String>,
    #[serde(default)]
    goal_templates: Vec<String>,
    #[serde(default)]
    field_edit: Vec<FieldEdit>,
    #[serde(default)]
    measures: Vec<Measure>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    rule_id: String,
    version: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FieldEdit {
    record_type: String,
    fields: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Measure {
    kind: String,
    policy: Value,
}

pub(crate) async fn run(database_url: &str, input: &[u8], activate: bool) -> Result<Value> {
    ensure!(input.len() <= 256 * 1024, "domain release exceeds 256 KiB");
    let request: Release = serde_json::from_slice(input)?;
    let raw: Value = serde_json::from_slice(input)?;
    let manifest = &request.manifest;
    let domain = &manifest.domain_id;
    let version = &manifest.version;
    for label in [domain, version, &manifest.actor] {
        ensure!(
            !label.is_empty() && label.len() <= 128 && !label.chars().any(char::is_control),
            "invalid release identifier"
        );
    }
    ensure!(
        manifest.contracts.len()
            + manifest.rules.len()
            + manifest.roles.len()
            + manifest.state_machines.len()
            + manifest.goal_templates.len()
            + manifest.field_edit.len()
            + manifest.measures.len()
            <= 64,
        "too many domain release entries"
    );
    let pool = crate::store::connect(database_url).await?;
    let mut connection = pool.get().await?;
    let tx = connection.transaction().await?;
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended('domain-data-release:' || $1::text,0))",
        &[domain],
    )
    .await?;
    let active: Option<String> = tx
        .query_opt(
            "SELECT version FROM watch_tower.domain_data_release WHERE domain_id=$1 AND active",
            &[domain],
        )
        .await?
        .map(|row| row.get(0));
    let digest: String=tx.query_one(
        "SELECT encode(sha256(convert_to(jsonb_build_array($1::jsonb,$2::text)::text,'UTF8')),'hex')",
        &[&raw["manifest"],&request.expected_active_version],
    ).await?.get(0);
    if let Some(row)=tx.query_opt(
        "SELECT digest,active FROM watch_tower.domain_data_release WHERE (domain_id,version)=($1,$2)",&[domain,version],
    ).await? {
        ensure!(row.get::<_,String>(0)==digest && row.get::<_,bool>(1),"release version is immutable");
        if activate { ensure!(request.candidate_digest.as_deref()==Some(&digest),"checked candidate digest is required"); }
        return Ok(json!({"status":"active","version":version,"candidate_digest":digest,"replayed":true}));
    }
    ensure!(
        active == request.expected_active_version,
        "active domain release version changed"
    );
    if activate {
        ensure!(
            request.candidate_digest.as_deref() == Some(&digest),
            "checked candidate digest is required"
        );
    }
    dependencies(&tx, manifest).await?;
    let mut contracts = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for args in &manifest.contracts {
        let mut args = args.clone();
        let object = args
            .as_object_mut()
            .context("contract entry must be an object")?;
        object.insert("domain_id".into(), json!(domain));
        ensure!(
            seen.insert((args["storage"].to_string(), args["type_id"].to_string())),
            "duplicate contract entry"
        );
        let checked = crate::unified_mcp::data_contracts::change_in(&tx, "", &args, false).await?;
        ensure!(
            checked["compatible"] == true
                && checked["contract_version"] == args["expected_contract_version"],
            "incompatible contract or version changed for {}",
            args["type_id"]
        );
        if activate {
            args["candidate_digest"] = checked["candidate_digest"].clone();
            contracts
                .push(crate::unified_mcp::data_contracts::change_in(&tx, "", &args, true).await?);
        } else {
            contracts.push(checked);
        }
    }
    for field in &manifest.field_edit {
        ensure!(
            seen.insert(("field_edit".into(), field.record_type.clone())),
            "duplicate field policy"
        );
        let fields = field
            .fields
            .as_object()
            .context("field edit policy must be an object")?;
        ensure!(
            !fields.is_empty()
                && fields.len() <= 64
                && fields.iter().all(|(name, owner)| !name.is_empty()
                    && name.len() <= 64
                    && matches!(owner.as_str(), Some("source" | "user"))),
            "invalid field edit policy"
        );
        let row=tx.query_opt("SELECT record_schema,field_edit_policy FROM watch_tower.timetable_record_type
            WHERE (domain_id,id)=($1,$2) AND write_adapter IS NULL AND NOT (record_change_policy ? 'preserve_payload') FOR UPDATE",
            &[domain,&field.record_type]).await?.context("field edit record type unavailable")?;
        let schema: Option<Value> = row.get(0);
        let existing: Option<Value> = row.get(1);
        ensure!(
            existing.is_none() || existing.as_ref() == Some(&field.fields),
            "field ownership is immutable for an enrolled type"
        );
        ensure!(
            schema
                .as_ref()
                .and_then(|s| s["properties"].as_object())
                .is_some_and(|props| fields.keys().all(|name| props.contains_key(name))),
            "field policy names an unregistered property"
        );
        if activate {
            tx.execute("UPDATE watch_tower.timetable_record_type SET field_edit_policy=$3 WHERE (domain_id,id)=($1,$2)",
            &[domain,&field.record_type,&field.fields]).await?;
        }
    }
    for measure in &manifest.measures {
        ensure!(
            seen.insert(("measure".into(), measure.kind.clone())),
            "duplicate measure"
        );
        let row = tx
            .query_opt(
                "SELECT unit,measure_policy FROM watch_tower.series_profile
            WHERE (domain_id,kind)=($1,$2) AND write_adapter IS NULL FOR UPDATE",
                &[domain, &measure.kind],
            )
            .await?
            .context("measure series type unavailable")?;
        let unit: &str = row.get(0);
        let existing: Option<Value> = row.get(1);
        crate::measure::validate(&measure.policy, unit)?;
        ensure!(
            existing.is_none() || existing.as_ref() == Some(&measure.policy),
            "measure semantics require a new series type"
        );
        if activate {
            tx.execute("UPDATE watch_tower.series_profile SET measure_policy=$3 WHERE (domain_id,kind)=($1,$2)",
            &[domain,&measure.kind,&measure.policy]).await?;
        }
    }
    if activate {
        for rule in &manifest.rules {
            let published = crate::rules::from_registered(
                &tx,
                domain,
                &rule.rule_id,
                &rule.version,
                &manifest.actor,
            )
            .await?;
            crate::rules::publish_in(&tx, published).await?;
        }
        tx.execute(
            "UPDATE watch_tower.domain_data_release SET active=false WHERE domain_id=$1 AND active",
            &[domain],
        )
        .await?;
        tx.execute("INSERT INTO watch_tower.domain_data_release(domain_id,version,digest,manifest) VALUES($1,$2,$3,$4)",
            &[domain,version,&digest,&raw["manifest"]]).await?;
    }
    tx.commit().await?;
    Ok(
        json!({"status":if activate {"active"} else {"ready"},"domain_id":domain,"version":version,
        "candidate_digest":digest,"contracts":contracts,"active_version":if activate {Some(version)} else {active.as_ref()}}),
    )
}

async fn dependencies(tx: &Transaction<'_>, manifest: &Manifest) -> Result<()> {
    for (table, key, entries) in [
        ("followup_role", "role", &manifest.roles),
        (
            "state_machine_definition",
            "machine_id",
            &manifest.state_machines,
        ),
        ("timetable_goal_rule", "id", &manifest.goal_templates),
    ] {
        let qualifier = if table == "state_machine_definition" {
            " AND current.subject_id='' AND current.enabled"
        } else {
            ""
        };
        let sql=format!("SELECT requested.id FROM unnest($2::text[]) requested(id) WHERE NOT EXISTS
            (SELECT FROM watch_tower.{table} current WHERE current.domain_id=$1 AND current.{key}=requested.id{qualifier}) LIMIT 1");
        if let Some(row) = tx.query_opt(&sql, &[&manifest.domain_id, entries]).await? {
            anyhow::bail!("missing {table} dependency {}", row.get::<_, String>(0));
        }
    }
    let mut seen = std::collections::BTreeSet::new();
    for rule in &manifest.rules {
        ensure!(seen.insert(&rule.rule_id), "duplicate rule entry");
        crate::rules::from_registered(
            tx,
            &manifest.domain_id,
            &rule.rule_id,
            &rule.version,
            &manifest.actor,
        )
        .await?;
    }
    Ok(())
}
