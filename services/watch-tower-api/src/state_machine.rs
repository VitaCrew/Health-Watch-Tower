use std::collections::HashMap;

use anyhow::{ensure, Context, Result};
use deadpool_postgres::Pool;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use watch_tower_core::state_machine::{
    expression_context, state_json, to_cel, CelValue, EvaluationContext, Expression,
};

pub fn tools() -> Vec<Value> {
    vec![
        json!({"name":"register_event_type","description":"Register a versioned JSON event form in an authorized domain. MCP agents and device gateways use the same event type registry.",
                "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string","minLength":1},"kind":{"type":"string","minLength":1},"unit":{"type":"string","minLength":1},"retention_seconds":{"type":"integer","minimum":1,"maximum":31536000000_i64},"schema":{"type":"object"},"quantity_field":{"type":"string"}},"required":["domain_id","kind","unit","retention_seconds","schema"],"additionalProperties":false}}),
        json!({"name":"register_state_machine","description":"Register a versioned state machine for any domain. Evaluate CEL over a record or event payload and current state. Omit entity_key_field for a single state per subject.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"machine_id":{"type":"string"},"entity_key_field":{"type":"string"},"initial_state":{},"transitions":{"type":"array","minItems":1,"maxItems":128,"items":{"type":"object","properties":{"kind":{"type":"string"},"input_kind":{"enum":["event","record"]},"record_operation":{"enum":["created","corrected","deleted"]},"from_state":{},"to_state":{},"to_state_cel":{"type":"string","minLength":1,"maxLength":2048},"when_cel":{"type":"string","minLength":1,"maxLength":2048},
                "follow_up":{"type":"object","properties":{"reason_code":{"type":"string","maxLength":64},"role":{"type":"string","pattern":"^[a-z0-9_]{1,64}$"},"urgency":{"enum":["routine","soon","urgent"]}},"required":["reason_code","role","urgency"],"additionalProperties":false}},"required":["kind","when_cel"],"oneOf":[{"required":["to_state"]},{"required":["to_state_cel"]}],"additionalProperties":false}}},"required":["domain_id","machine_id","initial_state","transitions"],"additionalProperties":false}}),
        json!({"name":"get_state_machine_state","description":"Read the current state and revision for one entity in a registered state machine. Returns the registered initial state when no event has transitioned it yet.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"machine_id":{"type":"string"},"entity_id":{"type":"string"},"include_evidence":{"type":"boolean"}},"required":["domain_id","machine_id"],"additionalProperties":false},"annotations":{"readOnlyHint":true}}),
    ]
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum InputKind {
    #[default]
    Event,
    Record,
}

impl InputKind {
    fn name(self) -> &'static str {
        match self {
            Self::Event => "event",
            Self::Record => "record",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RecordOperation {
    Created,
    Corrected,
    Deleted,
}

impl RecordOperation {
    fn parse(operation: &str) -> Result<Self> {
        match operation {
            "created" => Ok(Self::Created),
            "corrected" => Ok(Self::Corrected),
            "deleted" => Ok(Self::Deleted),
            _ => anyhow::bail!("unknown record revision operation"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Transition {
    kind: String,
    #[serde(default)]
    input_kind: InputKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    record_operation: Option<RecordOperation>,
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    from_state: Option<Value>,
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    to_state: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    to_state_cel: Option<String>,
    when_cel: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    follow_up: Option<FollowupAction>,
}

fn present_value<'de, D: serde::Deserializer<'de>>(
    de: D,
) -> std::result::Result<Option<Value>, D::Error> {
    Value::deserialize(de).map(Some)
}

impl Transition {
    fn accepts(&self, input: &Input<'_>) -> bool {
        self.input_kind == input.input_kind
            && self.kind == input.kind
            && match self.record_operation {
                Some(operation) => input.record_operation == Some(operation),
                None => input.current,
            }
    }

    fn next_state(&self, context: &EvaluationContext) -> Result<Option<Value>> {
        if let Some(expression) = &self.to_state_cel {
            let value = Expression::compile(expression)?.evaluate(context)?;
            let Some(value) = value else { return Ok(None) };
            let mut budget = 65_536;
            return Ok(state_json(&value, 0, &mut budget));
        }
        Ok(self.to_state.clone())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FollowupAction {
    reason_code: String,
    urgency: String,
    role: String,
}

struct Input<'a> {
    subject: &'a str,
    domain: &'a str,
    kind: &'a str,
    input_kind: InputKind,
    source: &'a str,
    key: &'a str,
    origin_key: &'a str,
    origin_revision: i64,
    schema_version: i32,
    occurred_at: chrono::DateTime<chrono::Utc>,
    payload: &'a Value,
    record_operation: Option<RecordOperation>,
    current: bool,
    entity_payload: &'a Value,
}

pub async fn register(
    pool: &Pool,
    principal: &crate::auth::Principal,
    subject: &str,
    expected_write_grant: Option<&str>,
    args: &Value,
) -> Result<Value> {
    let domain = required(args, "domain_id")?;
    let machine = required(args, "machine_id")?;
    let key_field = args["entity_key_field"].as_str().unwrap_or_default();
    ensure_identifier("domain_id", domain)?;
    ensure_identifier("machine_id", machine)?;
    if !key_field.is_empty() {
        ensure_identifier("entity_key_field", key_field)?;
    }
    let initial_state = args.get("initial_state").context("missing initial_state")?;
    ensure!(
        to_cel(initial_state).is_some(),
        "initial_state contains an unsupported CEL value"
    );
    let transitions: Vec<Transition> =
        serde_json::from_value(args["transitions"].clone()).context("invalid transitions")?;
    ensure!(
        !transitions.is_empty() && transitions.len() <= 128,
        "transitions must contain 1 to 128 rules"
    );
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    let reserved: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT FROM watch_tower.state_machine_definition
         WHERE (subject_id,domain_id,machine_id)=('',$1,$2) AND visibility_handler IS NOT NULL)",
            &[&domain, &machine],
        )
        .await?
        .get(0);
    ensure!(
        !reserved,
        "state machine is managed by a registered connector"
    );

    ensure!(
        crate::store::lock_active_subject(&*tx, subject).await?,
        "subject is unavailable"
    );
    let (read_grant, read_version) = crate::store::lock_domain_consent(
        &tx,
        subject,
        &principal.client_id,
        domain,
        "records.read",
        None,
    )
    .await?;
    let (write_grant, write_version) = crate::store::lock_domain_consent(
        &tx,
        subject,
        &principal.client_id,
        domain,
        "records.write",
        expected_write_grant,
    )
    .await?;
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended(
           jsonb_build_array('state-machine',$1::text,$2::text,$3::text)::text,0))",
        &[&subject, &domain, &machine],
    )
    .await?;
    let type_rows = tx
        .query(
            "SELECT 'event',t.kind,t.schema FROM watch_tower.ingest_type t
          WHERE t.domain_id=$1 AND t.enabled AND t.schema_version=(
            SELECT max(v.schema_version) FROM watch_tower.ingest_type v
             WHERE (v.domain_id,v.kind)=(t.domain_id,t.kind) AND v.enabled)
         UNION ALL
         SELECT 'record',id,record_schema FROM watch_tower.timetable_record_type
          WHERE domain_id=$1 AND record_schema IS NOT NULL",
            &[&domain],
        )
        .await?;
    let types: HashMap<_, Value> = type_rows
        .into_iter()
        .map(|row| {
            (
                (row.get::<_, String>(0), row.get::<_, String>(1)),
                row.get(2),
            )
        })
        .collect();
    let mut seen = std::collections::HashSet::new();
    for transition in &transitions {
        ensure_identifier("kind", &transition.kind)?;
        let key = (
            transition.input_kind.name().to_owned(),
            transition.kind.clone(),
        );
        let schema = types.get(&key).with_context(|| {
            format!(
                "{} type {} is not registered in domain {domain}",
                key.0, key.1
            )
        })?;
        if !key_field.is_empty() {
            ensure!(
                schema["properties"][key_field]["type"] == "string"
                    && schema["required"].as_array().is_some_and(|required| {
                        required.iter().any(|name| name.as_str() == Some(key_field))
                    }),
                "entity_key_field must be a required string property in every input schema"
            );
        }
        ensure!(
            transition.record_operation.is_none() || transition.input_kind == InputKind::Record,
            "record_operation requires input_kind=record"
        );
        ensure!(
            transition.to_state.is_some() != transition.to_state_cel.is_some(),
            "provide exactly one of to_state and to_state_cel"
        );
        ensure!(
            [transition.from_state.as_ref(), transition.to_state.as_ref()]
                .into_iter()
                .flatten()
                .all(|value| to_cel(value).is_some()),
            "transition states contain an unsupported CEL value"
        );
        Expression::guard(&transition.when_cel)?;
        if let Some(expression) = &transition.to_state_cel {
            Expression::compile(expression)?;
        }
        if let Some(action) = &transition.follow_up {
            ensure!(
                transition.record_operation != Some(RecordOperation::Deleted),
                "a deleted record cannot request a follow-up"
            );
            let request = watch_tower_core::followups::FollowupRequest {
                idempotency_key: "validation".into(),
                subject_id: subject.into(),
                adapter_id: domain.into(),
                record_id: "validation".into(),
                record_revision: 1,
                reason_code: action.reason_code.clone(),
                role: action.role.clone(),
                urgency: action.urgency.clone(),
            };
            ensure!(
                action.reason_code != "goal_missed" && request.is_valid(),
                "invalid CEL follow-up"
            );
            ensure!(
                crate::store::followup_role_registered(&*tx, domain, &action.role).await?,
                "follow-up role is not registered for this domain"
            );
        }
        ensure!(
            seen.insert((
                transition.input_kind,
                &transition.kind,
                transition.record_operation,
                &transition.from_state
            )),
            "only one transition per input type, record_operation and from_state is allowed"
        );
    }
    let version: i32 = tx
        .query_one(
            "SELECT COALESCE(MAX(version),0)+1 FROM watch_tower.state_machine_definition
         WHERE (subject_id,domain_id,machine_id)=($1,$2,$3)",
            &[&subject, &domain, &machine],
        )
        .await?
        .get(0);
    tx.execute(
        "UPDATE watch_tower.state_machine_definition SET enabled=false
         WHERE (subject_id,domain_id,machine_id)=($1,$2,$3) AND enabled",
        &[&subject, &domain, &machine],
    )
    .await?;
    let transitions_json = serde_json::to_value(&transitions)?;
    tx.execute(
        "INSERT INTO watch_tower.state_machine_definition
         (subject_id,domain_id,machine_id,version,entity_key_field,initial_state,
          transitions,registered_by,consent_client_id,consent_read_version,consent_write_version,
          consent_read_grant,consent_write_grant)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)",
        &[
            &subject,
            &domain,
            &machine,
            &version,
            &key_field,
            initial_state,
            &transitions_json,
            &principal.actor_id,
            &principal.client_id,
            &read_version,
            &write_version,
            &read_grant,
            &write_grant,
        ],
    )
    .await?;
    tx.commit().await?;
    Ok(
        json!({"domain_id":domain,"machine_id":machine,"version":version,"transitions":transitions.len()}),
    )
}

pub async fn get_state(pool: &Pool, subject: &str, args: &Value) -> Result<Value> {
    let domain = required(args, "domain_id")?;
    let machine = required(args, "machine_id")?;
    let entity = args["entity_id"].as_str().unwrap_or(subject);
    let evidence = args["include_evidence"].as_bool().unwrap_or(false);
    let client = pool.get().await?;
    let row = client.query_opt(
        "SELECT v.state,v.revision,v.definition_version,v.updated_at,x.evidence
         FROM watch_tower.read_state_machine_current($1,$2,$3,$4) v
         LEFT JOIN LATERAL (
           SELECT jsonb_build_object('input_kind',t.input_kind,'kind',t.kind,'record_id',t.origin_record_id,
               'source_id',t.source_id,'input_key',t.event_key,'schema_version',t.schema_version,
               'definition_version',t.definition_version,'transition_index',t.transition_index,
               'occurred_at',t.occurred_at,'processed_at',t.processed_at) AS evidence
           FROM watch_tower.state_valid_transition($1,$2,$3,$4) t
           JOIN watch_tower.state_machine_definition d ON
               (d.subject_id,d.domain_id,d.machine_id,d.version)=(t.definition_owner,t.domain_id,t.machine_id,t.definition_version)
           JOIN watch_tower.state_machine_current c ON
               (c.subject_id,c.domain_id,c.machine_id,c.entity_id)=(t.subject_id,t.domain_id,t.machine_id,t.entity_id)
           JOIN watch_tower.state_machine_definition current_definition ON
               (current_definition.subject_id,current_definition.domain_id,current_definition.machine_id,current_definition.version)=
               (c.definition_owner,c.domain_id,c.machine_id,c.definition_version)
           WHERE $5 AND d.visibility_handler IS NULL AND current_definition.visibility_handler IS NULL
             AND t.definition_version=v.definition_version AND t.current_state=v.state
         ) x ON $5",
        &[&subject,&domain,&machine,&entity,&evidence],
    ).await?;
    if let Some(row) = row {
        let mut value = json!({"domain_id":domain,"machine_id":machine,"entity_id":entity,"state":row.get::<_,Value>(0),"revision":row.get::<_,i64>(1),"definition_version":row.get::<_,i32>(2),"updated_at":row.get::<_,chrono::DateTime<chrono::Utc>>(3)});
        if evidence { value["evidence"] = json!(row.get::<_,Option<Value>>(4)); }
        return Ok(value);
    }
    let row = client
        .query_opt(
            "SELECT version,initial_state FROM watch_tower.state_machine_definition
          WHERE (domain_id,machine_id)=($1,$2) AND enabled AND subject_id IN ('',$3)
          ORDER BY (subject_id=$3) DESC,version DESC LIMIT 1",
            &[&domain, &machine, &subject],
        )
        .await?
        .context("active state machine was not found")?;
    Ok(
        json!({"domain_id":domain,"machine_id":machine,"entity_id":entity,"state":row.get::<_,Value>(1),"revision":0,"definition_version":row.get::<_,i32>(0),"initialized":false}),
    )
}

pub async fn apply_event(
    tx: &tokio_postgres::Transaction<'_>,
    event: &crate::jetstream::Event,
) -> Result<()> {
    apply_input(
        tx,
        &Input {
            subject: &event.subject_id,
            domain: &event.domain_id,
            kind: &event.kind,
            input_kind: InputKind::Event,
            source: &event.source_id,
            key: &event.event_key,
            origin_key: &event.event_key,
            origin_revision: 1,
            schema_version: event.schema_version,
            occurred_at: event.occurred_at,
            payload: &event.payload,
            record_operation: None,
            current: true,
            entity_payload: &event.payload,
        },
    )
    .await
}

async fn apply_input(tx: &tokio_postgres::Transaction<'_>, input: &Input<'_>) -> Result<()> {
    let metadata = json!({
        "kind": input.input_kind.name(),
        "id": input.origin_key,
        "revision": input.origin_revision,
        "operation": input.record_operation,
    });
    let rows = tx.query(
        "SELECT DISTINCT ON (d.machine_id)
                d.machine_id,d.version,d.entity_key_field,d.initial_state,d.transitions,d.subject_id,
                d.subject_id='' OR (coalesce(r.active AND r.grant_id=d.consent_read_grant,false)
                    AND coalesce(w.active AND w.grant_id=d.consent_write_grant,false)) AS authorized
         FROM watch_tower.state_machine_definition d
         LEFT JOIN LATERAL watch_tower.domain_grant($2,d.consent_client_id,$1,'records.read') r ON true
         LEFT JOIN LATERAL watch_tower.domain_grant($2,d.consent_client_id,$1,'records.write') w ON true
         WHERE d.domain_id=$1 AND d.subject_id IN ('',$2) AND d.enabled
         ORDER BY d.machine_id,(d.subject_id=$2) DESC,d.version DESC",
        &[&input.domain,&input.subject],
    ).await?;
    for row in rows {
        if !row.get::<_, bool>(6) {
            continue;
        }
        let machine: &str = row.get(0);
        let version: i32 = row.get(1);
        let key_field: &str = row.get(2);
        let initial: Value = row.get(3);
        let transitions: Vec<Transition> = serde_json::from_value(row.get(4))
            .context("stored state machine definition is invalid")?;
        let owner: &str = row.get(5);
        if !transitions.iter().any(|rule| rule.accepts(input)) {
            continue;
        }
        let entity = if key_field.is_empty() {
            input.subject
        } else if let Some(entity) = input.entity_payload[key_field].as_str().filter(|value| {
            !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
        }) {
            entity
        } else {
            // Older schema versions may not carry the key required by a newer rule.
            continue;
        };
        tx.query_one(
            "SELECT pg_advisory_xact_lock(hashtextextended(
               jsonb_build_array('state-instance',$1::text,$2::text,$3::text,$4::text)::text,0))",
            &[&input.subject, &input.domain, &machine, &entity],
        )
        .await?;
        tx.query_one(
            "SELECT watch_tower.rewind_state_source_access($1,$2,$3,$4)",
            &[&input.subject, &input.domain, &machine, &entity],
        )
        .await?;
        let current = tx
            .query_opt(
                "SELECT state FROM watch_tower.state_machine_current
             WHERE (subject_id,domain_id,machine_id,entity_id)=($1,$2,$3,$4) FOR UPDATE",
                &[&input.subject, &input.domain, &machine, &entity],
            )
            .await?;
        let previous: Value = current.as_ref().map(|row| row.get(0)).unwrap_or(initial);
        let mut next = None;
        let mut matched_index = None;
        let mut depends_on_previous_state = false;
        if let Some(context) = expression_context(input.payload, &previous, &metadata) {
            for (index, rule) in transitions.iter().enumerate() {
                if !rule.accepts(input) {
                    continue;
                }
                if let Some(from) = &rule.from_state {
                    depends_on_previous_state = true;
                    if *from != previous {
                        continue;
                    }
                }
                let guard = Expression::guard(&rule.when_cel)?;
                depends_on_previous_state |= guard.references_state();
                if matches!(guard.evaluate(&context)?, Some(CelValue::Bool(true))) {
                    next = rule.next_state(&context)?;
                    if next.is_some() {
                        matched_index = Some(i32::try_from(index)?);
                        depends_on_previous_state |= rule.to_state_cel.is_some();
                    }
                    break;
                }
            }
        }
        let next = next.as_ref().unwrap_or(&previous);
        let applied = matched_index.is_some();
        let recorded = tx
            .execute(
                "INSERT INTO watch_tower.state_machine_transition
             (subject_id,domain_id,machine_id,entity_id,kind,source_id,event_key,schema_version,
              occurred_at,definition_version,previous_state,current_state,transition_index,applied,
              input_kind,definition_owner,depends_on_previous_state,processed_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,clock_timestamp())
             ON CONFLICT DO NOTHING",
                &[
                    &input.subject,
                    &input.domain,
                    &machine,
                    &entity,
                    &input.kind,
                    &input.source,
                    &input.key,
                    &input.schema_version,
                    &input.occurred_at,
                    &version,
                    &previous,
                    next,
                    &matched_index,
                    &applied,
                    &input.input_kind.name(),
                    &owner,
                    &depends_on_previous_state,
                ],
            )
            .await?;
        if recorded > 0 && (applied || current.is_none()) {
            tx.execute(
                "INSERT INTO watch_tower.state_machine_current AS current
                 (subject_id,domain_id,machine_id,entity_id,definition_version,state,revision,definition_owner)
                 VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                 ON CONFLICT(subject_id,domain_id,machine_id,entity_id) DO UPDATE SET
                   definition_version=excluded.definition_version,definition_owner=excluded.definition_owner,
                   state=excluded.state,revision=current.revision+1,updated_at=now()",
                &[&input.subject,&input.domain,&machine,&entity,&version,next,&i64::from(applied),&owner],
            ).await?;
        }
        if recorded > 0 && owner == input.subject && input.current {
            if let Some(action) =
                matched_index.and_then(|index| transitions[index as usize].follow_up.as_ref())
            {
                enqueue_followup(tx, input, machine, version, action).await?;
            }
        }
    }
    Ok(())
}

async fn enqueue_followup(
    tx: &tokio_postgres::Transaction<'_>,
    input: &Input<'_>,
    machine: &str,
    version: i32,
    action: &FollowupAction,
) -> Result<()> {
    use base64::Engine;
    use watch_tower_core::followups::FollowupRequest;

    let hash = |data: &Value| {
        let digest = ring::digest::digest(&ring::digest::SHA256, data.to_string().as_bytes());
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(digest.as_ref())
    };
    let record_id = match input.input_kind {
        InputKind::Record => input.origin_key.to_owned(),
        InputKind::Event => format!(
            "event:{}",
            hash(&json!([input.kind, input.source, input.origin_key]))
        ),
    };
    let identity = json!([
        input.subject,
        input.domain,
        machine,
        version,
        input.input_kind.name(),
        record_id,
        input.origin_revision,
        action.reason_code,
        action.urgency,
        action.role
    ]);
    let key = format!("cel:{}", hash(&identity));
    let request = FollowupRequest {
        idempotency_key: key.clone(),
        subject_id: input.subject.into(),
        adapter_id: input.domain.into(),
        record_id,
        record_revision: input.origin_revision,
        reason_code: action.reason_code.clone(),
        urgency: action.urgency.clone(),
        role: action.role.clone(),
    };
    ensure!(
        request.is_valid(),
        "invalid record reference for CEL follow-up"
    );
    let row = crate::store::create_followup_in(tx, &request, input.domain, None).await?;
    if row["idempotency_key"].as_str() != Some(key.as_str()) {
        // Another rule already requested the same review for this revision.
        return Ok(());
    }
    tx.execute(
        "INSERT INTO watch_tower.state_rule_followup
         (idempotency_key,subject_id,domain_id,machine_id,definition_version,input_kind,kind,
          source_id,input_key,record_revision)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT DO NOTHING",
        &[
            &key,
            &input.subject,
            &input.domain,
            &machine,
            &version,
            &input.input_kind.name(),
            &input.kind,
            &input.source,
            &input.origin_key,
            &input.origin_revision,
        ],
    )
    .await?;
    Ok(())
}

pub async fn process_record_queue(pool: &Pool) -> Result<()> {
    for _ in 0..32 {
        let mut db = pool.get().await?;
        let mut tx = db.transaction().await?;
        let Some(key) = tx
            .query_opt(
                "SELECT q.subject_id,q.domain_id,q.record_id,q.revision FROM watch_tower.record_rule_queue q
              WHERE q.next_attempt_at<=now()
                AND NOT EXISTS (SELECT 1 FROM watch_tower.record_rule_queue earlier
                  WHERE (earlier.subject_id,earlier.domain_id,earlier.record_id)=(q.subject_id,q.domain_id,q.record_id)
                    AND earlier.revision<q.revision)
              ORDER BY q.enqueued_at,q.subject_id,q.domain_id,q.record_id,q.revision LIMIT 1",
                &[],
            )
            .await?
        else {
            return Ok(());
        };
        let subject: &str = key.get(0);
        let domain: &str = key.get(1);
        let record_id: &str = key.get(2);
        let revision: i64 = key.get(3);
        let active = crate::store::lock_active_subject(&*tx, subject).await?;
        crate::timetable::goal_followups::lock_domain(&tx, subject, domain).await?;
        let parameters: &[&(dyn tokio_postgres::types::ToSql + Sync)] =
            &[&subject, &domain, &record_id, &revision];
        let Some(claimed) = tx
            .query_opt(
                "SELECT attempts FROM watch_tower.record_rule_queue
             WHERE (subject_id,domain_id,record_id,revision)=($1,$2,$3,$4)
               AND next_attempt_at<=now() FOR UPDATE SKIP LOCKED",
                parameters,
            )
            .await?
        else {
            continue;
        };
        let attempts: i32 = claimed.get(0);
        let pending = tx.transaction().await?;
        let outcome =
            process_record_revision(&pending, subject, domain, record_id, revision, active).await;
        match outcome {
            Ok(processed) => {
                pending.commit().await?;
                if !processed {
                    continue;
                }
            }
            Err(error) => {
                pending.rollback().await?;
                let database_code = crate::storage_failure::postgres_error(&error)
                    .and_then(tokio_postgres::Error::code)
                    .map(|code| code.code());
                let retryable = crate::storage_failure::retryable(&error);
                let failure = if watch_tower_core::state_machine::is_evaluation_limit(&error) {
                    "rule_evaluation_limit"
                } else if error.downcast_ref::<serde_json::Error>().is_some() {
                    "invalid_rule_definition"
                } else if crate::storage_failure::postgres_error(&error).is_some() {
                    "database_rejected"
                } else {
                    "rule_processing_failed"
                };
                let Some(reason) = crate::storage_failure::rule_failure_reason(attempts + 1, retryable, failure) else {
                    eprintln!("record rule evaluation deferred: sqlstate={database_code:?}");
                    tx.execute(
                        "UPDATE watch_tower.record_rule_queue SET attempts=attempts+1,
                            next_attempt_at=now()+interval '1 minute' * least(attempts+1,30)
                         WHERE (subject_id,domain_id,record_id,revision)=($1,$2,$3,$4)",
                        parameters,
                    )
                    .await?;
                    tx.commit().await?;
                    continue;
                };
                eprintln!(
                    "record rule evaluation terminated: reason={reason} sqlstate={database_code:?}"
                );
                let last_error = database_code.unwrap_or(if retryable { "storage_unavailable" } else { failure });
                tx.execute(
                    "INSERT INTO watch_tower.record_rule_failure
                        (subject_id,domain_id,record_id,revision,reason_code,sqlstate,last_error_code,attempts)
                     SELECT subject_id,domain_id,record_id,revision,$5,$6,$7,attempts::bigint+1
                     FROM watch_tower.record_rule_queue
                     WHERE (subject_id,domain_id,record_id,revision)=($1,$2,$3,$4)
                     ON CONFLICT DO NOTHING",
                    &[
                        &subject,
                        &domain,
                        &record_id,
                        &revision,
                        &reason,
                        &database_code,
                        &last_error,
                    ],
                )
                .await?;
            }
        }
        tx.execute(
            "DELETE FROM watch_tower.record_rule_queue
             WHERE (subject_id,domain_id,record_id,revision)=($1,$2,$3,$4)",
            parameters,
        )
        .await?;
        tx.commit().await?;
    }
    Ok(())
}

async fn process_record_revision(
    tx: &tokio_postgres::Transaction<'_>,
    subject: &str,
    domain: &str,
    record_id: &str,
    revision: i64,
    active: bool,
) -> Result<bool> {
    if !active || !crate::store::lock_record_source_access(tx, subject, domain, record_id).await? {
        return Ok(true);
    }
    let Some(row) = tx.query_opt(
            "SELECT h.snapshot->'payload',r.revision=q.revision AND r.deleted_at IS NULL,
                     COALESCE((h.snapshot->>'occurred_at')::timestamptz,r.occurred_at),
                     r.record_type,h.operation,r.erasure_requested_at IS NOT NULL,
                     previous.snapshot->'payload',
                     watch_tower.record_revision_retained(
                         r.occurred_at,(h.snapshot->>'occurred_at')::timestamptz,t.retention)
               FROM watch_tower.record_rule_queue q
               JOIN watch_tower.record_revision h
                 ON (h.subject_id,h.domain_id,h.record_id,h.revision)=(q.subject_id,q.domain_id,q.record_id,q.revision)
               JOIN watch_tower.record r
                 ON (r.subject_id,r.domain_id,r.id)=(q.subject_id,q.domain_id,q.record_id)
               JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
               LEFT JOIN watch_tower.record_revision previous
                 ON h.operation='deleted'
                AND (previous.subject_id,previous.domain_id,previous.record_id,previous.revision)
                    =(q.subject_id,q.domain_id,q.record_id,q.revision-1)
              WHERE (q.subject_id,q.domain_id,q.record_id,q.revision)=($1,$2,$3,$4)
                AND q.next_attempt_at<=now() FOR SHARE OF r SKIP LOCKED",
            &[&subject,&domain,&record_id,&revision],
        ).await? else { return Ok(false) };

    if row.get::<_, bool>(5) || !row.get::<_, bool>(7) {
        return Ok(true);
    }
    let payload: Option<Value> = row.get(0);
    let current: bool = row.get(1);
    let occurred_at = row.get(2);
    let kind = row.get(3);
    let operation = RecordOperation::parse(row.get(4))?;
    let previous_payload: Option<Value> = row.get(6);
    let payload = payload.as_ref().unwrap_or(&Value::Null);
    let (data, entity_payload) = if operation == RecordOperation::Deleted {
        (&Value::Null, previous_payload.as_ref().unwrap_or(payload))
    } else {
        (payload, payload)
    };
    let key = format!("{record_id}:{revision}");
    apply_input(
        tx,
        &Input {
            subject,
            domain,
            kind,
            input_kind: InputKind::Record,
            source: "record",
            key: &key,
            origin_key: record_id,
            origin_revision: revision,
            schema_version: 1,
            occurred_at,
            payload: data,
            record_operation: Some(operation),
            current,
            entity_payload,
        },
    )
    .await?;
    if current {
        crate::timetable::goal_followups::reconcile(
            tx,
            subject,
            domain,
            crate::timetable::goal_followups::Change::Record(kind, None, Some(occurred_at)),
        )
        .await?;
    }
    Ok(true)
}

fn required<'a>(args: &'a Value, name: &str) -> Result<&'a str> {
    args[name]
        .as_str()
        .with_context(|| format!("missing {name}"))
}
fn ensure_identifier(name: &str, value: &str) -> Result<()> {
    ensure!(
        !value.trim().is_empty() && value.len() <= 160 && !value.chars().any(char::is_control),
        "invalid {name}"
    );
    Ok(())
}

#[cfg(test)]
mod lifecycle_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn cel_guard_can_branch_on_event_and_current_state() -> Result<()> {
        let predicate = Expression::guard("data.steps >= 10 && state == 'idle'")?;
        let matches = |steps, state| -> Result<bool> {
            let context = expression_context(&json!({"steps":steps}), &json!(state), &json!({}))
                .context("invalid CEL fixture")?;
            Ok(matches!(
                predicate.evaluate(&context)?,
                Some(CelValue::Bool(true))
            ))
        };
        assert!(matches(12, "idle")?);
        assert!(!matches(9, "idle")?);
        assert!(!matches(12, "active")?);
        Ok(())
    }

    #[test]
    fn cel_guard_rejects_unknown_variables_and_non_boolean_literals() {
        assert!(Expression::guard("payload.steps > 1").is_err());
        assert!(Expression::guard("1 + 2").is_err());
    }
}
