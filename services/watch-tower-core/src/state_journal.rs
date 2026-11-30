//! Transactional journal, checkpoints and replay for registered state projections.

use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_postgres::Transaction;

pub const REDACTED_EVENT_TYPE: &str = "record_data_redacted";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StateEvent {
    pub event_id: String,
    pub event_type: String,
    pub event_version: i32,
    pub actor_id: String,
    pub occurred_at: chrono::DateTime<chrono::Utc>,
    pub source_ref: Option<String>,
    pub correlation_id: Option<String>,
    pub causation_id: Option<String>,
    pub consent_version: Option<String>,
    pub rule_version: Option<String>,
    pub payload: Value,
}

pub struct Journal<'a> {
    pub subject: &'a str,
    pub domain: &'a str,
    pub machine: &'a str,
    pub definition_version: i32,
    pub reduce: fn(Value, i64, &StateEvent) -> Result<Value>,
}

impl Journal<'_> {
    async fn lock(&self, tx: &Transaction<'_>) -> Result<()> {
        tx.execute(
            "INSERT INTO watch_tower.state_machine_current
                (subject_id,domain_id,machine_id,entity_id,definition_version,state,definition_owner)
             SELECT $1,d.domain_id,d.machine_id,$1,d.version,d.initial_state,d.subject_id
               FROM watch_tower.state_machine_definition d
              WHERE (d.subject_id,d.domain_id,d.machine_id,d.version)=('',$2,$3,$4)
                AND d.visibility_handler IS NOT NULL
             ON CONFLICT DO NOTHING",
            &[&self.subject,&self.domain,&self.machine,&self.definition_version],
        ).await?;
        tx.query_one(
            "SELECT 1 FROM watch_tower.state_machine_current
             WHERE (subject_id,domain_id,machine_id,entity_id)=($1,$2,$3,$1) FOR UPDATE",
            &[&self.subject, &self.domain, &self.machine],
        )
        .await
        .context("locking the registered journal state")?;
        Ok(())
    }

    pub async fn append(
        &self,
        tx: &Transaction<'_>,
        event: &StateEvent,
        expected_sequence: Option<i64>,
    ) -> Result<i64> {
        self.lock(tx).await?;
        if let Some(row) = tx.query_opt(
            "SELECT sequence,event_type,event_version,actor_id,occurred_at,source_ref,correlation_id,
                    causation_id,consent_version,rule_version,payload
               FROM watch_tower.state_machine_journal
              WHERE (subject_id,domain_id,machine_id,event_id)=($1,$2,$3,$4)",
            &[&self.subject,&self.domain,&self.machine,&event.event_id],
        ).await? {
            let same = row.get::<_, &str>(1) == event.event_type
                && row.get::<_, i32>(2) == event.event_version
                && row.get::<_, &str>(3) == event.actor_id
                && row.get::<_, DateTime<Utc>>(4) == event.occurred_at
                && row.get::<_, Option<&str>>(5) == event.source_ref.as_deref()
                && row.get::<_, Option<&str>>(6) == event.correlation_id.as_deref()
                && row.get::<_, Option<&str>>(7) == event.causation_id.as_deref()
                && row.get::<_, Option<&str>>(8) == event.consent_version.as_deref()
                && row.get::<_, Option<&str>>(9) == event.rule_version.as_deref()
                && row.get::<_, Value>(10) == event.payload;
            ensure!(same, "state event ID was reused with different content");
            return Ok(row.get(0));
        }
        let row = tx
            .query_one(
                "SELECT revision,state,definition_version FROM watch_tower.state_machine_current
             WHERE (subject_id,domain_id,machine_id,entity_id)=($1,$2,$3,$1)",
                &[&self.subject, &self.domain, &self.machine],
            )
            .await?;
        let (previous, state) = if row.get::<_, i32>(2) == self.definition_version {
            (row.get(0), row.get(1))
        } else {
            self.replay_locked(tx).await?
        };
        ensure!(
            expected_sequence.is_none_or(|expected| expected == previous),
            "state journal sequence conflict"
        );
        let sequence = previous + 1;
        let state = (self.reduce)(state, sequence, event)?;
        tx.execute(
            "INSERT INTO watch_tower.state_machine_journal
             (subject_id,domain_id,machine_id,sequence,event_id,event_type,event_version,actor_id,
              occurred_at,source_ref,correlation_id,causation_id,consent_version,rule_version,payload)
             VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)",
            &[&self.subject,&self.domain,&self.machine,&sequence,&event.event_id,&event.event_type,
              &event.event_version,&event.actor_id,&event.occurred_at,&event.source_ref,&event.correlation_id,
              &event.causation_id,&event.consent_version,&event.rule_version,&event.payload],
        ).await?;
        self.save(tx, sequence, &state).await?;
        if sequence % 100 == 0 {
            tx.execute(
                "INSERT INTO watch_tower.state_machine_checkpoint
                     (subject_id,domain_id,machine_id,sequence,state,state_sha256,definition_version)
                 SELECT subject_id,domain_id,machine_id,revision,state,state_sha256,definition_version
                 FROM watch_tower.state_machine_current
                 WHERE (subject_id,domain_id,machine_id,entity_id)=($1,$2,$3,$1)",
                &[&self.subject,&self.domain,&self.machine],
            ).await?;
        }
        Ok(sequence)
    }

    pub async fn replay(&self, tx: &Transaction<'_>) -> Result<(i64, Value)> {
        self.lock(tx).await?;
        self.replay_locked(tx).await
    }

    /// Replace matching facts without changing journal positions.
    /// The returned positions let an integration remove its source references
    /// before the same transaction commits.
    pub async fn redact(
        &self,
        tx: &Transaction<'_>,
        source_refs: &[String],
        sequences: &[i64],
    ) -> Result<Vec<i64>> {
        if tx
            .query_opt(
                "SELECT 1 FROM watch_tower.state_machine_current
             WHERE (subject_id,domain_id,machine_id,entity_id)=($1,$2,$3,$1) FOR UPDATE",
                &[&self.subject, &self.domain, &self.machine],
            )
            .await?
            .is_none()
        {
            return Ok(Vec::new());
        }
        let changed = tx
            .query(
                "UPDATE watch_tower.state_machine_journal
                SET event_type=$6,
                    event_id='privacy-erased:'||gen_random_uuid()::text,
                    actor_id='service:privacy-erasure',occurred_at=now(),recorded_at=now(),
                    source_ref='privacy-erased:'||gen_random_uuid()::text,
                    correlation_id=NULL,causation_id=NULL,consent_version=NULL,rule_version=NULL,
                    payload=jsonb_build_object('redacted',true)
              WHERE (subject_id,domain_id,machine_id)=($1,$2,$3)
                AND event_type<>$6 AND (source_ref=ANY($4) OR sequence=ANY($5))
              RETURNING sequence",
                &[
                    &self.subject,
                    &self.domain,
                    &self.machine,
                    &source_refs,
                    &sequences,
                    &REDACTED_EVENT_TYPE,
                ],
            )
            .await?;
        if changed.is_empty() {
            return Ok(Vec::new());
        }
        tx.execute(
            "DELETE FROM watch_tower.state_machine_checkpoint
             WHERE (subject_id,domain_id,machine_id)=($1,$2,$3)",
            &[&self.subject, &self.domain, &self.machine],
        )
        .await?;
        self.replay_locked(tx).await?;
        Ok(changed.iter().map(|row| row.get(0)).collect())
    }

    async fn replay_locked(&self, tx: &Transaction<'_>) -> Result<(i64, Value)> {
        let checkpoint = tx
            .query_opt(
                "SELECT sequence,state,state_sha256=
                   encode(sha256(convert_to(state::text,'UTF8')),'hex')
               FROM watch_tower.state_machine_checkpoint
              WHERE (subject_id,domain_id,machine_id,definition_version)=($1,$2,$3,$4)
              ORDER BY sequence DESC LIMIT 1",
                &[
                    &self.subject,
                    &self.domain,
                    &self.machine,
                    &self.definition_version,
                ],
            )
            .await?;
        let (mut sequence, mut state) = if let Some(row) = checkpoint {
            ensure!(row.get::<_, bool>(2), "state checkpoint hash mismatch");
            (row.get(0), row.get(1))
        } else {
            let row = tx
                .query_one(
                    "SELECT initial_state FROM watch_tower.state_machine_definition
                 WHERE (subject_id,domain_id,machine_id,version)=('',$1,$2,$3)",
                    &[&self.domain, &self.machine, &self.definition_version],
                )
                .await?;
            (0, row.get::<_, Value>(0))
        };
        let events = tx
            .query(
                "SELECT sequence,event_id,event_type,event_version,actor_id,occurred_at,source_ref,
                    correlation_id,causation_id,consent_version,rule_version,payload
               FROM watch_tower.state_machine_journal
              WHERE (subject_id,domain_id,machine_id)=($1,$2,$3) AND sequence>$4 ORDER BY sequence",
                &[&self.subject, &self.domain, &self.machine, &sequence],
            )
            .await?;
        for row in events {
            let next: i64 = row.get(0);
            ensure!(
                next == sequence + 1,
                "state event journal sequence gap at {next}"
            );
            let event = StateEvent {
                event_id: row.get(1),
                event_type: row.get(2),
                event_version: row.get(3),
                actor_id: row.get(4),
                occurred_at: row.get(5),
                source_ref: row.get(6),
                correlation_id: row.get(7),
                causation_id: row.get(8),
                consent_version: row.get(9),
                rule_version: row.get(10),
                payload: row.get(11),
            };
            state = (self.reduce)(state, next, &event)?;
            sequence = next;
        }
        self.save(tx, sequence, &state).await?;
        Ok((sequence, state))
    }

    async fn save(&self, tx: &Transaction<'_>, sequence: i64, state: &Value) -> Result<()> {
        tx.execute(
            "UPDATE watch_tower.state_machine_current
             SET revision=$4,state=$5,state_sha256=encode(sha256(convert_to($5::jsonb::text,'UTF8')),'hex'),
                 definition_version=$6,updated_at=now()
             WHERE (subject_id,domain_id,machine_id,entity_id)=($1,$2,$3,$1)",
            &[&self.subject,&self.domain,&self.machine,&sequence,&state,&self.definition_version],
        ).await?;
        Ok(())
    }
}
