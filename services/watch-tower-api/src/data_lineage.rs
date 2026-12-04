use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio_postgres::Transaction;

pub(crate) struct ChangeReceipt<'a> {
    pub(crate) source: &'a str,
    pub(crate) id: &'a str,
    fingerprint: String,
}
impl<'a> ChangeReceipt<'a> {
    pub(crate) async fn new(
        tx: &Transaction<'_>,
        args: &'a Value,
        source: Option<&'a str>,
    ) -> Result<Option<Self>> {
        let Some(id) = args.get("source_change_id") else {
            return Ok(None);
        };
        let source = source.context("source_change_id requires an authenticated record source")?;
        let id = id
            .as_str()
            .filter(|s| identifier(s))
            .context("invalid source_change_id")?;
        let fingerprint = tx
            .query_one(
                "SELECT encode(sha256(convert_to($1::jsonb::text,'UTF8')),'hex')",
                &[&args],
            )
            .await?
            .get(0);
        Ok(Some(Self {
            source,
            id,
            fingerprint,
        }))
    }

    pub(crate) async fn replay(
        &self,
        tx: &Transaction<'_>,
        subject: &str,
        domain: &str,
    ) -> Result<Option<Value>> {
        let row = tx
            .query_opt(
                "SELECT fingerprint,result FROM watch_tower.source_record_change_receipt
            WHERE (subject_id,domain_id,source_id,change_id)=($1,$2,$3,$4)",
                &[&subject, &domain, &self.source, &self.id],
            )
            .await?;
        row.map(|row| {
            ensure!(
                row.get::<_, &str>(0) == self.fingerprint,
                "source change key replayed with different data"
            );
            Ok(row.get(1))
        })
        .transpose()
    }

    pub(crate) async fn save(
        &self,
        tx: &Transaction<'_>,
        subject: &str,
        domain: &str,
        result: &Value,
    ) -> Result<()> {
        let record = result["id"]
            .as_str()
            .context("source change has no record")?;
        tx.execute("INSERT INTO watch_tower.source_record_change_receipt(subject_id,domain_id,source_id,change_id,
            record_id,fingerprint,result) VALUES($1,$2,$3,$4,$5,$6,$7)",
            &[&subject,&domain,&self.source,&self.id,&record,&self.fingerprint,&result]).await?;
        Ok(())
    }
}

fn identifier(value: &str) -> bool {
    !value.is_empty() && value.len() <= 160 && !value.chars().any(char::is_control)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Alias {
    subject_id: String,
    domain_id: String,
    record_id: String,
    source_id: String,
    old_source_record_id: String,
    new_source_record_id: String,
    expected_revision: i64,
    actor: String,
    evidence: String,
}

pub(crate) async fn link_alias(database: &str, input: &[u8]) -> Result<Value> {
    let p: Alias = serde_json::from_slice(input)?;
    ensure!(
        [
            &p.subject_id,
            &p.domain_id,
            &p.record_id,
            &p.source_id,
            &p.old_source_record_id,
            &p.new_source_record_id,
            &p.actor
        ]
        .iter()
        .all(|s| identifier(s))
            && p.old_source_record_id != p.new_source_record_id
            && !p.evidence.trim().is_empty()
            && p.evidence.len() <= 512,
        "invalid alias or missing review evidence"
    );
    let lineage = |id: &str| serde_json::to_string(&("agent", p.source_id.as_str(), id));
    let old = lineage(&p.old_source_record_id)?;
    let new = lineage(&p.new_source_record_id)?;
    let pool = crate::store::connect(database).await?;
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    ensure!(
        crate::store::lock_active_subject(&*tx, &p.subject_id).await?,
        "subject unavailable"
    );
    crate::timetable::goal_followups::lock_domain(&tx, &p.subject_id, &p.domain_id).await?;
    let row=tx.query_opt(
        "SELECT r.record_type FROM watch_tower.record r
         JOIN watch_tower.retained_record visible USING(subject_id,domain_id,id)
         JOIN watch_tower.ingest_source s ON (s.subject_id,s.domain_id,s.source_id)=(r.subject_id,r.domain_id,$5)
         WHERE (r.subject_id,r.domain_id,r.id,r.revision)=($1,$2,$3,$4)
           AND watch_tower.ingest_source_active(s) AND r.record_type=ANY(s.allowed_record_types)
         FOR UPDATE OF r FOR SHARE OF s",
        &[&p.subject_id,&p.domain_id,&p.record_id,&p.expected_revision,&p.source_id]).await?
        .context("record revision or authorized source unavailable")?;
    let kind: &str = row.get(0);
    let allowed: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT FROM watch_tower.record_source_bindings
          WHERE (subject_id,domain_id,record_id,registered_source_id)=($1,$2,$3,$4)
            AND identity_hash=watch_tower.record_source_scope_hash($1,$2,$5))
          AND NOT EXISTS(SELECT FROM watch_tower.record_erasure_tombstone
            WHERE record_hash=watch_tower.record_source_scope_hash($1,$2,$6))
          AND NOT EXISTS(SELECT FROM watch_tower.record_source_bindings
            WHERE identity_hash=watch_tower.record_source_scope_hash($1,$2,$6) AND record_id<>$3)",
            &[
                &p.subject_id,
                &p.domain_id,
                &p.record_id,
                &p.source_id,
                &old,
                &new,
            ],
        )
        .await?
        .get(0);
    ensure!(
        allowed,
        "old identity mismatch, new identity conflict or erased identity"
    );
    let count=tx.execute(
        "INSERT INTO watch_tower.record_source_alias(subject_id,domain_id,record_id,registered_source_id,identity_hash,approved_by,evidence)
         SELECT $1,$2,$3,$4,watch_tower.record_source_scope_hash($1,$2,$5),$6,$7
         WHERE NOT EXISTS(SELECT FROM watch_tower.record_source_bindings WHERE identity_hash=watch_tower.record_source_scope_hash($1,$2,$5))
         ON CONFLICT DO NOTHING",
        &[&p.subject_id,&p.domain_id,&p.record_id,&p.source_id,&new,&p.actor,&p.evidence]).await?;
    tx.commit().await?;
    Ok(json!({"status":"linked","record_id":p.record_id,"record_type":kind,"replayed":count==0}))
}

pub(crate) async fn resolve_linked(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    kind: &str,
    source: Option<&str>,
    lineage: &str,
    bindings: &crate::store::AccountBindings,
) -> Result<Option<Value>> {
    let row=tx.query_opt(
        "SELECT i.record_id,r.revision,r.record_type,i.registered_source_id,
            t.record_change_policy->>'owner_field' IS NULL OR
              coalesce(r.payload->>(t.record_change_policy->>'owner_field'),r.subject_id)=
              coalesce($4::jsonb->>(t.record_change_policy->>'owner_binding_type'),r.subject_id)
         FROM watch_tower.record_source_bindings i
         LEFT JOIN watch_tower.retained_record r ON (r.subject_id,r.domain_id,r.id)=(i.subject_id,i.domain_id,i.record_id)
         LEFT JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
         WHERE (i.subject_id,i.domain_id)=($1,$2) AND i.identity_hash=watch_tower.record_source_scope_hash($1,$2,$3)
         AND EXISTS(SELECT FROM watch_tower.record_source_alias a WHERE (a.subject_id,a.domain_id,a.record_id)=(i.subject_id,i.domain_id,i.record_id))",
        &[&subject,&domain,&lineage,&json!(bindings)]).await?;
    let Some(row) = row else { return Ok(None) };
    ensure!(
        row.get::<_, Option<&str>>(2) == Some(kind)
            && source.is_none_or(|s| row.get::<_, Option<&str>>(3) == Some(s))
            && row.get::<_, bool>(4),
        "linked source record is unavailable"
    );
    Ok(Some(
        json!({"id":row.get::<_,&str>(0),"revision":row.get::<_,i64>(1),"status":"linked"}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ValueMap {
    domain_id: String,
    record_type: String,
    source_id: String,
    version: String,
    target_field: String,
    entries: Value,
}

pub(crate) async fn register_map(database: &str, input: &[u8]) -> Result<Value> {
    ensure!(input.len() <= 128 * 1024, "source mapping exceeds 128 KiB");
    let p: ValueMap = serde_json::from_slice(input)?;
    ensure!(
        [
            &p.domain_id,
            &p.record_type,
            &p.source_id,
            &p.version,
            &p.target_field
        ]
        .iter()
        .all(|v| identifier(v)),
        "invalid source mapping"
    );
    let entries = p.entries.as_object().context("entries must be an object")?;
    ensure!(
        !entries.is_empty()
            && entries.len() <= 500
            && entries.iter().all(|(code, entry)| identifier(code)
                && match entry["relation"].as_str() {
                    Some("equivalent" | "broader" | "narrower") => entry.get("target").is_some(),
                    Some("unmapped") => entry.get("target").is_none(),
                    _ => false,
                }),
        "invalid mapping entry"
    );
    let pool = crate::store::connect(database).await?;
    let db = pool.get().await?;
    let row=db.query_opt("INSERT INTO watch_tower.source_value_map AS old(domain_id,record_type,source_id,version,target_field,entries)
        SELECT $1,$2,$3,$4,$5,$6 FROM watch_tower.timetable_record_type t
        WHERE (t.domain_id,t.id)=($1,$2) AND t.record_schema->'properties' ? $5
        ON CONFLICT (domain_id,record_type,source_id,version) DO UPDATE SET version=excluded.version
        WHERE (old.target_field,old.entries)=(excluded.target_field,excluded.entries) RETURNING version",
        &[&p.domain_id,&p.record_type,&p.source_id,&p.version,&p.target_field,&p.entries]).await?;
    ensure!(
        row.is_some(),
        "target field unavailable or mapping version already differs"
    );
    Ok(json!({"status":"registered","version":p.version}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MappingRef {
    source_id: String,
    version: String,
    code: String,
}

pub(crate) struct Mapping {
    reference: MappingRef,
    field: String,
    relation: String,
    target: Value,
}

impl Mapping {
    pub(crate) fn check(&self, payload: &Value) -> Result<()> {
        ensure!(
            payload.get(&self.field) == Some(&self.target),
            "payload does not match the approved source mapping"
        );
        Ok(())
    }

    pub(crate) async fn receipt(
        &self,
        tx: &Transaction<'_>,
        subject: &str,
        domain: &str,
        id: &str,
        revision: i64,
        replayed: bool,
    ) -> Result<()> {
        let r = &self.reference;
        let same:bool=tx.query_one(
            "SELECT EXISTS(SELECT FROM watch_tower.record_source_mapping_receipt
             WHERE (subject_id,domain_id,record_id,revision,source_id,map_version,source_code,relation)=($1,$2,$3,$4,$5,$6,$7,$8))",
            &[&subject,&domain,&id,&revision,&r.source_id,&r.version,&r.code,&self.relation]).await?.get(0);
        if replayed {
            ensure!(same, "record replay changed its source mapping");
            return Ok(());
        }
        tx.execute("INSERT INTO watch_tower.record_source_mapping_receipt
          (subject_id,domain_id,record_id,revision,source_id,map_version,source_code,relation) VALUES($1,$2,$3,$4,$5,$6,$7,$8)",
          &[&subject,&domain,&id,&revision,&r.source_id,&r.version,&r.code,&self.relation]).await?;
        Ok(())
    }
}

pub(crate) async fn mapping(
    tx: &Transaction<'_>,
    domain: &str,
    kind: &str,
    input: &Value,
    source: &str,
) -> Result<Mapping> {
    let r: MappingRef = serde_json::from_value(input.clone())?;
    ensure!(
        r.source_id == source && identifier(&r.version) && identifier(&r.code),
        "invalid mapping source or version"
    );
    let row = tx
        .query_opt(
            "SELECT target_field,entries->$5::text FROM watch_tower.source_value_map
        WHERE (domain_id,record_type,source_id,version)=($1,$2,$3,$4)",
            &[&domain, &kind, &r.source_id, &r.version, &r.code],
        )
        .await?
        .context("source mapping version unavailable")?;
    let entry: Value = row
        .get::<_, Option<Value>>(1)
        .context("source value is unmapped")?;
    ensure!(
        entry["relation"] == "equivalent",
        "mapping requires review before it can normalize a value"
    );
    Ok(Mapping {
        reference: r,
        field: row.get(0),
        relation: "equivalent".into(),
        target: entry["target"].clone(),
    })
}
