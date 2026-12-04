use anyhow::{ensure, Context, Result};
use serde_json::{json, Value};
use tokio_postgres::Transaction;

pub(crate) struct SourceOrder<'a> {
    source: &'a str,
    hash: String,
    fingerprint: String,
    position: i64,
}

impl<'a> SourceOrder<'a> {
    pub(crate) async fn read(
        tx: &Transaction<'_>,
        subject: &str,
        domain: &str,
        args: &Value,
        source: Option<&'a str>,
    ) -> Result<Option<Self>> {
        let Some(order) = args.get("source_order") else {
            if let Some(source) = source {
                let record = args["id"].as_str();
                let identity = args
                    .get("source_identity")
                    .map(crate::timetable::domain_records::source_lineage)
                    .transpose()?;
                let protected:bool=tx.query_one("SELECT EXISTS(SELECT FROM watch_tower.source_position_fence
                     WHERE (subject_id,domain_id,source_id)=($1,$2,$3)
                       AND (record_id=$4 OR identity_hash=watch_tower.record_source_scope_hash($1,$2,$5)))",
                     &[&subject,&domain,&source,&record,&identity]).await?.get(0);
                ensure!(
                    !protected,
                    "source_order is required for this tracked source identity"
                );
            }
            return Ok(None);
        };
        let source = source.context("source_order requires a registered source token")?;
        super::allowed_fields(order, &["upstream_id", "position"])?;
        let position = order["position"]
            .as_i64()
            .filter(|value| *value >= 0)
            .context("invalid source position")?;
        let reference =
            json!({"source_id":source,"source_record_id":super::field(order,"upstream_id")?});
        let lineage = crate::timetable::domain_records::source_lineage(&reference)?;
        let create = args["operation"] == "create_record";
        if create {
            ensure!(
                args["source_identity"] == reference,
                "source_order must match source_identity"
            );
        }
        let row=tx.query_one("SELECT h,
                    encode(sha256(convert_to(($4::jsonb-'workload'-'source_change_id'-'expected_revision')::text,'UTF8')),'hex'),
                    EXISTS(SELECT FROM watch_tower.record_erasure_tombstone WHERE record_hash=h),
                    (SELECT i.record_id FROM watch_tower.record_source_erasure_identity i
                       WHERE (i.subject_id,i.domain_id,i.identity_hash,i.registered_source_id)=($1,$2,h,$5))
                 FROM (SELECT watch_tower.record_source_scope_hash($1,$2,$3) h) scope",
                &[&subject,&domain,&lineage,&args,&source]).await?;
        ensure!(
            !row.get::<_, bool>(2),
            crate::timetable::domain_records::ERASED_SOURCE_IDENTITY
        );
        if !create {
            ensure!(
                args["id"].as_str() == row.get::<_, Option<&str>>(3),
                "source_order must address the source's bound record"
            );
        }
        Ok(Some(Self {
            source,
            hash: row.get(0),
            fingerprint: row.get(1),
            position,
        }))
    }
    pub(crate) async fn outcome(
        &self,
        tx: &Transaction<'_>,
        subject: &str,
        domain: &str,
    ) -> Result<Option<Value>> {
        let row=tx.query_opt("SELECT f.position,f.fingerprint,f.record_id,f.removed,r.revision FROM watch_tower.source_position_fence f
             LEFT JOIN watch_tower.record r ON (r.subject_id,r.domain_id,r.id)=(f.subject_id,f.domain_id,f.record_id)
             WHERE (f.subject_id,f.domain_id,f.source_id,f.identity_hash)=($1,$2,$3,$4)",
            &[&subject,&domain,&self.source,&self.hash]).await?;
        let Some(row) = row else { return Ok(None) };
        let last: i64 = row.get(0);
        if self.position < last {
            return Ok(Some(
                json!({"status":"ignored_stale","position":self.position,"accepted_position":last}),
            ));
        }
        if self.position == last {
            ensure!(
                row.get::<_, &str>(1) == self.fingerprint,
                "source position replay changed the mutation"
            );
            return Ok(Some(json!({"status":"replayed_position","position":last,
                "id":row.get::<_,Option<String>>(2),"removed":row.get::<_,bool>(3),"revision":row.get::<_,Option<i64>>(4)})));
        }
        Ok(None)
    }
    pub(crate) async fn commit(
        &self,
        tx: &Transaction<'_>,
        subject: &str,
        domain: &str,
        record: Option<&str>,
        removed: bool,
    ) -> Result<()> {
        tx.execute("INSERT INTO watch_tower.source_position_fence AS f
            (subject_id,domain_id,source_id,identity_hash,position,fingerprint,record_id,removed)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8)
            ON CONFLICT(subject_id,domain_id,source_id,identity_hash) DO UPDATE SET
              position=excluded.position,fingerprint=excluded.fingerprint,record_id=excluded.record_id,removed=excluded.removed
            WHERE f.position<excluded.position",
            &[&subject,&domain,&self.source,&self.hash,&self.position,&self.fingerprint,&record,&removed]).await?;
        Ok(())
    }
}
