use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Duration, Utc};
use deadpool_postgres::Pool;
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{json, Value};

pub(super) async fn consent(
    pool: &Pool,
    subject: &str,
    client: &str,
    args: &Value,
) -> Result<Value> {
    let domain = super::field(args, "domain_id")?;
    let enabled = args["enabled"]
        .as_bool()
        .context("enabled must be boolean")?;
    let db = pool.get().await?;
    db.execute(
        "INSERT INTO watch_tower.private_count_consent(subject_id,domain_id,client_id,enabled)
       VALUES($1,$2,$3,$4) ON CONFLICT(subject_id,domain_id) DO UPDATE
       SET client_id=excluded.client_id,enabled=excluded.enabled",
        &[&subject, &domain, &client, &enabled],
    )
    .await?;
    Ok(json!({"enabled":enabled}))
}

pub(super) async fn publish(pool: &Pool, args: &Value) -> Result<Value> {
    let id = super::field(args, "release_id")?;
    let domain = super::field(args, "domain_id")?;
    let kind = super::field(args, "kind")?;
    let start: DateTime<Utc> = super::field(args, "start")?.parse()?;
    let end: DateTime<Utc> = super::field(args, "end")?.parse()?;
    ensure!(
        start < end && end <= Utc::now() && end - start <= Duration::days(31),
        "invalid release range"
    );
    let mut subjects: Vec<String> = serde_json::from_value(args["subjects"].clone())?;
    subjects.sort();
    ensure!(
        (20..=200).contains(&subjects.len())
            && subjects.windows(2).all(|pair| pair[0] != pair[1])
            && subjects
                .iter()
                .all(|s| (1..=160).contains(&s.len()) && !s.chars().any(char::is_control)),
        "select 20 to 200 distinct consenting subjects"
    );
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    tx.batch_execute("SET LOCAL statement_timeout='3s'").await?;
    tx.query_one("SELECT pg_advisory_xact_lock(917423827)", &[])
        .await?;
    let consent=tx.query("SELECT s.id FROM watch_tower.subject s
        JOIN watch_tower.private_count_consent p ON p.subject_id=s.id AND p.domain_id=$1
        WHERE s.id=ANY($2::text[]) AND s.lifecycle_state='active' AND p.enabled
          AND EXISTS(SELECT FROM watch_tower.consent_grant g
              WHERE g.grant_id=(SELECT c.grant_id FROM watch_tower.select_domain_consent(s.id,p.client_id,p.domain_id,'records.read') c)
                 AND watch_tower.consent_is_active(g) FOR SHARE OF g)
          AND EXISTS(SELECT FROM watch_tower.consent_grant g
              WHERE g.grant_id=(SELECT c.grant_id FROM watch_tower.select_domain_consent(s.id,p.client_id,p.domain_id,'records.write') c)
                 AND watch_tower.consent_is_active(g) FOR SHARE OF g)
        ORDER BY s.id FOR SHARE OF s,p",&[&domain,&subjects]).await?;
    ensure!(
        consent.len() == subjects.len(),
        "cohort consent is unavailable"
    );
    let hash: String = tx
        .query_one(
            "SELECT encode(sha256(convert_to(jsonb_build_array($1::text,$2::text,
        $3::timestamptz,$4::timestamptz,$5::text[])::text,'UTF8')),'hex')",
            &[&domain, &kind, &start, &end, &subjects],
        )
        .await?
        .get(0);
    if let Some(row) = tx
        .query_opt(
            "SELECT d.definition_hash,r.noisy_count FROM watch_tower.private_count_definition d
        JOIN watch_tower.private_count_release r USING(id) WHERE id=$1",
            &[&id],
        )
        .await?
    {
        ensure!(
            row.get::<_, &str>(0) == hash,
            "release ID does not match its original definition"
        );
        return Ok(response(id, row.get(1)));
    }
    let available: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT FROM watch_tower.ingest_type
        WHERE (domain_id,kind)=($1,$2) AND enabled)",
            &[&domain, &kind],
        )
        .await?
        .get(0);
    ensure!(available, "unknown event kind");
    let spent = tx
        .execute(
            "INSERT INTO watch_tower.private_count_budget AS b(subject_id,releases)
        SELECT member,1 FROM unnest($1::text[]) member ORDER BY member
        ON CONFLICT(subject_id) DO UPDATE SET releases=b.releases+1 WHERE b.releases<4",
            &[&subjects],
        )
        .await?;
    ensure!(
        spent as usize == subjects.len(),
        "cohort release budget is exhausted"
    );
    let count:i64=tx.query_one("SELECT count(*) FROM unnest($3::text[]) s(id)
        WHERE EXISTS(SELECT FROM watch_tower.retained_ingest_event e
            WHERE (e.subject_id,e.domain_id,e.kind)=(s.id,$1,$2) AND e.occurred_at>=$4 AND e.occurred_at<$5)",
        &[&domain,&kind,&subjects,&start,&end]).await?.get(0);
    let noisy = count
        .saturating_add(noise()?)
        .clamp(0, subjects.len() as i64);
    tx.execute("INSERT INTO watch_tower.private_count_definition(id,domain_id,kind,starts_at,ends_at,definition_hash)
        VALUES($1,$2,$3,$4,$5,$6)",&[&id,&domain,&kind,&start,&end,&hash]).await?;
    tx.execute(
        "INSERT INTO watch_tower.private_count_member(id,subject_id)
        SELECT $1,member FROM unnest($2::text[]) member",
        &[&id, &subjects],
    )
    .await?;
    tx.execute(
        "INSERT INTO watch_tower.private_count_release(id,noisy_count) VALUES($1,$2)",
        &[&id, &noisy],
    )
    .await?;
    tx.commit().await?;
    Ok(response(id, noisy))
}

fn response(id: &str, noisy_count: i64) -> Value {
    json!({"release_id":id,"noisy_count":noisy_count,"epsilon":std::f64::consts::LN_2,
        "delta":0,"privacy_unit":"subject","max_releases_per_subject":4})
}

// Difference of two independent Geometric(1/2) variates gives the exact
// symmetric discrete Laplace law for sensitivity one and epsilon ln(2).
fn noise() -> Result<i64> {
    let random = SystemRandom::new();
    let draw = || -> Result<i64> {
        let mut total = 0_i64;
        loop {
            let mut bytes = [0_u8; 8];
            random
                .fill(&mut bytes)
                .map_err(|_| anyhow::anyhow!("randomness unavailable"))?;
            let prefix = i64::from(u64::from_le_bytes(bytes).trailing_zeros());
            total = total
                .checked_add(prefix)
                .context("random draw overflowed")?;
            if prefix < 64 {
                return Ok(total);
            }
        }
    };
    Ok(draw()?.saturating_sub(draw()?))
}
