use std::{
    future::Future,
    sync::Mutex,
    time::{Duration, Instant},
};

pub(crate) const EVALUATION_WORKERS: usize = 4;

static RULE_PROBES: Mutex<RuleProbes> = Mutex::new(RuleProbes {
    state_application: None,
    result_projection: None,
    evaluation_workers: [None; EVALUATION_WORKERS],
});

struct RuleProbes {
    state_application: Option<Instant>,
    result_projection: Option<Instant>,
    evaluation_workers: [Option<Instant>; EVALUATION_WORKERS],
}

pub(crate) enum RuleStage {
    StateApplication,
    ResultProjection,
    EvaluationWorker(usize),
}

impl RuleProbes {
    fn record(&mut self, stage: RuleStage, successful_at: Option<Instant>) {
        let slot = match stage {
            RuleStage::StateApplication => &mut self.state_application,
            RuleStage::ResultProjection => &mut self.result_projection,
            RuleStage::EvaluationWorker(worker) => &mut self.evaluation_workers[worker],
        };
        *slot = successful_at;
    }

    fn ready(&self, now: Instant) -> bool {
        let recent = |probe: Option<Instant>| {
            probe.is_some_and(|time| now.saturating_duration_since(time) < Duration::from_secs(15))
        };
        recent(self.state_application) && recent(self.result_projection)
            && self.evaluation_workers.iter().copied().any(recent)
    }
}

pub(crate) fn record_rule_probe(stage: RuleStage, healthy: bool) {
    RULE_PROBES.lock().expect("rule probes mutex").record(stage,healthy.then(Instant::now));
}

pub(crate) fn rules_ready() -> bool {
    RULE_PROBES.lock().expect("rule probes mutex").ready(Instant::now())
}

pub fn periodic<F, Fut>(interval: Duration, mut run: F)
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        loop {
            run().await;
            tokio::time::sleep(interval).await;
        }
    });
}

/// Expire operational ledgers independently of event and state retention.
pub(crate) async fn purge_processing_metadata(pool: &deadpool_postgres::Pool) -> anyhow::Result<()> {
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    tx.execute("DELETE FROM watch_tower.event_quality_decision WHERE ctid IN
      (SELECT ctid FROM watch_tower.event_quality_decision WHERE expires_at<=now() LIMIT 250 FOR UPDATE SKIP LOCKED)",&[]).await?;
    tx.execute("DELETE FROM watch_tower.followup_execution_grant WHERE ctid IN
      (SELECT ctid FROM watch_tower.followup_execution_grant WHERE expires_at<=now()-interval '30 days' LIMIT 250 FOR UPDATE SKIP LOCKED)",&[]).await?;
    tx.execute("WITH expired AS (SELECT subject_id,comparison_scope,day_utc
        FROM watch_tower.rule_comparison_partition WHERE expires_at<=now() ORDER BY expires_at
        LIMIT 250 FOR UPDATE SKIP LOCKED)
        DELETE FROM watch_tower.rule_comparison_partition snapshot USING expired e
        WHERE (snapshot.subject_id,snapshot.comparison_scope,snapshot.day_utc)=(e.subject_id,e.comparison_scope,e.day_utc)",&[]).await?;
    tx.execute("WITH expired AS (SELECT subject_id,domain_id,source_id,run_id FROM watch_tower.source_sync_run
        WHERE expires_at<=now() ORDER BY expires_at LIMIT 250 FOR UPDATE SKIP LOCKED)
        DELETE FROM watch_tower.source_sync_run run USING expired e
        WHERE (run.subject_id,run.domain_id,run.source_id,run.run_id)=(e.subject_id,e.domain_id,e.source_id,e.run_id)",&[]).await?;
    tx.execute("DELETE FROM watch_tower.read_snapshot WHERE expires_at<=clock_timestamp()", &[]).await?;
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evaluation_readiness_tracks_completed_work_independently_per_worker() {
        let now = Instant::now();
        let mut probes = RuleProbes {
            state_application: None,
            result_projection: None,
            evaluation_workers: [None; EVALUATION_WORKERS],
        };
        probes.record(RuleStage::StateApplication, Some(now));
        probes.record(RuleStage::ResultProjection, Some(now));
        assert!(!probes.ready(now));
        probes.record(RuleStage::EvaluationWorker(0), Some(now));
        probes.record(RuleStage::EvaluationWorker(1), None);
        assert!(probes.ready(now));
        probes.record(RuleStage::EvaluationWorker(0), None);
        assert!(!probes.ready(now));
        probes.record(RuleStage::EvaluationWorker(1), Some(now));
        assert!(probes.ready(now));
        assert!(!probes.ready(now + Duration::from_secs(15)));
    }
}
