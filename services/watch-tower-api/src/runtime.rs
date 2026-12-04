use std::{
    future::Future,
    sync::Mutex,
    time::{Duration, Instant},
};

static RULE_PROBES: Mutex<[Option<Instant>; 3]> = Mutex::new([None; 3]);

pub(crate) fn record_rule_probe(stage: usize, healthy: bool) {
    RULE_PROBES.lock().expect("rule probes mutex")[stage] = healthy.then(Instant::now);
}

pub(crate) fn rules_ready() -> bool {
    RULE_PROBES
        .lock()
        .expect("rule probes mutex")
        .iter()
        .all(|probe| probe.is_some_and(|time| time.elapsed() < Duration::from_secs(15)))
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
