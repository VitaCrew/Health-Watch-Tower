use std::{future::Future, time::Duration};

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
