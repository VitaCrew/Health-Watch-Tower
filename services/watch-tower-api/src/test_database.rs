use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{ensure, Context, Result};
use tokio_postgres::{Client, NoTls};

static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);

pub(crate) struct TestDatabase {
    name: String,
    admin_url: String,
    url: String,
}

impl TestDatabase {
    pub(crate) async fn new(variable: &str) -> Result<Self> {
        let admin_url = std::env::var(variable).with_context(|| format!("set {variable}"))?;
        let mut url = reqwest::Url::parse(&admin_url).context("expected a PostgreSQL URL")?;
        let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros();
        let id = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
        let name = format!("wt_test_{}_{timestamp}_{id}", std::process::id());
        url.set_path(&name);
        let config: tokio_postgres::Config = url.as_str().parse()?;
        ensure!(
            config.get_dbname() == Some(name.as_str()),
            "the PostgreSQL test URL overrides the isolated database name"
        );
        let client = connect(&admin_url).await?;
        client
            .batch_execute(&format!("CREATE DATABASE {name} TEMPLATE template0"))
            .await
            .context("creating an isolated database (the test role needs CREATEDB)")?;
        Ok(Self {
            name,
            admin_url,
            url: url.into(),
        })
    }

    pub(crate) fn url(&self) -> &str {
        &self.url
    }
}

async fn connect(url: &str) -> Result<Client> {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

impl Drop for TestDatabase {
    fn drop(&mut self) {
        // Each test owns its Tokio runtime. Cleanup must finish even when the
        // test returns an error or unwinds and that runtime is shutting down.
        let cleanup = std::thread::scope(|scope| {
            scope
                .spawn(|| -> Result<()> {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()?
                        .block_on(async {
                            tokio::time::timeout(Duration::from_secs(15), async {
                                let client = connect(&self.admin_url).await?;
                                client
                                    .batch_execute(&format!(
                                        "DROP DATABASE {} WITH (FORCE)",
                                        self.name
                                    ))
                                    .await?;
                                Ok::<_, anyhow::Error>(())
                            })
                            .await?
                        })
                })
                .join()
        });
        if !matches!(cleanup, Ok(Ok(()))) {
            eprintln!("failed to clean up isolated test database {}", self.name);
        }
    }
}
