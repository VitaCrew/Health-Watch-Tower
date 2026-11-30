use anyhow::{bail, ensure, Result};
use std::io::{self, Read, Write};
use watch_tower_reference_catalog::{fetch, normalize, record_writes, MAX_BYTES};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [mode, domain, kind, provider, query] = args.as_slice() else {
        bail!("usage: watch-tower-reference-catalog lookup|normalize DOMAIN RECORD_TYPE PROVIDER QUERY");
    };
    for (label, value) in [("domain", domain), ("record type", kind)] {
        ensure!(
            !value.trim().is_empty() && value.len() <= 160 && !value.chars().any(char::is_control),
            "invalid {label}"
        );
    }
    let provider = provider.parse()?;
    let query = query.trim();
    let response = match mode.as_str() {
        "lookup" => fetch(provider, query).await?,
        "normalize" => {
            let mut raw = Vec::new();
            io::stdin()
                .lock()
                .take((MAX_BYTES + 1) as u64)
                .read_to_end(&mut raw)?;
            ensure!(raw.len() <= MAX_BYTES, "catalog response is too large");
            serde_json::from_slice(&raw)?
        }
        _ => bail!("expected lookup or normalize"),
    };
    let records = record_writes(
        domain,
        kind,
        normalize(provider, query, &response, chrono::Utc::now())?,
    )?;
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, &records)?;
    writeln!(out)?;
    Ok(())
}
