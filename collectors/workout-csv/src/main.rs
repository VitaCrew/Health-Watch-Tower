use std::io::{self, Read, Write};

use anyhow::{bail, ensure, Result};
use watch_tower_workout_csv::{parse, MAX_BYTES};

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [domain, kind, timezone, unit, load] = args.as_slice() else {
        bail!("usage: watch-tower-workout-csv DOMAIN RECORD_TYPE TIMEZONE kg|lb|auto total|unconfirmed < export.csv");
    };
    for (label, value) in [("domain", domain), ("record type", kind)] {
        ensure!(
            !value.trim().is_empty() && value.len() <= 160 && !value.chars().any(char::is_control),
            "invalid {label}"
        );
    }
    let unit = match unit.as_str() {
        "auto" => None,
        "kg" | "lb" => Some(unit.as_str()),
        _ => bail!("expected kg, lb, or auto"),
    };
    let total_confirmed = match load.as_str() {
        "total" => true,
        "unconfirmed" => false,
        _ => bail!("expected total or unconfirmed"),
    };
    let mut raw = String::new();
    io::stdin()
        .lock()
        .take((MAX_BYTES + 1) as u64)
        .read_to_string(&mut raw)?;
    let batch = parse(&raw, timezone, unit, total_confirmed)?;
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, &batch.record_writes(domain, kind)?)?;
    writeln!(out)?;
    Ok(())
}
