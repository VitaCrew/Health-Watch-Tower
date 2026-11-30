use anyhow::{bail, Result};
use std::{
    ffi::OsString,
    io::{self, BufWriter, Write},
    path::Path,
};
use watch_tower_apple_health_export::{convert, ExportMapping};

fn main() -> Result<()> {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let (values, include_routes) = match args.split_last() {
        Some((flag, rest)) if flag == "--routes" => (rest, true),
        _ => (args.as_slice(), false),
    };
    let [domain, source, prefix, file] = values else {
        bail!(
            "usage: watch-tower-apple-health-export DOMAIN SOURCE_ID KIND_PREFIX FILE [--routes]"
        );
    };
    let (Some(domain), Some(source), Some(prefix)) =
        (domain.to_str(), source.to_str(), prefix.to_str())
    else {
        bail!("invalid destination identifier encoding");
    };
    let mapping = ExportMapping {
        domain,
        source,
        prefix,
        include_routes,
    };
    let mut out = BufWriter::new(io::stdout().lock());
    let summary = convert(Path::new(file), &mapping, |call| {
        serde_json::to_writer(&mut out, &call)?;
        writeln!(out)?;
        Ok(())
    })?;
    out.flush()?;
    eprintln!(
        "{} observations, {} unsupported or duplicate rows, {} unavailable routes",
        summary.observations, summary.skipped, summary.routes_unavailable
    );
    Ok(())
}
