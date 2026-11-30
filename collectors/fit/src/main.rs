use anyhow::{bail, ensure, Context, Result};
use std::{
    ffi::OsString,
    fs::File,
    io::{self, BufWriter, Read, Write},
};
use watch_tower_fit::{convert, Mapping, MAX_INPUT_BYTES};

fn main() -> Result<()> {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    ensure!((5..=6).contains(&args.len()),
        "usage: watch-tower-fit DOMAIN SOURCE_ID UPSTREAM_ID KIND_PREFIX FILE [ACTIVITY_TIME_RFC3339]");
    let [Some(domain), Some(source), Some(upstream_id), Some(prefix)] =
        std::array::from_fn(|index| args[index].to_str())
    else {
        bail!("invalid destination identifier encoding");
    };
    let activity_time = args
        .get(5)
        .map(|value| {
            value
                .to_str()
                .context("invalid activity timestamp encoding")?
                .parse()
                .context("invalid RFC 3339 activity timestamp")
        })
        .transpose()?;
    let mapping = Mapping {
        domain,
        source,
        upstream_id,
        prefix,
        activity_time,
    };
    let mut bytes = Vec::new();
    File::open(&args[4])
        .context("could not open FIT input")?
        .take((MAX_INPUT_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    let mut out = BufWriter::new(io::stdout().lock());
    convert(bytes, &mapping, |call| {
        serde_json::to_writer(&mut out, &call)?;
        writeln!(out)?;
        Ok(())
    })?;
    out.flush()?;
    Ok(())
}
