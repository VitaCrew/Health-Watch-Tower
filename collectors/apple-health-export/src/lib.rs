mod route;
mod xml;

use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, SecondsFormat, Utc};
use ring::digest;
use serde_json::{json, Value};
use std::{
    fs::File,
    io::{BufRead, BufReader, Read},
    path::Path,
};

pub struct ExportMapping<'a> {
    pub domain: &'a str,
    pub source: &'a str,
    pub prefix: &'a str,
    pub include_routes: bool,
}

#[derive(Default)]
pub struct Summary {
    pub observations: usize,
    pub skipped: usize,
    pub routes_unavailable: usize,
}

fn fingerprint(value: &Value) -> Result<String> {
    let encoded = serde_json::to_vec(value)?;
    Ok(digest::digest(&digest::SHA256, &encoded)
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

fn timestamp(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Micros, true)
}

impl ExportMapping<'_> {
    fn provenance(&self, observation: &xml::Record) -> Result<Value> {
        Ok(json!({
            "format":xml::PROVIDER,"source_id":self.source,"upstream_app":observation.source,
            "source_record_id":observation.source_id,"source_version":fingerprint(&observation.payload)?
        }))
    }

    fn observation(&self, observation: &xml::Record) -> Result<Value> {
        let kind = format!("{}.{}", self.prefix, observation.kind);
        let source_record = &observation.source_id;
        let provenance = self.provenance(observation)?;
        let key = fingerprint(&json!([self.source, source_record]))?;
        let sample = match observation.kind.as_str() {
            "heart_rate" => Some((
                "heart_rate",
                &observation.payload["samples"][0]["bpm"],
                &observation.payload["unit"],
            )),
            "metric" => observation.payload["metric"]
                .as_str()
                .filter(|_| observation.payload["provider_data"]["value"].is_number())
                .map(|metric| {
                    (
                        metric,
                        &observation.payload["provider_data"]["value"],
                        &observation.payload["provider_data"]["unit"],
                    )
                }),
            _ => None,
        };
        if let Some((metric, value, unit)) = sample {
            return Ok(json!({"name":"write_data_series","arguments":{
                "domain_id":self.domain,"kind":format!("{}.{}",self.prefix,metric),
                "source_id":self.source,"request_key":key,
                "samples":[{"occurred_at":timestamp(observation.started_at),"sample_key":source_record,
                    "value":{"value":value,"unit":unit,"provenance":provenance}}]
            }}));
        }
        let mut args = json!({
            "domain_id":self.domain,"record_type":kind,"operation":"create_record","request_key":key,
            "occurred_at":timestamp(observation.ended_at),
            "source_identity":{"source_id":self.source,"source_record_id":source_record},
            "payload":{"observation":observation.payload,"provenance":provenance}
        });
        if observation.started_at < observation.ended_at {
            args["started_at"] = json!(timestamp(observation.started_at));
            args["ended_at"] = json!(timestamp(observation.ended_at));
        }
        Ok(json!({"name":"write_data_record","arguments":args}))
    }

    fn emit_routes(
        &self,
        observation: &xml::Record,
        points: Vec<route::Point>,
        emit: &mut impl FnMut(Value) -> Result<()>,
    ) -> Result<bool> {
        let mut samples = Vec::with_capacity(points.len());
        for (offset, point) in points.into_iter().enumerate() {
            let Some(at) = point.timestamp_ms.and_then(DateTime::from_timestamp_millis) else {
                continue;
            };
            samples.push(json!({
                "occurred_at":timestamp(at),"sample_key":format!("{}:{offset}",observation.source_id),
                "value":{"point":point,"source_record_id":observation.source_id,"format":xml::PROVIDER}
            }));
        }
        for batch in samples.chunks(500) {
            let request = fingerprint(&json!([self.source, batch[0]["sample_key"], batch]))?;
            emit(json!({"name":"write_data_series","arguments":{
                "domain_id":self.domain,"kind":format!("{}.route",self.prefix),
                "source_id":self.source,"request_key":request,"samples":batch,
                "parent_source_identity":{"source_id":self.source,"source_record_id":observation.source_id}
            }}))?;
        }
        Ok(!samples.is_empty())
    }
}

pub fn convert(
    path: &Path,
    mapping: &ExportMapping<'_>,
    mut emit: impl FnMut(Value) -> Result<()>,
) -> Result<Summary> {
    for (value, max) in [
        (mapping.domain, 160),
        (mapping.source, 160),
        (mapping.prefix, 80),
    ] {
        ensure!(
            !value.trim().is_empty() && value.len() <= max && !value.chars().any(char::is_control),
            "invalid destination identifier"
        );
    }
    let mut file = BufReader::new(File::open(path).context("could not open Apple Health export")?);
    if !file.fill_buf()?.starts_with(b"PK") {
        let size = file.get_ref().metadata()?.len();
        return read(file, size, mapping, |_| Ok(Vec::new()), &mut emit);
    }
    let mut archive = zip::ZipArchive::new(file).context("invalid Apple Health ZIP")?;
    let mut export = None;
    for index in 0..archive.len() {
        let entry = archive.by_index_raw(index)?;
        if entry.is_file()
            && entry
                .enclosed_name()
                .and_then(|name| name.file_name().map(|s| s == "export.xml"))
                == Some(true)
        {
            if export
                .replace((index, entry.name()?.into_owned()))
                .is_some()
            {
                bail!("ZIP must contain exactly one export.xml");
            }
        }
    }
    let (index, name) = export.context("ZIP must contain exactly one export.xml")?;
    let mut routes = if mapping.include_routes {
        Some(zip::ZipArchive::new(BufReader::new(File::open(path)?))?)
    } else {
        None
    };
    let entry = archive.by_index(index)?;
    let size = entry.size();
    read(
        entry,
        size,
        mapping,
        |pending| match routes.as_mut() {
            Some(archive) => route::load(archive, &name, pending),
            None => Ok(Vec::new()),
        },
        &mut emit,
    )
}

fn read(
    input: impl Read,
    size: u64,
    mapping: &ExportMapping<'_>,
    mut routes: impl FnMut(route::Pending) -> Result<Vec<route::Point>>,
    emit: &mut impl FnMut(Value) -> Result<()>,
) -> Result<Summary> {
    ensure!(
        size <= xml::MAX_XML_BYTES,
        "Apple Health XML exceeds the size limit"
    );
    let mut parser = xml::ExportReader::new(input);
    let mut summary = Summary::default();
    loop {
        let records = parser.batch()?;
        if records.is_empty() {
            break;
        }
        for mut record in records {
            let pending = route::Pending::take(&mut record);
            emit(mapping.observation(&record)?)?;
            if mapping.include_routes {
                if let Some(pending) = pending {
                    if !mapping.emit_routes(&record, routes(pending)?, emit)? {
                        summary.routes_unavailable += 1;
                    }
                }
            }
            summary.observations += 1;
        }
    }
    ensure!(
        summary.observations > 0,
        "Apple Health export contains no supported records"
    );
    summary.skipped = parser.skipped_records();
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{io::Write, path::PathBuf};

    const XML: &str = r#"<HealthData>
        <Record type="HKQuantityTypeIdentifierHeartRate" sourceName="Test Watch" unit="count/min" value="72"
            startDate="2026-02-09 01:01:00 +0900" endDate="2026-02-09 01:01:00 +0900"/>
        <Workout workoutActivityType="HKWorkoutActivityTypeWalking" sourceName="Test Watch" duration="30" durationUnit="min"
            startDate="2026-02-09 07:00:00 +0900" endDate="2026-02-09 07:30:00 +0900">
            <WorkoutRoute><FileReference path="/workout-routes/route.gpx"/></WorkoutRoute>
        </Workout>
    </HealthData>"#;
    const GPX: &str = r#"<gpx><trk><trkseg>
        <trkpt lat="37.5" lon="127.0"><time>2026-02-08T22:02:00Z</time></trkpt>
        <trkpt lat="37.7" lon="127.1"><time>2026-02-08T21:55:00Z</time></trkpt>
    </trkseg></trk></gpx>"#;

    struct TestArchive(PathBuf);

    impl Drop for TestArchive {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[test]
    fn common_series_records_and_optional_routes_have_replayable_identities() -> Result<()> {
        let path = TestArchive(std::env::temp_dir().join(format!(
            "watch-tower-apple-test-{}-{}.zip",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        )));
        let mut zip = zip::ZipWriter::new(File::create_new(&path.0)?);
        for (name, data) in [
            ("export/export.xml", XML),
            ("export/workout-routes/route.gpx", GPX),
        ] {
            zip.start_file(name, zip::write::SimpleFileOptions::default())?;
            zip.write_all(data.as_bytes())?;
        }
        drop(zip.finish()?);
        let mut mapping = ExportMapping {
            domain: "tracking",
            source: "watch-01",
            prefix: "watch",
            include_routes: false,
        };
        let collect = |mapping: &ExportMapping<'_>| -> Result<Vec<Value>> {
            let mut calls = Vec::new();
            convert(&path.0, mapping, |call| {
                calls.push(call);
                Ok(())
            })?;
            Ok(calls)
        };
        let base = collect(&mapping)?;
        assert_eq!(base.len(), 2);
        assert_eq!(base[0]["name"], "write_data_series");
        assert_eq!(base[0]["arguments"]["kind"], "watch.heart_rate");
        assert_eq!(base[0]["arguments"]["samples"][0]["value"]["value"], 72.0);
        assert_eq!(base[1]["name"], "write_data_record");
        assert_eq!(base[1]["arguments"]["record_type"], "watch.workout");
        assert!(base[1]["arguments"]["payload"]["observation"]
            .get("route_files")
            .is_none());
        mapping.include_routes = true;
        let with_routes = collect(&mapping)?;
        assert_eq!(&with_routes[..2], &base);
        assert_eq!(with_routes.len(), 3);
        let route = &with_routes[2]["arguments"];
        assert_eq!(route["kind"], "watch.route");
        assert_eq!(route["samples"].as_array().map(Vec::len), Some(1));
        assert_eq!(route["samples"][0]["value"]["point"]["latitude"], 37.5);
        assert_eq!(
            route["samples"][0]["value"]["source_record_id"],
            base[1]["arguments"]["source_identity"]["source_record_id"]
        );
        assert_eq!(with_routes, collect(&mapping)?);
        Ok(())
    }
}
