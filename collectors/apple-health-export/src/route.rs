use crate::xml::{attributes, Record};
use anyhow::{ensure, Result};
use chrono::{DateTime, Utc};
use quick_xml::{events::Event, Reader};
use serde::Serialize;
use std::{
    collections::HashSet,
    io::{BufReader, Read, Seek},
};

const MAX_GPX_BYTES: u64 = 16 * 1024 * 1024;
const MAX_POINTS: usize = 100_000;

pub struct Pending {
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    files: Vec<String>,
}

impl Pending {
    pub fn take(record: &mut Record) -> Option<Self> {
        let files =
            serde_json::from_value(record.payload.as_object_mut()?.remove("route_files")?).ok()?;
        Some(Self {
            start: record.started_at,
            end: record.ended_at,
            files,
        })
    }
}

fn archive_route(xml_name: &str, reference: &str) -> Option<String> {
    let relative = reference.strip_prefix('/').unwrap_or(reference);
    let filename = relative.strip_prefix("workout-routes/")?;
    if filename.len() > 255 || !filename.ends_with(".gpx") || filename.contains(['/', '\\', ':']) {
        return None;
    }
    let prefix = xml_name.rsplit_once('/').map_or("", |(prefix, _)| prefix);
    Some(if prefix.is_empty() {
        relative.to_owned()
    } else {
        format!("{prefix}/{relative}")
    })
}

#[derive(Serialize)]
pub(crate) struct Point {
    latitude: f64,
    longitude: f64,
    pub(crate) timestamp_ms: Option<i64>,
    altitude: Option<f64>,
    segment: usize,
}

fn coordinates(node: &quick_xml::events::BytesStart<'_>, segment: usize) -> Result<Option<Point>> {
    let fields = attributes(node)?;
    let parse = |name| fields.get(name).and_then(|value| value.parse::<f64>().ok());
    Ok(parse("lat")
        .zip(parse("lon"))
        .filter(|(lat, lon)| (-90.0..=90.0).contains(lat) && (-180.0..=180.0).contains(lon))
        .map(|(latitude, longitude)| Point {
            latitude,
            longitude,
            timestamp_ms: None,
            altitude: None,
            segment,
        }))
}

fn points(input: impl Read, route: &Pending, next_segment: &mut usize) -> Result<Vec<Point>> {
    let mut reader = Reader::from_reader(BufReader::new(input.take(MAX_GPX_BYTES + 1)));
    reader.config_mut().trim_text(true);
    let mut buf = Vec::new();
    let mut path = Vec::new();
    let mut current = None::<Point>;
    let mut points = Vec::new();
    let mut done = false;
    loop {
        buf.clear();
        let event = reader.read_event_into(&mut buf)?;
        ensure!(
            reader.buffer_position() <= MAX_GPX_BYTES,
            "Apple workout route exceeds the size limit"
        );
        match event {
            Event::Start(node) => {
                ensure!(path.len() < 32, "invalid Apple workout route nesting");
                let tag = node.name().as_ref().to_owned();
                if path.is_empty() {
                    ensure!(!done && tag == "gpx", "invalid Apple workout route");
                } else if path == ["gpx", "trk"] && tag == "trkseg" {
                    *next_segment += 1;
                } else if path == ["gpx", "trk", "trkseg"] && tag == "trkpt" {
                    current = coordinates(&node, *next_segment)?;
                }
                path.push(tag);
            }
            Event::Empty(node)
                if path == ["gpx", "trk", "trkseg"] && node.name().as_ref() == "trkpt" =>
            {
                if let Some(point) = coordinates(&node, *next_segment)? {
                    ensure!(
                        points.len() < MAX_POINTS,
                        "too many points in Apple workout route"
                    );
                    points.push(point);
                }
            }
            Event::Text(value)
                if path.len() == 5 && path[..4] == ["gpx", "trk", "trkseg", "trkpt"] =>
            {
                if let Some(point) = &mut current {
                    match path[4].as_str() {
                        "time" => {
                            if let Ok(at) = DateTime::parse_from_rfc3339(value.as_ref()) {
                                point.timestamp_ms = Some(at.timestamp_millis());
                            }
                        }
                        "ele" => {
                            point.altitude =
                                value.as_ref().parse::<f64>().ok().filter(|v| v.is_finite())
                        }
                        _ => {}
                    }
                }
            }
            Event::End(_) => {
                if path == ["gpx", "trk", "trkseg", "trkpt"] {
                    if let Some(point) = current.take().filter(|point| {
                        point.timestamp_ms.is_none_or(|at| {
                            (route.start.timestamp_millis()..=route.end.timestamp_millis())
                                .contains(&at)
                        })
                    }) {
                        ensure!(
                            points.len() < MAX_POINTS,
                            "too many points in Apple workout route"
                        );
                        points.push(point);
                    }
                }
                path.pop();
                done |= path.is_empty();
            }
            Event::Eof => {
                ensure!(done && path.is_empty(), "incomplete Apple workout route");
                return Ok(points);
            }
            _ => {}
        }
    }
}

pub(crate) fn load<R: Read + Seek>(
    archive: &mut zip::ZipArchive<R>,
    xml_name: &str,
    route: Pending,
) -> Result<Vec<Point>> {
    let mut stored = Vec::new();
    let mut segment = 0;
    let mut visited = HashSet::new();
    for reference in &route.files {
        let Some(name) =
            archive_route(xml_name, reference).filter(|name| visited.insert(name.clone()))
        else {
            continue;
        };
        let Ok(file) = archive.by_name(&name) else {
            continue;
        };
        if !file.is_file() || file.size() > MAX_GPX_BYTES {
            continue;
        }
        if let Ok(mut part) = points(file, &route, &mut segment) {
            if stored.len() + part.len() > MAX_POINTS {
                return Ok(Vec::new());
            }
            stored.append(&mut part);
        }
    }
    Ok(stored)
}
