use super::*;
use anyhow::Context;
use std::io::Read;

fn fixture() -> Vec<u8> {
    crate::test_fixtures::activity_file(true)
}

#[test]
fn common_activity_and_series_share_an_archive_independent_source_identity() -> Result<()> {
    use flate2::{write::GzEncoder, Compression};
    use std::io::Write;
    let input = fixture();
    let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
    gzip.write_all(&input)?;
    let compressed = gzip.finish()?;
    let mapping = crate::Mapping {
        domain: "tracking",
        source: "watch-01",
        upstream_id: "imported-fit-42",
        prefix: "fit",
        activity_time: None,
    };
    let convert = |bytes| -> Result<Vec<Value>> {
        let mut calls = Vec::new();
        crate::convert(bytes, &mapping, |call| {
            calls.push(call);
            Ok(())
        })?;
        Ok(calls)
    };
    let calls = convert(input)?;
    assert_eq!(calls, convert(compressed)?);
    let activity = &calls[0]["arguments"];
    assert_eq!(calls[0]["name"], "write_data_record");
    assert_eq!(activity["record_type"], "fit.activity");
    assert_eq!(
        activity["items"][0]["payload"]["weight_kg"].as_f64(),
        Some(57.5)
    );
    assert_eq!(
        activity["source_identity"]["source_record_id"],
        "imported-fit-42"
    );
    for call in &calls[1..] {
        assert_eq!(call["name"], "write_data_series");
        assert_eq!(
            call["arguments"]["parent_source_identity"],
            activity["source_identity"]
        );
    }
    let samples = calls[1..]
        .iter()
        .find(|call| call["arguments"]["kind"] == "fit.telemetry")
        .context("missing timed sample batch")?;
    assert_eq!(
        samples["arguments"]["samples"][0]["value"]["time_basis"],
        "source"
    );
    assert_eq!(
        samples["arguments"]["samples"][0]["value"]["source_version"],
        activity["payload"]["provenance"]["source_version"],
    );
    Ok(())
}

#[test]
fn fit_splits_and_climbs_preserve_scaled_fields_and_unrecognized_codes() -> Result<()> {
    let detail = read_fit(&fixture())?;
    let split = &detail["splits"][0];
    assert_eq!(split["split_type"], "rwd_run");
    assert_eq!(split["started_at"], "2024-11-08T11:34:00Z");
    assert_eq!(split["ended_at"], "2024-11-08T11:35:01Z");
    assert_eq!(split["distance_m"].as_f64(), Some(1250.25));
    assert_eq!(split["timer_seconds"].as_f64(), Some(60.5));
    assert_eq!(split["start_latitude_deg"].as_f64(), Some(-90.0));
    assert_eq!(split["start_longitude_deg"].as_f64(), Some(90.0));
    assert_eq!(split["start_elevation_m"].as_f64(), Some(125.0));
    assert_eq!(split["average_vertical_speed_mps"].as_f64(), Some(-0.3));
    assert_eq!(split["sport"], "running");
    assert_eq!(split["sub_sport"], "trail");
    assert_eq!(split["average_heart_rate_bpm"].as_f64(), Some(157.0));
    assert_eq!(split["average_cadence_rpm"].as_f64(), Some(69.78125));
    assert_eq!(split["average_power_w"].as_f64(), Some(386.0));
    assert_eq!(detail["splits"][1]["split_type"].as_f64(), Some(42.0));
    assert!(detail["splits"][1].get("start_latitude_deg").is_none());
    let summary = &detail["split_summaries"][0];
    assert_eq!(summary["split_count"].as_f64(), Some(3.0));
    assert_eq!(summary["distance_m"].as_f64(), Some(4050.5));
    assert_eq!(summary["average_heart_rate_bpm"].as_f64(), Some(149.0));
    let climb = &detail["climb_events"][0];
    assert_eq!(climb["event"], "start");
    assert_eq!(climb["climb_number"].as_f64(), Some(2.0));
    assert_eq!(climb["climb_category"].as_f64(), Some(3.0));
    assert_eq!(climb["distance_m"].as_f64(), Some(52.25));
    assert_eq!(climb["latitude_deg"].as_f64(), Some(45.0));
    Ok(())
}

#[test]
fn fit_splits_match_reference_files_when_available() -> Result<()> {
    for (env, counts, distance, climb, sport, cadence, power, normalized_power, started_at) in [
        (
            "AVATAR_REFERENCE_TRAIL_FIT",
            [218, 4, 5],
            4692.43,
            "complete",
            "running",
            69.78125,
            386.0,
            401.0,
            "2026-02-25T11:48:32Z",
        ),
        (
            "AVATAR_REFERENCE_CYCLING_FIT",
            [9, 2, 3],
            9326.6,
            "approach",
            "cycling",
            44.890625,
            49.0,
            68.0,
            "2026-02-17T22:05:18Z",
        ),
    ] {
        let Some(path) = std::env::var_os(env) else {
            continue;
        };
        let detail = read_fit(&std::fs::read(path)?)?;
        for (section, count) in ["splits", "split_summaries", "climb_events"]
            .into_iter()
            .zip(counts)
        {
            assert_eq!(detail[section].as_array().map(Vec::len), Some(count));
        }
        let first = &detail["splits"][0];
        assert_eq!(first["distance_m"].as_f64(), Some(distance));
        assert_eq!(first["sport"], sport);
        assert_eq!(first["average_cadence_rpm"].as_f64(), Some(cadence));
        assert_eq!(first["average_power_w"].as_f64(), Some(power));
        assert_eq!(detail["climb_events"][0]["event"], climb);
        let summary = &detail["split_summaries"][0];
        assert_eq!(summary["started_at"], started_at);
        assert_eq!(
            summary["normalized_power_w"].as_f64(),
            Some(normalized_power)
        );
        if sport == "cycling" {
            let first_respiration = detail["samples"]
                .as_array()
                .context("missing samples")?
                .iter()
                .find_map(|row| row["respiration_rate_breaths_per_minute"].as_f64());
            assert_eq!(first_respiration, Some(18.9));
            assert_eq!(
                detail["laps"][0]["average_respiration_rate_breaths_per_minute"].as_f64(),
                Some(21.33)
            );
            assert_eq!(
                detail["sessions"][0]["max_respiration_rate_breaths_per_minute"].as_f64(),
                Some(27.43)
            );
            let sample = detail["samples"]
                .as_array()
                .context("missing samples")?
                .iter()
                .find(|sample| sample["right_power_balance_percent"].is_number())
                .context("missing first cycling balance")?;
            assert_eq!(sample["right_power_balance_percent"].as_f64(), Some(51.0));
            assert_eq!(
                sample["left_torque_effectiveness_percent"].as_f64(),
                Some(80.0)
            );
            assert_eq!(sample["left_platform_center_offset_mm"].as_f64(), Some(8.0));
            let phase = sample["left_power_phase_degrees"][1]
                .as_f64()
                .context("end angle")?;
            assert!((phase - 184.218752878418).abs() < 0.0001);
            assert_eq!(
                detail["laps"][0]["right_power_balance_percent"].as_f64(),
                Some(44.57)
            );
            assert_eq!(
                detail["sessions"][0]["right_power_balance_percent"].as_f64(),
                Some(43.86)
            );
            assert_eq!(
                detail["sessions"][0]["normalized_power_w"].as_f64(),
                Some(68.0)
            );
            assert_eq!(
                detail["sessions"][0]["average_left_power_phase_degrees"]
                    .as_array()
                    .map(Vec::len),
                Some(4)
            );
        }
    }
    Ok(())
}

#[test]
fn fit_strength_projects_sets_and_titles_in_file_order() -> Result<()> {
    let detail = read_fit(&fixture())?;
    let sets = detail["sets"].as_array().context("missing sets")?;
    assert_eq!(sets.len(), 2);
    assert_eq!(sets[0]["timestamp"], "2024-11-08T11:34:20Z");
    assert_eq!(sets[0]["started_at"], "2024-11-08T11:34:00Z");
    assert_eq!(sets[0]["set_type"], "active");
    assert_eq!(sets[0]["duration_seconds"].as_f64(), Some(19.5));
    assert_eq!(sets[0]["repetitions"].as_f64(), Some(12.0));
    assert_eq!(sets[0]["weight_kg"].as_f64(), Some(57.5));
    assert_eq!(sets[0]["weight_display_unit"], "pound");
    assert_eq!(sets[0]["workout_step_index"].as_f64(), Some(9.0));
    assert_eq!(
        sets[0]["categories"],
        json!(["bench_press", null, "deadlift"])
    );
    assert_eq!(sets[0]["category_subtypes"], json!([2, null, 4]));
    assert_eq!(sets[1]["set_type"], "rest");
    assert!(sets[1].get("repetitions").is_none());
    assert!(sets[1].get("weight_kg").is_none());
    let title = &detail["exercise_titles"][0];
    assert_eq!(title["title"], "Bench press");
    assert_eq!(title["exercise_category"], "bench_press");
    assert_eq!(title["exercise_name_code"].as_f64(), Some(2.0));
    Ok(())
}

#[test]
fn fit_strength_matches_reference_file_when_available() -> Result<()> {
    let Some(path) = std::env::var_os("AVATAR_REFERENCE_STRENGTH_FIT") else {
        return Ok(());
    };
    let detail = read_fit(&std::fs::read(path)?)?;
    let sets = detail["sets"].as_array().context("missing sets")?;
    assert_eq!(sets.len(), 2);
    assert_eq!(sets[0]["set_type"], "active");
    assert_eq!(sets[0]["repetitions"].as_f64(), Some(12.0));
    assert_eq!(sets[0]["weight_kg"].as_f64(), Some(0.0));
    assert_eq!(sets[0]["duration_seconds"].as_f64(), Some(120.925));
    assert_eq!(sets[1]["set_type"], "rest");
    assert_eq!(detail["exercise_titles"], json!([]));
    Ok(())
}

#[test]
fn fit_record_has_utc_time_and_scaled_si_fields() -> Result<()> {
    let original = fixture();
    let fit = read_fit(&original)?;
    assert_eq!(fit["samples"].as_array().map(Vec::len), Some(2));
    assert_eq!(fit["samples"][0]["timestamp"], "2024-11-08T11:33:20Z");
    assert_eq!(fit["samples"][0]["heart_rate_bpm"].as_f64(), Some(73.0));
    assert_eq!(fit["samples"][0]["distance_m"].as_f64(), Some(123.45));
    assert_eq!(fit["samples"][0]["speed_mps"].as_f64(), Some(2.45));
    let sample = &fit["samples"][0];
    assert_eq!(sample["vertical_oscillation_mm"].as_f64(), Some(82.5));
    assert_eq!(sample["ground_contact_time_ms"].as_f64(), Some(256.4));
    assert_eq!(sample["vertical_ratio_percent"].as_f64(), Some(7.5));
    assert_eq!(sample["step_length_mm"].as_f64(), Some(1_100.0));
    assert_eq!(sample["underwater_depth_m"], json!(0.0));
    assert_eq!(
        sample["developer_fields"],
        json!([
            {"developer_data_index":0,"number":3,"name":"heart_rate","value":82.5,"units":"W"},
            {"developer_data_index":1,"number":3,"name":"heart_rate","value":155.0,"units":"W"}
        ])
    );
    assert_eq!(fit["samples"][1]["underwater_depth_m"], json!(12.5));
    let events = fit["events"].as_array().context("missing FIT events")?;
    assert_eq!(events.len(), 3);
    assert_eq!(events[0]["event"], "timer");
    assert_eq!(events[0]["event_type"], "start");
    assert_eq!(events[0]["timer_trigger"], "manual");
    assert_eq!(events[1]["event"], "front_gear_change");
    assert_eq!(events[1]["front_gear"], 50);
    assert_eq!(events[1]["rear_gear"], 12);
    assert_eq!(events[2]["event_type"], "stop_all");
    assert_eq!(
        fit["compressed_heart_rate"],
        json!([
            {"timestamp":"2024-11-08T11:33:23.500Z","heart_rate_bpm":72},
            {"timestamp":"2024-11-08T11:33:23.750Z","heart_rate_bpm":74},
            {"timestamp":"2024-11-08T11:33:24.500Z","heart_rate_bpm":76}
        ])
    );
    assert_eq!(
        fit["hrv"],
        json!([
            {"message_index":12,"rr_intervals_ms":[725,null,812]},
            {"message_index":14,"rr_intervals_ms":[900,901,902]}
        ])
    );
    let dive = &fit["dives"][0];
    assert_eq!(dive["reference_message"], "session");
    assert_eq!(dive["reference_index"], json!(0.0));
    assert_eq!(dive["average_depth_m"], json!(7.125));
    assert_eq!(dive["max_depth_m"], json!(12.5));
    assert_eq!(dive["surface_interval_seconds"], json!(600.0));
    assert_eq!(dive["dive_number"], json!(2.0));
    assert_eq!(dive["bottom_time_seconds"], json!(1250.5));
    let session = &fit["sessions"][0];
    assert_eq!(
        session["heart_rate_zone_seconds"],
        json!([12.5, null, 27.0])
    );
    assert_eq!(session["power_zone_seconds"], json!([37.0]));
    assert_eq!(session["pool_length_m"], json!(25.0));
    let active = &fit["lengths"][0];
    assert_eq!(active["started_at"], "2024-11-08T11:33:20Z");
    assert_eq!(active["timer_seconds"], json!(24.5));
    assert_eq!(active["stroke_count"].as_f64(), Some(18.0));
    assert_eq!(active["swim_stroke"], "freestyle");
    assert_eq!(active["length_type"], "active");
    assert_eq!(fit["lengths"][1]["length_type"], "idle");
    let zones = &fit["zones"][0];
    assert_eq!(zones["reference_message"], "session");
    assert_eq!(zones["reference_index"].as_f64(), Some(0.0));
    assert_eq!(zones["heart_rate_zone_seconds"], json!([12.5, null, 27.0]));
    assert_eq!(zones["heart_rate_zone_upper_bpm"], json!([145.0, 170.0]));
    assert_eq!(zones["power_zone_seconds"], json!([37.0]));
    assert_eq!(zones["power_zone_upper_watts"], json!([265.0]));
    assert_eq!(zones["threshold_heart_rate_bpm"], json!(165.0));
    assert_eq!(zones["functional_threshold_power_watts"], json!(250.0));
    let mut corrupt = original;
    corrupt[21] ^= 1;
    assert!(read_fit(&corrupt).is_err());
    let untimed = read_fit(&crate::test_fixtures::activity_file(false))?;
    assert!(untimed["samples"][0].get("timestamp").is_none());
    assert_eq!(
        untimed["samples"][0]["developer_fields"][0]["value"],
        json!(82.5)
    );
    assert_eq!(untimed["samples"][1]["heart_rate_bpm"], json!(81.0));
    if let Some(path) = std::env::var_os("AVATAR_REFERENCE_DIVE_FIT") {
        let fit = read_fit(&std::fs::read(path)?)?;
        let samples = fit["samples"]
            .as_array()
            .context("missing FIT samples")?
            .iter()
            .filter(|sample| sample["underwater_depth_m"].as_f64().is_some())
            .count();
        let dives = fit["dives"].as_array().context("missing summaries")?;
        ensure!(
            samples > 0
                && dives
                    .iter()
                    .any(|dive| dive["max_depth_m"].as_f64().is_some())
        );
        eprintln!(
            "parsed public dive FIT with {samples} depth samples and {} summaries",
            dives.len()
        );
    }
    if let Some(path) = std::env::var_os("AVATAR_SUUNTO_FIT_SAMPLE_ZIP") {
        let mut archive = zip::ZipArchive::new(std::fs::File::open(path)?)?;
        let mut files = 0;
        let mut laps = 0;
        let mut heart = 0;
        for index in 0..archive.len() {
            let item = archive.by_index(index)?;
            let name = item.name()?.into_owned();
            if !name.to_ascii_lowercase().ends_with(".fit") {
                continue;
            }
            let mut bytes = Vec::new();
            item.take(12 * 1024 * 1024 + 1).read_to_end(&mut bytes)?;
            let fit = read_fit(&bytes)
                .map_err(|error| anyhow::anyhow!("Suunto fixture {name}: {error}"))?;
            files += 1;
            laps += fit["laps"].as_array().map_or(0, Vec::len);
            heart += fit["samples"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|sample| sample.get("heart_rate_bpm").is_some())
                .count();
        }
        ensure!(
            files > 0 && laps > 0 && heart > 0,
            "official FIT archive did not exercise laps and heart-rate data"
        );
        eprintln!("parsed {files} public FIT files, {laps} laps, and {heart} heart-rate samples");
    }
    Ok(())
}
