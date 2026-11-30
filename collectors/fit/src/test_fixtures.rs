pub fn activity_file(include_sample_time: bool) -> Vec<u8> {
    // Two developer fields with the same number and name in distinct developer namespaces.
    let mut data = vec![
        0x46, 0, 0, 206, 0, 6, 0, 1, 0x02, 1, 1, 0x02, 2, 1, 0x02, 3, 11, 0x07, 6, 1, 0x02, 8, 2,
        0x07,
    ];
    for index in [0, 1] {
        data.extend([6, index, 3, 0x84]);
        data.extend(b"heart_rate\0");
        data.extend([10, b'W', 0]);
    }
    data.extend([
        0x60, 0, 0, 20, 0, 14, 253, 4, 0x86, 3, 1, 0x02, 5, 4, 0x86, 6, 2, 0x84, 39, 2, 0x84, 41,
        2, 0x84, 83, 2, 0x84, 85, 2, 0x84, 92, 4, 0x86, 30, 1, 0x02, 43, 1, 0x02, 45, 1, 0x02, 69,
        2, 0x02, 108, 2, 0x84, 2, 3, 2, 1, 3, 2, 0,
    ]);
    for (second, heart_rate) in [(1_100_000_000u32, 73), (1_100_000_001, 81)] {
        data.push(0);
        let timestamp = if include_sample_time {
            second
        } else {
            u32::MAX
        };
        data.extend(timestamp.to_le_bytes());
        data.push(heart_rate);
        data.extend(12_345u32.to_le_bytes());
        data.extend(2_450u16.to_le_bytes());
        data.extend(825u16.to_le_bytes());
        data.extend(2_564u16.to_le_bytes());
        data.extend(750u16.to_le_bytes());
        data.extend(11_000u16.to_le_bytes());
        let depth = if heart_rate == 73 { 0u32 } else { 12_500u32 };
        data.extend(depth.to_le_bytes());
        let balance = if heart_rate == 73 { 0x80 | 51 } else { 51 };
        data.extend([balance, 160, 55, 3, 131]);
        let respiration = if heart_rate == 73 { 1890u16 } else { u16::MAX };
        data.extend(respiration.to_le_bytes());
        data.extend(1550u16.to_le_bytes());
        data.extend(825u16.to_le_bytes());
    }
    // Session (18): timestamp, zones, pool length, and respiration summary.
    data.extend([
        0x41, 0, 0, 18, 0, 7, 253, 4, 0x86, 65, 12, 0x86, 68, 4, 0x86, 44, 2, 0x84, 169, 2, 0x84,
        170, 2, 0x84, 180, 2, 0x84,
    ]);
    data.push(1);
    for value in [1_100_000_100u32, 12_500, u32::MAX, 27_000, 37_000] {
        data.extend(value.to_le_bytes());
    }
    data.extend(2_500u16.to_le_bytes());
    for value in [1977u16, 2743, 1150] {
        data.extend(value.to_le_bytes());
    }
    // Length (101): start, timer, strokes, stroke type, and active/idle marker.
    data.extend([
        0x42, 0, 0, 101, 0, 5, 2, 4, 0x86, 4, 4, 0x86, 5, 2, 0x84, 7, 1, 0x00, 12, 1, 0x00,
    ]);
    for (start, timer, strokes, stroke, kind) in [
        (1_100_000_000u32, 24_500u32, 18u16, 0, 1),
        (1_100_000_025, 12_000, 0, 0xff, 0),
    ] {
        data.push(2);
        data.extend(start.to_le_bytes());
        data.extend(timer.to_le_bytes());
        data.extend(strokes.to_le_bytes());
        data.extend([stroke, kind]);
    }
    // Time In Zone (216): session reference, zone durations, boundaries, and thresholds.
    data.extend([
        0x43, 0, 0, 216, 0, 8, 0, 2, 0x84, 1, 2, 0x84, 2, 12, 0x86, 5, 4, 0x86, 6, 2, 0x02, 9, 2,
        0x84, 13, 1, 0x02, 15, 2, 0x84,
    ]);
    data.push(3);
    data.extend(18u16.to_le_bytes());
    data.extend(0u16.to_le_bytes());
    for value in [12_500u32, u32::MAX, 27_000, 37_000] {
        data.extend(value.to_le_bytes());
    }
    data.extend([145, 170]);
    data.extend(265u16.to_le_bytes());
    data.push(165);
    data.extend(250u16.to_le_bytes());
    // Dive Summary (268): session reference, depths, surface interval, dive number, bottom time.
    data.extend([
        0x44, 0, 0, 12, 1, 7, 0, 2, 0x84, 1, 2, 0x84, 2, 4, 0x86, 3, 4, 0x86, 4, 4, 0x86, 10, 4,
        0x86, 11, 4, 0x86,
    ]);
    data.push(4);
    data.extend(18u16.to_le_bytes());
    data.extend(0u16.to_le_bytes());
    for value in [7_125u32, 12_500, 600, 2, 1_250_500] {
        data.extend(value.to_le_bytes());
    }
    // Event (21): UTC timestamp, event, event type, and event-specific data.
    data.extend([
        0x45, 0, 0, 21, 0, 4, 253, 4, 0x86, 0, 1, 0x00, 1, 1, 0x00, 3, 4, 0x86,
    ]);
    for (time, event, kind, detail) in [
        (1_100_000_000u32, 0, 0, 0u32),
        (1_100_000_001, 42, 3, u32::from_le_bytes([50, 2, 12, 3])),
        (1_100_000_002, 0, 4, 0),
    ] {
        data.push(5);
        data.extend(time.to_le_bytes());
        data.extend([event, kind]);
        data.extend(detail.to_le_bytes());
    }
    // HRV (78): arrays of uint16 RR intervals scaled to seconds by dividing by 1000.
    data.extend([0x47, 0, 0, 78, 0, 1, 0, 6, 0x84]);
    for intervals in [[725u16, u16::MAX, 812], [0, u16::MAX, 0], [900, 901, 902]] {
        data.push(7);
        for interval in intervals {
            data.extend(interval.to_le_bytes());
        }
    }
    // HR (132): UTC anchor and full 1/1024 s counter, followed by two packed 12-bit timestamps.
    data.extend([
        0x48, 0, 0, 132, 0, 4, 253, 4, 0x86, 0, 2, 0x84, 9, 4, 0x86, 6, 1, 0x02,
    ]);
    data.extend([0x49, 0, 0, 132, 0, 2, 10, 3, 0x0d, 6, 2, 0x02]);
    let delta = [9, 0xfa, 0xa0, 0x3f, 74, 76];
    data.extend(delta); // Without an anchor these samples have no absolute time.
    data.push(8);
    data.extend(1_100_000_003u32.to_le_bytes());
    data.extend(16_384u16.to_le_bytes());
    data.extend(4_090u32.to_le_bytes());
    data.push(72);
    data.extend(delta);
    // Set (225): FIT field 254 is its timestamp. "Pound" is a display preference only.
    data.extend([
        0x4a, 0, 0, 225, 0, 11, 254, 4, 0x86, 0, 4, 0x86, 3, 2, 0x84, 4, 2, 0x84, 5, 1, 0x02, 6, 4,
        0x86, 7, 6, 0x84, 8, 6, 0x84, 9, 2, 0x84, 10, 2, 0x84, 11, 2, 0x84,
    ]);
    for (index, start, reps, weight, set_type) in [
        (0u16, 1_100_000_040u32, 12u16, 920u16, 1),
        (1, 1_100_000_060, u16::MAX, u16::MAX, 0),
    ] {
        data.push(10);
        data.extend((start + 20).to_le_bytes());
        data.extend(19_500u32.to_le_bytes());
        data.extend(reps.to_le_bytes());
        data.extend(weight.to_le_bytes());
        data.push(set_type);
        data.extend(start.to_le_bytes());
        for code in [0u16, u16::MAX, 8, 2, u16::MAX, 4, 2, index, 9] {
            data.extend(code.to_le_bytes());
        }
    }
    // Exercise Title (264): exercise category and code, optional recorded name and index.
    data.extend([
        0x4b, 0, 0, 8, 1, 4, 0, 2, 0x84, 1, 2, 0x84, 2, 12, 0x07, 254, 2, 0x84,
    ]);
    data.extend([11, 0, 0, 2, 0]);
    data.extend(b"Bench press\0");
    data.extend([0, 0]);
    // Split (312): two records, including a type code outside the current profile.
    data.extend([
        0x4c, 0, 0, 56, 1, 16, 0, 1, 0x00, 2, 4, 0x86, 3, 4, 0x86, 4, 4, 0x86, 9, 4, 0x86, 21, 4,
        0x85, 22, 4, 0x85, 25, 4, 0x86, 26, 4, 0x85, 27, 4, 0x86, 74, 4, 0x86, 11, 1, 0x00, 12, 1,
        0x00, 15, 1, 0x02, 29, 2, 0x84, 40, 2, 0x84,
    ]);
    for (kind, latitude) in [(17, -1_073_741_824i32), (42, 1_100_000_000i32)] {
        data.extend([12, kind]);
        for raw in [60_500u32, 125_025, 3_125, 1_100_000_040] {
            data.extend(raw.to_le_bytes());
        }
        data.extend(latitude.to_le_bytes());
        data.extend(1_073_741_824i32.to_le_bytes());
        data.extend(4_750u32.to_le_bytes());
        data.extend((-300i32).to_le_bytes());
        data.extend(1_100_000_101u32.to_le_bytes());
        data.extend(3_125u32.to_le_bytes());
        data.extend([1, 3, 157]); // Running, trail, mean heart rate.
        data.extend(8_932u16.to_le_bytes()); // Cadence counter scaled by 128.
        data.extend(386u16.to_le_bytes());
    }
    // Split Summary (313): provider-reported totals and mean heart rate.
    data.extend([
        0x4d, 0, 0, 57, 1, 5, 0, 1, 0x00, 3, 2, 0x84, 4, 4, 0x86, 5, 4, 0x86, 10, 1, 0x02,
    ]);
    data.extend([13, 17]);
    data.extend(3u16.to_le_bytes());
    data.extend(180_025u32.to_le_bytes());
    data.extend(405_050u32.to_le_bytes());
    data.push(149);
    // ClimbPro (317): timestamp, its own position, phase, index, category and distance.
    data.extend([
        0x4e, 0, 0, 61, 1, 7, 253, 4, 0x86, 0, 4, 0x85, 1, 4, 0x85, 2, 1, 0x00, 3, 2, 0x84, 4, 1,
        0x02, 5, 4, 0x88,
    ]);
    data.push(14);
    data.extend(1_100_000_043u32.to_le_bytes());
    data.extend(536_870_912i32.to_le_bytes());
    data.extend((-1_073_741_824i32).to_le_bytes());
    data.push(1);
    data.extend(2u16.to_le_bytes());
    data.push(3);
    data.extend(52.25f32.to_le_bytes());
    let mut file = vec![12, 0x10, 0, 0];
    file.extend((data.len() as u32).to_le_bytes());
    file.extend(b".FIT");
    file.extend(data);
    let crc = file.iter().fold(0u16, |value, byte| {
        (0..8).fold(value ^ u16::from(*byte), |value, _| {
            if value & 1 == 0 {
                value >> 1
            } else {
                (value >> 1) ^ 0xa001
            }
        })
    });
    file.extend(crc.to_le_bytes());
    file
}
