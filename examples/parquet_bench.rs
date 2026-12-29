//! Repeatable, non-network Parquet benchmark. JSON lines go to stdout.
//! The query timings include opening the files, decoding and validating values.
use anyhow::{Result, ensure};
use clap::Parser;
use monsterdb::{
    schema::{Column, Role, Schema},
    storage::{Block, DiskRow, Options},
    value::{Kind, Row, Value},
};
use parquet::{
    basic::{Compression, ZstdLevel},
    file::reader::{FileReader, SerializedFileReader},
};
use serde_json::json;
use std::{fs::File, path::Path, sync::Arc, time::Instant};
use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};

const BASE: i64 = 1_735_689_600_000_000_000;
const SECOND: i64 = 1_000_000_000;
#[derive(Parser)]
struct Params {
    #[arg(long, default_value_t = 5)]
    repeats: u32,
    #[arg(long, default_value_t = 10_000)]
    samples: usize,
    #[arg(
        long,
        default_value = "regular,events,late,short,sparse",
        value_delimiter = ','
    )]
    scenarios: Vec<String>,
    #[arg(long, default_value = "16384,131072", value_delimiter = ',')]
    groups: Vec<usize>,
}
#[derive(Clone, Copy)]
struct Sample {
    ts: i64,
    dev: usize,
    v: f64,
    p: f64,
    version: u64,
    late: bool,
}
impl Sample {
    fn row(self, width: usize) -> Row {
        let mut r = vec![Value::Null; width];
        r[0] = Value::Time(self.ts);
        r[1] = Value::Text(format!("D{:05}", self.dev));
        let offset = 2 + 2 * (self.dev % ((width - 2) / 2));
        r[offset] = Value::Float(self.v);
        r[offset + 1] = Value::Float(self.p);
        r
    }
}
fn generate(scenario: &str, n: usize) -> Result<(Vec<Sample>, Schema)> {
    ensure!(
        matches!(scenario, "regular" | "events" | "late" | "short" | "sparse"),
        "unknown scenario"
    );
    let (devices, per) = if scenario == "short" {
        (10000, n / 100)
    } else {
        (100, n)
    };
    let width = if scenario == "sparse" { 34 } else { 4 };
    let mut columns = vec![
        Column::new("time", Kind::Time, Role::Time).required(),
        Column::new("machine", Kind::Text, Role::Tag).required(),
    ];
    for i in 2..width {
        columns.push(Column::new(format!("v{i}"), Kind::F64, Role::Field))
    }
    let schema = Schema::new("telemetry", true, columns, vec![])?;
    let mut seed = 42u64;
    let mut next = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (seed >> 32) as i64
    };
    let mut data = Vec::with_capacity(n * 100);
    for dev in 0..devices {
        let mut time = BASE;
        for i in 0..per {
            let jitter = next();
            let step = match scenario {
                "events" => 2 + jitter % 13,
                "short" => 800,
                _ => 8,
            };
            let ms = (i as f64 / 160.0 + dev as f64 * 0.05).sin();
            let v = (2100. + (dev % 31) as f64 * 8. + (110. * ms).round() + (next() % 11) as f64)
                / 100.;
            let p =
                (4000. + (dev % 17) as f64 * 4. + (ms * 37.).round() + (next() % 7) as f64) / 1000.;
            let late = scenario == "late" && (17 * i + dev) % 20 == 0;
            data.push(Sample {
                ts: time,
                dev,
                v,
                p,
                version: 1 + (i * devices + dev) as u64 / 1000,
                late,
            });
            time += step * SECOND;
        }
    }
    ensure!(
        data.iter().all(|s| s.ts < BASE + 86400 * SECOND),
        "more than one UTC day"
    );
    Ok((data, schema))
}

fn write(dir: &Path, schema: &Schema, items: &[Sample], options: &Options) -> Result<Arc<Block>> {
    Ok(Block::write_streamed(
        dir,
        schema,
        items.len(),
        options,
        |append| {
            for group in items.chunks(2048) {
                let rows = group
                    .iter()
                    .map(|s| s.row(schema.columns.len()))
                    .collect::<Vec<_>>();
                let keys = rows
                    .iter()
                    .map(|r| schema.key(r))
                    .collect::<monsterdb::error::Result<Vec<_>>>()?;
                let batch = rows
                    .iter()
                    .zip(&keys)
                    .zip(group)
                    .map(|((row, key), sample)| DiskRow {
                        key: &key.bytes,
                        version: sample.version,
                        row: Some(row),
                    })
                    .collect::<Vec<_>>();
                append(&batch)?;
            }
            Ok(())
        },
    )?)
}
fn validate(block: &Block, schema: &Schema, points: &[Sample]) -> Result<()> {
    let mut got = 0;
    block.index(schema, |key, version, deleted, offset| {
        let p = points[offset];
        assert_eq!(version, p.version);
        assert!(!deleted);
        assert_eq!(key, schema.key(&p.row(schema.columns.len()))?.bytes);
        got += 1;
        Ok(())
    })?;
    ensure!(got == points.len());
    let cols = (0..schema.columns.len()).collect::<Vec<_>>();
    for start in (0..points.len()).step_by(65536) {
        let end = points.len().min(start + 65536);
        let offsets = (start..end).collect::<Vec<_>>();
        let output = block.read(schema, &offsets, &cols)?;
        for (row, item) in output.iter().zip(&points[start..end]) {
            ensure!(
                *row == item.row(cols.len()),
                "data loss in Parquet round trip"
            )
        }
    }
    Ok(())
}
fn selection(block: &Block, schema: &Schema, points: &[Sample], offsets: &[usize]) -> Result<f64> {
    let t = Instant::now();
    for (row, &i) in block
        .read(schema, offsets, &[0, 1, 2, 3])?
        .iter()
        .zip(offsets)
    {
        ensure!(
            row == &points[i].row(schema.columns.len())[..4],
            "bad selection"
        )
    }
    Ok(t.elapsed().as_secs_f64() * 1000.)
}
fn usage(sys: &mut System) -> (u64, u64) {
    let pid = sysinfo::get_current_pid().unwrap();
    sys.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing().with_cpu().with_memory(),
    );
    sys.process(pid)
        .map_or((0, 0), |p| (p.accumulated_cpu_time(), p.memory()))
}
fn main() -> Result<()> {
    let args = Params::parse();
    ensure!(
        (100..=10_000).contains(&args.samples)
            && args.samples.is_multiple_of(100)
            && args.repeats > 0,
        "samples must be a multiple of 100 between 100 and 10000"
    );
    let mut system = System::new();
    for scenario in &args.scenarios {
        let (mut readings, schema) = generate(scenario, args.samples)?;
        let end = readings.iter().map(|s| s.ts).max().unwrap();
        for order in ["device", "time"] {
            let sort = Instant::now();
            if order == "device" {
                readings.sort_unstable_by_key(|s| (s.late, s.dev, s.ts));
            } else {
                readings.sort_unstable_by_key(|s| (s.late, s.ts, s.dev));
            }
            let sort_ms = sort.elapsed().as_millis();
            // The late scenario writes five percent as a separate delta.
            let (front, tail) = readings.split_at(readings.partition_point(|s| !s.late));
            let segments = [front, tail]
                .into_iter()
                .filter(|s| !s.is_empty())
                .map(|samples| {
                    let mut device = vec![];
                    let mut minute = vec![];
                    for (offset, s) in samples.iter().enumerate() {
                        if s.dev == 0 {
                            device.push(offset)
                        }
                        if s.ts > end - 60 * SECOND {
                            minute.push(offset)
                        }
                    }
                    (samples, device, minute)
                })
                .collect::<Vec<_>>();
            for &group in &args.groups {
                for (codec, compression) in [
                    ("zstd", Compression::ZSTD(ZstdLevel::default())),
                    ("snappy", Compression::SNAPPY),
                ] {
                    let options = Options {
                        page: None,
                        rows: group,
                        compression,
                    };
                    let mut expected = vec![];
                    for rep in 0..args.repeats {
                        let dir = tempfile::tempdir()?;
                        let mut write_ms = 0.;
                        let mut write_cpu = 0;
                        let mut rss = 0;
                        let mut bytes = 0;
                        let mut hidden = 0;
                        let mut groups = 0;
                        let mut queries = [0.; 4];
                        let mut hashes = vec![];
                        for (points, device, minute) in &segments {
                            let before = usage(&mut system).0;
                            let start = Instant::now();
                            let file = write(dir.path(), &schema, points, &options)?;
                            write_ms += start.elapsed().as_secs_f64() * 1000.;
                            let (cpu, mem) = usage(&mut system);
                            write_cpu += cpu.saturating_sub(before);
                            rss = rss.max(mem);
                            bytes += file.meta.size;
                            hashes.push(file.meta.hash.clone());
                            let raw = SerializedFileReader::new(File::open(&file.path)?)?;
                            for rg in raw.metadata().row_groups() {
                                groups += 1;
                                hidden +=
                                    (0..3).map(|i| rg.column(i).compressed_size()).sum::<i64>();
                            }
                            // Cold here means an empty reader metadata cache, not
                            // a forced OS cache eviction or a physical disk miss.
                            for (i, offsets) in [device, minute].into_iter().enumerate() {
                                let fresh = Block::open(dir.path(), file.meta.clone())?;
                                queries[2 * i] += selection(&fresh, &schema, points, offsets)?;
                                queries[2 * i + 1] += selection(&fresh, &schema, points, offsets)?;
                            }
                            if rep == 0 {
                                validate(&file, &schema, points)?
                            }
                        }
                        if rep == 0 {
                            expected = hashes
                        } else {
                            ensure!(
                                hashes == expected,
                                "input or encoding changed between repetitions"
                            )
                        }
                        println!(
                            "{}",
                            json!({
                                "scenario":scenario,"order":order,"codec":codec,"group":group,"rep":rep+1,"seed":42,"points":readings.len(),
                                "groupCount":groups,"sortMs":sort_ms,"bytes":bytes,"indexColumns":hidden,
                                "bytesPerValue":bytes as f64/(2*readings.len()) as f64,"writeMs":write_ms,"writeCpuMs":write_cpu,"rssAfterWrite":rss,
                                "singleColdMs":queries[0],"singleWarmMs":queries[1],"minuteColdMs":queries[2],"minuteWarmMs":queries[3],
                                "checked":if rep==0{"all columns and keys"}else{"exact digest"}
                            })
                        );
                    }
                }
            }
        }
    }
    Ok(())
}
