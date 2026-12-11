//! `belt metrics`: one read-only snapshot of the coordinator as Prometheus
//! text (format 0.0.4) or JSON. It takes no coordinator lock and writes
//! nothing. Every label state is written even when it is zero, so a series
//! never appears or vanishes.
//!
//! * `belt_workers_total{state}`: the workers `top` lists (configured, this
//!   member, and those a task sits on), by what the resident observes. When
//!   no resident answers, every worker is `unknown` and no resource is
//!   reported; that is not an error.
//! * `belt_tasks_current{state}`: tasks that have not ended, as `top` groups
//!   them. `uncertain`: the current attempt's observation is not `known`;
//!   `waiting`: no attempt yet or one of `queued`, `held`, `accepted`,
//!   `preparing`, `ready`; `running`: every other task.
//! * `belt_runs_total{outcome}`: runs kept in the database (a gauge, since
//!   pruning removes runs). See [`crate::storage::RunCounts`].
//! * `belt_runs_reused_total`: a counter, from [`super::reuse_counter`].
//! * `belt_attempts_duration_seconds`: a summary with only `_sum` and
//!   `_count`, over terminal attempts kept in the database.
//! * `belt_worker_cpu_cores` and `belt_worker_memory_bytes`: what each
//!   worker reported.

use crate::cli::MetricsFormat;
use crate::error::{ApiError, ErrorCode};
use exposition::{Family, Kind, Sample};

pub mod exposition;

/// A worker with the cores and memory bytes it reported.
pub type Resource = (String, Option<u32>, Option<u64>);

/// Everything the families are made of.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Data {
    pub workers_connected: u64,
    pub workers_disconnected: u64,
    pub workers_unknown: u64,
    pub tasks_running: u64,
    pub tasks_waiting: u64,
    pub tasks_uncertain: u64,
    pub runs: crate::storage::RunCounts,
    pub runs_reused: u64,
    pub attempts: crate::storage::AttemptDurations,
    /// `(worker, cores, memory bytes)`, in worker order.
    pub resources: Vec<Resource>,
}

fn sample(suffix: &'static str, labels: Vec<(&'static str, String)>, value: u64) -> Sample {
    Sample {
        suffix,
        labels,
        value: value as f64,
    }
}

fn by(label: &'static str, values: [(&str, u64); 3]) -> Vec<Sample> {
    values
        .into_iter()
        .map(|(word, n)| sample("", vec![(label, word.into())], n))
        .collect()
}

pub fn families(d: &Data) -> Vec<Family> {
    let resource = |pick: fn(&Resource) -> Option<u64>| {
        d.resources
            .iter()
            .filter_map(|r| pick(r).map(|n| sample("", vec![("worker", r.0.clone())], n)))
            .collect::<Vec<_>>()
    };
    let mut runs = by(
        "outcome",
        [
            ("succeeded", d.runs.succeeded),
            ("failed", d.runs.failed),
            ("cancelled", d.runs.cancelled),
        ],
    );
    runs.push(sample("", vec![("outcome", "open".into())], d.runs.open));
    vec![
        Family {
            name: "belt_workers_total",
            kind: Kind::Gauge,
            help: "Workers by observed state. unknown: no resident answered.",
            samples: by(
                "state",
                [
                    ("connected", d.workers_connected),
                    ("disconnected", d.workers_disconnected),
                    ("unknown", d.workers_unknown),
                ],
            ),
        },
        Family {
            name: "belt_tasks_current",
            kind: Kind::Gauge,
            help: "Tasks that have not ended. waiting: not yet running; uncertain: the attempt is not known to the coordinator.",
            samples: by(
                "state",
                [
                    ("running", d.tasks_running),
                    ("waiting", d.tasks_waiting),
                    ("uncertain", d.tasks_uncertain),
                ],
            ),
        },
        Family {
            name: "belt_runs_total",
            kind: Kind::Gauge,
            help: "Runs kept in the coordinator database by outcome. A gauge: pruning removes runs. open: not closed and neither failed nor cancelled.",
            samples: runs,
        },
        Family {
            name: "belt_runs_reused_total",
            kind: Kind::Counter,
            help: "Times belt ci reported an earlier result instead of running.",
            samples: vec![sample("", vec![], d.runs_reused)],
        },
        Family {
            name: "belt_attempts_duration_seconds",
            kind: Kind::Summary,
            help: "Seconds from creation to the end of terminal attempts kept in the coordinator database; both can shrink after pruning.",
            samples: vec![
                Sample {
                    suffix: "_sum",
                    labels: vec![],
                    value: d.attempts.seconds,
                },
                sample("_count", vec![], d.attempts.count),
            ],
        },
        Family {
            name: "belt_worker_cpu_cores",
            kind: Kind::Gauge,
            help: "CPU cores a worker reported.",
            samples: resource(|r| r.1.map(u64::from)),
        },
        Family {
            name: "belt_worker_memory_bytes",
            kind: Kind::Gauge,
            help: "Memory in bytes a worker reported.",
            samples: resource(|r| r.2),
        },
    ]
}

fn collect() -> Result<Data, ApiError> {
    let live = super::top::live()?;
    let internal = |e: &dyn std::fmt::Display| ApiError::new(ErrorCode::Internal, e.to_string());
    let runs = live.store.run_counts().map_err(|e| internal(&e))?;
    let attempts = live.store.attempt_durations().map_err(|e| internal(&e))?;
    let runs_reused = super::reuse_counter::read(&live.state_dir).map_err(|e| internal(&e))?;
    let count = |state: &str| live.workers.values().filter(|s| **s == state).count() as u64;
    Ok(Data {
        workers_connected: count("connected"),
        workers_disconnected: count("disconnected"),
        workers_unknown: count("unknown"),
        tasks_running: live.running,
        tasks_waiting: live.waiting,
        tasks_uncertain: live.uncertain,
        runs,
        runs_reused,
        attempts,
        resources: live
            .resources
            .iter()
            .map(|(id, r)| (id.to_string(), r.cpu_cores, r.memory_bytes))
            .collect(),
    })
}

pub fn command(format: MetricsFormat) -> i32 {
    let json = format == MetricsFormat::Json;
    match collect() {
        Ok(data) => {
            let families = families(&data);
            if json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":true,"result":exposition::json(&families)})
                );
            } else {
                print!("{}", exposition::prometheus(&families));
            }
            crate::cli::exit::SUCCESS
        }
        Err(error) => crate::cli::not_yet(json, error),
    }
}

#[cfg(test)]
mod tests {
    use super::exposition::tests::parse_sample;
    use super::*;

    fn data() -> Data {
        Data {
            workers_connected: 2,
            tasks_running: 1,
            runs: crate::storage::RunCounts {
                succeeded: 5,
                failed: 1,
                cancelled: 0,
                open: 2,
            },
            runs_reused: 9,
            attempts: crate::storage::AttemptDurations {
                count: 4,
                seconds: 12.5,
            },
            resources: vec![
                ("mac\"1\n".into(), Some(8), Some(17_179_869_184)),
                ("bare".into(), None, None),
                ("half".into(), Some(2), None),
            ],
            ..Data::default()
        }
    }

    #[test]
    fn every_label_state_is_written_even_when_zero() {
        let text = exposition::prometheus(&families(&Data::default()));
        for line in [
            "belt_workers_total{state=\"connected\"} 0",
            "belt_workers_total{state=\"disconnected\"} 0",
            "belt_workers_total{state=\"unknown\"} 0",
            "belt_tasks_current{state=\"running\"} 0",
            "belt_tasks_current{state=\"waiting\"} 0",
            "belt_tasks_current{state=\"uncertain\"} 0",
            "belt_runs_total{outcome=\"succeeded\"} 0",
            "belt_runs_total{outcome=\"failed\"} 0",
            "belt_runs_total{outcome=\"cancelled\"} 0",
            "belt_runs_total{outcome=\"open\"} 0",
            "belt_runs_reused_total 0",
            "belt_attempts_duration_seconds_sum 0",
            "belt_attempts_duration_seconds_count 0",
        ] {
            assert!(text.lines().any(|l| l == line), "{line}\n{text}");
        }
    }

    #[test]
    fn the_exposition_is_well_formed() {
        let text = exposition::prometheus(&families(&data()));
        assert!(text.ends_with('\n'));
        let mut declared: Vec<String> = Vec::new();
        let mut current = String::new();
        let mut helped = String::new();
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("# HELP ") {
                helped = rest.split(' ').next().unwrap().into();
            } else if let Some(rest) = line.strip_prefix("# TYPE ") {
                let (name, kind) = rest.split_once(' ').unwrap();
                assert_eq!(name, helped, "TYPE follows its HELP");
                assert!(["counter", "gauge", "summary"].contains(&kind));
                assert!(!declared.iter().any(|d| d == name), "once: {name}");
                declared.push(name.into());
                current = name.into();
            } else {
                let (name, labels, value) = parse_sample(line);
                assert!(name.starts_with(&current), "{line} belongs to {current}");
                assert!(name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'));
                assert!(labels
                    .iter()
                    .all(|(k, _)| k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')));
                value.parse::<f64>().unwrap();
            }
        }
        assert_eq!(declared.len(), 7);
        // A worker name with a quote and a newline survives; a worker that
        // reported nothing has no sample.
        let cpu: Vec<_> = text
            .lines()
            .filter(|l| l.starts_with("belt_worker_cpu_cores{"))
            .map(parse_sample)
            .collect();
        assert_eq!(cpu.len(), 2);
        assert_eq!(
            cpu[0].1,
            vec![("worker".to_string(), "mac\"1\n".to_string())]
        );
        assert!(text.contains("belt_worker_memory_bytes{worker=\"mac\\\"1\\n\"} 17179869184\n"));
        assert!(!text.contains("worker=\"bare\""));
        assert!(text.contains("belt_attempts_duration_seconds_sum 12.5\n"));
    }

    #[test]
    fn the_json_carries_the_same_families() {
        let value = exposition::json(&families(&data()));
        let metrics = value["metrics"].as_array().unwrap();
        assert_eq!(metrics.len(), 7);
        assert_eq!(metrics[2]["name"], "belt_runs_total");
        assert_eq!(metrics[2]["type"], "gauge");
        assert_eq!(metrics[2]["samples"][1]["labels"]["outcome"], "failed");
        assert_eq!(metrics[2]["samples"][1]["value"], 1);
        assert_eq!(metrics[3]["type"], "counter");
    }
}
