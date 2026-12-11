//! `belt metrics` against a real resident, and against none.
use std::process::Output;

fn init(spec: &mut belt::service::bootstrap::Spec) {
    let store =
        belt::storage::CoordinatorStore::open(&spec.state_dir, belt::platform::wall_ms()).unwrap();
    spec.expected_cluster = Some(store.cluster_id().clone());
}

fn run(spec: &belt::service::bootstrap::Spec, input: &std::path::Path, args: &[&str]) -> Output {
    std::process::Command::new(&spec.executable)
        .args(args)
        .current_dir(input)
        .env_clear()
        .envs(&spec.env)
        .output()
        .expect("run belt")
}

fn text(out: &Output) -> String {
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout.clone()).unwrap()
}

fn assert_exposition(text: &str) {
    assert!(text.ends_with('\n'));
    let mut typed = std::collections::BTreeSet::new();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            assert!(typed.insert(rest.split(' ').next().unwrap().to_string()));
        } else if !line.starts_with("# HELP ") {
            let (head, value) = line.rsplit_once(' ').expect("name and value");
            value.parse::<f64>().expect("a number");
            let name = head.split('{').next().unwrap();
            assert!(
                typed.iter().any(|t| name.starts_with(t.as_str())),
                "sample before its TYPE: {line}"
            );
        }
    }
    for family in [
        "belt_workers_total",
        "belt_tasks_current",
        "belt_runs_total",
        "belt_runs_reused_total",
        "belt_attempts_duration_seconds",
        "belt_worker_cpu_cores",
        "belt_worker_memory_bytes",
    ] {
        assert!(typed.contains(family), "{family}");
    }
}

#[tokio::test]
async fn metrics_print_exposition_text_and_json_with_a_resident() {
    let (_root, spec, input) = super::bootstrap::control_fixture_with(init);
    super::bootstrap::start_resident(&spec).await;
    let prom = text(&run(&spec, &input, &["metrics"]));
    assert_exposition(&prom);
    assert!(prom.contains("belt_runs_total{outcome=\"open\"} 0\n"));
    assert!(prom.contains("belt_runs_reused_total 0\n"));
    for args in [
        &["--json", "metrics"][..],
        &["metrics", "--format", "json"][..],
    ] {
        let value: serde_json::Value =
            serde_json::from_str(&text(&run(&spec, &input, args))).unwrap();
        assert_eq!(value["schema_version"], 1);
        assert_eq!(value["ok"], true);
        assert_eq!(value["result"]["metrics"].as_array().unwrap().len(), 7);
    }
}

#[tokio::test]
async fn without_a_resident_workers_are_unknown_and_metrics_still_print() {
    let (_root, spec, input) = super::bootstrap::control_fixture_with(init);
    let prom = text(&run(&spec, &input, &["metrics"]));
    assert_exposition(&prom);
    assert!(prom.contains("belt_workers_total{state=\"connected\"} 0\n"));
    assert!(!prom.contains("belt_worker_cpu_cores{"));
}

#[tokio::test]
async fn an_uninitialized_coordinator_is_an_error() {
    let (_root, spec, input) = super::bootstrap::control_fixture_with(|_| {});
    let out = run(&spec, &input, &["--json", "metrics"]);
    assert!(!out.status.success());
    let value: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["ok"], false);
    assert!(value["error"]["message"].as_str().unwrap().len() > 5);
}
