//! `belt workers rename` and worker display names through the real binary,
//! on a private state with no resident: the rename edits only the user
//! configuration, every `belt workers` command takes the display name for
//! the id, the listing shows it, `--json` keeps the id, and the rename is
//! audited.
use belt::ids::WorkerId;
use belt::service::bootstrap::Spec;
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

fn private_dir(path: &Path) {
    std::fs::create_dir_all(path).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
}

const CONFIG: &str = "# workers of this parent\nschema_version = 1\n\n[[workers]]\n# the first\nid = \"worker-a\"\nssh = \"u@worker-a.invalid\"\n\n[[workers]]\nid = \"worker-b\"\nssh = \"u@worker-b.invalid\"\n";

struct Fx {
    root: tempfile::TempDir,
    config: PathBuf,
}

/// A parent initialised as the local worker `local`, two registered workers.
fn fixture(config: &str) -> Fx {
    let root = crate::test_tmp::prefixed("belt-rename-").unwrap();
    private_dir(root.path());
    let (state, worker, home) = (
        root.path().join("parent"),
        root.path().join("worker"),
        root.path().join("config"),
    );
    for dir in [&state, &worker, &home, &home.join("belt")] {
        private_dir(dir);
    }
    let key = root.path().join("key");
    belt::secrets::key::init(&key).unwrap();
    let spec = Spec {
        state_dir: state,
        worker_state_dir: worker,
        worker_id: WorkerId::parse("local").unwrap(),
        cluster_key_path: key,
        executable: env!("CARGO_BIN_EXE_belt").into(),
        env: BTreeMap::new(),
        repo_root: None,
        expected_cluster: None,
        managed_service: None,
    };
    belt::service::bootstrap::write_input(&home.join("belt").join("coordinator.json"), &spec)
        .unwrap();
    let config_file = home.join("belt").join("config.toml");
    std::fs::write(&config_file, config).unwrap();
    Fx {
        root,
        config: config_file,
    }
}

impl Fx {
    fn belt(&self, args: &[&str]) -> (i32, String, String) {
        let mut command = Command::new(env!("CARGO_BIN_EXE_belt"));
        command
            .args(args)
            .env_clear()
            .env("HOME", self.root.path())
            .env("XDG_CONFIG_HOME", self.root.path().join("config"))
            .env("PATH", "/usr/bin:/bin");
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        let out = command.output().unwrap();
        (
            out.status.code().unwrap_or(-1),
            String::from_utf8(out.stdout).unwrap(),
            String::from_utf8(out.stderr).unwrap(),
        )
    }

    fn json(&self, args: &[&str]) -> serde_json::Value {
        let mut all = args.to_vec();
        all.push("--json");
        let (_, out, _) = self.belt(&all);
        serde_json::from_str(out.trim()).unwrap()
    }

    fn config(&self) -> String {
        std::fs::read_to_string(&self.config).unwrap()
    }
}

#[test]
fn a_remote_worker_is_renamed_in_text_and_json_keeping_its_id_and_comments() {
    let fx = fixture(CONFIG);
    let (code, out, err) = fx.belt(&["workers", "rename", "worker-b", "mini-1"]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(out, "renamed worker worker-b -> mini-1 (id: worker-b)\n");
    assert_eq!(fx.config(), format!("{CONFIG}display_name = \"mini-1\"\n"));
    // By its display name, with --json.
    let value = fx.json(&["workers", "rename", "mini-1", "mini-2"]);
    assert_eq!(value["ok"], true, "{value}");
    assert_eq!(
        value["result"],
        serde_json::json!({"id":"worker-b","previous_name":"mini-1","display_name":"mini-2","local":false,"changed":true})
    );
    // The listing shows the display name alone; its JSON keeps the id.
    let (code, out, _) = fx.belt(&["workers"]);
    assert_eq!(code, 0);
    assert!(out.contains("\nmini-2  u@worker-b.invalid"), "{out}");
    assert!(!out.contains("(worker-b)"), "{out}");
    assert!(
        out.contains("\nworker-a  u@worker-a.invalid") || out.starts_with("worker-a  "),
        "{out}"
    );
    let listing = fx.json(&["workers"]);
    let workers = listing["result"]["workers"].as_array().unwrap().clone();
    assert_eq!(workers[0]["id"], "worker-a");
    assert!(workers[0].get("display_name").is_none(), "{listing}");
    assert_eq!(workers[1]["id"], "worker-b");
    assert_eq!(workers[1]["display_name"], "mini-2");
    // Its own id removes the alias, leaving the file as it was.
    let (code, out, _) = fx.belt(&["workers", "rename", "mini-2", "worker-b"]);
    assert_eq!(code, 0);
    assert_eq!(out, "renamed worker mini-2 -> worker-b (id: worker-b)\n");
    assert_eq!(fx.config(), CONFIG);
}

#[test]
fn the_local_worker_is_renamed_in_the_coordinator_table() {
    let fx = fixture(CONFIG);
    let value = fx.json(&["workers", "rename", "local", "studio-1"]);
    assert_eq!(
        value["result"],
        serde_json::json!({"id":"local","previous_name":"local","display_name":"studio-1","local":true,"changed":true})
    );
    assert!(
        fx.config()
            .contains("[coordinator]\nlocal_worker_display_name = \"studio-1\"\n"),
        "{}",
        fx.config()
    );
    let (code, out, _) = fx.belt(&["workers", "rename", "studio-1", "studio-1"]);
    assert_eq!(code, 0);
    assert_eq!(
        out,
        "worker local is already named studio-1; nothing changed\n"
    );
}

#[test]
fn a_taken_invalid_or_unknown_name_is_refused_and_nothing_changes() {
    let fx = fixture(&format!("{CONFIG}display_name = \"mini-1\"\n"));
    let before = fx.config();
    for (target, name, code) in [
        ("worker-a", "worker-b", "INVALID_INPUT"),
        ("worker-a", "mini-1", "INVALID_INPUT"),
        ("worker-a", "local", "INVALID_INPUT"),
        ("worker-a", "a b", "INVALID_INPUT"),
        ("worker-a", "../x", "INVALID_INPUT"),
        ("nobody", "mini-9", "NOT_FOUND"),
    ] {
        let value = fx.json(&["workers", "rename", target, name]);
        assert_eq!(value["ok"], false, "{name}: {value}");
        assert_eq!(value["error"]["code"], code, "{name}: {value}");
        let (status, _, _) = fx.belt(&["workers", "rename", target, name]);
        assert_ne!(status, 0, "{name}");
    }
    assert_eq!(fx.config(), before);
}

#[test]
fn a_workers_command_takes_a_display_name_for_the_id() {
    let fx = fixture(&format!("{CONFIG}display_name = \"mini-1\"\n"));
    // Neither is reachable here; what matters is which worker is named. An
    // unknown name is not registered, the display name is the worker. (`diff`
    // and `sync` read this machine's environment first, which this fixture
    // does not have; they resolve the name in the same place.)
    for sub in ["start", "stop", "drain", "resume", "refresh-env", "upgrade"] {
        let unknown = fx.json(&["workers", sub, "mini-9"]);
        assert_eq!(unknown["error"]["code"], "NOT_FOUND", "{sub}: {unknown}");
        let named = fx.json(&["workers", sub, "mini-1"]);
        assert_eq!(named["ok"], false, "{sub}: {named}");
        assert_ne!(named["error"]["code"], "NOT_FOUND", "{sub}: {named}");
        let by_id = fx.json(&["workers", sub, "worker-b"]);
        assert_eq!(by_id["error"], named["error"], "{sub}: {by_id}");
    }
}

#[test]
fn a_display_name_is_not_taken_as_a_new_id() {
    let fx = fixture(&format!("{CONFIG}display_name = \"mini-1\"\n"));
    let before = fx.config();
    let value = fx.json(&[
        "workers",
        "add",
        "mini-1",
        "--ssh",
        "u@h.invalid",
        "--ephemeral",
    ]);
    assert_eq!(value["error"]["code"], "CONFLICT", "{value}");
    assert_eq!(fx.config(), before);
    // A display name that is the local worker's id is said on every command.
    let fx = fixture(&format!("{CONFIG}display_name = \"local\"\n"));
    let (_, _, err) = fx.belt(&["workers", "drain", "worker-b"]);
    assert!(err.contains("warning: worker worker-b: display name \"local\" is already the name of the local worker local"), "{err}");
}

#[test]
fn a_rename_is_audited() {
    let fx = fixture(&format!(
        "schema_version = 1\n[audit]\nenabled = true\n{}",
        &CONFIG[CONFIG.find("\n[[workers]]").unwrap()..]
    ));
    let (code, _, err) = fx.belt(&["workers", "rename", "worker-a", "mini-1"]);
    assert_eq!(code, 0, "{err}");
    let (_, out, _) = fx.belt(&["audit", "export", "--limit", "1"]);
    let record: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
    assert_eq!(record["event"], "admin.workers.rename");
    assert_eq!(record["outcome"], "ok");
    assert_eq!(record["exit_code"], 0);
}

fn add_ephemeral(fx: &Fx, name: &str) -> serde_json::Value {
    let value = fx.json(&[
        "workers",
        "add",
        name,
        "--ssh",
        "u@colab.invalid",
        "--ephemeral",
    ]);
    assert_eq!(value["ok"], true, "{value}");
    value["result"].clone()
}

#[test]
fn a_new_worker_gets_a_generated_id_and_is_shown_by_its_name() {
    let fx = fixture(CONFIG);
    let added = add_ephemeral(&fx, "mini-1");
    let id = added["id"].as_str().unwrap().to_string();
    assert!(WorkerId::parse(&id).unwrap().is_generated(), "{added}");
    assert_eq!(added["display_name"], "mini-1");
    assert!(
        fx.config().ends_with(&format!(
            "[[workers]]\nid = \"{id}\"\ndisplay_name = \"mini-1\"\nssh = \"u@colab.invalid\"\nephemeral = true\n"
        )),
        "{}",
        fx.config()
    );
    // The listing shows the name alone; --json has both.
    let (code, out, _) = fx.belt(&["workers"]);
    assert_eq!(code, 0);
    assert!(
        out.contains("\nmini-1  u@colab.invalid  ephemeral"),
        "{out}"
    );
    assert!(!out.contains("wrk_"), "{out}");
    let listing = fx.json(&["workers"]);
    let row = listing["result"]["workers"][2].clone();
    assert_eq!(
        (row["id"].as_str(), row["display_name"].as_str()),
        (Some(id.as_str()), Some("mini-1"))
    );
    // Added again by its name it is the same worker; the id names it too.
    assert_eq!(add_ephemeral(&fx, "mini-1")["id"], id.as_str());
    assert_eq!(add_ephemeral(&fx, &id)["registered"], false);
    // A rename keeps the id; only the id itself would clear the name.
    let renamed = fx.json(&["workers", "rename", "mini-1", "mini-2"]);
    assert_eq!(
        renamed["result"],
        serde_json::json!({"id":id,"previous_name":"mini-1","display_name":"mini-2","local":false,"changed":true})
    );
    let (code, out, _) = fx.belt(&["workers", "rename", "mini-2", "mini-3"]);
    assert_eq!(code, 0);
    assert_eq!(out, format!("renamed worker mini-2 -> mini-3 (id: {id})\n"));
    // A name of the generated form is refused as a display name.
    let other = WorkerId::generate();
    let refused = fx.json(&["workers", "rename", "mini-3", other.as_str()]);
    assert_eq!(refused["error"]["code"], "INVALID_INPUT", "{refused}");
}

#[test]
fn a_replacement_reuses_the_name_of_a_removed_worker_under_a_new_id() {
    let fx = fixture(CONFIG);
    let first = add_ephemeral(&fx, "mini-1")["id"]
        .as_str()
        .unwrap()
        .to_string();
    // The machine is retired: its registration goes.
    std::fs::write(&fx.config, CONFIG).unwrap();
    let second = add_ephemeral(&fx, "mini-1");
    assert_ne!(second["id"], first.as_str());
    assert!(WorkerId::parse(second["id"].as_str().unwrap())
        .unwrap()
        .is_generated());
    assert_eq!(second["display_name"], "mini-1");
    assert_eq!(second["registered"], true);
}

#[test]
fn workers_named_by_an_earlier_version_keep_their_ids() {
    let fx = fixture(CONFIG);
    // Added again under its name, a registered worker is not given a new id.
    let value = fx.json(&["workers", "add", "worker-a", "--ssh", "u@other.invalid"]);
    assert_eq!(value["error"]["code"], "CONFLICT", "{value}");
    assert!(
        value["error"]["message"]
            .as_str()
            .unwrap()
            .contains("different ssh destination"),
        "{value}"
    );
    assert_eq!(fx.config(), CONFIG);
    let (code, out, _) = fx.belt(&["workers"]);
    assert_eq!(code, 0);
    assert!(out.starts_with("worker-a  u@worker-a.invalid"), "{out}");
    assert!(out.contains("\nworker-b  u@worker-b.invalid"), "{out}");
}
