//! The per-version tool commands used by a worker's hooks and tasks.
use crate::ids::Digest;
use std::ffi::OsStr;
use std::io;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

/// Version of the belt binary and the four tools linked into this build.
pub const BUILD_ID: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    " (task-traffic-controller ",
    env!("BELT_TTC_VERSION"),
    ", local-ci ",
    env!("BELT_LOCAL_CI_VERSION"),
    ", fast-worktree ",
    env!("BELT_FAST_WORKTREE_VERSION"),
    ", portool ",
    env!("BELT_PORTOOL_VERSION"),
    ")"
);

/// portool run in this process for local-ci's jobs
/// ([`local_ci::portool::PortoolHook`]): what the embedded `portool` link
/// does when local-ci starts it, without starting belt again. Each call takes
/// its environment from the job's own (`Context::from_env_exact`, which also
/// gives the `git` processes exactly that environment) and the worktree as a
/// path, never from the process or its working directory.
///
/// Differences from the child process, none of them visible to a job: the
/// hook advice (a `hint:` line for a missing `post-checkout` hook) is left
/// out, and a failure is the `portool: error: ...` line without the
/// advisory lines the command printed before it.
pub(crate) struct InProcessPortool;

impl local_ci::portool::PortoolHook for InProcessPortool {
    fn sync(
        &self,
        env: &std::collections::BTreeMap<String, String>,
        ws: &Path,
    ) -> Result<(), String> {
        let context = portool::Context::from_env_exact(env);
        portool::Worktree::open_in(&context, ws)
            .and_then(|worktree| worktree.allocate_without_hook_advice())
            .map(|_| ())
            .map_err(|e| format!("portool: error: {e}"))
    }

    fn release(
        &self,
        env: &std::collections::BTreeMap<String, String>,
        ws: &Path,
    ) -> Result<(), String> {
        let context = portool::Context::from_env_exact(env);
        portool::Worktree::open_in(&context, ws)
            .and_then(|worktree| worktree.release())
            .map(|_| ())
            .map_err(|e| format!("portool: error: {e}"))
    }
}

/// Whether `bin` (the embedded portool link of a task) runs this very
/// executable, so the library linked in is the portool the link would start.
pub(crate) fn is_this_executable(bin: &Path) -> bool {
    let running = std::env::current_exe().and_then(std::fs::canonicalize);
    matches!((std::fs::canonicalize(bin), running), (Ok(link), Ok(me)) if link == me)
}

pub const NAMES: [&str; 3] = ["fast-worktree", "portool", "task-traffic-controller"];

pub fn version(name: &str) -> Option<&'static str> {
    match name {
        "fast-worktree" => Some(env!("BELT_FAST_WORKTREE_VERSION")),
        "portool" => Some(env!("BELT_PORTOOL_VERSION")),
        "task-traffic-controller" => Some(env!("BELT_TTC_VERSION")),
        _ => None,
    }
}

/// Portool's reader is also the authority on registry compatibility. Only a
/// schema mismatch is a version diagnostic; it never repairs the registry.
pub(crate) fn incompatible_registry(
    env: &std::collections::BTreeMap<String, String>,
) -> Option<String> {
    match portool::check_registry_in(&portool::Context::from_env(env)) {
        Err(portool::Error::UnsupportedRegistryVersion {
            found, supported, ..
        }) => Some(registry_diagnostic(found, supported)),
        _ => None,
    }
}

/// The refusal for a registry the embedded portool cannot read (written by a
/// newer standalone one); it is never rewritten.
pub(crate) fn registry_diagnostic(found: u32, supported: u32) -> String {
    format!("portool {} reads registry through v{supported}; registry written by standalone portool is v{found}", env!("BELT_PORTOOL_VERSION"))
}

pub fn dispatch() -> Option<i32> {
    let mut args = std::env::args_os();
    let invoked = PathBuf::from(args.next()?);
    match invoked.file_name()?.to_str()? {
        "task-traffic-controller" => Some(task_traffic_controller::run_cli()),
        // The hooks `portool init` writes name the stable link, not this
        // executable nor the link it was invoked through.
        "portool" => Some(match tool_link("portool") {
            Ok(link) => portool::run_cli_as(std::env::args_os(), link),
            Err(e) => {
                eprintln!("portool: cannot prepare belt's portool link: {e}");
                1
            }
        }),
        "fast-worktree" => match invoked_link(&invoked) {
            Some(link) => Some(fast_worktree::cli::run_with_helper(
                std::env::args_os(),
                Some(link),
            )),
            None => {
                eprintln!("fast-worktree: cannot locate the invoked helper link");
                Some(1)
            }
        },
        _ => None,
    }
}

/// The absolute path of the link this executable was invoked through.
/// execvp may preserve a bare argv[0]: then it is the entry of `PATH` that
/// runs this executable. Keeps the link's name, even on Linux where
/// current_exe follows it.
fn invoked_link(invoked: &Path) -> Option<PathBuf> {
    let running = std::env::current_exe().and_then(std::fs::canonicalize).ok();
    let same =
        |p: &Path| std::fs::canonicalize(p).is_ok_and(|target| Some(&target) == running.as_ref());
    let link = if invoked.components().count() == 1 {
        std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
            .map(|dir| dir.join(invoked))
            .find(|path| same(path))
    } else {
        same(invoked).then(|| invoked.to_path_buf())
    };
    link.and_then(|p| std::path::absolute(p).ok())
}

/// The subcommand of belt that hosts each embedded tool, with the tool's name.
pub const SUBCOMMANDS: [(&str, &str); 3] = [
    ("worktree", "fast-worktree"),
    ("port", "portool"),
    ("traffic", "task-traffic-controller"),
];

/// Run the embedded tool `name` as if it had been invoked by its own name with
/// `args` (everything after the belt subcommand). Returns the tool's exit code.
pub fn run_tool(name: &str, args: &[std::ffi::OsString]) -> i32 {
    let argv = || std::iter::once(std::ffi::OsString::from(name)).chain(args.iter().cloned());
    match name {
        "task-traffic-controller" => task_traffic_controller::run_cli_as("belt", argv()),
        "portool" => match tool_link("portool") {
            Ok(link) => portool::run_cli_as(argv(), link),
            Err(e) => {
                eprintln!("belt port: cannot prepare the portool link: {e}");
                1
            }
        },
        "fast-worktree" => match tool_link("fast-worktree") {
            Ok(link) => fast_worktree::cli::run_with_helper(argv(), Some(link)),
            Err(e) => {
                eprintln!("belt worktree: cannot prepare the fast-worktree helper link: {e}");
                1
            }
        },
        _ => 2,
    }
}

/// The absolute path of a link that runs this executable as the tool `name`:
/// for the pool helpers fast-worktree re-executes, and for the Git hooks
/// portool writes. It is the `name` entry of this executable's tool-bin
/// directory under the user's `~/.belt`, created when missing.
fn tool_link(name: &str) -> Result<PathBuf, String> {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .filter(|h| h.is_absolute())
        .ok_or("HOME must be an absolute path")?;
    let state = home.join(".belt");
    let exe = std::env::current_exe().map_err(|e| format!("current executable: {e}"))?;
    tool_link_in(&state, &exe, name)
}

fn tool_link_in(state: &Path, exe: &Path, name: &str) -> Result<PathBuf, String> {
    match crate::service::resident::private_dir(state) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            crate::service::resident::check_private_dir(state)
        }
        result => result,
    }
    .and_then(|()| install(state, exe))
    .map_err(|e| format!("{}: {e}", state.display()))?;
    Ok(match name {
        // Written into Git hooks, which outlive this version.
        "portool" => stable_portool(state),
        _ => bin(state, exe).join(name),
    })
}

/// `~/.belt/bin/portool`: the path the Git hooks of `belt port init` run.
/// Unlike the tool-bin links it does not name a version, so it survives an
/// upgrade that removes the version which wrote the hook.
pub(crate) fn stable_portool(state: &Path) -> PathBuf {
    state.join("bin").join("portool")
}

/// What the stable link points at: an installed belt
/// (`<config>/bin/<digest>/belt`) through `<config>/bin/current`, which each
/// upgrade moves, so the link follows it; any other belt, itself.
fn stable_target(executable: &Path) -> PathBuf {
    let current = executable
        .parent()
        .and_then(Path::parent)
        .filter(|dir| dir.file_name() == Some(OsStr::new("bin")))
        .map(|dir| dir.join("current").join("belt"));
    match current {
        Some(current) if executable.file_name() == Some(OsStr::new("belt")) && current.exists() => {
            current
        }
        _ => executable.to_path_buf(),
    }
}

/// Point the stable link at `target`, replacing it in one rename so a hook
/// never sees it missing.
fn refresh_stable(state: &Path, target: &Path) -> io::Result<()> {
    let link = stable_portool(state);
    if std::fs::read_link(&link).is_ok_and(|now| now == target) {
        return Ok(());
    }
    let dir = link.parent().expect("the link has a directory");
    let temp = dir.join(format!(".portool.{}", std::process::id()));
    let _ = std::fs::remove_file(&temp);
    symlink(target, &temp)?;
    std::fs::rename(&temp, &link).inspect_err(|_| {
        let _ = std::fs::remove_file(&temp);
    })
}

pub(crate) fn bin(state: &Path, executable: &Path) -> PathBuf {
    // Service executables live at immutable version-specific paths. Older
    // supervisors keep the links to the executable they started with.
    let id = Digest::of_bytes(executable.as_os_str().as_encoded_bytes());
    state
        .join("tool-bin")
        .join(&id.as_str()[Digest::PREFIX.len()..])
}

pub(crate) fn install(state: &Path, executable: &Path) -> io::Result<()> {
    let bin = bin(state, executable);
    // The private directories below are made one level at a time.
    std::fs::create_dir_all(state)?;
    for path in [state.join("tool-bin"), bin.clone(), state.join("bin")] {
        match crate::service::resident::private_dir(&path) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                crate::service::resident::check_private_dir(&path)?
            }
            result => result?,
        }
    }
    for name in NAMES {
        let link = bin.join(name);
        match symlink(executable, &link) {
            Err(e)
                if e.kind() == io::ErrorKind::AlreadyExists
                    && std::fs::read_link(&link)? == executable => {}
            result => result?,
        }
    }
    refresh_stable(state, &stable_target(executable))
}

pub(crate) fn prepend(bin: &Path, path: &str) -> Result<String, String> {
    // An empty PATH has no entries; one empty entry would mean the current directory.
    if path.is_empty() {
        return bin
            .to_str()
            .map(str::to_string)
            .ok_or_else(|| "worker PATH must be UTF-8".into());
    }
    std::env::join_paths(
        std::iter::once(bin.to_owned())
            .chain(std::env::split_paths(OsStr::new(path)).filter(|entry| entry != bin)),
    )
    .map_err(|e| e.to_string())?
    .into_string()
    .map_err(|_| "worker PATH must be UTF-8".into())
}

/// The environment of a command run under an execution binding: the
/// activation and `own`, with the tool-bin directory (when there is one) first
/// on its `PATH` as it is for every other worker command.
pub(crate) fn activated(
    bin: Option<&Path>,
    binding: &crate::toolchain::contract::ExecutionBinding,
    own: &std::collections::BTreeMap<String, String>,
) -> Result<std::collections::BTreeMap<String, String>, String> {
    activated_with(bin, binding, own, true)
}

/// [`activated`] for CI tasks and setup steps, which ran with a binding that
/// has no `PATH` before the tool-bin directory existed: there the directory
/// alone becomes the `PATH`.
pub(crate) fn activated_or_bare(
    bin: Option<&Path>,
    binding: &crate::toolchain::contract::ExecutionBinding,
    own: &std::collections::BTreeMap<String, String>,
) -> Result<std::collections::BTreeMap<String, String>, String> {
    activated_with(bin, binding, own, false)
}

fn activated_with(
    bin: Option<&Path>,
    binding: &crate::toolchain::contract::ExecutionBinding,
    own: &std::collections::BTreeMap<String, String>,
    require_path: bool,
) -> Result<std::collections::BTreeMap<String, String>, String> {
    let mut env = binding.environment(own).map_err(str::to_string)?;
    if let Some(bin) = bin {
        let path = match env.get("PATH") {
            Some(path) => prepend(bin, path)?,
            None if require_path => return Err("activation has no PATH".into()),
            None => prepend(bin, "")?,
        };
        env.insert("PATH".into(), path);
    }
    Ok(env)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_service_binary_keeps_the_previous_links_and_refuses_a_replaced_link() {
        let state = crate::test_tmp::tempdir().unwrap();
        let state = state.path().canonicalize().unwrap();
        let old = state.join("versions/old/belt");
        let new = state.join("versions/new/belt");
        install(&state, &old).unwrap();
        install(&state, &new).unwrap();
        install(&state, &new).unwrap();
        for exe in [&old, &new] {
            for name in NAMES {
                assert_eq!(
                    std::fs::read_link(bin(&state, exe).join(name)).unwrap(),
                    *exe
                );
            }
        }
        let replaced = bin(&state, &old).join("portool");
        std::fs::remove_file(&replaced).unwrap();
        std::fs::write(&replaced, "preserve").unwrap();
        assert!(install(&state, &old).is_err());
        assert_eq!(std::fs::read(&replaced).unwrap(), b"preserve");
    }

    #[test]
    fn the_stable_portool_link_follows_the_installed_version_across_an_upgrade() {
        let root = crate::test_tmp::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let state = root.join("state");
        let bins = root.join("config/bin");
        for (digest, body) in [("d1", "one"), ("d2", "two")] {
            std::fs::create_dir_all(bins.join(digest)).unwrap();
            std::fs::write(bins.join(digest).join("belt"), body).unwrap();
        }
        symlink("d1", bins.join("current")).unwrap();
        let link = tool_link_in(&state, &bins.join("d1/belt"), "portool").unwrap();
        assert_eq!(link, state.join("bin/portool"));
        assert_eq!(
            std::fs::read_link(&link).unwrap(),
            bins.join("current/belt")
        );
        // The upgrade moves `current` and removes the old version: the link
        // still names a belt, the new one, without being written again.
        std::fs::remove_file(bins.join("current")).unwrap();
        symlink("d2", bins.join("current")).unwrap();
        std::fs::remove_dir_all(bins.join("d1")).unwrap();
        assert_eq!(std::fs::read(&link).unwrap(), b"two");
        install(&state, &bins.join("d2/belt")).unwrap();
        assert_eq!(
            std::fs::read_link(&link).unwrap(),
            bins.join("current/belt")
        );
    }

    #[test]
    fn the_stable_portool_link_of_an_uninstalled_belt_is_replaced_by_the_next() {
        let root = crate::test_tmp::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let state = root.join("state");
        let (old, new) = (root.join("a/belt"), root.join("b/belt"));
        tool_link_in(&state, &old, "portool").unwrap();
        assert_eq!(std::fs::read_link(stable_portool(&state)).unwrap(), old);
        install(&state, &new).unwrap();
        assert_eq!(std::fs::read_link(stable_portool(&state)).unwrap(), new);
        let names: Vec<_> = std::fs::read_dir(state.join("bin"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, ["portool"], "no temporary link is left");
    }

    #[test]
    fn the_helper_link_is_made_once_and_points_at_the_executable() {
        let state = crate::test_tmp::tempdir().unwrap();
        let state = state.path().canonicalize().unwrap().join("belt-state");
        let exe = state.join("versions/belt");
        let link = tool_link_in(&state, &exe, "fast-worktree").unwrap();
        assert_eq!(link, bin(&state, &exe).join("fast-worktree"));
        assert_eq!(std::fs::read_link(&link).unwrap(), exe);
        assert_eq!(tool_link_in(&state, &exe, "fast-worktree").unwrap(), link);
        // A state directory that is not private is refused, not used.
        std::fs::set_permissions(&state, std::os::unix::fs::PermissionsExt::from_mode(0o755))
            .unwrap();
        assert!(tool_link_in(&state, &exe, "fast-worktree").is_err());
    }

    #[test]
    fn an_unknown_tool_is_a_usage_error_and_only_the_three_subcommands_are_taken() {
        assert_eq!(run_tool("not-a-tool", &[]), 2);
        let argv = |a: &[&str]| a.iter().map(std::ffi::OsString::from).collect::<Vec<_>>();
        assert_eq!(crate::cli::tool_passthrough(&argv(&["belt"])), None);
        assert_eq!(crate::cli::tool_passthrough(&argv(&["belt", "ls"])), None);
        assert_eq!(
            SUBCOMMANDS.map(|(_, tool)| tool),
            NAMES,
            "each subcommand hosts one embedded tool"
        );
    }

    fn bound(
        environment: std::collections::BTreeMap<String, String>,
    ) -> crate::toolchain::contract::ExecutionBinding {
        let activated = environment;
        let d = Digest::of_bytes(b"x");
        crate::toolchain::contract::ExecutionBinding {
            activation: crate::toolchain::adapters::ActivationReceipt {
                base_profile: d.clone(),
                frozen: d.clone(),
                setup_policy: d.clone(),
                installation: d.clone(),
                environment: activated,
                shell: crate::toolchain::adapters::FileIdentity {
                    path: "/bin/sh".into(),
                    digest: d.clone(),
                    size: 1,
                    executable: true,
                },
                binding_digest: d.clone(),
                execution_fingerprint: d,
                tools: Default::default(),
            },
        }
    }

    #[test]
    fn an_empty_path_becomes_the_tool_bin_alone() {
        let bin = Path::new("/state/tool-bin/abc");
        assert_eq!(prepend(bin, "").unwrap(), "/state/tool-bin/abc");
        let empty = bound([("PATH".to_string(), String::new())].into());
        let env = activated(Some(bin), &empty, &Default::default()).unwrap();
        assert_eq!(env["PATH"], "/state/tool-bin/abc");
    }

    #[test]
    fn a_bound_command_gets_the_tool_bin_first_and_is_refused_without_a_path() {
        let bin = Path::new("/state/tool-bin/abc");
        let with_path = bound([("PATH".to_string(), "/activated/bin".to_string())].into());
        let env = activated(Some(bin), &with_path, &Default::default()).unwrap();
        assert_eq!(env["PATH"], "/state/tool-bin/abc:/activated/bin");
        let env = activated(None, &with_path, &Default::default()).unwrap();
        assert_eq!(env["PATH"], "/activated/bin");
        let no_path = bound([("HOME".to_string(), "/h".to_string())].into());
        assert_eq!(
            activated(Some(bin), &no_path, &Default::default()),
            Err("activation has no PATH".to_string())
        );
        assert!(activated(None, &no_path, &Default::default()).is_ok());
        let env = activated_or_bare(Some(bin), &no_path, &Default::default()).unwrap();
        assert_eq!(env["PATH"], "/state/tool-bin/abc");
        let env = activated_or_bare(Some(bin), &with_path, &Default::default()).unwrap();
        assert_eq!(env["PATH"], "/state/tool-bin/abc:/activated/bin");
        assert!(activated_or_bare(None, &no_path, &Default::default()).is_ok());
        let own = [("FLAG".to_string(), "1".to_string())].into();
        assert_eq!(activated(None, &no_path, &own).unwrap()["FLAG"], "1");
    }

    #[test]
    fn only_a_link_to_this_very_executable_is_run_in_process() {
        let root = crate::test_tmp::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let me = std::env::current_exe().unwrap();
        let link = root.join("portool");
        symlink(&me, &link).unwrap();
        assert!(is_this_executable(&link));
        assert!(is_this_executable(&me));
        let script = root.join("script");
        std::fs::write(&script, "#!/bin/sh\n").unwrap();
        assert!(!is_this_executable(&script));
        assert!(!is_this_executable(&root.join("missing")));
    }

    fn git(dir: &Path, args: &[&str]) {
        let ok = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_SYSTEM", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .status()
            .unwrap()
            .success();
        assert!(ok, "git {args:?}");
    }

    /// The in-process calls take their environment from the map they are given
    /// (the process's HOME and XDG variables point elsewhere), and write and
    /// remove what the `portool` command would.
    #[test]
    fn the_in_process_portool_uses_the_given_environment_and_the_given_worktree() {
        use local_ci::portool::PortoolHook;
        let root = crate::test_tmp::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let repo = root.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        std::fs::write(repo.join(".portool.toml"), "[ports]\nweb = 0\ndb = 1\n").unwrap();
        git(&repo, &["add", "."]);
        git(
            &repo,
            &[
                "-c",
                "user.email=t@example.com",
                "-c",
                "user.name=t",
                "commit",
                "-q",
                "-m",
                "i",
            ],
        );
        let env: std::collections::BTreeMap<String, String> = [
            ("HOME", root.join("home")),
            ("XDG_STATE_HOME", root.join("state")),
            ("XDG_CONFIG_HOME", root.join("config")),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.display().to_string()))
        .chain(
            [
                ("PATH", std::env::var("PATH").unwrap()),
                ("GIT_CONFIG_GLOBAL", "/dev/null".into()),
                ("GIT_CONFIG_SYSTEM", "/dev/null".into()),
                ("GIT_CONFIG_NOSYSTEM", "1".into()),
            ]
            .map(|(k, v)| (k.to_string(), v)),
        )
        .collect();
        let before = std::env::current_dir().unwrap();

        InProcessPortool.sync(&env, &repo).unwrap();
        let text = std::fs::read_to_string(repo.join(".env.portool")).unwrap();
        assert!(
            text.contains("WEB_PORT=") && text.contains("DB_PORT="),
            "{text}"
        );
        assert!(root.join("state/portool/registry.json").is_file());
        assert_eq!(std::env::current_dir().unwrap(), before, "no chdir");
        // again: idempotent, same file
        InProcessPortool.sync(&env, &repo).unwrap();
        assert_eq!(
            std::fs::read_to_string(repo.join(".env.portool")).unwrap(),
            text
        );

        InProcessPortool.release(&env, &repo).unwrap();
        assert!(!repo.join(".env.portool").exists());
        // releasing nothing is success; a path that is no repository is the
        // command's `portool: error:` text
        InProcessPortool.release(&env, &repo).unwrap();
        let err = InProcessPortool.sync(&env, &root).unwrap_err();
        assert!(
            err.starts_with("portool: error: ") && err.contains("not inside a git repository"),
            "{err}"
        );
    }
}
