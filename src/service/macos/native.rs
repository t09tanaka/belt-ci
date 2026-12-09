//! Bounded launchctl transport. Captured output is never forwarded to logs.
use super::{LaunchError, Launcher, LoadedState, Plan, Receipt, RunningIdentity};
use crate::service::manager_command::run_bounded;
pub use crate::service::manager_command::{CommandOutput, CommandRunner, OUTPUT_LIMIT};
use std::time::Duration;

const DEADLINE: Duration = Duration::from_secs(5);
#[derive(Default)]
pub struct NativeRunner;
impl CommandRunner for NativeRunner {
    fn run(&mut self, arguments: &[String]) -> Result<CommandOutput, String> {
        // The C locale keeps launchctl's diagnostics in the language the
        // absence check expects, whatever the caller's environment is.
        let locale = [
            ("LC_ALL".to_owned(), "C".to_owned()),
            ("LANG".to_owned(), "C".to_owned()),
        ];
        run_bounded("/bin/launchctl", arguments, &locale, DEADLINE)
    }
}
/// `launchctl print` exits with this status for "could not find service".
const EXIT_SERVICE_NOT_FOUND: i32 = 113;
/// How much of launchctl's stderr an error carries.
const CAUSE_LIMIT: usize = 200;
/// What launchctl said, for the cause that follows an error's first line:
/// its exit status and a bounded, printable copy of its stderr. Its stdout,
/// which may hold a foreign job's argv, is never included.
pub(super) fn describe(output: &CommandOutput) -> String {
    let mut text = match output.exit_code {
        Some(code) => format!("launchctl exit status {code}"),
        None if output.success => "launchctl succeeded".to_owned(),
        None => "launchctl ended without an exit status".to_owned(),
    };
    if output.stdout.len() > OUTPUT_LIMIT {
        text.push_str("; output over the limit");
    }
    let stderr = String::from_utf8_lossy(&output.stderr)
        .chars()
        .filter(|c| c.is_whitespace() || !c.is_control())
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(CAUSE_LIMIT)
        .collect::<String>();
    if !stderr.is_empty() {
        text.push_str("; stderr: ");
        text.push_str(&stderr);
    }
    text
}
fn unconfirmed(what: &str, output: &CommandOutput) -> LaunchError {
    LaunchError::NotApplied(format!("{what} unconfirmed: {}", describe(output)))
}
/// The service is absent when launchctl exits with the status it uses for
/// "could not find service" and printed nothing on stdout. Its stderr is
/// not compared byte for byte (the wording differs by locale and release),
/// but it must name this service: a false absence is destructive.
pub(super) fn is_absent(output: &CommandOutput, label: &str) -> bool {
    !output.success
        && output.exit_code == Some(EXIT_SERVICE_NOT_FOUND)
        && output.stdout.is_empty()
        && String::from_utf8_lossy(&output.stderr).contains(&format!("\"{label}\""))
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Account {
    pub name: String,
    pub uid: u32,
}
pub trait AccountLookup {
    fn lookup(&mut self, username: &str) -> Result<Option<Account>, String>;
}
#[derive(Default)]
pub struct NativeAccounts;
impl AccountLookup for NativeAccounts {
    fn lookup(&mut self, username: &str) -> Result<Option<Account>, String> {
        let name = std::ffi::CString::new(username).map_err(|_| "invalid account name")?;
        let mut bytes = vec![0; 64 * 1024];
        let mut record = std::mem::MaybeUninit::<libc::passwd>::uninit();
        let mut result = std::ptr::null_mut();
        // getpwnam_r owns no process or service state. All pointed-to data is
        // copied before its caller-owned backing buffer goes out of scope.
        let code = unsafe {
            libc::getpwnam_r(
                name.as_ptr(),
                record.as_mut_ptr(),
                bytes.as_mut_ptr(),
                bytes.len(),
                &mut result,
            )
        };
        if code != 0 {
            return Err("account lookup failed".into());
        }
        if result.is_null() {
            return Ok(None);
        }
        let record = unsafe { record.assume_init() };
        let name = unsafe { std::ffi::CStr::from_ptr(record.pw_name) }
            .to_str()
            .map_err(|_| "account encoding")?
            .to_owned();
        Ok(Some(Account {
            name,
            uid: record.pw_uid,
        }))
    }
}
pub struct NativeLauncher<R = NativeRunner, A = NativeAccounts> {
    runner: R,
    accounts: A,
}
impl Default for NativeLauncher {
    fn default() -> Self {
        Self::new(NativeRunner)
    }
}
impl<R: CommandRunner> NativeLauncher<R> {
    pub fn new(runner: R) -> Self {
        Self::with_accounts(runner, NativeAccounts)
    }
}
impl<R: CommandRunner, A: AccountLookup> NativeLauncher<R, A> {
    pub fn with_accounts(runner: R, accounts: A) -> Self {
        Self { runner, accounts }
    }
}
impl<R: CommandRunner, A: AccountLookup> NativeLauncher<R, A> {
    /// What `launchctl print` said, parsed once, when it matches `plan`.
    fn verify_output(
        &mut self,
        plan: &Plan,
        receipt: &Receipt,
        bytes: &[u8],
    ) -> Result<super::observe::Observed, LaunchError> {
        let observed =
            super::observe::parse(bytes).map_err(|why| LaunchError::NotApplied(why.into()))?;
        let account = observed
            .username()
            .map(|name| self.accounts.lookup(name))
            .transpose()
            .map_err(|_| LaunchError::NotApplied("loaded account unconfirmed".into()))?
            .flatten();
        observed
            .verify(
                plan,
                receipt.path(),
                account.as_ref().map(|a| (a.name.as_str(), a.uid)),
            )
            .map_err(|why| LaunchError::NotApplied(why.into()))?;
        Ok(observed)
    }
}
impl<R: CommandRunner, A: AccountLookup> Launcher for NativeLauncher<R, A> {
    fn running_identity(
        &mut self,
        plan: &Plan,
        receipt: &Receipt,
    ) -> Result<RunningIdentity, LaunchError> {
        let mut original = None;
        for _ in 0..2 {
            let output = self
                .runner
                .run(&["print".into(), plan.service_target()])
                .map_err(|why| {
                    LaunchError::NotApplied(format!("running-job query failed: {why}"))
                })?;
            if !output.success || !output.stderr.is_empty() || output.stdout.len() > OUTPUT_LIMIT {
                return Err(unconfirmed("running-job query", &output));
            }
            let pid = self
                .verify_output(plan, receipt, &output.stdout)?
                .running_pid()
                .map_err(|why| LaunchError::NotApplied(why.into()))?;
            let identity = RunningIdentity::observe(pid).map_err(|_| {
                LaunchError::NotApplied("running process identity unconfirmed".into())
            })?;
            if let Some(previous) = &original {
                if previous != &identity {
                    return Err(LaunchError::NotApplied("running service changed".into()));
                }
            }
            original = Some(identity);
        }
        let identity = original.expect("two observations");
        identity
            .verify_live()
            .map_err(|_| LaunchError::NotApplied("running service stopped or changed".into()))?;
        Ok(identity)
    }
    fn loaded_state(&mut self, plan: &Plan, receipt: &Receipt) -> LoadedState {
        let Ok(output) = self.runner.run(&["print".into(), plan.service_target()]) else {
            return LoadedState::Unknown;
        };
        if is_absent(&output, plan.label()) {
            return LoadedState::Absent;
        }
        if !output.success || !output.stderr.is_empty() || output.stdout.len() > OUTPUT_LIMIT {
            return LoadedState::Unknown;
        }
        if self.verify_output(plan, receipt, &output.stdout).is_ok() {
            LoadedState::Match
        } else {
            LoadedState::Unknown
        }
    }
    fn verify_loaded(&mut self, plan: &Plan, receipt: &Receipt) -> Result<(), LaunchError> {
        let output = self
            .runner
            .run(&["print".into(), plan.service_target()])
            .map_err(|why| LaunchError::NotApplied(format!("loaded-job query failed: {why}")))?;
        if !output.success || !output.stderr.is_empty() || output.stdout.len() > OUTPUT_LIMIT {
            return Err(unconfirmed("loaded-job query", &output));
        }
        self.verify_output(plan, receipt, &output.stdout)
            .map(|_| ())
    }
    fn launchctl(&mut self, arguments: &[String]) -> Result<(), LaunchError> {
        let output = self
            .runner
            .run(arguments)
            .map_err(LaunchError::OutcomeUnknown)?;
        if !output.success
            || output.stdout.len() > OUTPUT_LIMIT
            || output.stderr.len() > OUTPUT_LIMIT
        {
            return Err(LaunchError::OutcomeUnknown(
                "launchctl did not confirm success".into(),
            ));
        }
        Ok(())
    }
}
