//! The application's pre and post commands. They run on the host, outside the sandbox, as child
//! processes of Moonshine: they can see and stop the desktop's processes (for example a desktop
//! Steam), and use `sudo` or `pkexec`.
//!
//! The pre commands run in order before the sandbox starts; a failed one stops the launch. The post
//! commands run in order after the sandbox has stopped, on a thread of their own, so the session
//! does not wait for them. They also run when the launch failed, as systemd's `ExecStopPost` does.
//! The next application's pre commands and Moonshine's own stop wait for them ([`PostRuns`]).

use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, Instant};

use async_shutdown::{DelayShutdownToken, ShutdownManager};
use tokio::sync::watch;

use super::launcher::{Priority, standard_io};
use crate::ShutdownReason;

/// The time for each pre command, as systemd gives `ExecStartPre` (`TimeoutStartSec`).
const PRE_TIMEOUT: Duration = Duration::from_secs(90);

/// The time for each post command, as systemd gives `ExecStopPost` (`TimeoutStopSec`).
const POST_TIMEOUT: Duration = Duration::from_secs(90);

/// How long Moonshine's stop, and the next application's pre commands, wait for post commands. The
/// stop has to finish within systemd's `TimeoutStopSec` (90 seconds), after the application's own.
const POST_GRACE: Duration = Duration::from_secs(30);

/// Keeps track of the post commands that still have to run.
#[derive(Clone)]
pub(crate) struct PostRuns {
	/// The number of applications whose post commands are not done.
	pending: watch::Sender<usize>,
	/// The shutdown of Moonshine.
	shutdown: ShutdownManager<ShutdownReason>,
	grace: Duration,
}

impl PostRuns {
	pub fn new(shutdown: ShutdownManager<ShutdownReason>) -> Self {
		Self {
			pending: watch::Sender::new(0),
			shutdown,
			grace: POST_GRACE,
		}
	}

	/// Wait until the post commands of earlier applications are done, but not longer than the grace.
	pub async fn wait_until_done(&self) {
		let mut pending = self.pending.subscribe();
		if tokio::time::timeout(self.grace, pending.wait_for(|pending| *pending == 0))
			.await
			.is_err()
		{
			tracing::warn!("The last application's post commands still run. Running the pre commands anyway.");
		}
	}

	/// An application that starts now has post commands to run later.
	pub(super) fn expect_run(&self) -> PostRun {
		self.pending.send_modify(|pending| *pending += 1);
		PostRun {
			runs: self.clone(),
			_delay: self.shutdown.delay_shutdown_token().ok(),
			stop_by: None,
		}
	}
}

/// The post commands of one application, until they are done. Moonshine does not exit before.
pub(super) struct PostRun {
	runs: PostRuns,
	_delay: Option<DelayShutdownToken<ShutdownReason>>,
	/// When the commands have to be done, once Moonshine stops.
	stop_by: Option<Instant>,
}

impl PostRun {
	/// Whether Moonshine stops and has waited long enough.
	fn out_of_time(&mut self) -> bool {
		if !self.runs.shutdown.is_shutdown_triggered() {
			return false;
		}
		let grace = self.runs.grace;
		Instant::now() >= *self.stop_by.get_or_insert_with(|| Instant::now() + grace)
	}
}

impl Drop for PostRun {
	fn drop(&mut self) {
		self.runs.pending.send_modify(|pending| *pending -= 1);
	}
}

/// How the commands run: the application's environment, folder and output.
#[derive(Clone)]
pub(super) struct HostCommands {
	pub name: String,
	pub envs: Vec<String>,
	pub working_directory: PathBuf,
	pub stdout: Option<String>,
	pub stderr: Option<String>,
}

impl HostCommands {
	fn command(&self, argv: &[String]) -> Result<std::process::Command, ()> {
		let (program, args) = argv
			.split_first()
			.ok_or_else(|| tracing::error!("A pre or post command is empty."))?;
		let mut command = std::process::Command::new(program);
		command.args(args).env_clear().current_dir(&self.working_directory);
		for entry in &self.envs {
			if let Some((key, value)) = entry.split_once('=') {
				command.env(key, value);
			}
		}
		command
			.stdin(Stdio::null())
			.stdout(standard_io(&self.stdout, &self.name, Priority::Info)?)
			.stderr(standard_io(&self.stderr, &self.name, Priority::Error)?);
		Ok(command)
	}

	/// Run the pre commands in order. Returns an error when one fails or takes too long.
	pub async fn run_pre(&self, commands: &[Vec<String>]) -> Result<(), ()> {
		for argv in commands {
			tracing::info!(command = ?argv, "Running a pre command.");
			let mut child = tokio::process::Command::from(self.command(argv)?)
				.kill_on_drop(true)
				.spawn()
				.map_err(|e| tracing::error!("Cannot start the pre command {argv:?}: {e}"))?;
			match tokio::time::timeout(PRE_TIMEOUT, child.wait()).await {
				Ok(Ok(status)) if status.success() => {},
				Ok(Ok(status)) => {
					tracing::error!("The pre command {argv:?} failed ({status}).");
					return Err(());
				},
				Ok(Err(e)) => {
					tracing::error!("Cannot wait for the pre command {argv:?}: {e}");
					return Err(());
				},
				Err(_) => {
					tracing::error!(
						"The pre command {argv:?} did not finish in {} seconds.",
						PRE_TIMEOUT.as_secs()
					);
					return Err(());
				},
			}
		}
		Ok(())
	}

	/// Run the post commands in order, on a thread of their own.
	pub fn spawn_post(&self, commands: Vec<Vec<String>>, mut run: PostRun) {
		let this = self.clone();
		let started = std::thread::Builder::new()
			.name("post-commands".to_string())
			.spawn(move || {
				for argv in &commands {
					if run.out_of_time() {
						tracing::warn!("Moonshine stops; the post command {argv:?} does not run.");
						continue;
					}
					tracing::info!(command = ?argv, "Running a post command.");
					let Ok(mut command) = this.command(argv) else {
						continue;
					};
					match command.spawn() {
						Ok(mut child) => wait_or_kill(&mut child, argv, &mut run),
						Err(e) => tracing::warn!("Cannot start the post command {argv:?}: {e}"),
					}
				}
			});
		if let Err(e) = started {
			tracing::warn!("Cannot run the post commands: {e}");
		}
	}
}

/// Wait for a post command; kill it after [`POST_TIMEOUT`], or when Moonshine stops and cannot wait
/// any longer.
fn wait_or_kill(child: &mut std::process::Child, argv: &[String], run: &mut PostRun) {
	let deadline = Instant::now() + POST_TIMEOUT;
	loop {
		match child.try_wait() {
			Ok(Some(status)) => {
				if !status.success() {
					tracing::warn!("The post command {argv:?} failed ({status}).");
				}
				return;
			},
			Ok(None) if run.out_of_time() => {
				tracing::warn!("Moonshine stops; stopping the post command {argv:?}.");
				let _ = child.kill();
				let _ = child.wait();
				return;
			},
			Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(100)),
			Ok(None) => {
				tracing::warn!(
					"The post command {argv:?} did not finish in {} seconds; stopping it.",
					POST_TIMEOUT.as_secs()
				);
				let _ = child.kill();
				let _ = child.wait();
				return;
			},
			Err(e) => {
				tracing::warn!("Cannot wait for the post command {argv:?}: {e}");
				return;
			},
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn commands(dir: &std::path::Path) -> HostCommands {
		HostCommands {
			name: "test".into(),
			envs: vec![
				format!("TEST_DIR={}", dir.display()),
				format!("PATH={}", std::env::var("PATH").unwrap()),
			],
			working_directory: dir.to_path_buf(),
			stdout: None,
			stderr: None,
		}
	}

	fn sh(script: &str) -> Vec<String> {
		vec!["sh".to_string(), "-c".to_string(), script.to_string()]
	}

	#[tokio::test]
	async fn pre_commands_run_in_order_and_stop_at_a_failure() {
		let dir = tempfile::tempdir().unwrap();
		let host = commands(dir.path());
		assert!(
			host.run_pre(&[sh("echo a >> log"), sh("echo b >> \"$TEST_DIR/log\"")])
				.await
				.is_ok()
		);
		assert_eq!(std::fs::read_to_string(dir.path().join("log")).unwrap(), "a\nb\n");
		assert!(host.run_pre(&[sh("exit 3"), sh("echo c >> log")]).await.is_err());
		assert_eq!(std::fs::read_to_string(dir.path().join("log")).unwrap(), "a\nb\n");
	}

	#[tokio::test]
	async fn moonshine_and_the_next_launch_wait_for_post_commands() {
		let dir = tempfile::tempdir().unwrap();
		let shutdown = ShutdownManager::new();
		let runs = PostRuns::new(shutdown.clone());
		let slow = || vec![sh("sleep 0.5; echo done >> log")];
		let log = || std::fs::read_to_string(dir.path().join("log")).unwrap_or_default();

		commands(dir.path()).spawn_post(slow(), runs.expect_run());
		assert_eq!(log(), "", "the session does not wait");
		runs.wait_until_done().await;
		assert_eq!(log(), "done\n");

		commands(dir.path()).spawn_post(slow(), runs.expect_run());
		shutdown.trigger_shutdown(ShutdownReason::AppQuit).unwrap();
		shutdown.wait_shutdown_complete().await;
		assert_eq!(log(), "done\ndone\n");
	}

	#[tokio::test]
	async fn a_hanging_post_command_holds_up_nothing_for_long() {
		let dir = tempfile::tempdir().unwrap();
		let shutdown = ShutdownManager::new();
		let runs = PostRuns {
			grace: Duration::from_millis(200),
			..PostRuns::new(shutdown.clone())
		};
		commands(dir.path()).spawn_post(vec![sh("exec sleep 60"), sh("echo late > log")], runs.expect_run());
		let limit = Duration::from_secs(10);
		let next_launch = tokio::time::timeout(limit, runs.wait_until_done()).await;
		assert!(next_launch.is_ok());
		shutdown.trigger_shutdown(ShutdownReason::AppQuit).unwrap();
		let stopped = tokio::time::timeout(limit, shutdown.wait_shutdown_complete()).await;
		assert!(stopped.is_ok());
		assert!(!dir.path().join("log").exists());
	}
}
