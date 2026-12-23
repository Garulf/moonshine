use crate::sandbox::SandboxConfig;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_shutdown::ShutdownManager;
use tokio::sync::{Mutex, MutexGuard, Notify, broadcast, watch};
use tokio::time::Instant;

use crate::ShutdownReason;
use crate::gpu::GpuContext;
use crate::session::APP_LAUNCH_TIMEOUT_SECS;
use crate::session::InitializedSession;
use crate::session::LaunchedSession;
use crate::session::LaunchingSession;
use crate::session::ResumeAnnounceError;
use crate::session::SessionContext;
use crate::session::SessionKeyData;
use crate::session::SessionKeys;
use crate::session::SessionKeysSender;
use crate::session::SessionState;
use crate::session::browser::BrowserStream;
use crate::session::compositor::CompositorConfig;
use crate::session::stream::StartSignal;
use crate::session::stream::audio::AudioStreamConfig;
use crate::session::stream::audio::AudioStreamContext;
use crate::session::stream::audio::{AudioChannels, AudioConfig};
use crate::session::stream::control::ControlStreamConfig;
use crate::session::stream::video::VideoStreamConfig;
use crate::session::stream::video::VideoStreamContext;
use crate::session::stream::video::{StatsSender, StreamEvent, StreamInfo};
use crate::session::stream::video::{VideoChromaSampling, VideoDynamicRange, VideoFormat};

#[cfg(test)]
mod tests;

const SESSION_SHUTDOWN_TIMEOUT_SECS: u64 = 10;

type Launch = Pin<Box<dyn Future<Output = Result<LaunchedSession, ()>> + Send>>;

/// Where a session is in its lifecycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionPhase {
	/// Created; the compositor and application are not started yet, or are starting.
	Initialized,
	/// The compositor and application run; the client has not started the streams yet.
	Launched,
	/// The streams run.
	Active,
}

/// A snapshot of the current session.
#[derive(Clone, Debug)]
pub struct SessionStatus {
	pub phase: SessionPhase,

	/// The session's application and the parameters the client asked for.
	pub context: SessionContext,

	/// Certificate fingerprint of the client that launched the session, if known.
	pub client: Option<String>,

	/// When the session was initialized.
	pub started: SystemTime,

	/// The video stream as negotiated with the client, once it runs.
	pub stream: Option<StreamInfo>,

	/// Whether a browser can attach to the session again: a browser streamed it and went away.
	pub browser_rejoin: bool,
}

/// The settings a session is created with. Changes apply to the next session.
#[derive(Clone, Debug)]
pub struct SessionSettings {
	pub compositor: CompositorConfig,
	pub video: VideoStreamConfig,
	pub audio: AudioStreamConfig,
	pub control: ControlStreamConfig,
	/// Time in seconds since last ping after which the stream closes.
	pub stream_timeout: u64,
	/// Whether to inhibit system sleep while a session is active.
	pub inhibit_sleep: bool,
	/// The application sandbox.
	pub sandbox: SandboxConfig,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionShutdownReason {
	/// Session manager is shutting down.
	ManagerShutdown,
	/// The session was stopped by the user.
	UserStopped,
	/// The application runs, but no client started the streams in time.
	NoClient,
	/// The application or the streams failed to start.
	StartFailed,
	/// The launched application exited.
	ApplicationStopped,
	/// Video packet handler stopped unexpectedly.
	VideoPacketHandlerStopped,
	/// Video encoder stopped unexpectedly.
	VideoEncoderStopped,
	/// Audio packet handler stopped unexpectedly.
	AudioPacketHandlerStopped,
	/// PulseAudio server stopped unexpectedly.
	PulseServerStopped,
	/// Audio encoder stopped unexpectedly.
	AudioEncoderStopped,
	/// Control stream stopped unexpectedly.
	ControlStreamStopped,
	/// Input handler stopped unexpectedly.
	InputHandlerStopped,
	/// Compositor stopped unexpectedly.
	CompositorStopped,
}

/// The manager's side of the task that stops a session (see [`supervise_session`]).
struct Supervisor {
	/// Asks the task to stop the session.
	stop_requested: Arc<Notify>,

	/// Closes when the session has stopped completely.
	stopped: watch::Receiver<()>,
}

impl Supervisor {
	fn has_stopped(&self) -> bool {
		self.stopped.has_changed().is_err()
	}

	/// Wait until the session has stopped completely.
	fn wait_stopped(&self) -> impl Future<Output = ()> + use<> {
		wait_closed(&self.stopped)
	}
}

fn wait_closed(channel: &watch::Receiver<()>) -> impl Future<Output = ()> + use<> {
	let mut channel = channel.clone();
	async move { while channel.changed().await.is_ok() {} }
}

struct SessionManagerInner {
	/// Configuration for the compositor.
	compositor_config: CompositorConfig,

	/// The Vulkan objects every session shares (see `crate::gpu`).
	gpu: GpuContext,

	/// Launches a session: `InitializedSession::launch`, except in tests.
	launch: Arc<dyn Fn(InitializedSession) -> Launch + Send + Sync>,

	/// Names the sessions' systemd unit and PulseAudio socket directory.
	session_name: String,

	/// Configuration for the video stream.
	video_config: VideoStreamConfig,

	/// Configuration for the audio stream.
	audio_config: AudioStreamConfig,

	/// Configuration for the control stream.
	control_config: ControlStreamConfig,

	/// Address to bind streams to.
	address: String,

	/// Time in seconds since last ping after which the stream closes.
	stream_timeout: u64,

	/// Whether to inhibit system sleep while a session is active.
	inhibit_sleep: bool,

	/// The application sandbox.
	sandbox: SandboxConfig,

	/// The currently active session, if any.
	session: Option<SessionState>,

	/// Shutdown manager for the active session, used to trigger session shutdown upon request.
	stop: ShutdownManager<SessionShutdownReason>,

	/// Sender for session keys, used to publish updated keys to the running video, audio, and
	/// control streams when RTSP PLAY activates a resume.
	keys_tx: Option<SessionKeysSender>,

	/// Stream contexts received via RTSP ANNOUNCE, consumed by `start_session`.
	video_stream_context: Option<VideoStreamContext>,
	audio_stream_context: Option<AudioStreamContext>,

	/// Broadcast sender for per-frame encoding statistics.
	stats_tx: StatsSender,

	/// Stops the current session, or still stops the last one: that can take seconds.
	supervisor: Option<Supervisor>,

	/// When the session stops unless its client has taken the next step by then. A session that
	/// launches has none, nor has an active one: the control stream watches over that.
	play_deadline: watch::Sender<Option<Instant>>,

	/// Starts the video pipeline (used by bench / external callers).
	video_start: Option<StartSignal>,

	/// Starts the audio pipeline (used by bench / external callers).
	audio_start: Option<StartSignal>,

	/// Certificate fingerprint of the client that launched the current session, if known.
	session_client: Option<String>,

	/// When the current session was initialized.
	session_started: Option<SystemTime>,

	/// Shutdown manager for the entire application.
	shutdown: ShutdownManager<ShutdownReason>,

	/// Trigger token for the session manager's own shutdown trigger.
	///
	/// Used to trigger an application shutdown if the session manager stops unexpectedly.
	_trigger_token: async_shutdown::TriggerShutdownToken<ShutdownReason>,

	/// Delay token for the session manager's own shutdown trigger.
	///
	/// Used to delay shutdown until the session manager has cleaned up.
	_delay_token: async_shutdown::DelayShutdownToken<ShutdownReason>,
}

impl SessionManagerInner {
	/// Forget the session. Drop what this returns without the manager's lock: that stops the
	/// application, which can take seconds.
	#[must_use]
	fn take_session(&mut self) -> Option<SessionState> {
		self.play_deadline.send_replace(None);
		self.keys_tx = None;
		self.video_stream_context = None;
		self.audio_stream_context = None;
		self.video_start = None;
		self.audio_start = None;
		self.session_client = None;
		self.session_started = None;
		self.session.take()
	}

	/// Give the client the stream timeout, from now, for its next step.
	fn wait_for_client(&mut self) {
		let deadline = Instant::now().checked_add(Duration::from_secs(self.stream_timeout));
		self.play_deadline.send_replace(deadline);
	}
}

impl Drop for SessionManagerInner {
	fn drop(&mut self) {
		if self.session.is_some() {
			tracing::debug!("Stopping active session before shutdown.");
			let _ = self.stop.trigger_shutdown(SessionShutdownReason::ManagerShutdown);
			// Wait until shutdown completed.
			if let Ok(handle) = tokio::runtime::Handle::try_current() {
				handle.block_on(self.stop.wait_shutdown_complete());
			}
		}
	}
}

#[derive(Clone)]
pub struct SessionManager {
	inner: Arc<Mutex<SessionManagerInner>>,
	stats_tx: StatsSender,
}

impl SessionManager {
	/// `session_name` names the application's transient systemd unit
	/// (`<session_name>-session.service`) and the PulseAudio socket directory
	/// (`$XDG_RUNTIME_DIR/<session_name>/pulse`). The server uses `"moonshine"`.
	/// Another session manager in the same user session, such as
	/// `moonshine-bench`, needs a name of its own: starting a session stops a
	/// leftover unit of the same name and replaces the socket, which would end
	/// the server's session.
	#[allow(clippy::too_many_arguments)]
	pub fn new(
		compositor_config: CompositorConfig,
		video_config: VideoStreamConfig,
		audio_config: AudioStreamConfig,
		control_config: ControlStreamConfig,
		address: String,
		stream_timeout: u64,
		inhibit_sleep: bool,
		sandbox: SandboxConfig,
		session_name: &str,
		gpu: GpuContext,
		shutdown: ShutdownManager<ShutdownReason>,
	) -> Result<Self, ()> {
		let trigger_token = shutdown.trigger_shutdown_token(ShutdownReason::SessionManagerShutdown);
		let delay_token = shutdown.delay_shutdown_token().map_err(|e| {
			tracing::error!("Failed to create delay shutdown token: {e:?}");
		})?;

		let inner = SessionManagerInner {
			compositor_config,
			gpu,
			launch: Arc::new(|session| Box::pin(session.launch())),
			session_name: session_name.to_string(),
			video_config,
			audio_config,
			control_config,
			address,
			stream_timeout,
			inhibit_sleep,
			sandbox,
			session: None,
			stop: ShutdownManager::new(),
			keys_tx: None,
			video_stream_context: None,
			audio_stream_context: None,
			stats_tx: StatsSender::new(256),
			supervisor: None,
			play_deadline: watch::Sender::new(None),
			video_start: None,
			audio_start: None,
			session_client: None,
			session_started: None,
			shutdown: shutdown.clone(),
			_trigger_token: trigger_token,
			_delay_token: delay_token,
		};

		let stats_tx = inner.stats_tx.clone();
		let inner = Arc::new(Mutex::new(inner));

		Ok(Self { inner, stats_tx })
	}

	/// Returns a receiver for video statistics: each stream's start with its parameters, every
	/// frame's timings, and the stream's end.
	///
	/// Call **before** `initialize_session()` to receive stats from the start.
	/// Multiple receivers can be created — each receives a copy of every message.
	pub fn bench_stats_receiver(&self) -> tokio::sync::broadcast::Receiver<StreamEvent> {
		self.stats_tx.subscribe()
	}

	/// Returns the video stream in progress, if any, and a receiver for every event after it.
	///
	/// Joining partway through a stream, the stream's start comes from the first and everything
	/// after it from the second, with nothing missed or repeated.
	pub fn join_stats(&self) -> (Option<StreamInfo>, broadcast::Receiver<StreamEvent>) {
		self.stats_tx.join()
	}

	/// Trigger the video and audio pipelines to start encoding.
	///
	/// In the normal flow, this is triggered by the control stream when the
	/// client sends `StartB`. Call this from external callers (e.g. bench binary)
	/// that have no Moonlight client. Must be called after `start_session()`.
	pub async fn trigger_streams_start(&self) {
		let inner = self.inner.lock().await;
		for start in [&inner.video_start, &inner.audio_start].into_iter().flatten() {
			start.trigger();
		}
	}

	/// Set the video and audio stream contexts after receiving RTSP ANNOUNCE.
	pub async fn set_stream_context(
		&self,
		mut video_stream_context: VideoStreamContext,
		audio_stream_context: AudioStreamContext,
	) -> Result<(), ()> {
		let mut guard = self.inner.lock().await;
		match guard.session.as_mut() {
			Some(SessionState::Launched(launched)) => {
				tracing::debug!("Stream contexts received via RTSP ANNOUNCE.");
				// The compositor renders at the size of `/launch`. A client that resumes the
				// session can ask for another one, which the encoder must not expect.
				(video_stream_context.width, video_stream_context.height) = launched.context().resolution;
				guard.video_stream_context = Some(video_stream_context);
				guard.audio_stream_context = Some(audio_stream_context);
				Ok(())
			},
			Some(SessionState::Initialized(_) | SessionState::Launching(_)) => {
				tracing::warn!("SetStreamContext rejected: session not yet launched");
				Err(())
			},
			Some(SessionState::Active(active)) => {
				// Client is resuming an already-running session (reconnect). The video,
				// audio, and control streams keep running and re-learn the client's
				// address from its PINGs. PLAY applies the keys received via `/resume`,
				// so accept the re-ANNOUNCE without storing new contexts (only the bitrate,
				// which can change) unless the client asks for a stream that differs from
				// the running one.
				match active.resume.announce(&video_stream_context, &audio_stream_context) {
					Ok(()) => {
						active.set_client_bitrate(video_stream_context.bitrate);
						tracing::info!("Resuming active session: accepting RTSP ANNOUNCE from reconnecting client.");
						Ok(())
					},
					Err(ResumeAnnounceError::NoStagedResume) => {
						tracing::warn!("SetStreamContext rejected: no staged resume for active session");
						Err(())
					},
					Err(ResumeAnnounceError::Mismatch(mismatch)) => {
						tracing::warn!(
							"A client cannot resume the session: the running stream differs from what it asks for: {mismatch}. Stop the session first."
						);
						Err(())
					},
				}
			},
			None => {
				tracing::warn!("SetStreamContext rejected: no active session");
				Err(())
			},
		}
	}

	/// A snapshot of the current session, if there is one.
	pub async fn status(&self) -> Option<SessionStatus> {
		let guard = self.inner.lock().await;
		let session = guard.session.as_ref()?;
		let phase = match session {
			SessionState::Initialized(_) | SessionState::Launching(_) => SessionPhase::Initialized,
			SessionState::Launched(_) => SessionPhase::Launched,
			SessionState::Active(_) => SessionPhase::Active,
		};
		Some(SessionStatus {
			phase,
			context: session.context().clone(),
			client: guard.session_client.clone(),
			started: guard.session_started.unwrap_or_else(SystemTime::now),
			stream: self.stats_tx.join().0,
			browser_rejoin: matches!(session, SessionState::Active(active) if active.browser_can_rejoin()),
		})
	}

	/// Record which client launched the current session.
	pub(crate) async fn set_session_client(&self, fingerprint: Option<String>) {
		let mut guard = self.inner.lock().await;
		if guard.session.is_some() {
			guard.session_client = fingerprint;
		}
	}

	/// Replace the settings that sessions are created with. A running session keeps its settings.
	pub async fn update_settings(&self, settings: SessionSettings) {
		let mut guard = self.inner.lock().await;
		guard.compositor_config = settings.compositor;
		guard.video_config = settings.video;
		guard.audio_config = settings.audio;
		guard.control_config = settings.control;
		guard.stream_timeout = settings.stream_timeout;
		guard.inhibit_sleep = settings.inhibit_sleep;
		guard.sandbox = settings.sandbox;
	}

	/// Get the current session context if there is an active session; otherwise return `None`.
	pub async fn get_session_context(&self) -> Result<Option<SessionContext>, ()> {
		let guard = self.inner.lock().await;
		Ok(guard.session.as_ref().map(|s| s.context().clone()))
	}

	/// Lock the manager for a new session, once the last one has stopped completely.
	async fn lock_when_stopped(&self) -> MutexGuard<'_, SessionManagerInner> {
		loop {
			let guard = self.inner.lock().await;
			let stopping = guard.supervisor.as_ref().filter(|supervisor| !supervisor.has_stopped());
			match stopping {
				Some(supervisor) if guard.keys_tx.is_none() => {
					let stopped = supervisor.wait_stopped();
					drop(guard);
					stopped.await;
				},
				_ => return guard,
			}
		}
	}

	/// Initialize a new session with the provided context. Waits while the last one still stops.
	///
	/// The session is not launched until `launch_session` is called.
	pub async fn initialize_session(&self, mut context: SessionContext) -> Result<(), ()> {
		let mut guard = self.lock_when_stopped().await;

		if guard.session.is_some() || guard.keys_tx.is_some() {
			tracing::warn!("Session already initialized, rejecting InitializeSession command.");
			return Err(());
		}

		// Extract the raw keys from context and create the watch channel.
		let session_keys = match context.keys {
			SessionKeys::Keys(data) => data,
			SessionKeys::Rx(_) => {
				tracing::error!("Session keys already initialized as a watch receiver");
				return Err(());
			},
		};
		let (tx, rx) = watch::channel(session_keys);
		context.keys = SessionKeys::Rx(rx);

		let compositor_config = guard.compositor_config.clone();
		let gpu = guard.gpu.clone();
		let session_name = guard.session_name.clone();
		let video_config = guard.video_config.clone();
		let audio_config = guard.audio_config.clone();
		let control_config = guard.control_config.clone();
		let address = guard.address.clone();
		let stop = ShutdownManager::new();
		let stats_tx = guard.stats_tx.clone();
		let sandbox = guard.sandbox.clone();
		let session = InitializedSession::new(
			compositor_config,
			video_config,
			audio_config,
			control_config,
			address,
			context,
			session_name,
			gpu,
			stop.clone(),
			stats_tx,
			sandbox,
		)
		.await?;
		guard.stop = stop;
		guard.session = Some(SessionState::Initialized(session));
		guard.session_started = Some(SystemTime::now());
		guard.wait_for_client();

		spawn_session_supervisor(&self.inner, &mut guard);
		tracing::info!("Session initialized successfully, waiting to be launched.");

		// Set the keys sender here so that it is not set if session initialization failed.
		guard.keys_tx = Some(tx);
		Ok(())
	}

	/// Launch the session by starting the compositor and application, but don't start streams until RTSP ANNOUNCE is received.
	///
	/// When this returns an error, the session has stopped completely.
	pub async fn launch_session(&self) -> Result<(), ()> {
		let mut guard = self.inner.lock().await;
		let session = match guard.session.take() {
			Some(SessionState::Initialized(session)) => session,
			other => {
				tracing::warn!("LaunchSession rejected: no session that waits to be launched");
				guard.session = other;
				return Err(());
			},
		};
		let (ended_tx, ended) = watch::channel(());
		guard.session = Some(SessionState::Launching(LaunchingSession {
			context: session.context().clone(),
			ended,
		}));
		guard.play_deadline.send_replace(None);
		let launch = (guard.launch)(session);
		let stop = guard.stop.clone();
		let stopped = guard.supervisor.as_ref().map(Supervisor::wait_stopped);
		drop(guard);

		// In a task of its own, so that it also ends properly when the client that waits for it
		// goes away.
		let manager = self.clone();
		let launching = tokio::spawn({
			let stop = stop.clone();
			async move { manager.run_launch(launch, stop, ended_tx).await }
		});
		if let Ok(Ok(())) = launching.await {
			return Ok(());
		}
		let _ = stop.trigger_shutdown(SessionShutdownReason::StartFailed);
		if let Some(stopped) = stopped {
			stopped.await;
		}
		Err(())
	}

	/// Run a launch until it ends, takes too long, or the session has to stop.
	async fn run_launch(
		&self,
		mut launch: Launch,
		stop: ShutdownManager<SessionShutdownReason>,
		_ended: watch::Sender<()>,
	) -> Result<(), ()> {
		tracing::info!("Launching session (starting compositor and app).");
		let launched = tokio::select! {
			launched = &mut launch => launched,
			_ = stop.wait_shutdown_triggered() => Err(()),
			() = tokio::time::sleep(Duration::from_secs(APP_LAUNCH_TIMEOUT_SECS)) => {
				tracing::error!("The application did not launch in {APP_LAUNCH_TIMEOUT_SECS} seconds.");
				Err(())
			},
		};

		let mut guard = self.inner.lock().await;
		let wanted = matches!(guard.session, Some(SessionState::Launching(_))) && !stop.is_shutdown_triggered();
		match launched {
			Ok(launched) if wanted => {
				guard.session = Some(SessionState::Launched(launched));
				guard.wait_for_client();
				tracing::info!("Session launched successfully, waiting for RTSP ANNOUNCE.");
				Ok(())
			},
			launched => {
				drop(guard);
				tracing::warn!("The session did not launch.");
				drop_in_background((launch, launched)).await;
				let _ = stop.trigger_shutdown(SessionShutdownReason::StartFailed);
				Err(())
			},
		}
	}

	/// Start the video and audio streams.
	///
	/// Returns `Ok(())` only after all three streams (video, audio, control) are
	/// successfully constructed. Returns `Err(())` if any stream fails to initialize.
	pub async fn start_session(&self) -> Result<(), ()> {
		let mut guard = self.inner.lock().await;
		if guard.stop.is_shutdown_triggered() {
			tracing::warn!("StartSession rejected: session is shutting down");
			return Err(());
		}
		let launched = match guard.session.take() {
			Some(SessionState::Launched(launched)) => launched,
			Some(session @ (SessionState::Initialized(_) | SessionState::Launching(_))) => {
				guard.session = Some(session);
				guard.session_started = Some(SystemTime::now());
				tracing::warn!("StartSession rejected: session not yet launched");
				return Err(());
			},
			Some(SessionState::Active(mut active)) => {
				let result = if let Some(keys_tx) = guard.keys_tx.as_ref() {
					if let Some(keys) = active.resume.take_announced() {
						keys_tx.send_replace(keys);
						// A Moonlight client takes the session over from a browser.
						active.attach_gamestream();
						// The reconnecting client is a fresh Moonlight session that expects
						// frame numbers to start at 1, so reset the video frame counters and
						// force an IDR; otherwise it sees the running counter as a huge frame
						// gap and reports a poor connection. The reset fires on the client's
						// first video PING, once its new address is known.
						active.reset_video_stream();
						tracing::info!(
							"Resuming active session: applying resume keys and resetting video frame counter."
						);
						Ok(())
					} else {
						tracing::warn!("StartSession rejected: no announced resume for active session");
						Err(())
					}
				} else {
					tracing::warn!("Active streaming session has no key sender; rejecting PLAY.");
					Err(())
				};
				guard.session = Some(SessionState::Active(active));
				return result;
			},
			None => {
				tracing::warn!("StartSession rejected: no active session");
				return Err(());
			},
		};
		let (Some(video_stream_context), Some(audio_stream_context)) =
			(guard.video_stream_context.take(), guard.audio_stream_context.take())
		else {
			tracing::error!("StartSession rejected: no stream contexts, PLAY came before ANNOUNCE");
			guard.session = Some(SessionState::Launched(launched));
			return Err(());
		};

		tracing::info!("Starting session streams.");
		guard.play_deadline.send_replace(None);
		let stop = guard.stop.clone();
		let video_config = guard.video_config.clone();
		let stream_timeout = guard.stream_timeout;
		match launched
			.start(
				video_config,
				stream_timeout,
				video_stream_context,
				audio_stream_context,
				stop,
				guard.inhibit_sleep,
			)
			.await
		{
			Ok((active, video_start, audio_start)) => {
				guard.session = Some(SessionState::Active(active));
				guard.video_start = Some(video_start);
				guard.audio_start = Some(audio_start);
				Ok(())
			},
			Err(()) => {
				tracing::error!("Failed to start session streams.");
				let _ = guard.stop.trigger_shutdown(SessionShutdownReason::StartFailed);
				Err(())
			},
		}
	}

	/// Stop the session, and wait until it has stopped completely.
	pub async fn stop_session(&self) -> Result<(), ()> {
		let (stop, stopped) = {
			let guard = self.inner.lock().await;
			let Some(supervisor) = guard.supervisor.as_ref().filter(|supervisor| !supervisor.has_stopped()) else {
				return Ok(());
			};
			supervisor.stop_requested.notify_one();
			(guard.stop.clone(), supervisor.wait_stopped())
		};
		stopped.await;
		if stop.is_shutdown_completed() { Ok(()) } else { Err(()) }
	}

	/// Stream to a browser: start a new session, or attach again to the session of a browser that
	/// went away. Any other session has to stop first.
	pub async fn stream_to_browser(&self, request: BrowserStreamRequest) -> Result<BrowserStream, String> {
		let joining = {
			let guard = self.inner.lock().await;
			match &guard.session {
				None => false,
				Some(SessionState::Active(active)) if active.browser_can_rejoin() => true,
				Some(SessionState::Active(_)) => {
					return Err("Another device streams now. Stop that stream first.".to_string());
				},
				Some(_) => return Err("A client is starting a session. Try again in a moment.".to_string()),
			}
		};

		if !joining {
			self.start_browser_session(&request).await?;
		}

		let mut guard = self.inner.lock().await;
		let stop = guard.stop.clone();
		match guard.session.as_mut() {
			Some(SessionState::Active(active)) => {
				active.attach_browser(&request.codecs, &request.codecs_10bit, request.bitrate, stop)
			},
			_ => Err("The session stopped before the browser could attach.".to_string()),
		}
	}

	/// Start a session for a browser, through all of a Moonlight client's steps.
	async fn start_browser_session(&self, request: &BrowserStreamRequest) -> Result<(), String> {
		let failed = "The session failed to start. The log of Moonshine says why.".to_string();
		let codecs = if request.hdr {
			&request.codecs_10bit
		} else {
			&request.codecs
		};
		let video_format = *codecs
			.first()
			.ok_or_else(|| "The browser can decode none of the codecs of this computer.".to_string())?;

		// The browser's connection is encrypted already, so these keys only fill the context.
		let mut key = vec![0u8; 16];
		let mut key_id = [0u8; 8];
		rsa::rand_core::RngCore::fill_bytes(&mut rsa::rand_core::OsRng, &mut key);
		rsa::rand_core::RngCore::fill_bytes(&mut rsa::rand_core::OsRng, &mut key_id);

		self.initialize_session(SessionContext {
			application: request.application.clone(),
			application_id: request.application_id,
			resolution: (request.width, request.height),
			refresh_rate: request.fps,
			keys: SessionKeys::new(key, i64::from_le_bytes(key_id) & 0x7fff_ffff),
			audio_channels: request.audio_channels,
			audio_channel_mask: channel_mask(request.audio_channels),
			hdr: request.hdr,
		})
		.await
		.map_err(|()| failed.clone())?;

		if self.launch_session().await.is_err() {
			return Err("The application failed to start. The log of Moonshine says why.".to_string());
		}

		let video = VideoStreamContext {
			width: request.width,
			height: request.height,
			fps: request.fps,
			// Moonlight's default, for a Moonlight client that takes the session over.
			packet_size: 1392,
			bitrate: request.bitrate,
			minimum_fec_packets: 2,
			qos: false,
			video_format,
			dynamic_range: if request.hdr {
				VideoDynamicRange::Hdr
			} else {
				VideoDynamicRange::Sdr
			},
			chroma_sampling_type: if request.yuv444 && video_format == VideoFormat::PyroWave {
				VideoChromaSampling::Yuv444
			} else {
				VideoChromaSampling::Yuv420
			},
			// The browser recovers from a lost frame with reference frame invalidation. It sees a
			// loss later than Moonlight does (it waits for late datagrams), so it gets the most.
			max_reference_frames: crate::rtsp::MAX_REFERENCES,
			full_range: false,
			encrypt_video: false,
		};
		let audio = AudioStreamContext {
			packet_duration_ms: 10,
			qos: false,
			// High-quality surround packets do not fit in one datagram on every path (Tailscale's
			// MTU is 1280), so surround uses the normal quality.
			audio_config: AudioConfig::from_channels(
				request.audio_channels,
				channel_mask(request.audio_channels),
				request.audio_channels == AudioChannels::Stereo,
			),
			// A browser gets plain Opus either way; a Moonlight client that takes over asks for
			// encrypted audio (Moonlight does on a LAN), and the running encoder must match.
			encrypt_audio: true,
		};
		if self.set_stream_context(video, audio).await.is_err() || self.start_session().await.is_err() {
			let _ = self.stop_session().await;
			return Err(failed);
		}
		Ok(())
	}

	/// Lock the manager, once a launch in progress has ended.
	async fn lock_when_launched(&self) -> MutexGuard<'_, SessionManagerInner> {
		loop {
			let guard = self.inner.lock().await;
			match &guard.session {
				Some(SessionState::Launching(launching)) if !guard.stop.is_shutdown_triggered() => {
					let ended = wait_closed(&launching.ended);
					drop(guard);
					ended.await;
				},
				_ => return guard,
			}
		}
	}

	/// Store keys from `/resume` until RTSP PLAY activates them.
	/// The running client keeps its keys until then because ANNOUNCE can reject the new client.
	/// Waits for a launch in progress.
	pub(crate) async fn stage_resume_keys(&self, keys: SessionKeyData) -> Result<(), ()> {
		let mut guard = self.lock_when_launched().await;
		let inner = &mut *guard;

		if inner.stop.is_shutdown_triggered() {
			tracing::warn!("Session is shutting down; rejecting resume.");
			return Err(());
		}

		let Some(keys_tx) = &inner.keys_tx else {
			tracing::warn!("No session to resume.");
			return Err(());
		};

		match inner.session.as_mut() {
			Some(SessionState::Active(active)) => active.resume.stage(keys),
			Some(SessionState::Launched(_)) => {
				// The client that launched the session went away before it started the streams, so
				// no stream uses the keys yet.
				keys_tx.send_replace(keys);
				inner.wait_for_client();
			},
			_ => {
				tracing::warn!("The session is not launched yet; rejecting resume.");
				return Err(());
			},
		}
		Ok(())
	}
}

/// Spawn the task that stops the session, whatever the reason.
fn spawn_session_supervisor(inner: &Arc<Mutex<SessionManagerInner>>, guard: &mut SessionManagerInner) {
	let stop_requested = Arc::new(Notify::new());
	let (stopped_tx, stopped) = watch::channel(());
	let supervise = supervise_session(
		inner.clone(),
		guard.stop.clone(),
		guard.shutdown.clone(),
		stop_requested.clone(),
		guard.play_deadline.subscribe(),
	);
	// Hold the application's shutdown open until the session has fully stopped:
	// the process exits once it completes, and exiting while the session's
	// threads are still tearing down (the encoder's Vulkan device, the
	// compositor's GL renderer) crashes in NVIDIA's exit handlers.
	let delay = guard
		.shutdown
		.delay_shutdown_token()
		.inspect_err(|e| tracing::warn!("Failed to delay shutdown for the session: {e:?}"))
		.ok();
	tokio::spawn(async move {
		supervise.await;
		drop(stopped_tx);
		drop(delay);
	});
	guard.supervisor = Some(Supervisor {
		stop_requested,
		stopped,
	});
}

/// Wait until the session has to stop, then stop it. The manager's lock is free while it stops.
async fn supervise_session(
	inner: Arc<Mutex<SessionManagerInner>>,
	stop: ShutdownManager<SessionShutdownReason>,
	shutdown: ShutdownManager<ShutdownReason>,
	stop_requested: Arc<Notify>,
	play_deadline: watch::Receiver<Option<Instant>>,
) {
	let mut requested = false;
	tokio::select! {
		reason = stop.wait_shutdown_triggered() => {
			tracing::warn!("Session stopped unexpectedly (reason: {reason:?}), waiting for new session.");
		},
		() = stop_requested.notified() => {
			tracing::info!("Session shutdown requested by user.");
			requested = true;
		},
		_ = shutdown.wait_shutdown_triggered() => {
			tracing::debug!("Global shutdown triggered, stopping active session.");
			let _ = stop.trigger_shutdown(SessionShutdownReason::ManagerShutdown);
		},
		() = stop_without_client(&inner, &stop, play_deadline) => {
			tracing::warn!("No client started the streams in time, stopping the session.");
		},
	}

	// First drop the session, so that the application exits as soon as possible: when the user
	// stops the session, before the compositor and the streams do.
	let session = inner.lock().await.take_session();
	let launch_ended = match &session {
		Some(SessionState::Launching(launching)) => Some(wait_closed(&launching.ended)),
		_ => None,
	};
	drop_in_background(session).await;
	if requested {
		let _ = stop.trigger_shutdown(SessionShutdownReason::UserStopped);
	}
	// The launch drops its application only now, which takes time that the timeout below does not
	// allow for.
	if let Some(launch_ended) = launch_ended {
		launch_ended.await;
	}

	let timeout = Duration::from_secs(SESSION_SHUTDOWN_TIMEOUT_SECS);
	if tokio::time::timeout(timeout, stop.wait_shutdown_complete())
		.await
		.is_ok()
	{
		tracing::info!("Session stopped, waiting for new session.");
		return;
	}
	tracing::error!("Session shutdown timed out after {SESSION_SHUTDOWN_TIMEOUT_SECS}s.");
	if requested {
		// Leave no orphaned tasks and resources behind.
		tracing::error!("Triggering application shutdown.");
		let _ = shutdown.trigger_shutdown(ShutdownReason::SessionManagerShutdown);
	}
}

/// Drop a value that owns an application. That waits for the application to exit, which would hold
/// up the other tasks of a runtime thread.
async fn drop_in_background(value: impl Send + 'static) {
	let _ = tokio::task::spawn_blocking(move || drop(value)).await;
}

/// Trigger `stop` when the session's play deadline passes.
async fn stop_without_client(
	inner: &Mutex<SessionManagerInner>,
	stop: &ShutdownManager<SessionShutdownReason>,
	mut play_deadline: watch::Receiver<Option<Instant>>,
) {
	loop {
		let deadline = *play_deadline.borrow_and_update();
		tokio::select! {
			Ok(()) = play_deadline.changed() => {},
			() = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
				// PLAY or a resume can have come first. Both change the deadline under the lock.
				let guard = inner.lock().await;
				if *guard.play_deadline.borrow() == deadline {
					let _ = stop.trigger_shutdown(SessionShutdownReason::NoClient);
					return;
				}
			},
		}
	}
}

/// A browser's request to stream.
/// The WAVE channel mask of a layout, as Moonlight sends it.
fn channel_mask(channels: AudioChannels) -> u32 {
	match channels {
		AudioChannels::Stereo => 0x3,
		AudioChannels::Surround51 => 0x3f,
		AudioChannels::Surround71 => 0x63f,
	}
}

pub struct BrowserStreamRequest {
	pub application: crate::session::application::ApplicationConfig,
	/// The application's ID, as Moonlight knows it.
	pub application_id: i32,
	pub width: u32,
	pub height: u32,
	pub fps: u32,
	/// Video bitrate in bits per second.
	pub bitrate: usize,
	/// The codecs that both the browser and this computer support, best first.
	pub codecs: Vec<VideoFormat>,
	/// The same, in 10 bits (for HDR).
	pub codecs_10bit: Vec<VideoFormat>,
	/// Whether a new session streams HDR.
	pub hdr: bool,
	/// Whether a new PyroWave session keeps full chroma (4:4:4). The other codecs stream 4:2:0.
	pub yuv444: bool,
	/// The audio channels for a new session.
	pub audio_channels: crate::session::stream::audio::AudioChannels,
}
