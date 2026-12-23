use std::sync::Once;

use tempfile::TempDir;

use super::*;
use crate::session::application::{Application, ApplicationConfig};
use crate::session::compositor::KeyboardConfig;

/// A session manager on free ports whose sessions run `launch`, without a GPU or a sandbox.
/// The sessions keep their sockets in the folder, which has to outlive them.
fn manager(launch: impl Fn(InitializedSession) -> Launch + Send + Sync + 'static) -> (SessionManager, TempDir) {
	need_runtime_dir();
	let folder = tempfile::tempdir().unwrap();
	let compositor = CompositorConfig {
		keyboard: KeyboardConfig {
			layout: "us".to_string(),
			..Default::default()
		},
		..Default::default()
	};
	let video = VideoStreamConfig {
		port: 0,
		..Default::default()
	};
	let audio = AudioStreamConfig {
		port: 0,
		microphone: false,
	};
	let control = ControlStreamConfig {
		port: 0,
		..Default::default()
	};
	let manager = SessionManager::new(
		compositor,
		video,
		audio,
		control,
		"127.0.0.1".to_string(),
		60,
		false,
		SandboxConfig::default(),
		// An absolute path, so nothing lands in the real runtime folder.
		folder.path().to_str().unwrap(),
		GpuContext::new(),
		ShutdownManager::new(),
	)
	.unwrap();
	manager.inner.try_lock().unwrap().launch = Arc::new(launch);
	(manager, folder)
}

/// A build sandbox has no `XDG_RUNTIME_DIR`, and the audio stream needs one.
fn need_runtime_dir() {
	static SET: Once = Once::new();
	SET.call_once(|| {
		if dirs::runtime_dir().is_none() {
			// SAFETY: Rust's own readers of the environment take the same lock.
			unsafe { std::env::set_var("XDG_RUNTIME_DIR", std::env::temp_dir()) };
		}
	});
}

fn launches_at_once(session: InitializedSession) -> Launch {
	Box::pin(std::future::ready(Ok(
		session.launch_for_tests(Application::for_tests(()))
	)))
}

fn game(id: i32) -> SessionContext {
	SessionContext {
		application: ApplicationConfig::default(),
		application_id: id,
		resolution: (1920, 1080),
		refresh_rate: 60,
		keys: SessionKeys::Keys(keys(id.into())),
		audio_channels: AudioChannels::Stereo,
		audio_channel_mask: 0x3,
		hdr: false,
	}
}

fn keys(id: i64) -> SessionKeyData {
	SessionKeyData {
		remote_input_key: vec![0x42; 16],
		remote_input_key_id: id,
	}
}

/// What a client asks for with RTSP ANNOUNCE.
fn stream(video_format: VideoFormat) -> (VideoStreamContext, AudioStreamContext) {
	let video = VideoStreamContext {
		width: 1920,
		height: 1080,
		fps: 60,
		packet_size: 1392,
		bitrate: 20_000_000,
		minimum_fec_packets: 2,
		qos: false,
		video_format,
		dynamic_range: VideoDynamicRange::Sdr,
		chroma_sampling_type: VideoChromaSampling::Yuv420,
		max_reference_frames: 1,
		full_range: false,
		encrypt_video: true,
	};
	let audio = AudioStreamContext {
		packet_duration_ms: 5,
		qos: false,
		audio_config: AudioConfig::default(),
		encrypt_audio: true,
	};
	(video, audio)
}

async fn announce(manager: &SessionManager, video_format: VideoFormat) -> Result<(), ()> {
	let (video, audio) = stream(video_format);
	manager.set_stream_context(video, audio).await
}

async fn phase(manager: &SessionManager) -> Option<SessionPhase> {
	manager.status().await.map(|status| status.phase)
}

async fn launch(manager: &SessionManager, id: i32) {
	manager.initialize_session(game(id)).await.unwrap();
	manager.launch_session().await.unwrap();
}

async fn launch_and_play(manager: &SessionManager, id: i32) {
	launch(manager, id).await;
	announce(manager, VideoFormat::H264).await.unwrap();
	manager.start_session().await.unwrap();
}

#[tokio::test]
async fn a_session_goes_from_launch_to_stream_to_stop() {
	let (manager, _folder) = manager(launches_at_once);

	launch(&manager, 1).await;
	assert_eq!(phase(&manager).await, Some(SessionPhase::Launched));

	announce(&manager, VideoFormat::H264).await.unwrap();
	manager.start_session().await.unwrap();
	assert_eq!(phase(&manager).await, Some(SessionPhase::Active));

	manager.stop_session().await.unwrap();
	assert_eq!(phase(&manager).await, None);
}

/// The keys that the running streams use.
async fn stream_keys(manager: &SessionManager) -> i64 {
	let context = manager.get_session_context().await.unwrap().unwrap();
	context.keys.clone_rx().unwrap().borrow().remote_input_key_id
}

#[tokio::test]
async fn a_reconnecting_client_gets_its_keys_on_play() {
	let (manager, _folder) = manager(launches_at_once);
	launch_and_play(&manager, 1).await;

	// Twice: a client can lose its connection again.
	for id in [2, 3] {
		manager.stage_resume_keys(keys(id)).await.unwrap();
		announce(&manager, VideoFormat::H264).await.unwrap();
		assert_eq!(stream_keys(&manager).await, id - 1);

		manager.start_session().await.unwrap();
		assert_eq!(stream_keys(&manager).await, id);
	}

	manager.stop_session().await.unwrap();
}

#[tokio::test]
async fn a_rejected_resume_leaves_the_running_client_alone() {
	let (manager, _folder) = manager(launches_at_once);
	launch_and_play(&manager, 1).await;

	manager.stage_resume_keys(keys(2)).await.unwrap();
	assert_eq!(announce(&manager, VideoFormat::Av1).await, Err(()));
	assert_eq!(manager.start_session().await, Err(()));

	assert_eq!(stream_keys(&manager).await, 1);
	assert_eq!(phase(&manager).await, Some(SessionPhase::Active));
	manager.stop_session().await.unwrap();
}

const SOON: Duration = Duration::from_millis(300);

/// Let the session's time to start the streams run out soon.
async fn expect_play_soon(manager: &SessionManager) {
	let guard = manager.inner.lock().await;
	guard.play_deadline.send_replace(Some(Instant::now() + SOON));
}

async fn wait_until_stopped(manager: &SessionManager) {
	let stopped = async {
		while phase(manager).await.is_some() {
			tokio::time::sleep(Duration::from_millis(5)).await;
		}
	};
	tokio::time::timeout(Duration::from_secs(10), stopped)
		.await
		.expect("the session should have stopped");
}

#[tokio::test]
async fn a_launched_session_stops_when_no_client_starts_the_streams() {
	let (manager, _folder) = manager(launches_at_once);
	manager.inner.lock().await.stream_timeout = 0;

	launch(&manager, 1).await;
	wait_until_stopped(&manager).await;

	// The next game can start.
	manager.inner.lock().await.stream_timeout = 60;
	launch(&manager, 2).await;
	manager.stop_session().await.unwrap();
}

#[tokio::test]
async fn a_streaming_session_does_not_wait_for_play() {
	let (manager, _folder) = manager(launches_at_once);
	launch(&manager, 1).await;
	expect_play_soon(&manager).await;

	announce(&manager, VideoFormat::H264).await.unwrap();
	manager.start_session().await.unwrap();
	tokio::time::sleep(SOON * 2).await;

	assert_eq!(phase(&manager).await, Some(SessionPhase::Active));
	manager.stop_session().await.unwrap();
}

#[tokio::test]
async fn a_client_can_resume_a_session_that_never_streamed() {
	let (manager, _folder) = manager(launches_at_once);
	launch(&manager, 1).await;
	expect_play_soon(&manager).await;

	manager.stage_resume_keys(keys(2)).await.unwrap();
	tokio::time::sleep(SOON * 2).await;

	assert_eq!(phase(&manager).await, Some(SessionPhase::Launched));
	announce(&manager, VideoFormat::H264).await.unwrap();
	manager.start_session().await.unwrap();
	assert_eq!(stream_keys(&manager).await, 2);
	manager.stop_session().await.unwrap();
}

#[tokio::test]
async fn the_wait_for_play_does_not_reach_the_next_session() {
	let (manager, _folder) = manager(launches_at_once);
	launch(&manager, 1).await;
	expect_play_soon(&manager).await;
	manager.stop_session().await.unwrap();

	launch(&manager, 2).await;
	tokio::time::sleep(SOON * 2).await;

	assert_eq!(phase(&manager).await, Some(SessionPhase::Launched));
	manager.stop_session().await.unwrap();
}

#[tokio::test]
async fn play_before_announce_keeps_the_launched_session() {
	let (manager, _folder) = manager(launches_at_once);
	launch(&manager, 1).await;

	assert_eq!(manager.start_session().await, Err(()));

	assert_eq!(phase(&manager).await, Some(SessionPhase::Launched));
	announce(&manager, VideoFormat::H264).await.unwrap();
	manager.start_session().await.unwrap();
	manager.stop_session().await.unwrap();
}

#[tokio::test]
async fn the_streams_have_the_size_of_the_compositor() {
	let (manager, _folder) = manager(launches_at_once);
	launch(&manager, 1).await;

	let (mut video, audio) = stream(VideoFormat::H264);
	(video.width, video.height) = (3840, 2160);
	manager.set_stream_context(video, audio).await.unwrap();

	let guard = manager.inner.lock().await;
	let video = guard.video_stream_context.as_ref().unwrap();
	assert_eq!((video.width, video.height), (1920, 1080));
	drop(guard);
	manager.stop_session().await.unwrap();
}

/// An application that keeps running until the test lets it exit.
struct SlowToExit(std::sync::mpsc::Receiver<()>);

impl Drop for SlowToExit {
	fn drop(&mut self) {
		let _ = self.0.recv_timeout(Duration::from_secs(10));
	}
}

/// A manager whose first application exits when the test drops the sender.
fn manager_of_slow_application() -> (SessionManager, TempDir, std::sync::mpsc::Sender<()>) {
	let (exit, exits) = std::sync::mpsc::channel();
	let first = std::sync::Mutex::new(Some(SlowToExit(exits)));
	let (manager, folder) = manager(move |session| {
		let application = Application::for_tests(first.lock().unwrap().take());
		Box::pin(std::future::ready(Ok(session.launch_for_tests(application))))
	});
	(manager, folder, exit)
}

/// Fail instead of waiting for an application that the test holds.
async fn at_once<T>(future: impl Future<Output = T>) -> T {
	tokio::time::timeout(Duration::from_secs(2), future)
		.await
		.expect("this should not wait for the application")
}

fn spawn_stop(manager: &SessionManager) -> tokio::task::JoinHandle<Result<(), ()>> {
	let manager = manager.clone();
	tokio::spawn(async move { manager.stop_session().await })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_manager_answers_while_an_application_stops() {
	let (manager, _folder, exit) = manager_of_slow_application();
	launch_and_play(&manager, 1).await;

	let stop = spawn_stop(&manager);
	at_once(wait_until_stopped(&manager)).await;
	assert!(!stop.is_finished());

	drop(exit);
	stop.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_next_game_waits_for_the_last_one_to_stop() {
	let (manager, _folder, exit) = manager_of_slow_application();
	launch(&manager, 1).await;
	let stop = spawn_stop(&manager);
	at_once(wait_until_stopped(&manager)).await;

	let next = tokio::spawn({
		let manager = manager.clone();
		async move { launch(&manager, 2).await }
	});
	tokio::time::sleep(SOON).await;
	assert_eq!(phase(&manager).await, None);
	assert!(!next.is_finished());

	drop(exit);
	stop.await.unwrap().unwrap();
	next.await.unwrap();
	assert_eq!(phase(&manager).await, Some(SessionPhase::Launched));
	manager.stop_session().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_gives_up_on_a_stop_does_not_undo_it() {
	let (manager, _folder, exit) = manager_of_slow_application();
	launch_and_play(&manager, 1).await;
	let stop = spawn_stop(&manager);
	at_once(wait_until_stopped(&manager)).await;

	stop.abort();
	drop(exit);

	// Waits for the streams of the first session too.
	launch(&manager, 2).await;
	manager.stop_session().await.unwrap();
}

/// A manager whose first launch ends when the test says so, and what that launch still holds.
fn manager_of_slow_launch() -> (SessionManager, TempDir, Arc<Notify>, std::sync::Weak<()>) {
	let finish = Arc::new(Notify::new());
	let application = Arc::new(());
	let held = Arc::downgrade(&application);
	let first = std::sync::Mutex::new(Some((finish.clone(), application)));
	let (manager, folder) = manager(move |session| {
		let Some((finish, application)) = first.lock().unwrap().take() else {
			return launches_at_once(session);
		};
		Box::pin(async move {
			finish.notified().await;
			Ok(session.launch_for_tests(Application::for_tests(application)))
		})
	});
	(manager, folder, finish, held)
}

/// Start the launch of a game, and return once it is under way.
async fn spawn_launch(manager: &SessionManager, id: i32) -> tokio::task::JoinHandle<Result<(), ()>> {
	manager.initialize_session(game(id)).await.unwrap();
	let launch = tokio::spawn({
		let manager = manager.clone();
		async move { manager.launch_session().await }
	});
	while !matches!(manager.inner.lock().await.session, Some(SessionState::Launching(_))) {
		tokio::task::yield_now().await;
	}
	launch
}

#[tokio::test]
async fn a_game_that_launches_is_the_current_game() {
	let (manager, _folder, finish, _) = manager_of_slow_launch();
	let launch = spawn_launch(&manager, 7).await;

	let context = manager.get_session_context().await.unwrap().unwrap();
	assert_eq!(context.application_id, 7);
	assert_eq!(phase(&manager).await, Some(SessionPhase::Initialized));
	assert_eq!(announce(&manager, VideoFormat::H264).await, Err(()));
	assert_eq!(manager.initialize_session(game(8)).await, Err(()));

	finish.notify_one();
	launch.await.unwrap().unwrap();
	assert_eq!(phase(&manager).await, Some(SessionPhase::Launched));
	manager.stop_session().await.unwrap();
}

#[tokio::test]
async fn a_stop_during_a_launch_stops_that_launch() {
	let (manager, _folder, _finish, application) = manager_of_slow_launch();
	let first = spawn_launch(&manager, 1).await;

	at_once(manager.stop_session()).await.unwrap();
	assert!(application.upgrade().is_none());
	assert_eq!(phase(&manager).await, None);

	// The launch that ended must not touch the next session.
	launch(&manager, 2).await;
	assert_eq!(first.await.unwrap(), Err(()));
	assert_eq!(phase(&manager).await, Some(SessionPhase::Launched));
	manager.stop_session().await.unwrap();
}

#[tokio::test]
async fn a_launch_goes_on_without_the_client_that_asked_for_it() {
	let (manager, _folder, finish, _) = manager_of_slow_launch();
	let launch = spawn_launch(&manager, 1).await;
	launch.abort();
	assert!(launch.await.unwrap_err().is_cancelled());

	// The client comes back while the game still launches.
	let resume = tokio::spawn({
		let manager = manager.clone();
		async move { manager.stage_resume_keys(keys(2)).await }
	});
	tokio::time::sleep(SOON).await;
	assert!(!resume.is_finished());

	finish.notify_one();
	at_once(resume).await.unwrap().unwrap();
	announce(&manager, VideoFormat::H264).await.unwrap();
	manager.start_session().await.unwrap();
	assert_eq!(stream_keys(&manager).await, 2);
	manager.stop_session().await.unwrap();
}

#[tokio::test]
async fn a_failed_launch_leaves_room_for_the_next_game() {
	let failed = std::sync::atomic::AtomicBool::new(false);
	let (manager, _folder) = manager(move |session| {
		if failed.swap(true, std::sync::atomic::Ordering::Relaxed) {
			return launches_at_once(session);
		}
		Box::pin(std::future::ready(Err(())))
	});
	manager.initialize_session(game(1)).await.unwrap();

	assert_eq!(at_once(manager.launch_session()).await, Err(()));

	assert_eq!(phase(&manager).await, None);
	launch(&manager, 2).await;
	manager.stop_session().await.unwrap();
}

#[tokio::test]
async fn a_session_that_is_never_launched_stops() {
	let (manager, _folder) = manager(launches_at_once);
	manager.initialize_session(game(1)).await.unwrap();

	expect_play_soon(&manager).await;

	wait_until_stopped(&manager).await;
}
