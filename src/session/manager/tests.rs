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
