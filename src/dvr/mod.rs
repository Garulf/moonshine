//! Stream DVR: instant replay and recordings of the game's stream, as MP4 files on this computer.
//!
//! While it is on (`[dvr] enabled`), the owner's stream keeps its last seconds in memory (the
//! replay buffer), as the encoder wrote them: the video from a keyframe, and the Opus audio. The
//! encoder writes a keyframe every [`DvrConfig::keyframe_seconds`] so a clip can start close to
//! where it was asked to. A clip writes the buffer's last seconds to a file; a recording writes
//! the stream to a file as it runs, until it is stopped or the stream ends. Each file has a
//! summary beside it (`<id>.json`), which the clip list reads.
//!
//! A recording also writes a journal (`<id>.journal`) of its samples, and its summary to be
//! (`<id>.pending`); both go when it finishes. When the host stopped before (it crashed, or the
//! computer lost power), the DVR finishes such a recording from its journal when it starts
//! ([`recover_folder`]): the clip is `recovered`.

pub mod message;
pub mod mp4;

use std::collections::VecDeque;
use std::io::{BufWriter, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use self::mp4::{Codec, OpusLayout};
use crate::session::stream::audio::{AudioCodec, AudioStreamContext};
use crate::session::stream::video::VideoStreamContext;

/// The shortest clip.
pub const MIN_CLIP_SECS: u32 = 5;

/// The DVR's settings (`[dvr]`).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct DvrConfig {
	/// Keep a replay buffer of the game's stream, and save clips and recordings of it.
	pub enabled: bool,
	/// The replay buffer's length, in seconds.
	pub ring_seconds: u32,
	/// The most the clips may take together, in GB; a new clip or recording is refused above it.
	pub quota_gb: u32,
	/// Where the clips go: `Moonshine` in the user's video folder by default.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub folder: Option<PathBuf>,
	/// The encoder writes a keyframe at least this often, in seconds, while the DVR is on.
	pub keyframe_seconds: u32,
}

impl Default for DvrConfig {
	fn default() -> Self {
		Self {
			enabled: false,
			ring_seconds: 30,
			quota_gb: 20,
			folder: None,
			keyframe_seconds: 2,
		}
	}
}

impl DvrConfig {
	/// The clips folder.
	pub fn folder(&self) -> Option<PathBuf> {
		self.folder
			.clone()
			.or_else(|| dirs::video_dir().map(|dir| dir.join("Moonshine")))
	}

	fn quota_bytes(&self) -> u64 {
		u64::from(self.quota_gb) * 1_000_000_000
	}
}

/// The DVR's state, as the native API and control message 0x554A name it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum State {
	Off = 0,
	Armed = 1,
	Recording = 2,
	Saving = 3,
	Unsupported = 4,
	Error = 5,
}

/// Why a clip was refused or failed, or why the DVR is off.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum Reason {
	None = 0,
	Disabled = 1,
	Pyrowave = 2,
	DiskFull = 3,
	QuotaExceeded = 4,
	NoKeyframeYet = 5,
	Busy = 6,
	PermissionDenied = 7,
	AudioCodecUnsupported = 8,
	IoError = 9,
	NotStreaming = 10,
}

impl Reason {
	pub fn as_str(self) -> &'static str {
		match self {
			Self::None => "none",
			Self::Disabled => "disabled",
			Self::Pyrowave => "pyrowave",
			Self::DiskFull => "disk_full",
			Self::QuotaExceeded => "quota_exceeded",
			Self::NoKeyframeYet => "no_keyframe_yet",
			Self::Busy => "busy",
			Self::PermissionDenied => "permission_denied",
			Self::AudioCodecUnsupported => "audio_codec_unsupported",
			Self::IoError => "io_error",
			Self::NotStreaming => "not_streaming",
		}
	}

	fn of(error: &std::io::Error) -> Self {
		match error.raw_os_error() {
			Some(libc::ENOSPC) | Some(libc::EDQUOT) => Self::DiskFull,
			Some(libc::EACCES) | Some(libc::EPERM) | Some(libc::EROFS) => Self::PermissionDenied,
			_ => Self::IoError,
		}
	}
}

/// The DVR's state for the stream (`GET dvr`).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Status {
	pub state: State,
	pub reason: Reason,
	pub ring_buffered_secs: u32,
	pub ring_capacity_secs: u32,
	pub recording: bool,
	pub recording_elapsed_secs: u32,
	pub quota_used_bytes: u64,
	pub quota_limit_bytes: u64,
	pub clips_dir_available: bool,
	pub container: &'static str,
	pub settings_note: String,
}

/// A saved clip, as its summary file keeps it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Clip {
	pub id: String,
	pub app_title: String,
	pub created_unix_ms: u64,
	pub duration_ms: u64,
	pub width: u32,
	pub height: u32,
	pub fps: f64,
	pub codec: String,
	pub hdr: bool,
	pub container: String,
	pub size_bytes: u64,
	/// `replay` or `manual`.
	pub kind: String,
	pub recovered: bool,
}

/// The stream a tap takes.
#[derive(Clone, Debug)]
pub struct StreamFacts {
	pub codec: Codec,
	pub width: u32,
	pub height: u32,
	pub fps: u32,
	pub hdr: bool,
	pub app_title: String,
}

#[derive(Clone)]
struct VideoFrame {
	at: Instant,
	key: bool,
	data: Arc<[u8]>,
}

#[derive(Clone)]
struct AudioPacket {
	at: Instant,
	data: Arc<[u8]>,
}

/// A sample on its way to a recording.
enum Sample {
	Video(VideoFrame),
	Audio(AudioPacket),
}

impl Sample {
	fn len(&self) -> usize {
		match self {
			Self::Video(frame) => frame.data.len(),
			Self::Audio(packet) => packet.data.len(),
		}
	}
}

/// The most that may wait for a recording's writer, in bytes. The disk is too slow for the stream
/// when more does.
const MAX_QUEUED_BYTES: usize = 256 << 20;

/// A recording that runs: its writer thread takes the samples.
struct Recording {
	id: String,
	started: Instant,
	/// `None` once the writer fell too far behind: it writes what it has, and finishes the file.
	samples: Option<std::sync::mpsc::Sender<Sample>>,
	/// The bytes that wait for the writer.
	queued: Arc<AtomicUsize>,
	done: std::sync::mpsc::Receiver<Result<Clip, Reason>>,
}

impl Recording {
	fn write(&mut self, sample: Sample) {
		let Some(samples) = &self.samples else {
			return;
		};
		let bytes = sample.len();
		if self.queued.fetch_add(bytes, Ordering::Relaxed) + bytes > MAX_QUEUED_BYTES {
			tracing::warn!("The recording {} ends: the clips folder is too slow for it.", self.id);
			self.samples = None;
			return;
		}
		if samples.send(sample).is_err() {
			self.samples = None;
		}
	}
}

/// The owner's stream's replay buffer and recording.
pub struct Tap {
	facts: StreamFacts,
	audio: Mutex<Option<(OpusLayout, u32)>>,
	buffer: Mutex<Buffer>,
	keyframe_interval: Duration,
	dvr: std::sync::Weak<Dvr>,
}

impl std::fmt::Debug for Tap {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("Tap")
			.field("facts", &self.facts)
			.finish_non_exhaustive()
	}
}

#[derive(Default)]
struct Buffer {
	video: VecDeque<VideoFrame>,
	audio: VecDeque<AudioPacket>,
	last_key: Option<Instant>,
	recording: Option<Recording>,
	saving: bool,
}

impl Tap {
	/// The DVR this tap feeds.
	pub fn dvr(&self) -> Option<Arc<Dvr>> {
		self.dvr.upgrade()
	}

	/// The stream's Opus audio: its layout and the ticks (48 kHz) of a packet.
	pub fn set_audio(&self, layout: OpusLayout, packet_ticks: u32) {
		*self.audio.lock().unwrap() = Some((layout, packet_ticks));
	}

	/// An encoded video frame, captured `at`. Returns whether the encoder should write a
	/// keyframe now.
	pub fn video(&self, at: Instant, key: bool, data: &[u8]) -> bool {
		let ring = self
			.dvr
			.upgrade()
			.map_or(30, |dvr| dvr.config.read().unwrap().ring_seconds);
		let frame = VideoFrame {
			at,
			key,
			data: Arc::from(data),
		};
		let mut buffer = self.buffer.lock().unwrap();
		if let Some(recording) = &mut buffer.recording {
			recording.write(Sample::Video(frame.clone()));
		}
		if key {
			buffer.last_key = Some(at);
		}
		buffer.video.push_back(frame);
		trim(&mut buffer, at, Duration::from_secs(ring.into()));
		buffer
			.last_key
			.is_none_or(|last| at.saturating_duration_since(last) >= self.keyframe_interval)
	}

	/// An encoded Opus packet, made `at`.
	pub fn audio(&self, at: Instant, data: &[u8]) {
		let packet = AudioPacket {
			at,
			data: Arc::from(data),
		};
		let mut buffer = self.buffer.lock().unwrap();
		if buffer.video.is_empty() {
			return;
		}
		if let Some(recording) = &mut buffer.recording {
			recording.write(Sample::Audio(packet.clone()));
		}
		buffer.audio.push_back(packet);
	}

	/// The writer of recording `id` is done. When nobody stopped it, the stream records no more.
	fn recording_ended(&self, id: &str, result: &Result<Clip, Reason>) {
		let ended = self
			.buffer
			.lock()
			.unwrap()
			.recording
			.take_if(|recording| recording.id == id);
		if ended.is_none() {
			return;
		}
		match result {
			Ok(clip) => tracing::info!("Saved the recording {} before it was stopped.", clip.id),
			Err(reason) => tracing::warn!("The recording {id} failed: {}.", reason.as_str()),
		}
		if let Some(dvr) = self.dvr() {
			dvr.changed();
		}
	}

	/// Seconds of video from a keyframe in the buffer.
	fn buffered_secs(&self, now: Instant) -> u32 {
		let buffer = self.buffer.lock().unwrap();
		buffer
			.video
			.iter()
			.find(|frame| frame.key)
			.map_or(0, |first| now.saturating_duration_since(first.at).as_secs() as u32)
	}
}

/// A clip being saved: no other one starts until this is dropped.
struct Saving(Arc<Tap>);

impl Drop for Saving {
	fn drop(&mut self) {
		self.0.buffer.lock().unwrap().saving = false;
		if let Some(dvr) = self.0.dvr() {
			dvr.changed();
		}
	}
}

/// Drop what is older than `ring`, keeping the buffer's start on a keyframe.
fn trim(buffer: &mut Buffer, now: Instant, ring: Duration) {
	// The newest keyframe that is at least `ring` old: everything before it goes.
	let cut = buffer
		.video
		.iter()
		.rposition(|frame| frame.key && now.saturating_duration_since(frame.at) >= ring);
	if let Some(cut) = cut.filter(|&cut| cut > 0) {
		buffer.video.drain(..cut);
	}
	// Frames before the first keyframe cannot be shown.
	while buffer.video.front().is_some_and(|frame| !frame.key) {
		buffer.video.pop_front();
	}
	let start = buffer.video.front().map(|frame| frame.at);
	while buffer
		.audio
		.front()
		.is_some_and(|packet| start.is_none_or(|start| packet.at < start))
	{
		buffer.audio.pop_front();
	}
}

/// The DVR: its settings, the stream's tap, and the clips folder.
pub struct Dvr {
	config: RwLock<DvrConfig>,
	tap: Mutex<Option<Arc<Tap>>>,
	/// Why the running stream has no tap, when it has none.
	untapped: Mutex<Option<Reason>>,
	/// Counts the changes of the state, for the control stream's pushes.
	changes: watch::Sender<u64>,
}

impl Dvr {
	pub fn new(config: DvrConfig) -> Arc<Self> {
		// Recordings a stopped host left are finished first: it takes a moment per file.
		if let Some(folder) = config.folder().filter(|folder| folder.is_dir()) {
			recover_folder(&folder);
		}
		Arc::new(Self {
			config: RwLock::new(config),
			tap: Mutex::default(),
			untapped: Mutex::default(),
			changes: watch::channel(0).0,
		})
	}

	pub fn set_config(&self, config: DvrConfig) {
		*self.config.write().unwrap() = config;
		self.changed();
	}

	pub fn config(&self) -> DvrConfig {
		self.config.read().unwrap().clone()
	}

	/// Changes of the state.
	pub fn subscribe(&self) -> watch::Receiver<u64> {
		self.changes.subscribe()
	}

	fn changed(&self) {
		self.changes.send_modify(|count| *count += 1);
	}

	/// Record the owner's streams, for the application `title`, when they can be recorded.
	pub(crate) fn tap_streams(
		self: &Arc<Self>,
		title: &str,
		video: &mut VideoStreamContext,
		audio: &mut AudioStreamContext,
	) {
		// A player cannot show the samples of a packed 4:4:4 stream.
		if video.packed_444 {
			tracing::debug!("Stream DVR does not record this stream: it is packed 4:4:4.");
			return;
		}
		let tap = self.tap(facts(video, title));
		if let Some(tap) = &tap
			&& matches!(audio.codec, AudioCodec::Opus)
		{
			let config = &audio.audio_config.stream_config;
			let channels = config.channels as u8;
			tap.set_audio(
				OpusLayout {
					channels,
					streams: config.streams,
					coupled_streams: config.coupled_streams,
					mapping: config.mapping[..usize::from(channels)].to_vec(),
				},
				audio.packet_duration_ms * 48,
			);
		}
		video.dvr = tap.clone();
		audio.dvr = tap;
	}

	/// A tap for the owner's new stream, while the DVR is on and the stream can be clipped.
	pub fn tap(self: &Arc<Self>, facts: Option<StreamFacts>) -> Option<Arc<Tap>> {
		let config = self.config();
		let previous = self.tap.lock().unwrap().take();
		if let Some(previous) = previous {
			finish_recording(&previous, ());
		}
		*self.untapped.lock().unwrap() = None;
		if !config.enabled {
			self.changed();
			return None;
		}
		let Some(facts) = facts else {
			*self.untapped.lock().unwrap() = Some(Reason::Pyrowave);
			self.changed();
			return None;
		};
		let tap = Arc::new(Tap {
			facts,
			audio: Mutex::default(),
			buffer: Mutex::default(),
			keyframe_interval: Duration::from_secs(config.keyframe_seconds.max(1).into()),
			dvr: Arc::downgrade(self),
		});
		*self.tap.lock().unwrap() = Some(tap.clone());
		self.changed();
		Some(tap)
	}

	/// The stream ended: a recording that runs is finished, on a thread of its own. `held` is
	/// dropped once its file is complete.
	pub fn untap(&self, held: impl Send + 'static) {
		let tap = self.tap.lock().unwrap().take();
		*self.untapped.lock().unwrap() = None;
		if let Some(tap) = tap {
			finish_recording(&tap, held);
		}
		self.changed();
	}

	fn current(&self) -> Option<Arc<Tap>> {
		self.tap.lock().unwrap().clone()
	}

	/// The state now.
	pub fn status(&self) -> Status {
		let config = self.config();
		let folder = config.folder();
		let quota_used_bytes = folder.as_deref().map_or(0, used_bytes);
		let clips_dir_available = folder.as_deref().is_some_and(writable);
		let tap = self.current();
		let now = Instant::now();
		let (state, reason, buffered, recording) = match (&tap, config.enabled) {
			(_, false) => (State::Off, Reason::Disabled, 0, None),
			(None, true) => match *self.untapped.lock().unwrap() {
				Some(reason) => (State::Unsupported, reason, 0, None),
				None => (State::Off, Reason::NotStreaming, 0, None),
			},
			(Some(tap), true) => {
				let buffer = tap.buffer.lock().unwrap();
				let recording = buffer.recording.as_ref().map(|recording| recording.started);
				let state = if buffer.saving {
					State::Saving
				} else if recording.is_some() {
					State::Recording
				} else {
					State::Armed
				};
				drop(buffer);
				(state, Reason::None, tap.buffered_secs(now), recording)
			},
		};
		Status {
			state,
			reason,
			ring_buffered_secs: buffered.min(config.ring_seconds),
			ring_capacity_secs: config.ring_seconds,
			recording: recording.is_some(),
			recording_elapsed_secs: recording
				.map_or(0, |started| now.saturating_duration_since(started).as_secs() as u32),
			quota_used_bytes,
			quota_limit_bytes: config.quota_bytes(),
			clips_dir_available,
			container: "mp4",
			settings_note: String::new(),
		}
	}

	/// Why a new clip or recording cannot start now, if it cannot. It needs `free` bytes on the disk.
	fn refusal(&self, free: u64) -> Result<(Arc<Tap>, PathBuf), Reason> {
		let config = self.config();
		if !config.enabled {
			return Err(Reason::Disabled);
		}
		let Some(tap) = self.current() else {
			return Err(self.untapped.lock().unwrap().unwrap_or(Reason::NotStreaming));
		};
		let folder = config.folder().ok_or(Reason::PermissionDenied)?;
		std::fs::create_dir_all(&folder).map_err(|e| Reason::of(&e))?;
		check_room(&folder, config.quota_bytes(), free)?;
		Ok((tap, folder))
	}

	/// Save the buffer's last `seconds` (`None`: all of it) as a clip.
	pub async fn save_clip(&self, seconds: Option<u32>) -> Result<Clip, Reason> {
		let (tap, folder) = self.refusal(0)?;
		let ring = self.config().ring_seconds;
		let seconds = seconds.unwrap_or(ring).clamp(MIN_CLIP_SECS, ring.max(MIN_CLIP_SECS));
		let (video, audio) = {
			let mut buffer = tap.buffer.lock().unwrap();
			if buffer.saving {
				return Err(Reason::Busy);
			}
			let now = Instant::now();
			let from = now.checked_sub(Duration::from_secs(seconds.into())).unwrap_or(now);
			// The newest keyframe at or before the start, else the oldest one.
			let start = buffer
				.video
				.iter()
				.rposition(|frame| frame.key && frame.at <= from)
				.or_else(|| buffer.video.iter().position(|frame| frame.key))
				.ok_or(Reason::NoKeyframeYet)?;
			let video: Vec<VideoFrame> = buffer.video.iter().skip(start).cloned().collect();
			let first = video[0].at;
			let audio: Vec<AudioPacket> = buffer
				.audio
				.iter()
				.filter(|packet| packet.at >= first)
				.cloned()
				.collect();
			buffer.saving = true;
			(video, audio)
		};
		let saving = Saving(tap.clone());
		self.changed();
		let audio_layout = tap.audio.lock().unwrap().clone();
		let facts = tap.facts.clone();
		// The file is written to its end also when nobody waits for the clip any more.
		tokio::task::spawn_blocking(move || {
			let _saving = saving;
			let id = format!("clip-{}", unix_ms());
			write_clip(&folder, &id, "replay", &facts, audio_layout, &video, &audio)
		})
		.await
		.unwrap_or(Err(Reason::IoError))
	}

	/// Start a recording of the stream, from its newest keyframe.
	pub fn start_recording(&self) -> Result<(), Reason> {
		let (tap, folder) = self.refusal(SPARE_BYTES)?;
		let quota = self.config().quota_bytes();
		let mut buffer = tap.buffer.lock().unwrap();
		if buffer.recording.is_some() {
			return Err(Reason::Busy);
		}
		let start = buffer
			.video
			.iter()
			.rposition(|frame| frame.key)
			.ok_or(Reason::NoKeyframeYet)?;
		let (samples, received) = std::sync::mpsc::channel();
		let (finished, done) = std::sync::mpsc::channel();
		let id = format!("rec-{}", unix_ms());
		let queued = Arc::new(AtomicUsize::new(0));
		let mut recording = Recording {
			id: id.clone(),
			started: Instant::now(),
			samples: Some(samples),
			queued: queued.clone(),
			done,
		};
		for frame in buffer.video.iter().skip(start) {
			recording.write(Sample::Video(frame.clone()));
		}
		let first = buffer.video[start].at;
		for packet in buffer.audio.iter().filter(|packet| packet.at >= first) {
			recording.write(Sample::Audio(packet.clone()));
		}
		let facts = tap.facts.clone();
		let audio_layout = tap.audio.lock().unwrap().clone();
		let thread_tap = Arc::downgrade(&tap);
		let samples = received.into_iter().inspect(move |sample| {
			queued.fetch_sub(sample.len(), Ordering::Relaxed);
		});
		std::thread::Builder::new()
			.name("dvr-record".into())
			.spawn(move || {
				let result = record(&folder, &id, &facts, audio_layout, samples, quota);
				if let Some(tap) = thread_tap.upgrade() {
					tap.recording_ended(&id, &result);
				}
				let _ = finished.send(result);
			})
			.map_err(|_| Reason::IoError)?;
		buffer.recording = Some(recording);
		drop(buffer);
		self.changed();
		Ok(())
	}

	/// Stop the recording: the clip it made.
	pub async fn stop_recording(&self) -> Result<Clip, Reason> {
		let tap = self.current().ok_or(Reason::NotStreaming)?;
		let recording = tap
			.buffer
			.lock()
			.unwrap()
			.recording
			.take()
			.ok_or(Reason::NotStreaming)?;
		self.changed();
		let Recording { id, samples, done, .. } = recording;
		tracing::debug!("Stopping the recording {id}.");
		drop(samples);
		let result = tokio::task::spawn_blocking(move || done.recv().unwrap_or(Err(Reason::IoError)))
			.await
			.unwrap_or(Err(Reason::IoError));
		self.changed();
		result
	}

	/// The saved clips, newest first.
	pub fn clips(&self) -> Vec<Clip> {
		let Some(folder) = self.config().folder() else {
			return Vec::new();
		};
		let mut clips: Vec<Clip> = std::fs::read_dir(folder)
			.into_iter()
			.flatten()
			.filter_map(Result::ok)
			.filter(|entry| entry.path().extension().is_some_and(|extension| extension == "json"))
			.filter_map(|entry| serde_json::from_slice(&std::fs::read(entry.path()).ok()?).ok())
			.collect();
		clips.sort_by(|a: &Clip, b| b.created_unix_ms.cmp(&a.created_unix_ms).then(b.id.cmp(&a.id)));
		clips
	}

	/// The file of the saved clip `id`.
	pub fn clip_file(&self, id: &str) -> Option<PathBuf> {
		if !valid_id(id) {
			return None;
		}
		let folder = self.config().folder()?;
		// The summary comes last, so a clip that has one is complete.
		folder
			.join(format!("{id}.json"))
			.is_file()
			.then(|| folder.join(format!("{id}.mp4")))
	}

	/// Delete clip `id`: whether it existed.
	pub fn delete(&self, id: &str) -> bool {
		if !valid_id(id) {
			return false;
		}
		let Some(folder) = self.config().folder() else {
			return false;
		};
		let summary = std::fs::remove_file(folder.join(format!("{id}.json"))).is_ok();
		let file = std::fs::remove_file(folder.join(format!("{id}.mp4"))).is_ok();
		if summary || file {
			self.changed();
		}
		summary || file
	}
}

/// What the DVR needs of a stream; `None` for one it cannot take (PyroWave).
pub fn facts(context: &VideoStreamContext, app_title: &str) -> Option<StreamFacts> {
	use crate::session::stream::video::{VideoDynamicRange, VideoFormat};
	let codec = match context.video_format {
		VideoFormat::H264 => Codec::H264,
		VideoFormat::Hevc => Codec::Hevc,
		VideoFormat::Av1 => Codec::Av1,
		VideoFormat::PyroWave => return None,
	};
	Some(StreamFacts {
		codec,
		width: context.width,
		height: context.height,
		fps: context.fps,
		hdr: context.dynamic_range == VideoDynamicRange::Hdr,
		app_title: app_title.to_string(),
	})
}

/// A recording that runs on `tap` stops, and its file is finished. That can take long on a slow
/// disk, so nothing waits for it here; `held` is dropped when it is done.
fn finish_recording(tap: &Tap, held: impl Send + 'static) {
	let Some(recording) = tap.buffer.lock().unwrap().recording.take() else {
		return;
	};
	let Recording { id, samples, done, .. } = recording;
	drop(samples);
	let dvr = tap.dvr.clone();
	let waiting = std::thread::Builder::new().name("dvr-finish".into()).spawn(move || {
		let _held = held;
		match done.recv() {
			Ok(Ok(clip)) => tracing::info!("The stream ended: saved its recording as {}.", clip.id),
			_ => tracing::warn!("The stream ended: its recording {id} failed."),
		}
		if let Some(dvr) = dvr.upgrade() {
			dvr.changed();
		}
	});
	if let Err(e) = waiting {
		tracing::warn!("Nothing waits for the stream's recording to finish: {e}");
	}
}

/// Whether `id` names a clip.
pub fn valid_id(id: &str) -> bool {
	(8..=64).contains(&id.len())
		&& id
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

fn unix_ms() -> u64 {
	SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.map_or(0, |time| time.as_millis() as u64)
}

/// The bytes the clips in `folder` take.
fn used_bytes(folder: &Path) -> u64 {
	std::fs::read_dir(folder)
		.into_iter()
		.flatten()
		.filter_map(Result::ok)
		.filter(|entry| entry.path().extension().is_some_and(|extension| extension == "mp4"))
		.filter_map(|entry| entry.metadata().ok())
		.map(|metadata| metadata.len())
		.sum()
}

/// What the user may still write to the disk of `folder`; `None` when it does not tell.
fn free_bytes(folder: &Path) -> Option<u64> {
	rustix::fs::statvfs(folder)
		.ok()
		.filter(|disk| disk.f_blocks > 0)
		.map(|disk| disk.f_bavail.saturating_mul(disk.f_frsize))
}

/// Whether the clips in `folder` are below `quota`, and its disk has `free` bytes.
fn check_room(folder: &Path, quota: u64, free: u64) -> Result<(), Reason> {
	if used_bytes(folder) >= quota {
		return Err(Reason::QuotaExceeded);
	}
	if free_bytes(folder).is_some_and(|bytes| bytes < free) {
		return Err(Reason::DiskFull);
	}
	Ok(())
}

fn writable(folder: &Path) -> bool {
	std::fs::metadata(folder).is_ok_and(|metadata| metadata.is_dir() && !metadata.permissions().readonly())
}

/// How often a recording checks that there is room for more.
const ROOM_CHECK: Duration = Duration::from_secs(1);
/// What a recording leaves free on the disk besides the room for its index: more than a stream
/// writes between two checks.
const SPARE_BYTES: u64 = 128 << 20;

/// How often a recording's file and journal go to disk.
const JOURNAL_FLUSH: Duration = Duration::from_secs(1);

/// A recording's journal.
struct Journal {
	out: BufWriter<std::fs::File>,
	flushed: Instant,
}

/// Writes samples to an MP4 file, as they come.
struct ClipWriter {
	writer: mp4::Writer<BufWriter<std::fs::File>>,
	journal: Option<Journal>,
	path: PathBuf,
	first: Instant,
	last: Option<VideoFrame>,
	/// The ticks of the frames written so far.
	video_ticks: u64,
	frame_ticks: u32,
	audio_ticks: u32,
	audio_started: bool,
}

impl ClipWriter {
	fn new(
		folder: &Path,
		id: &str,
		facts: &StreamFacts,
		audio: Option<(OpusLayout, u32)>,
		first: &VideoFrame,
	) -> Result<Self, Reason> {
		let path = folder.join(format!("{id}.mp4"));
		let file = std::fs::File::create_new(&path).map_err(|e| Reason::of(&e))?;
		let (layout, audio_ticks) = audio.map_or((None, 0), |(layout, ticks)| (Some(layout), ticks));
		let writer = mp4::Writer::new(
			BufWriter::new(file),
			facts.codec,
			facts.width,
			facts.height,
			&first.data,
			layout,
		)
		.map_err(|e| {
			let _ = std::fs::remove_file(&path);
			Reason::of(&e)
		})?;
		Ok(Self {
			writer,
			journal: None,
			path,
			first: first.at,
			last: None,
			video_ticks: 0,
			frame_ticks: mp4::VIDEO_TIMESCALE / facts.fps.max(1),
			audio_ticks,
			audio_started: false,
		})
	}

	/// Keep a journal at `path`, with the summary `pending` beside it.
	fn keep_journal(&mut self, path: &Path, pending: &Clip) -> std::io::Result<()> {
		let summary = serde_json::to_vec_pretty(pending).map_err(std::io::Error::other)?;
		std::fs::write(path.with_extension("pending"), summary)?;
		let mut out = BufWriter::new(std::fs::File::create_new(path)?);
		out.write_all(&self.writer.journal_header()?)?;
		out.flush()?;
		self.journal = Some(Journal {
			out,
			flushed: Instant::now(),
		});
		Ok(())
	}

	/// The journal's new records, and the file and journal to disk now and then.
	fn journal(&mut self) -> std::io::Result<()> {
		let records = self.writer.take_journal();
		let Some(journal) = &mut self.journal else {
			return Ok(());
		};
		journal.out.write_all(&records)?;
		if journal.flushed.elapsed() >= JOURNAL_FLUSH {
			journal.flushed = Instant::now();
			// The file first: the journal may name samples the file lacks, never the other way.
			self.writer.flush()?;
			journal.out.flush()?;
		}
		Ok(())
	}

	fn video(&mut self, frame: VideoFrame) -> std::io::Result<()> {
		if let Some(last) = self.last.take() {
			// Each frame lasts until the next one's time from the start, so that rounding never adds up.
			let end = (frame.at.saturating_duration_since(self.first).as_nanos() * u128::from(mp4::VIDEO_TIMESCALE)
				/ 1_000_000_000) as u64;
			let ticks = end.saturating_sub(self.video_ticks).clamp(1, u64::from(u32::MAX)) as u32;
			self.writer.video(&last.data, last.key, ticks)?;
			self.video_ticks += u64::from(ticks);
			self.journal()?;
		}
		self.last = Some(frame);
		Ok(())
	}

	fn audio(&mut self, packet: &AudioPacket) -> std::io::Result<()> {
		if self.audio_ticks == 0 {
			return Ok(());
		}
		let delay = if self.audio_started {
			0
		} else {
			self.audio_started = true;
			packet.at.saturating_duration_since(self.first).as_micros() as u64 * 48 / 1000
		};
		self.writer.audio(&packet.data, self.audio_ticks, delay)?;
		self.journal()
	}

	/// Finish the file: its size and length.
	fn finish(mut self) -> std::io::Result<(u64, u64, PathBuf)> {
		if let Some(last) = self.last.take() {
			self.writer.video(&last.data, last.key, self.frame_ticks)?;
		}
		let duration_ms = self.writer.video_duration() * 1000 / u64::from(mp4::VIDEO_TIMESCALE);
		let size = self.writer.finish()?;
		Ok((size, duration_ms, self.path))
	}
}

/// The summary of a finished file, written beside it.
fn summarize(
	folder: &Path,
	id: &str,
	kind: &str,
	facts: &StreamFacts,
	size: u64,
	duration_ms: u64,
) -> Result<Clip, Reason> {
	let clip = summary(id, kind, facts, size, duration_ms);
	write_summary(folder, &clip).map_err(|e| Reason::of(&e))?;
	Ok(clip)
}

/// Write the summary of `clip`, or none: a clip that has one is complete.
fn write_summary(folder: &Path, clip: &Clip) -> std::io::Result<()> {
	let path = folder.join(format!("{}.json", clip.id));
	let data = serde_json::to_vec_pretty(clip).map_err(std::io::Error::other)?;
	std::fs::write(&path, data).inspect_err(|_| {
		let _ = std::fs::remove_file(&path);
	})
}

fn summary(id: &str, kind: &str, facts: &StreamFacts, size: u64, duration_ms: u64) -> Clip {
	Clip {
		id: id.to_string(),
		app_title: facts.app_title.clone(),
		created_unix_ms: unix_ms(),
		duration_ms,
		width: facts.width,
		height: facts.height,
		fps: f64::from(facts.fps),
		codec: match facts.codec {
			Codec::H264 => "h264",
			Codec::Hevc => "hevc",
			Codec::Av1 => "av1",
		}
		.to_string(),
		hdr: facts.hdr,
		container: "mp4".to_string(),
		size_bytes: size,
		kind: kind.to_string(),
		recovered: false,
	}
}

/// Finish the recordings in `folder` that a stopped host left without their index, from their
/// journals: the clips recovered. A recording that cannot be read or written now stays for the
/// next start.
pub fn recover_folder(folder: &Path) -> Vec<Clip> {
	let journals: Vec<PathBuf> = std::fs::read_dir(folder)
		.into_iter()
		.flatten()
		.filter_map(Result::ok)
		.map(|entry| entry.path())
		.filter(|path| path.extension().is_some_and(|extension| extension == "journal"))
		.collect();
	let mut recovered = Vec::new();
	for journal in journals {
		let (pending, video) = (journal.with_extension("pending"), journal.with_extension("mp4"));
		let result = (|| -> std::io::Result<Clip> {
			let mut clip: Clip = serde_json::from_slice(&std::fs::read(&pending)?).map_err(std::io::Error::other)?;
			let records = std::fs::read(&journal)?;
			let file = std::fs::OpenOptions::new().read(true).write(true).open(&video)?;
			let (size, ticks) = mp4::recover(file, &records)?;
			clip.size_bytes = size;
			clip.duration_ms = ticks * 1000 / u64::from(mp4::VIDEO_TIMESCALE);
			clip.recovered = true;
			write_summary(folder, &clip)?;
			Ok(clip)
		})();
		match result {
			Ok(clip) => {
				tracing::info!("Recovered the recording {} ({} ms).", clip.id, clip.duration_ms);
				recovered.push(clip);
			},
			Err(e) => {
				tracing::warn!("Could not recover the recording {}: {e}", journal.display());
				let nothing_to_keep = e.kind() == std::io::ErrorKind::InvalidData;
				if !nothing_to_keep && video.try_exists().unwrap_or(true) {
					continue;
				}
				if !journal.with_extension("json").exists() {
					let _ = std::fs::remove_file(&video);
				}
			},
		}
		let _ = std::fs::remove_file(&journal);
		let _ = std::fs::remove_file(&pending);
	}
	recovered
}

fn write_clip(
	folder: &Path,
	id: &str,
	kind: &str,
	facts: &StreamFacts,
	audio_layout: Option<(OpusLayout, u32)>,
	video: &[VideoFrame],
	audio: &[AudioPacket],
) -> Result<Clip, Reason> {
	let mut writer = ClipWriter::new(folder, id, facts, audio_layout, &video[0])?;
	let path = writer.path.clone();
	let written = (|| {
		// Video and audio interleaved by time.
		let mut audio = audio.iter().peekable();
		for frame in video {
			while let Some(packet) = audio.next_if(|packet| packet.at <= frame.at) {
				writer.audio(packet)?;
			}
			writer.video(frame.clone())?;
		}
		for packet in audio {
			writer.audio(packet)?;
		}
		writer.finish()
	})();
	match written {
		Ok((size, duration_ms, _)) => summarize(folder, id, kind, facts, size, duration_ms),
		Err(e) => {
			let _ = std::fs::remove_file(&path);
			Err(Reason::of(&e))
		},
	}
}

/// A recording's thread: write the samples until the channel closes, or there is no room for more.
/// When that fails, the files stay for [`recover_folder`].
fn record(
	folder: &Path,
	id: &str,
	facts: &StreamFacts,
	audio_layout: Option<(OpusLayout, u32)>,
	mut samples: impl Iterator<Item = Sample>,
	quota: u64,
) -> Result<Clip, Reason> {
	let first = loop {
		match samples.next() {
			Some(Sample::Video(frame)) if frame.key => break frame,
			Some(_) => continue,
			None => return Err(Reason::NoKeyframeYet),
		}
	};
	let mut writer = ClipWriter::new(folder, id, facts, audio_layout, &first)?;
	let path = writer.path.clone();
	let journal = folder.join(format!("{id}.journal"));
	let remove_journal = || {
		let _ = std::fs::remove_file(&journal);
		let _ = std::fs::remove_file(journal.with_extension("pending"));
	};
	if let Err(e) = writer.keep_journal(&journal, &summary(id, "manual", facts, 0, 0)) {
		let _ = std::fs::remove_file(&path);
		remove_journal();
		return Err(Reason::of(&e));
	}
	let mut checked = first.at;
	let written = (|| {
		writer.video(first)?;
		for sample in samples {
			let at = match &sample {
				Sample::Video(frame) => frame.at,
				Sample::Audio(packet) => packet.at,
			};
			if at.saturating_duration_since(checked) >= ROOM_CHECK {
				checked = at;
				if let Err(reason) = check_room(folder, quota, SPARE_BYTES + writer.writer.index_bytes()) {
					tracing::warn!(
						"The recording {id} ends, as there is no room for more: {}.",
						reason.as_str()
					);
					break;
				}
			}
			match sample {
				Sample::Video(frame) => writer.video(frame)?,
				Sample::Audio(packet) => writer.audio(&packet)?,
			}
		}
		writer.finish()
	})();
	let result = written
		.map_err(|e: std::io::Error| Reason::of(&e))
		.and_then(|(size, duration_ms, _)| summarize(folder, id, "manual", facts, size, duration_ms));
	if result.is_ok() {
		remove_journal();
	}
	result
}

#[cfg(test)]
mod tests {
	use super::*;

	const KEY: &[u8] = &[
		0, 0, 0, 1, 0x67, 0x64, 0x00, 0x29, 0xAC, 0x2B, 0x40, 0, 0, 0, 1, 0x68, 0xEE, 0x3C, 0x80, 0, 0, 1, 0x65, 0x88,
	];
	const DELTA: &[u8] = &[0, 0, 1, 0x41, 0x9A];

	fn facts() -> StreamFacts {
		StreamFacts {
			codec: Codec::H264,
			width: 1280,
			height: 720,
			fps: 60,
			hdr: false,
			app_title: "Game".into(),
		}
	}

	fn dvr(folder: &Path) -> Arc<Dvr> {
		Dvr::new(DvrConfig {
			enabled: true,
			ring_seconds: 10,
			folder: Some(folder.to_path_buf()),
			..DvrConfig::default()
		})
	}

	#[test]
	fn the_buffer_starts_on_a_keyframe_and_keeps_its_length() {
		let mut buffer = Buffer::default();
		let start = Instant::now();
		let frame = |seconds: u64, key| VideoFrame {
			at: start + Duration::from_secs(seconds),
			key,
			data: Arc::from(&[][..]),
		};
		for second in 0..30 {
			buffer.video.push_back(frame(second, second % 4 == 0));
			trim(
				&mut buffer,
				start + Duration::from_secs(second),
				Duration::from_secs(10),
			);
		}
		// At 29 s: the newest keyframe at least 10 s old is at 16 s.
		assert!(buffer.video.front().unwrap().key);
		assert_eq!(buffer.video.front().unwrap().at, start + Duration::from_secs(16));
		assert_eq!(buffer.video.len(), 14);
	}

	#[tokio::test]
	async fn clips_and_recordings_become_files() {
		let folder = tempfile::tempdir().unwrap();
		let dvr = dvr(folder.path());
		assert_eq!(dvr.status().reason, Reason::NotStreaming);
		let tap = dvr.tap(Some(facts())).unwrap();
		tap.set_audio(
			OpusLayout {
				channels: 2,
				streams: 1,
				coupled_streams: 1,
				mapping: vec![0, 1],
			},
			480,
		);
		assert_eq!(dvr.save_clip(None).await, Err(Reason::NoKeyframeYet));
		let start = Instant::now();
		for n in 0..120u64 {
			let at = start + Duration::from_millis(n * 1000 / 60);
			let wants_key = tap.video(at, n % 60 == 0, if n % 60 == 0 { KEY } else { DELTA });
			assert!(!wants_key);
			tap.audio(at, &[0xFC, 0xFF, 0xFE]);
		}
		assert_eq!(dvr.status().state, State::Armed);
		let clip = dvr.save_clip(Some(5)).await.unwrap();
		assert_eq!(clip.kind, "replay");
		assert_eq!(clip.codec, "h264");
		assert!(clip.duration_ms >= 1000, "{}", clip.duration_ms);
		let file = std::fs::read(folder.path().join(format!("{}.mp4", clip.id))).unwrap();
		assert_eq!(file.len() as u64, clip.size_bytes);
		dvr.start_recording().unwrap();
		assert_eq!(dvr.start_recording(), Err(Reason::Busy));
		assert_eq!(dvr.status().state, State::Recording);
		for n in 120..180u64 {
			let at = start + Duration::from_millis(n * 1000 / 60);
			tap.video(at, n % 60 == 0, if n % 60 == 0 { KEY } else { DELTA });
		}
		let recording = dvr.stop_recording().await.unwrap();
		assert_eq!(recording.kind, "manual");
		let clips = dvr.clips();
		assert_eq!(clips.len(), 2);
		assert!(dvr.status().quota_used_bytes > 0);
		assert!(dvr.delete(&clips[0].id));
		assert!(!dvr.delete(&clips[0].id));
		assert!(!dvr.delete("../../etc"));
		assert_eq!(dvr.clips().len(), 1);
		dvr.untap(());
		assert_eq!(dvr.status().reason, Reason::NotStreaming);
	}

	#[tokio::test]
	async fn a_clip_nobody_waits_for_does_not_block_the_next_one() {
		let folder = tempfile::tempdir().unwrap();
		let dvr = dvr(folder.path());
		let tap = dvr.tap(Some(facts())).unwrap();
		tap.video(Instant::now(), true, KEY);
		{
			let mut save = std::pin::pin!(dvr.save_clip(None));
			let mut context = std::task::Context::from_waker(std::task::Waker::noop());
			assert!(save.as_mut().poll(&mut context).is_pending());
		}
		tokio::time::timeout(Duration::from_secs(10), async {
			while dvr.status().state == State::Saving {
				tokio::time::sleep(Duration::from_millis(5)).await;
			}
		})
		.await
		.expect("the clip is still being saved");
		assert_eq!(dvr.clips().len(), 1);
	}

	#[tokio::test]
	async fn a_recording_over_the_quota_is_finished() {
		let folder = tempfile::tempdir().unwrap();
		let dvr = dvr(folder.path());
		let tap = dvr.tap(Some(facts())).unwrap();
		let start = Instant::now();
		tap.video(start, true, KEY);
		dvr.start_recording().unwrap();
		// Other clips take the rest of the quota.
		let other = std::fs::File::create(folder.path().join("other.mp4")).unwrap();
		other.set_len(dvr.config().quota_bytes()).unwrap();
		for n in 1..=90 {
			tap.video(start + Duration::from_secs(1) * n / 60, false, DELTA);
		}
		tokio::time::timeout(Duration::from_secs(10), async {
			while dvr.status().recording {
				tokio::time::sleep(Duration::from_millis(5)).await;
			}
		})
		.await
		.expect("the recording still runs");
		let clips = dvr.clips();
		assert_eq!(clips.len(), 1);
		assert!((990..=1010).contains(&clips[0].duration_ms), "{}", clips[0].duration_ms);
		assert!(!folder.path().join(format!("{}.journal", clips[0].id)).exists());
		assert_eq!(dvr.start_recording(), Err(Reason::QuotaExceeded));
	}

	/// A recording whose writer is the test.
	fn recording() -> (
		Recording,
		std::sync::mpsc::Receiver<Sample>,
		std::sync::mpsc::Sender<Result<Clip, Reason>>,
	) {
		let (samples, received) = std::sync::mpsc::channel();
		let (finished, done) = std::sync::mpsc::channel();
		let recording = Recording {
			id: "rec-1234567890".into(),
			started: Instant::now(),
			samples: Some(samples),
			queued: Arc::default(),
			done,
		};
		(recording, received, finished)
	}

	#[test]
	fn the_end_of_a_stream_does_not_wait_for_its_recording() {
		let folder = tempfile::tempdir().unwrap();
		let dvr = dvr(folder.path());
		let tap = dvr.tap(Some(facts())).unwrap();
		let (recording, _received, finished) = recording();
		tap.buffer.lock().unwrap().recording = Some(recording);
		let (held, released) = std::sync::mpsc::channel::<()>();
		dvr.untap(held);
		assert_eq!(dvr.status().reason, Reason::NotStreaming);
		// What the caller handed over is kept until the file is complete.
		assert_eq!(released.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty));
		finished.send(Err(Reason::IoError)).unwrap();
		assert_eq!(
			released.recv_timeout(Duration::from_secs(10)),
			Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
		);
	}

	#[test]
	fn a_recording_ends_when_its_writer_falls_behind() {
		let (mut recording, received, _finished) = recording();
		let frame = VideoFrame {
			at: Instant::now(),
			key: true,
			data: Arc::from(vec![0; 1 << 20]),
		};
		for _ in 0..300 {
			recording.write(Sample::Video(frame.clone()));
		}
		assert!(recording.samples.is_none());
		assert_eq!(received.try_iter().count(), 256);
	}

	#[test]
	fn a_full_disk_has_no_room() {
		let folder = tempfile::tempdir().unwrap();
		assert_eq!(check_room(folder.path(), 1, 0), Ok(()));
		assert_eq!(check_room(folder.path(), 1, u64::MAX), Err(Reason::DiskFull));
		assert_eq!(check_room(folder.path(), 0, 0), Err(Reason::QuotaExceeded));
	}

	#[test]
	fn a_recording_that_cannot_be_read_now_stays() {
		let folder = tempfile::tempdir().unwrap();
		let file = |extension: &str| folder.path().join(format!("rec-1234567890.{extension}"));
		std::fs::write(file("mp4"), b"video").unwrap();
		std::fs::write(file("journal"), b"journal").unwrap();
		// Reading a folder as a file fails.
		std::fs::create_dir(file("pending")).unwrap();
		assert!(recover_folder(folder.path()).is_empty());
		assert!(file("mp4").exists() && file("journal").exists());
		// A journal that names nothing leaves nothing to keep.
		std::fs::remove_dir(file("pending")).unwrap();
		let pending = summary("rec-1234567890", "manual", &facts(), 0, 0);
		std::fs::write(file("pending"), serde_json::to_vec(&pending).unwrap()).unwrap();
		assert!(recover_folder(folder.path()).is_empty());
		assert!(!file("mp4").exists() && !file("journal").exists() && !file("pending").exists());
	}

	#[test]
	fn a_long_recording_keeps_its_length() {
		let folder = tempfile::tempdir().unwrap();
		let start = Instant::now();
		let frame = |n: u32| VideoFrame {
			at: start + Duration::from_secs(1) * n / 60,
			key: n == 0,
			data: Arc::from(if n == 0 { KEY } else { DELTA }),
		};
		let mut writer = ClipWriter::new(folder.path(), "rec-1234567890", &facts(), None, &frame(0)).unwrap();
		for n in 0..=3600 {
			writer.video(frame(n)).unwrap();
		}
		// A minute: the last frame still waits for the next one's time.
		assert_eq!(writer.writer.video_duration(), 60 * u64::from(mp4::VIDEO_TIMESCALE));
	}

	#[test]
	fn a_recording_the_host_left_is_recovered() {
		let folder = tempfile::tempdir().unwrap();
		let start = Instant::now();
		let frame = |n: u64| VideoFrame {
			at: start + Duration::from_millis(n * 1000 / 60),
			key: n.is_multiple_of(60),
			data: Arc::from(if n.is_multiple_of(60) { KEY } else { DELTA }),
		};
		let id = "rec-1234567890";
		let mut writer = ClipWriter::new(folder.path(), id, &facts(), None, &frame(0)).unwrap();
		let journal = folder.path().join(format!("{id}.journal"));
		writer
			.keep_journal(&journal, &summary(id, "manual", &facts(), 0, 0))
			.unwrap();
		for n in 0..90 {
			writer.video(frame(n)).unwrap();
		}
		// The host stops without the index; what was buffered reaches the disk.
		drop(writer);
		assert!(journal.exists());
		let recovered = recover_folder(folder.path());
		assert_eq!(recovered.len(), 1);
		assert!(recovered[0].recovered);
		assert_eq!(recovered[0].kind, "manual");
		// 89 whole frames: the last waited for the next one's time.
		assert!(
			(1450..=1490).contains(&recovered[0].duration_ms),
			"{}",
			recovered[0].duration_ms
		);
		assert!(!journal.exists());
		assert!(!folder.path().join(format!("{id}.pending")).exists());
		let clips = dvr(folder.path()).clips();
		assert_eq!(clips, recovered);
		let size = std::fs::metadata(folder.path().join(format!("{id}.mp4")))
			.unwrap()
			.len();
		assert_eq!(size, clips[0].size_bytes);
		// A finished recording leaves no journal.
		assert!(recover_folder(folder.path()).is_empty());
	}
}
