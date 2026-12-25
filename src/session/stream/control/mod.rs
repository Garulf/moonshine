use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use async_shutdown::ShutdownManager;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio_enet::{Event, Host, HostConfig, PacketMode};

use crate::session::stream::client_ids::Connect;
use client::Client;
use guests::{ConnectedGuest, ConnectedGuests, GuestLinks};
pub use guests::{GuestJoin, GuestPermission};
use owner::OwnerFeatures;

use self::input::gamepad::GamepadConfig;
pub(crate) use self::{feedback::FeedbackCommand, input::InputHandler};
use crate::session::SessionContext;
use crate::session::SessionKeyData;
use crate::session::SessionKeysReceiver;
use crate::session::compositor::{
	frame::{HdrMetadata, HdrModeState},
	input::CompositorInput,
};
use crate::session::manager::SessionShutdownReason;
use crate::session::stream::StartSignal;
use crate::session::stream::cipher::Aead;
use crate::session::stream::video::VideoStreamHandle;

pub(crate) mod capture_timing;
mod client;
pub(crate) mod clipboard;
pub(crate) mod cursor;
pub(crate) mod display_caps;
pub(crate) mod extension;
mod feedback;
pub(crate) mod guests;
pub(crate) mod input;
pub(crate) mod keyboard_layout;
pub(crate) mod launch_curtain;
mod owner;
pub(crate) mod phase_lock;
pub(crate) mod repeat_input;
mod roaming;
pub(crate) mod screen_change;
pub(crate) mod stream_requests;
pub(crate) mod text_field;

/// When a client was last heard from. The session stops after `stream_timeout` without a client:
/// Moonlight's pings and an attached browser both keep it alive.
#[derive(Clone, Debug)]
pub(crate) struct KeepAlive(Arc<std::sync::Mutex<Instant>>);

impl KeepAlive {
	pub fn new() -> Self {
		Self(Arc::new(std::sync::Mutex::new(Instant::now())))
	}

	/// A client is there now.
	pub fn touch(&self) {
		*self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Instant::now();
	}

	/// Time since a client was last there.
	pub fn elapsed(&self) -> Duration {
		self.0
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner)
			.elapsed()
	}
}

/// Configuration for the control stream.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ControlStreamConfig {
	/// Port to use for streaming control data.
	pub port: u16,

	/// Configuration for gamepad input remapping (e.g. hold-to-Home).
	pub gamepad: GamepadConfig,

	/// What happens when another paired device joins the game the owner's device streams:
	/// `off` (it streams beside the owner with its own permissions), `ask` (the owner lets it in
	/// as a guest) or `allow` (it joins as a guest at once).
	pub guest_join: GuestJoin,

	/// What a guest may do when the owner chose nothing else: `view`, `controller` (its own
	/// controllers) or `controller-keyboard-mouse` (also the shared keyboard and the pointer).
	/// The device's own permissions still apply.
	pub guest_permission: GuestPermission,

	/// Seconds the session waits for the owner's device while a guest streams. When the owner's
	/// device leaves and no guest streams, the session ends after the stream timeout as before.
	/// 0 lets the session end after the stream timeout also while guests stream.
	pub owner_away: u64,

	/// The commands a device with the permission may run (`[[stream.control.command]]`).
	#[serde(rename = "command", skip_serializing_if = "Vec::is_empty")]
	pub commands: Vec<crate::server_commands::ServerCommand>,

	/// Let the device that plays pause the game's processes and resume them (Nightjar's Quick
	/// Suspend), and a device with the launch permission resume them. A paused game keeps its
	/// memory but uses no CPU or GPU time.
	pub quick_suspend: bool,
}

impl Default for ControlStreamConfig {
	fn default() -> Self {
		Self {
			port: 47999,
			gamepad: GamepadConfig::default(),
			guest_join: GuestJoin::default(),
			guest_permission: GuestPermission::default(),
			owner_away: guests::OWNER_AWAY,
			commands: Vec::new(),
			quick_suspend: false,
		}
	}
}

/// Pause after a network error, so that one that stays doesn't keep a CPU core busy.
const NETWORK_ERROR_PAUSE: Duration = Duration::from_millis(100);

/// Shortest time before a lost message is repeated, in milliseconds. ENet waits longer when the
/// connection's round trips take longer. Its default of 5 seconds leaves a gamepad rumbling for as
/// long when the message to stop is lost.
const RESEND_TIMEOUT_MS: u32 = 150;

/// Time without an answer after which ENet gives up on a client, in milliseconds (its default).
const PEER_TIMEOUT_MS: u32 = 30_000;

/// ENet's retry limit (its default).
const PEER_TIMEOUT_LIMIT: u32 = 32;

/// Time without a packet from a client after which its held input is released: a game must not run
/// on with a pressed stick. Moonlight clients ping every 100 ms.
const CLIENT_SILENCE: Duration = Duration::from_secs(2);

/// Time without a packet from a client after which its gamepads are unplugged, so that a game that
/// pauses without its controller does. ENet can take [`PEER_TIMEOUT_MS`] to notice a lost client.
const CLIENT_GONE: Duration = Duration::from_secs(5);

const ENCRYPTION_TAG_LENGTH: usize = 16;
// Sequence number + tag + control message id.
const MINIMUM_ENCRYPTED_LENGTH: usize = 4 + ENCRYPTION_TAG_LENGTH + 4;

#[repr(u16)]
enum ControlMessageType {
	Encrypted = 0x0001,
	TerminationExtended = 0x0109,
	RumbleData = 0x010b,
	HdrMode = 0x010e,
	Ping = 0x0200,
	LossStats = 0x0201,
	FrameStats = 0x0204,
	InputData = 0x0206,
	RequestIdrFrame = 0x0302,
	InvalidateReferenceFrames = 0x0301,
	StartB = 0x0307,
	LtrFrameAck = 0x0350,
	RumbleTriggers = 0x5500,
	SetMotionEvent = 0x5501,
	SetTriggerEffect = 0x5503,
}

impl TryFrom<u16> for ControlMessageType {
	type Error = ();

	fn try_from(v: u16) -> Result<Self, Self::Error> {
		match v {
			x if x == Self::Encrypted as u16 => Ok(Self::Encrypted),
			x if x == Self::TerminationExtended as u16 => Ok(Self::TerminationExtended),
			x if x == Self::RumbleData as u16 => Ok(Self::RumbleData),
			x if x == Self::HdrMode as u16 => Ok(Self::HdrMode),
			x if x == Self::Ping as u16 => Ok(Self::Ping),
			x if x == Self::LossStats as u16 => Ok(Self::LossStats),
			x if x == Self::FrameStats as u16 => Ok(Self::FrameStats),
			x if x == Self::InputData as u16 => Ok(Self::InputData),
			x if x == Self::RequestIdrFrame as u16 => Ok(Self::RequestIdrFrame),
			x if x == Self::InvalidateReferenceFrames as u16 => Ok(Self::InvalidateReferenceFrames),
			x if x == Self::StartB as u16 => Ok(Self::StartB),
			x if x == Self::LtrFrameAck as u16 => Ok(Self::LtrFrameAck),
			x if x == Self::RumbleTriggers as u16 => Ok(Self::RumbleTriggers),
			x if x == Self::SetMotionEvent as u16 => Ok(Self::SetMotionEvent),
			x if x == Self::SetTriggerEffect as u16 => Ok(Self::SetTriggerEffect),
			_ => Err(()),
		}
	}
}

#[derive(Debug)]
enum ControlMessage<'a> {
	Encrypted(EncryptedControlMessage),
	TerminationExtended,
	RumbleData,
	HdrMode,
	Ping,
	LossStats,
	FrameStats,
	InputData(&'a [u8]),
	RequestIdrFrame,
	InvalidateReferenceFrames {
		first: u32,
		last: u32,
	},
	StartB,
	/// The client decoded the LTR frame with this frame index.
	LtrFrameAck {
		frame: u32,
	},
	RumbleTriggers,
	SetMotionEvent,
	SetTriggerEffect,
	/// A message type stock Moonlight does not define: an extension, or one this host ignores.
	Extension {
		kind: u16,
		body: &'a [u8],
	},
}

impl<'a> ControlMessage<'a> {
	fn from_bytes(buffer: &'a [u8]) -> Result<Self, ()> {
		if buffer.len() < 4 {
			tracing::warn!(
				"Expected control message to have at least 4 bytes, got {}",
				buffer.len()
			);
			return Err(());
		}

		let length = u16::from_le_bytes(buffer[2..4].try_into().unwrap());
		if length as usize != buffer.len() - 4 {
			tracing::warn!(
				"Received incorrect packet length: expecting {length} bytes, but buffer says it should be {} bytes.",
				buffer.len() - 4
			);
			return Err(());
		}

		let kind = u16::from_le_bytes(buffer[..2].try_into().unwrap());
		let Ok(message_type) = ControlMessageType::try_from(kind) else {
			return Ok(Self::Extension {
				kind,
				body: &buffer[4..],
			});
		};
		match message_type {
			ControlMessageType::Encrypted => {
				if buffer.len() < MINIMUM_ENCRYPTED_LENGTH {
					tracing::warn!(
						"Expected encrypted control message of at least {MINIMUM_ENCRYPTED_LENGTH} bytes, got buffer of {} bytes.",
						buffer.len()
					);
					return Err(());
				}

				let length = u16::from_le_bytes(buffer[2..4].try_into().unwrap());
				if (length as usize) < MINIMUM_ENCRYPTED_LENGTH {
					tracing::warn!(
						"Expected encrypted control message of at least {MINIMUM_ENCRYPTED_LENGTH} bytes, got reported length of {length} bytes."
					);
					return Err(());
				}

				let sequence_number = u32::from_le_bytes(buffer[4..8].try_into().unwrap());
				Ok(Self::Encrypted(EncryptedControlMessage {
					length,
					sequence_number,
					tag: buffer[8..8 + ENCRYPTION_TAG_LENGTH]
						.try_into()
						.map_err(|e| tracing::warn!("Failed to get tag from encrypted control message: {e}"))?,
					payload: buffer[8 + ENCRYPTION_TAG_LENGTH..].to_vec(),
				}))
			},
			ControlMessageType::Ping => Ok(Self::Ping),
			ControlMessageType::TerminationExtended => Ok(Self::TerminationExtended),
			ControlMessageType::RumbleData => Ok(Self::RumbleData),
			ControlMessageType::LossStats => Ok(Self::LossStats),
			ControlMessageType::FrameStats => Ok(Self::FrameStats),
			ControlMessageType::InputData => {
				// Length of the input event, excluding the length itself.
				let Some(length) = buffer.get(4..8) else {
					tracing::warn!("Input event message of {} bytes is too short.", buffer.len());
					return Err(());
				};
				let length = u32::from_be_bytes(length.try_into().unwrap());
				if length as usize != buffer.len() - 8 {
					tracing::warn!(
						"Failed to interpret input event message: expected {length} bytes, but buffer has {} bytes left.",
						buffer.len() - 8
					);
					return Err(());
				}

				Ok(Self::InputData(&buffer[8..]))
			},
			ControlMessageType::InvalidateReferenceFrames => {
				// Body (after the 4-byte type/length header), little-endian:
				//   firstFrameIndex(4), reserved1(4), lastFrameIndex(4), reserved2[3](12)
				// The client asks the host to stop referencing frames in the
				// range [first, last]. If the body is malformed, invalidate from
				// frame 0 so the encoder safely falls back to a full IDR.
				let (first, last) = if buffer.len() >= 16 {
					(
						u32::from_le_bytes(buffer[4..8].try_into().unwrap()),
						u32::from_le_bytes(buffer[12..16].try_into().unwrap()),
					)
				} else {
					(0, u32::MAX)
				};
				Ok(Self::InvalidateReferenceFrames { first, last })
			},
			ControlMessageType::RequestIdrFrame => Ok(Self::RequestIdrFrame),
			ControlMessageType::StartB => Ok(Self::StartB),
			ControlMessageType::LtrFrameAck => {
				// Body (after the 4-byte type/length header), little-endian: frameIndex(4) and
				// 4 reserved bytes. A short one is dropped: acknowledging the wrong frame would
				// make it the frame to recover from.
				let Some(frame) = buffer.get(4..8) else {
					tracing::debug!("LTR frame acknowledgement of {} bytes, dropped", buffer.len());
					return Err(());
				};
				Ok(Self::LtrFrameAck {
					frame: u32::from_le_bytes(frame.try_into().unwrap()),
				})
			},
			ControlMessageType::HdrMode => Ok(Self::HdrMode),
			ControlMessageType::RumbleTriggers => Ok(Self::RumbleTriggers),
			ControlMessageType::SetMotionEvent => Ok(Self::SetMotionEvent),
			ControlMessageType::SetTriggerEffect => Ok(Self::SetTriggerEffect),
		}
	}
}

#[derive(Debug)]
struct EncryptedControlMessage {
	length: u16,
	sequence_number: u32,
	tag: [u8; 16],
	payload: Vec<u8>,
}

impl EncryptedControlMessage {
	fn as_bytes(&self) -> Vec<u8> {
		let mut buffer = Vec::with_capacity(self.length as usize);

		buffer.extend((ControlMessageType::Encrypted as u16).to_le_bytes());
		buffer.extend(self.length.to_le_bytes());
		buffer.extend(self.sequence_number.to_le_bytes());
		buffer.extend(self.tag);
		buffer.extend(&self.payload);

		buffer
	}
}

/// The nonce of the encrypted control message `sequence_number` from `origin` (`H` for the host,
/// `C` for the client).
fn control_nonce(sequence_number: u32, origin: u8) -> [u8; 12] {
	let mut nonce = [0u8; 12];
	nonce[0..4].copy_from_slice(&sequence_number.to_le_bytes());
	nonce[10] = origin;
	nonce[11] = b'C';
	nonce
}

/// Encrypts a control message with the session's AEAD: AES-128-GCM under the launch key, or
/// ChaCha20-Poly1305 for a client that picked it.
fn encode_control(keys: &SessionKeyData, sequence_number: u32, payload: &[u8]) -> Result<Vec<u8>, ()> {
	let Some(aead) = Aead::session(keys.ciphers.cipher, keys) else {
		tracing::warn!(
			"Key length has {} bytes, but expected {} bytes.",
			keys.remote_input_key.len(),
			16
		);
		return Err(());
	};

	let mut payload = payload.to_vec();
	let tag = aead
		.seal(&control_nonce(sequence_number, b'H'), b"", &mut payload)
		.ok_or_else(|| tracing::warn!("Failed to encrypt control data."))?;

	if payload.is_empty() {
		tracing::warn!("Failed to encrypt control data.");
		return Err(());
	}

	let message = EncryptedControlMessage {
		length: std::mem::size_of::<u32>() as u16 // Sequence number.
			 + ENCRYPTION_TAG_LENGTH as u16   // Tag.
			 + payload.len() as u16, // Payload.
		sequence_number,
		tag,
		payload,
	};

	Ok(message.as_bytes())
}

/// Open a control message of the client that has `keys`. `None` for one that is not sealed with
/// them: anybody on the network can send one, and every client seals its messages for the app
/// version in `/serverinfo`.
fn open_message(keys: &SessionKeyData, data: &[u8]) -> Option<Vec<u8>> {
	let Ok(ControlMessage::Encrypted(message)) = ControlMessage::from_bytes(data) else {
		tracing::debug!("Refusing a control message that is not encrypted.");
		return None;
	};
	let mut payload = message.payload;
	let nonce = control_nonce(message.sequence_number, b'C');
	let opened =
		Aead::session(keys.ciphers.cipher, keys).is_some_and(|aead| aead.open(&nonce, b"", &mut payload, &message.tag));
	if !opened {
		tracing::warn!("Failed to decrypt a control message ({:?}).", keys.ciphers.cipher);
		return None;
	}
	Some(payload)
}

/// Context passed to the control stream from Session.
#[derive(Clone)]
pub(crate) struct ControlStreamContext {
	pub keys_rx: SessionKeysReceiver,
	pub hdr: bool,
	/// The client asked for capture times, so it sends capture clock probes.
	pub capture_timing: bool,
	/// The state of the app's start, for a client that covers the stream until the window is up.
	pub launch_curtain: Arc<launch_curtain::LaunchCurtain>,
	/// The luminance of the client's display at launch, as it measured it.
	pub display_luminance: Option<ferriscope::DisplayLuminance>,
	/// The file system of the app's sandbox.
	pub sandbox_root: Option<std::path::PathBuf>,
	/// USB forwarding.
	pub usb: Option<Arc<crate::usb::UsbHost>>,
}

impl ControlStreamContext {
	/// Create a `ControlStreamContext` from a session context and the *effective*
	/// HDR flag reported by the compositor after launch.
	///
	/// `hdr_effective` may differ from `ctx.hdr` when the client requested HDR but
	/// the GPU does not support an HDR-capable DMA-BUF format (compositor falls back
	/// to SDR and reports `hdr = false` in `CompositorReady`).
	pub fn new(ctx: &SessionContext, hdr_effective: bool, capture_timing: bool) -> Self {
		Self {
			keys_rx: ctx.keys.clone_rx().expect("session keys not initialized"),
			hdr: hdr_effective,
			capture_timing,
			launch_curtain: Arc::new(launch_curtain::LaunchCurtain::new(
				ctx.extensions.launch_curtain,
				std::time::Instant::now(),
			)),
			display_luminance: ctx
				.extensions
				.hdr_calibration
				.map(|calibration| calibration.display_luminance()),
			sandbox_root: None,
			usb: None,
		}
	}
}

pub(crate) struct ControlStream {
	stop: ShutdownManager<SessionShutdownReason>,
	input_handler: Arc<InputHandler>,
	commands: Vec<crate::server_commands::ServerCommand>,
	/// Whether the device that plays may pause the game.
	quick_suspend: bool,
	host: Host,
}

impl ControlStream {
	pub fn new(
		config: ControlStreamConfig,
		address: String,
		compositor_input: CompositorInput,
		device_tag: String,
		input_permissions: Arc<std::sync::atomic::AtomicU32>,
		stop_session_manager: ShutdownManager<SessionShutdownReason>,
		prepared_controllers: Vec<crate::extensions::PreparedController>,
	) -> Result<Self, ()> {
		let input_handler = Arc::new(InputHandler::new(
			compositor_input,
			stop_session_manager.clone(),
			config.gamepad.clone(),
			device_tag,
			input_permissions,
			prepared_controllers,
		)?);

		let socket_address = SocketAddr::new(
			address
				.parse()
				.map_err(|e| tracing::warn!("Failed to parse address ({}): {e}", address))?,
			config.port,
		);

		let host_config = HostConfig {
			peer_count: 128,
			channel_limit: 0x30,
			// Roaming and direct input datagrams share the port with ENet.
			intercept: Some(|datagram| roaming::is_roaming(datagram) || repeat_input::is_direct_input(datagram)),
			..Default::default()
		};

		let host =
			Host::bind(socket_address, host_config).map_err(|e| tracing::error!("Failed to create enet host: {e}"))?;

		tracing::debug!("Listening for control messages on {:?}", socket_address);

		Ok(Self {
			stop: stop_session_manager,
			input_handler,
			host,
			commands: config.commands,
			quick_suspend: config.quick_suspend,
		})
	}

	/// The session's input handler, which a browser uses too.
	pub fn input_handler(&self) -> Arc<InputHandler> {
		self.input_handler.clone()
	}

	/// `kick` ends the stream of the connected Moonlight client (a browser took over).
	#[allow(clippy::too_many_arguments)]
	pub fn start(
		self,
		stream_timeout: u64,
		owner_away: u64,
		context: ControlStreamContext,
		video_handle: VideoStreamHandle,
		audio_trigger: StartSignal,
		hdr_metadata_rx: watch::Receiver<HdrModeState>,
		keepalive: KeepAlive,
		kick: Arc<AtomicBool>,
		guest_links: GuestLinks,
		quick_suspend: Arc<crate::session::quick_suspend::QuickSuspend>,
		dvr: Option<Arc<crate::dvr::Dvr>>,
	) {
		let Self {
			stop: stop_session_manager,
			input_handler,
			host,
			commands,
			quick_suspend: quick_suspend_on,
		} = self;
		let quick_suspend = quick_suspend_on.then_some(quick_suspend);

		tokio::spawn(async move {
			run_control_loop(
				stream_timeout,
				owner_away,
				host,
				video_handle,
				audio_trigger,
				context,
				input_handler,
				stop_session_manager,
				hdr_metadata_rx,
				keepalive,
				kick,
				guest_links,
				commands,
				quick_suspend,
				dvr,
			)
			.await;
		});
	}
}

/// Build the payload for an HDR mode control message (type 0x010e).
///
/// Format matches Sunshine's `control_hdr_mode_t`:
/// - u16 LE: message type (0x010e)
/// - u16 LE: payload length (1 + 30 = 31 bytes for metadata)
/// - u8: enabled (1 = HDR on, 0 = HDR off)
/// - SS_HDR_METADATA: 30 bytes (15 x u16 LE fields: display primaries,
///   white point, luminance, content light levels, padding). Populated
///   from the provided metadata, or zeroed when `metadata` is `None`.
fn build_hdr_mode_payload(enabled: bool, metadata: Option<&HdrMetadata>) -> Vec<u8> {
	let metadata_size = 30u16; // SS_HDR_METADATA: 15 x u16 fields
	let payload_len = 1 + metadata_size; // enabled byte + metadata
	let mut buf = Vec::with_capacity(4 + payload_len as usize);
	buf.extend((ControlMessageType::HdrMode as u16).to_le_bytes());
	buf.extend(payload_len.to_le_bytes());
	buf.push(if enabled { 1 } else { 0 });

	if let Some(m) = metadata {
		// Display primaries (RGB order).
		for &(x, y) in &m.display_primaries {
			buf.extend(x.to_le_bytes());
			buf.extend(y.to_le_bytes());
		}
		// White point.
		buf.extend(m.white_point.0.to_le_bytes());
		buf.extend(m.white_point.1.to_le_bytes());
		// Max display luminance (convert from 0.0001 cd/m² to nits).
		buf.extend(((m.max_luminance / 10000).min(u16::MAX as u32) as u16).to_le_bytes());
		// Min display luminance (0.0001 cd/m² maps to 1/10000th nit).
		buf.extend((m.min_luminance.min(u16::MAX as u32) as u16).to_le_bytes());
		// Content light levels (direct copy, already in nits).
		buf.extend(m.max_cll.to_le_bytes());
		buf.extend(m.max_fall.to_le_bytes());
		// maxFullFrameLuminance (not available from Wayland protocol).
		buf.extend(0u16.to_le_bytes());
		// Padding.
		buf.extend([0u8; 4]);
	} else {
		buf.extend(std::iter::repeat_n(0u8, metadata_size as usize));
	}

	buf
}

/// Build the payload for a termination extended control message.
///
/// The encrypted protocol uses V2 framing: `type(u16 LE) + length(u16 LE) + data`.
/// The client strips the length field after decryption (V2 → V1 conversion) and
/// then reads a 4-byte big-endian error code. Known NVST_DISCONN values are mapped
/// to client-side error constants (e.g. `0x80030023` → graceful termination).
fn build_termination_payload(error_code: u32) -> Vec<u8> {
	let payload_len = 4u16; // 4 bytes for error code.
	let mut buf = Vec::with_capacity(4 + payload_len as usize);
	buf.extend((ControlMessageType::TerminationExtended as u16).to_le_bytes());
	buf.extend(payload_len.to_le_bytes());
	buf.extend(error_code.to_be_bytes());
	buf
}

/// Handle a message of a guest: what every client may send, and answers to what only the owner
/// may.
async fn guest_message(guest: &mut ConnectedGuest, data: &[u8]) {
	let opened = open_message(&guest.client.keys_rx.borrow(), data);
	let Some(Ok(message)) = opened.as_deref().map(ControlMessage::from_bytes) else {
		return;
	};
	guest.held_input.packet_arrived(Instant::now());
	let Some(ControlMessage::Extension { kind, body }) = guest.client.handle(message).await else {
		return;
	};
	let answer = match kind {
		screen_change::SCREEN_CHANGE_MESSAGE => screen_change::answer(body, None).map(|answer| answer.to_vec()),
		crate::usb::message::MESSAGE => crate::usb::guest_answer(body),
		_ => None,
	};
	if let Some(answer) = answer {
		guest.client.extension(kind, answer);
	}
}

/// End a guest's streams, and tell its device the stream ended without an error.
fn end_guest(host: &mut Host, peer_id: tokio_enet::PeerId, mut guest: ConnectedGuest, reason: SessionShutdownReason) {
	guest.client.send_termination(host, None);
	guest.link.end(reason);
	if let Some(peer) = host.peer_mut(peer_id) {
		peer.disconnect_later(0);
	}
}

/// Send a cursor message to the owner's device.
fn send_cursor(host: &mut Host, owner: &mut Client, message: cursor::Message) {
	let mode = if message.reliable {
		PacketMode::ReliableSequenced
	} else {
		PacketMode::Unsequenced
	};
	let command = FeedbackCommand::Extension {
		kind: message.kind,
		body: message.body,
	};
	owner.send(host, &command.as_packet(), mode);
}

/// The owner's device connected its control stream as `peer_id`.
fn owner_connected(
	owner: &mut Client,
	peer_id: tokio_enet::PeerId,
	features: &mut OwnerFeatures,
	guest_links: &GuestLinks,
) {
	owner.peer = Some(peer_id);
	owner.repeat_input.connected();
	features.connected();
	guest_links.set_owner_connected(true);
	owner.video.set_away(false);
}

/// Whether a client may hold input, and since when it is silent.
struct HeldInput {
	last_packet: Instant,
	released: bool,
	unplugged: bool,
}

impl HeldInput {
	fn new(now: Instant) -> Self {
		Self {
			last_packet: now,
			released: true,
			unplugged: true,
		}
	}

	fn packet_arrived(&mut self, now: Instant) {
		self.last_packet = now;
		self.released = false;
		self.unplugged = false;
	}

	fn is_silent(&self, now: Instant) -> bool {
		now.saturating_duration_since(self.last_packet) >= CLIENT_SILENCE
	}

	/// Release what the device holds, unless that happened since its last packet.
	async fn release(&mut self, input_handler: &InputHandler) {
		if !std::mem::replace(&mut self.released, true) {
			input_handler.release_all().await;
		}
	}

	/// Whether the gamepads have to be unplugged now, which happens once in each silence.
	fn must_unplug(&mut self, now: Instant) -> bool {
		let gone = now.saturating_duration_since(self.last_packet) >= CLIENT_GONE;
		gone && !std::mem::replace(&mut self.unplugged, true)
	}

	/// Release what a silent device holds, and unplug the gamepads of one that is gone.
	async fn check_silence(&mut self, now: Instant, input_handler: &InputHandler) {
		if self.is_silent(now) {
			self.release(input_handler).await;
		}
		if self.must_unplug(now) {
			input_handler.client_left().await;
		}
	}

	/// The same for a guest, without waiting for its input handler.
	fn check_guest_silence(&mut self, now: Instant, input_handler: &InputHandler) {
		if self.is_silent(now) && !std::mem::replace(&mut self.released, true) {
			input_handler.release_guest();
		}
		if self.must_unplug(now) {
			input_handler.unplug_guest();
		}
	}

	/// The owner's device connected. Whoever streamed before it, a browser included, can have left
	/// input held and gamepads plugged in.
	async fn connected(&mut self, input_handler: &InputHandler) {
		input_handler.client_connected().await;
		*self = Self::new(Instant::now());
	}
}

/// The longest wait before the control loop looks for changes in the session that do not wake it.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

#[allow(clippy::too_many_arguments)]
async fn run_control_loop(
	stream_timeout: u64,
	owner_away: u64,
	mut host: Host,
	video_handle: VideoStreamHandle,
	audio_trigger: StartSignal,
	context: ControlStreamContext,
	input_handler: Arc<InputHandler>,
	stop_session_manager: ShutdownManager<SessionShutdownReason>,
	hdr_metadata_rx: watch::Receiver<HdrModeState>,
	keepalive: KeepAlive,
	kick: Arc<AtomicBool>,
	guest_links: GuestLinks,
	commands: Vec<crate::server_commands::ServerCommand>,
	quick_suspend: Option<Arc<crate::session::quick_suspend::QuickSuspend>>,
	dvr: Option<Arc<crate::dvr::Dvr>>,
) {
	// Trigger session shutdown when the control stream stops.
	let _session_stop_token = stop_session_manager.trigger_shutdown_token(SessionShutdownReason::ControlStreamStopped);
	let _delay_stop = stop_session_manager.delay_shutdown_token();

	keepalive.touch();
	let timeout = Duration::from_secs(stream_timeout);
	let owner_away = Duration::from_secs(owner_away);
	// When a guest was connected last.
	let mut guest_seen: Option<Instant> = None;

	let mut owner = Client::owner(
		context.keys_rx.clone(),
		video_handle.clone(),
		audio_trigger,
		input_handler.clone(),
		context.hdr.then_some(hdr_metadata_rx),
	);
	let mut features = OwnerFeatures::new(
		&context,
		owner.feedback_tx.clone(),
		video_handle.clone(),
		input_handler,
		commands,
		quick_suspend,
		dvr,
	);

	// Moves the session when the client's address changes.
	let mut roaming = roaming::Roaming::new();
	// Peers that connected without connect data. Anybody can, so the client takes its place only
	// once a message of it opens with its key.
	let mut unproven: HashSet<tokio_enet::PeerId> = HashSet::new();
	// The guests' peers.
	let mut guests = ConnectedGuests::new();
	let mut network_failing = false;
	let mut owner_input = HeldInput::new(Instant::now());

	while !stop_session_manager.is_shutdown_triggered() {
		// Stop when nobody streams any more, or the owner's device stayed away too long.
		if !guests.is_empty() {
			guest_seen = Some(Instant::now());
		}
		let guests_quiet = guest_seen.map_or(Duration::MAX, |seen| seen.elapsed());
		match guests::alone(keepalive.elapsed(), guests_quiet, timeout, owner_away) {
			Some(guests::Alone::NoClient) => {
				tracing::info!("Stopping because no client was connected for {stream_timeout} seconds.");
				break;
			},
			Some(guests::Alone::OwnerAway) => {
				tracing::info!(
					"Stopping because the owner's device was away for {} seconds while guests streamed.",
					owner_away.as_secs()
				);
				break;
			},
			None => {},
		}

		// A guest that went silent, or whose streams stopped, leaves.
		for peer_id in guests::silent(&guests, timeout) {
			if let Some(guest) = guests.remove(&peer_id) {
				tracing::info!(
					"Guest {} left: no word for {stream_timeout} seconds, or its streams stopped.",
					guest.link.name
				);
				end_guest(&mut host, peer_id, guest, SessionShutdownReason::GuestLeft);
			}
		}

		// A browser took over: end the Moonlight client's stream, as a server shutdown would.
		if kick.swap(false, Ordering::Relaxed) && owner.peer.is_some() {
			tracing::info!("A browser took over the session; ending the Moonlight client's stream.");
			guest_links.set_owner_connected(false);
			owner_input.release(&owner.input).await;
			// The cursor and the frame timing go back to the session, for the browser.
			features.left();
			owner.stream.reset();
			owner.send_termination(&mut host, None);
			owner.peer = None;
		}

		// What changed in the session, for the owner's device.
		features.poll(owner.peer.is_some());
		for message in features.cursor() {
			send_cursor(&mut host, &mut owner, message);
		}

		// Send what waits for each client, with its keys.
		for client in guests.values_mut().map(|guest| &mut guest.client).chain([&mut owner]) {
			client.send_feedback(&mut host);
			client.confirm_input(&mut host, Instant::now());
			client.send_hdr(&mut host, || features.hdr_fallback());
		}

		// Wake up for a confirmation of repeated input that is due before.
		let confirm_at = guests
			.values()
			.filter_map(|guest| guest.client.confirm_at())
			.chain(owner.confirm_at())
			.min();
		let wait = confirm_at.map_or(Duration::MAX, |at| {
			at.saturating_duration_since(std::time::Instant::now())
		});
		// New feedback (rumble, a pad's haptics every 1 ms) interrupts the wait. That is safe:
		// `service` then waits for a packet, or for room in the socket's send buffer, and ENet
		// repeats what a full buffer loses.
		let feedback = std::future::poll_fn(|cx| {
			let mut clients = guests.values_mut().map(|guest| &mut guest.client).chain([&mut owner]);
			if clients.any(|client| client.poll_feedback(cx).is_ready()) {
				Poll::Ready(())
			} else {
				Poll::Pending
			}
		});
		let serviced = tokio::select! {
			biased;
			serviced = host.service(wait.min(POLL_INTERVAL)) => serviced,
			() = feedback => Ok(None),
		};
		// A network error may not end the session, because the game ends with it. If the client is
		// really gone, the timeout above stops the session.
		if let Err(e) = &serviced
			&& !network_failing
		{
			tracing::warn!("Control stream network error, waiting for it to pass: {e}");
		}
		network_failing = serviced.is_err();

		// Only when no packet waits, so that a pause of this loop does not count as silence.
		if !matches!(serviced, Ok(Some(_))) {
			let now = Instant::now();
			if owner.peer.is_some() {
				owner_input.check_silence(now, &owner.input).await;
			}
			for guest in guests.values_mut() {
				guest.held_input.check_guest_silence(now, &guest.client.input);
			}
		}

		match serviced {
			Ok(Some(Event::Connect { peer_id, data })) => {
				if let Some(peer) = host.peer_mut(peer_id) {
					peer.set_timeout(PEER_TIMEOUT_LIMIT, RESEND_TIMEOUT_MS, PEER_TIMEOUT_MS);
				}
				let ids = context.keys_rx.borrow().ids;
				tracing::debug!(
					"Control connect with data {data} (this client's: {}).",
					ids.connect_data
				);
				match ids.connect(data) {
					Connect::Legacy if owner.peer.is_some() && !guests.is_empty() => {
						// A client without IDs beside a guest: it cannot be told from a guest, so it
						// does not replace the owner.
						tracing::info!("Refusing a control connection without IDs while a guest streams.");
						host.disconnect_now(peer_id, 0);
					},
					Connect::Legacy => {
						unproven.insert(peer_id);
					},
					Connect::Ours => {
						owner_connected(&mut owner, peer_id, &mut features, &guest_links);
						owner_input.connected(&owner.input).await;
					},
					Connect::Other => match guest_links.find(data) {
						Some(link) => {
							tracing::info!("Guest {} connected to the control stream.", link.name);
							let client = Client::guest(&link, peer_id, context.hdr);
							if let Some(body) = context.launch_curtain.for_guest() {
								let _ = client.feedback_tx.try_send(FeedbackCommand::Extension {
									kind: launch_curtain::LAUNCH_CURTAIN_MESSAGE,
									body,
								});
							}
							guests.insert(
								peer_id,
								ConnectedGuest {
									link,
									client,
									held_input: HeldInput::new(Instant::now()),
								},
							);
						},
						None => {
							// A client from an earlier connection: the session is another client's now.
							tracing::info!("Refusing a control connection for another client.");
							host.disconnect_now(peer_id, 0);
						},
					},
				}
			},
			Ok(Some(Event::Disconnect { peer_id, .. })) => {
				unproven.remove(&peer_id);
				if let Some(guest) = guests.remove(&peer_id) {
					tracing::info!("Guest {} disconnected.", guest.link.name);
					guest.link.end(SessionShutdownReason::GuestLeft);
				} else if owner.peer == Some(peer_id) {
					owner.peer = None;
					guest_links.set_owner_connected(false);
					video_handle.set_away(true);
					owner.input.client_left().await;
					features.left();
					owner.stream.reset();
				}
			},
			Ok(Some(Event::Intercepted { data, .. })) if repeat_input::is_direct_input(&data) => {
				let now = Instant::now();
				if owner.direct_input(&data, now).await {
					owner_input.packet_arrived(now);
				} else {
					for guest in guests.values_mut() {
						if guest.client.direct_input(&data, now).await {
							guest.held_input.packet_arrived(now);
							break;
						}
					}
				}
			},
			Ok(Some(Event::Intercepted { address, data })) => {
				let current = owner
					.peer
					.and_then(|peer_id| Some((peer_id, host.peer(peer_id)?.address())));
				let launch_key = context.keys_rx.borrow().remote_input_key.clone();
				match roaming.handle(
					&launch_key,
					&data,
					address,
					current.map(|(_, address)| address),
					std::time::Instant::now(),
				) {
					Some(roaming::Action::Reply(answer)) => {
						let _ = host.send_to(&answer, address).await;
					},
					Some(roaming::Action::Move(answer)) => {
						if let Some((peer_id, old)) = current {
							host.set_peer_address(peer_id, address);
							tracing::info!("client roamed {old} -> {address}");
							let _ = host.send_to(&answer, address).await;
							// Media follows the client's next pings; its first frame there is a
							// key frame.
							video_handle.request_idr_frame();
						}
					},
					None => {},
				}
			},
			Ok(Some(Event::Receive {
				peer_id, ref packet, ..
			})) => {
				if let Some(guest) = guests.get_mut(&peer_id) {
					guest_message(guest, packet.data()).await;
					continue;
				}
				let Some(opened) = open_message(&context.keys_rx.borrow(), packet.data()) else {
					continue;
				};
				if unproven.remove(&peer_id) {
					owner_connected(&mut owner, peer_id, &mut features, &guest_links);
					owner_input.connected(&owner.input).await;
				}
				// A message of a connection the client left would count for the one it has now.
				if owner.peer != Some(peer_id) {
					continue;
				}
				owner_input.packet_arrived(Instant::now());
				let Ok(control_message) = ControlMessage::from_bytes(&opened) else {
					continue;
				};
				tracing::trace!("Received control message: {control_message:?}");

				let Some(control_message) = owner.handle(control_message).await else {
					continue;
				};
				match control_message {
					ControlMessage::Ping => {
						keepalive.touch();
					},
					ControlMessage::HdrMode => {
						tracing::info!("Received HdrMode toggle from client");
					},
					ControlMessage::Extension { kind, body } => {
						features.handle(kind, body, !guests.is_empty());
					},
					skipped_message => {
						tracing::trace!("Skipped control message: {skipped_message:?}");
					},
				};
			},
			Ok(None) => (),
			Err(_) => tokio::time::sleep(NETWORK_ERROR_PAUSE).await,
		}
	}

	features.left();
	owner.stream.reset();
	tracing::debug!("Control stream stopped.");

	// Tell the client why the stream ended before closing the connection.
	owner.send_termination(&mut host, stop_session_manager.shutdown_reason());
	for (peer_id, guest) in guests.drain() {
		end_guest(&mut host, peer_id, guest, SessionShutdownReason::ManagerShutdown);
	}
	guest_links.end_all(SessionShutdownReason::ManagerShutdown);
	let _ = host.flush().await;

	// Explicitly drop the ENet host before the delay shutdown token
	// to ensure the socket is released before wait_shutdown_complete
	// returns. Without this, the next session's control stream may
	// fail to bind to the same port.
	drop(host);
}

#[cfg(test)]
mod tests {
	use std::sync::atomic::AtomicU32;

	use tokio_enet::Packet;

	use super::input::virtual_pad::fake_kernel;
	use super::*;
	use crate::clients::Permissions;

	/// A running control loop and what the session keeps of it.
	struct TestStream {
		address: SocketAddr,
		device_tag: String,
		input: Arc<InputHandler>,
		keys: watch::Sender<SessionKeyData>,
		keepalive: KeepAlive,
		guests: GuestLinks,
		stop: ShutdownManager<SessionShutdownReason>,
	}

	impl TestStream {
		fn start() -> Self {
			Self::start_with(Vec::new())
		}

		fn start_with(prepared: Vec<crate::extensions::PreparedController>) -> Self {
			static STREAMS: AtomicU32 = AtomicU32::new(0);
			let device_tag = format!("test{}/", STREAMS.fetch_add(1, Ordering::Relaxed));
			let stop = ShutdownManager::new();
			let host = new_host();
			let address = host.local_addr().unwrap();
			let input = InputHandler::new(
				CompositorInput::new(1920, 1080),
				stop.clone(),
				GamepadConfig::default(),
				device_tag.clone(),
				Arc::new(AtomicU32::new(Permissions::SESSION)),
				prepared,
			);
			let input = Arc::new(input.unwrap());
			let (keys, keys_rx) = watch::channel(SessionKeyData::new(vec![0; 16], 0));
			let keepalive = KeepAlive::new();
			let guests = GuestLinks::default();
			tokio::spawn(run_control_loop(
				60,
				0,
				host,
				VideoStreamHandle::for_tests(),
				StartSignal::new(),
				ControlStreamContext {
					keys_rx,
					hdr: true,
					capture_timing: false,
					launch_curtain: Arc::new(launch_curtain::LaunchCurtain::new(false, Instant::now())),
					display_luminance: None,
					sandbox_root: None,
					usb: None,
				},
				input.clone(),
				stop.clone(),
				watch::channel(HdrModeState::new(false)).1,
				keepalive.clone(),
				Arc::new(AtomicBool::new(false)),
				guests.clone(),
				Vec::new(),
				None,
				None,
			));
			Self {
				address,
				device_tag,
				input,
				keys,
				keepalive,
				guests,
				stop,
			}
		}

		/// The names of the session's pads that are plugged in.
		fn pads(&self) -> Vec<String> {
			fake_kernel::plugged(&self.device_tag)
		}

		/// A guest that may use the keyboard and controllers, with its input handler.
		async fn connect_guest(&self) -> (TestClient, Arc<InputHandler>) {
			let keys = SessionKeyData::new(vec![1; 16], 1);
			let stop = ShutdownManager::new();
			let device_input = Permissions::KEYBOARD | Permissions::CONTROLLER;
			let permissions = Arc::new(AtomicU32::new(device_input));
			let input = self.input.guest(1, stop.clone(), permissions, (1280, 720), None, false);
			let input = Arc::new(input.unwrap());
			self.guests.add(Arc::new(guests::GuestLink {
				device_input,
				keys_rx: watch::channel(keys.clone()).1,
				video: VideoStreamHandle::for_tests(),
				audio_start: StartSignal::new(),
				stop,
				id: 1,
				name: "guest".to_string(),
				input: input.clone(),
				media: guests::GuestMedia::Full,
				microphone: None,
				fingerprint: "guest".to_string(),
				second_screen: false,
			}));
			(Self::connect_with(self.address, keys).await, input)
		}

		/// The owner's device, connected through `address`.
		async fn connect(&self, address: SocketAddr) -> TestClient {
			let keys = self.keys.borrow().clone();
			Self::connect_with(address, keys).await
		}

		async fn connect_with(address: SocketAddr, keys: SessionKeyData) -> TestClient {
			let mut host = new_host();
			let peer = host.connect(address, 1, keys.ids.connect_data).unwrap();
			let mut client = TestClient {
				host,
				peer,
				keys,
				sequence_number: 0,
			};
			client
				.wait_for("the connection", |event| matches!(event, Some(Event::Connect { .. })))
				.await;
			client
		}

		/// Ping, and wait until the host has handled that and everything before it.
		async fn ping(&self, client: &mut TestClient) {
			let sent = Instant::now();
			client.send(&[0x00, 0x02, 0x00, 0x00]);
			client
				.wait_for("the ping", |_| {
					let since_sent = sent.elapsed();
					self.keepalive.elapsed() < since_sent
				})
				.await;
		}
	}

	impl Drop for TestStream {
		fn drop(&mut self) {
			let _ = self.stop.trigger_shutdown(SessionShutdownReason::ManagerShutdown);
		}
	}

	struct TestClient {
		host: Host,
		peer: tokio_enet::PeerId,
		keys: SessionKeyData,
		sequence_number: u32,
	}

	impl TestClient {
		fn send(&mut self, message: &[u8]) {
			let sealed = seal(&self.keys, self.sequence_number, message);
			self.sequence_number += 1;
			self.send_plain(&sealed);
		}

		fn send_plain(&mut self, data: &[u8]) {
			let packet = Packet::new(data, PacketMode::ReliableSequenced);
			self.host.peer_mut(self.peer).unwrap().send(0, packet).unwrap();
		}

		/// Service the connection until `done`, which gets every event and also runs without one.
		async fn wait_for(&mut self, what: &str, mut done: impl FnMut(Option<Event>) -> bool) {
			tokio::time::timeout(Duration::from_secs(20), async {
				while !done(self.host.service(Duration::from_millis(10)).await.unwrap()) {}
			})
			.await
			.unwrap_or_else(|_| panic!("timed out waiting for {what}"));
		}
	}

	fn new_host() -> Host {
		let config = HostConfig {
			peer_count: 2,
			channel_limit: 0x30,
			..Default::default()
		};
		Host::bind("127.0.0.1:0".parse().unwrap(), config).unwrap()
	}

	/// Forward datagrams between a client and `host`, except those to the client that `pass`
	/// refuses. Returns the address to connect to.
	async fn relay(host: SocketAddr, mut pass: impl FnMut(&[u8]) -> bool + Send + 'static) -> SocketAddr {
		let client_side = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
		let host_side = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
		host_side.connect(host).await.unwrap();
		let address = client_side.local_addr().unwrap();
		tokio::spawn(async move {
			let mut client = None;
			let (mut to_host, mut to_client) = ([0; 2048], [0; 2048]);
			loop {
				tokio::select! {
					Ok((length, from)) = client_side.recv_from(&mut to_host) => {
						client = Some(from);
						let _ = host_side.send(&to_host[..length]).await;
					},
					Ok(length) = host_side.recv(&mut to_client) => {
						if let Some(client) = client && pass(&to_client[..length]) {
							let _ = client_side.send_to(&to_client[..length], client).await;
						}
					},
				}
			}
		});
		address
	}

	/// A control message as the client with `keys` sends it.
	fn seal(keys: &SessionKeyData, sequence_number: u32, message: &[u8]) -> Vec<u8> {
		let mut payload = message.to_vec();
		let tag = Aead::session(keys.ciphers.cipher, keys)
			.unwrap()
			.seal(&control_nonce(sequence_number, b'C'), b"", &mut payload)
			.unwrap();
		EncryptedControlMessage {
			length: (4 + ENCRYPTION_TAG_LENGTH + payload.len()) as u16,
			sequence_number,
			tag,
			payload,
		}
		.as_bytes()
	}

	/// Longer than ENet's own messages, shorter than an encrypted message.
	const MESSAGE_DATAGRAM: usize = 40;

	#[tokio::test]
	async fn a_lost_message_is_repeated_soon() {
		let stream = TestStream::start();
		let lose_next = Arc::new(AtomicBool::new(false));
		let address = relay(stream.address, {
			let lose_next = lose_next.clone();
			move |data| data.len() <= MESSAGE_DATAGRAM || !lose_next.swap(false, Ordering::Relaxed)
		})
		.await;
		let mut client = stream.connect(address).await;
		stream.ping(&mut client).await;

		lose_next.store(true, Ordering::Relaxed);
		let sent = Instant::now();
		// The host answers the start of the streams with the HDR mode.
		client.send(&[0x07, 0x03, 0x00, 0x00]);
		client
			.wait_for("the HDR mode", |event| matches!(event, Some(Event::Receive { .. })))
			.await;
		let took = sent.elapsed();
		assert!(!lose_next.load(Ordering::Relaxed), "nothing was lost");
		assert!(took < Duration::from_secs(5), "took {took:?}");
	}

	/// The key A, pressed.
	const KEY_DOWN: [u8; 18] = [0x06, 0x02, 14, 0, 0, 0, 0, 10, 0x03, 0, 0, 0, 0x00, 0x41, 0x80, 0, 0, 0];

	#[tokio::test]
	async fn a_disconnect_releases_held_input() {
		let stream = TestStream::start();
		let mut client = stream.connect(stream.address).await;
		client.send(&KEY_DOWN);
		stream.ping(&mut client).await;
		assert!(stream.input.holds_a_key());

		client.host.peer_mut(client.peer).unwrap().disconnect(0);
		client.wait_for("the release", |_| !stream.input.holds_a_key()).await;
	}

	/// The old connection of a client that lost its network lives on for 30 seconds.
	#[tokio::test]
	async fn a_new_connection_releases_held_input() {
		let stream = TestStream::start();
		let mut client = stream.connect(stream.address).await;
		client.send(&KEY_DOWN);
		stream.ping(&mut client).await;
		assert!(stream.input.holds_a_key());

		let mut client = stream.connect(stream.address).await;
		stream.ping(&mut client).await;
		assert!(!stream.input.holds_a_key());
	}

	#[tokio::test]
	async fn a_silent_client_loses_held_input() {
		let stream = TestStream::start();
		let mut client = stream.connect(stream.address).await;
		client.send(&KEY_DOWN);
		stream.ping(&mut client).await;
		assert!(stream.input.holds_a_key());

		// ENet still answers for the client, so the connection stays.
		client.wait_for("the release", |_| !stream.input.holds_a_key()).await;
		assert!(stream.keepalive.elapsed() >= CLIENT_SILENCE - Duration::from_millis(100));

		client.send(&KEY_DOWN);
		stream.ping(&mut client).await;
		assert!(stream.input.holds_a_key(), "the client can go on after its silence");
	}

	#[tokio::test]
	async fn a_silent_guest_loses_held_input() {
		let stream = TestStream::start();
		let (mut guest, input) = stream.connect_guest().await;
		guest.send(&KEY_DOWN);
		guest.wait_for("the key", |_| input.holds_a_key()).await;

		// ENet still answers for the guest, so the connection stays.
		let pressed = Instant::now();
		guest.wait_for("the release", |_| !input.holds_a_key()).await;
		assert!(pressed.elapsed() >= CLIENT_SILENCE - Duration::from_millis(100));

		guest.send(&KEY_DOWN);
		guest.wait_for("the key again", |_| input.holds_a_key()).await;
	}

	/// An input message with an event of `kind`.
	fn input_message(kind: u32, payload: &[u8]) -> Vec<u8> {
		let event_length = 4 + payload.len();
		let mut message = vec![0x06, 0x02];
		message.extend((4 + event_length as u16).to_le_bytes());
		message.extend((event_length as u32).to_be_bytes());
		message.extend(kind.to_le_bytes());
		message.extend(payload);
		message
	}

	/// Controller 0 arrives: a PlayStation controller without extras.
	fn controller_arrival() -> Vec<u8> {
		input_message(0x5500_0004, &[0, 0x02, 0, 0, 0, 0, 0, 0])
	}

	/// The player presses A on controller 0, the only one.
	fn controller_press() -> Vec<u8> {
		let mut payload = [0; 26];
		payload[4] = 1;
		payload[9] = 0x10;
		input_message(0x0c, &payload)
	}

	const DUALSENSE: &str = "Moonshine PS5 controller";

	fn is_one_dualsense(pads: &[String]) -> bool {
		matches!(pads, [name] if name.starts_with(DUALSENSE))
	}

	#[tokio::test]
	async fn a_disconnect_unplugs_the_controllers() {
		let stream = TestStream::start();
		let mut client = stream.connect(stream.address).await;
		client.send(&controller_arrival());
		client.wait_for("the pad", |_| is_one_dualsense(&stream.pads())).await;

		let left = Instant::now();
		client.host.peer_mut(client.peer).unwrap().disconnect(0);
		client.wait_for("the unplugging", |_| stream.pads().is_empty()).await;
		assert!(left.elapsed() < CLIENT_SILENCE, "only the silence unplugged it");
	}

	#[tokio::test]
	async fn a_new_connection_unplugs_the_controllers_of_the_last_one() {
		let stream = TestStream::start();
		let mut client = stream.connect(stream.address).await;
		client.send(&controller_arrival());
		client.wait_for("the pad", |_| is_one_dualsense(&stream.pads())).await;

		let mut client = stream.connect(stream.address).await;
		client.wait_for("the unplugging", |_| stream.pads().is_empty()).await;
		client.send(&controller_arrival());
		client
			.wait_for("the new pad", |_| is_one_dualsense(&stream.pads()))
			.await;
	}

	/// The game starts with the pads of the launch, before the client connects.
	#[tokio::test]
	async fn the_first_connection_keeps_the_pads_prepared_at_launch() {
		let controller = crate::extensions::PreparedController {
			index: 0,
			kind: 2,
			capabilities: 0,
			buttons: 0,
		};
		let stream = TestStream::start_with(vec![controller]);
		let mut client = stream.connect(stream.address).await;
		client.wait_for("the pad", |_| is_one_dualsense(&stream.pads())).await;
		stream.ping(&mut client).await;
		client.send(&controller_press());
		stream.ping(&mut client).await;
		assert!(is_one_dualsense(&stream.pads()));
	}

	/// ENet answers for a client that hangs, and notices a lost network only after 30 seconds.
	#[tokio::test]
	async fn a_silent_client_loses_its_controllers_until_it_returns() {
		let stream = TestStream::start();
		let mut client = stream.connect(stream.address).await;
		client.send(&controller_arrival());
		client.wait_for("the pad", |_| is_one_dualsense(&stream.pads())).await;

		client.wait_for("the unplugging", |_| stream.pads().is_empty()).await;
		assert!(stream.keepalive.elapsed() >= CLIENT_GONE - Duration::from_millis(100));

		client.send(&controller_press());
		client
			.wait_for("the same pad", |_| is_one_dualsense(&stream.pads()))
			.await;
	}

	#[tokio::test]
	async fn a_silent_guest_loses_its_controllers() {
		let stream = TestStream::start();
		let (mut guest, _input) = stream.connect_guest().await;
		guest.send(&controller_arrival());
		guest.wait_for("the pad", |_| is_one_dualsense(&stream.pads())).await;
		guest.wait_for("the unplugging", |_| stream.pads().is_empty()).await;
	}

	#[test]
	fn silence_counts_from_the_last_packet() {
		let start = Instant::now();
		let mut client = HeldInput::new(start);
		client.packet_arrived(start + CLIENT_SILENCE);
		assert!(!client.is_silent(start + CLIENT_SILENCE * 2 - Duration::from_millis(1)));
		assert!(client.is_silent(start + CLIENT_SILENCE * 2));
	}

	#[tokio::test]
	async fn a_stray_packet_does_not_end_the_session() {
		let stream = TestStream::start();
		let mut client = stream.connect(stream.address).await;

		for data in [&[0xff_u8, 0xff, 0x00, 0x00][..], &[0x00][..]] {
			client.send_plain(data);
			client.send(data);
		}
		stream.ping(&mut client).await;
		assert!(!stream.stop.is_shutdown_triggered());
	}

	#[test]
	fn a_short_input_message_is_refused() {
		for body in 0..4u8 {
			let mut message = vec![0x06, 0x02, body, 0];
			message.extend(std::iter::repeat_n(0, usize::from(body)));
			assert!(ControlMessage::from_bytes(&message).is_err(), "{body}");
		}
	}

	#[test]
	fn only_messages_under_the_clients_key_open() {
		const REQUEST_IDR: [u8; 4] = [0x02, 0x03, 0, 0];
		let keys = SessionKeyData::new(vec![1; 16], 1);
		let other = SessionKeyData::new(vec![2; 16], 1);
		assert_eq!(
			open_message(&keys, &seal(&keys, 7, &REQUEST_IDR)),
			Some(REQUEST_IDR.to_vec())
		);
		assert_eq!(open_message(&keys, &seal(&other, 7, &REQUEST_IDR)), None);
		// A plain request for a key frame.
		assert_eq!(open_message(&keys, &REQUEST_IDR), None);
	}
}
