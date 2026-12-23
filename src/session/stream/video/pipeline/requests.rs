//! What the client asks of the encoder while a stream runs.

use pixelforge::{PixelForgeError, RateControl};
use tokio::sync::broadcast::error::TryRecvError;
use tokio::sync::{broadcast, watch};

use super::encoder::StreamEncoder;
use super::rate_control;
use crate::session::stream::video::RateControlMode;

/// The parts of an encoder that a request changes. Each takes effect on the next submitted frame.
pub(super) trait RequestTarget {
	fn request_idr(&mut self);
	/// False when the next frame must be a key frame, as no reference from before the loss is left.
	fn invalidate_reference_frames(&mut self, first_lost_display_order: u64) -> bool;
	fn set_rate_control(&mut self, rate_control: RateControl) -> Result<(), PixelForgeError>;
}

impl RequestTarget for StreamEncoder {
	fn request_idr(&mut self) {
		StreamEncoder::request_idr(self);
	}

	fn invalidate_reference_frames(&mut self, first_lost_display_order: u64) -> bool {
		StreamEncoder::invalidate_reference_frames(self, first_lost_display_order)
	}

	fn set_rate_control(&mut self, rate_control: RateControl) -> Result<(), PixelForgeError> {
		StreamEncoder::set_rate_control(self, rate_control)
	}
}

/// Whether an invalidation request for the lost display orders `first..=last`
/// repeats the last one answered, `answered = (its first lost display order,
/// the display order of the frame answering it)`. The client reports every frame
/// it drops until that answer reaches it; a request that reaches the answering
/// frame means the answer was lost too.
fn covered_by(answered: Option<(u64, u64)>, first: u64, last: u64) -> bool {
	answered.is_some_and(|(answered_first, answer)| first >= answered_first && last < answer)
}

/// Everything waiting in `requests`, and whether older ones were lost because it was full.
fn drain<T: Clone>(requests: &mut broadcast::Receiver<T>) -> (Vec<T>, bool) {
	let (mut drained, mut lagged) = (Vec::new(), false);
	loop {
		match requests.try_recv() {
			Ok(request) => drained.push(request),
			Err(TryRecvError::Lagged(_)) => lagged = true,
			Err(TryRecvError::Closed | TryRecvError::Empty) => return (drained, lagged),
		}
	}
}

/// Passes the client's requests on to the encoder, and remembers whether a frame that answers
/// them is still due.
///
/// Reference frame invalidation maps the client's frame indices (what the packet consumer stamps
/// into outgoing packets) to pixelforge's display order (`pts`). The consumer numbers
/// successfully-sent frames from 1 within an epoch, and pixelforge's display order increments once
/// per submitted frame, so within an epoch:
///     display_order = frame_number_base + (client_frame_index - 1).
/// A rare readback drop can skew this by a frame, which at worst over-invalidates into a (safe)
/// IDR, or makes `covered_by` skip a new loss until the client's reports pass the last answer (a
/// short delay).
pub(super) struct EncoderRequests {
	idr: broadcast::Receiver<()>,
	/// The first and last frame index that the client could not decode.
	invalidate: broadcast::Receiver<(u32, u32)>,
	/// The epoch that starts with the reset.
	reset: broadcast::Receiver<u32>,
	/// In bits per second.
	bitrate: watch::Receiver<usize>,
	/// The bitrate the encoder is set to, in bits per second.
	encoder_bitrate: usize,
	rate_control_mode: RateControlMode,
	/// The display order the next submitted frame will carry.
	submitted_count: u64,
	/// The display order of the first frame of the current epoch. A reset, which restarts the
	/// consumer's numbering, advances it.
	frame_number_base: u64,
	/// The last invalidation answered, for `covered_by`.
	last_invalidation: Option<(u64, u64)>,
	/// Whether the client waits for a key frame or a recovery frame that isn't submitted yet.
	answer_due: bool,
}

impl EncoderRequests {
	pub fn new(
		idr: broadcast::Receiver<()>,
		invalidate: broadcast::Receiver<(u32, u32)>,
		reset: broadcast::Receiver<u32>,
		bitrate: watch::Receiver<usize>,
		encoder_bitrate: usize,
		rate_control_mode: RateControlMode,
	) -> Self {
		Self {
			idr,
			invalidate,
			reset,
			bitrate,
			encoder_bitrate,
			rate_control_mode,
			submitted_count: 0,
			frame_number_base: 0,
			last_invalidation: None,
			answer_due: false,
		}
	}

	/// Wait for a frame with `receive`, then apply the requests, so that this frame answers those
	/// that came in during the wait.
	///
	/// Also returns the epoch of a stream reset, which the packet consumer must learn before the
	/// next frame is submitted.
	pub fn apply_after<F>(
		&mut self,
		encoder: &mut impl RequestTarget,
		receive: impl FnOnce() -> F,
	) -> (F, Option<u32>) {
		let received = receive();
		(received, self.apply(encoder))
	}

	/// Whether the last frame must be sent again if no new one comes.
	pub fn answer_due(&self) -> bool {
		self.answer_due
	}

	/// The bitrate the next submitted frame is encoded at, in bits per second.
	pub fn encoder_bitrate(&self) -> usize {
		self.encoder_bitrate
	}

	/// A frame was submitted to the encoder.
	pub fn submitted(&mut self) {
		self.submitted_count += 1;
		self.answer_due = false;
	}

	/// The last frame could not be sent again. The next capture answers instead, as another try
	/// every frame interval would likely fail too.
	pub fn repeat_failed(&mut self, encoder: &mut impl RequestTarget) {
		self.answer_due = false;
		encoder.request_idr();
	}

	fn apply(&mut self, encoder: &mut impl RequestTarget) -> Option<u32> {
		let reset_epoch = self.apply_reset(encoder);
		self.apply_idr_requests(encoder);
		self.apply_invalidations(encoder);
		self.apply_bitrate(encoder);
		reset_epoch
	}

	fn force_idr(&mut self, encoder: &mut impl RequestTarget) {
		encoder.request_idr();
		self.answer_due = true;
	}

	/// A client reconnected or resumed.
	///
	/// Moonlight starts every (re)connected session with its frame counter at 1
	/// and waits for an IDR. Because we keep the pipeline running across a resume,
	/// the frame number keeps climbing, so a reconnecting client would see the first
	/// frame's index as a huge jump from its expected 1, counted as ~100% frame
	/// loss within its sampling window, which immediately trips CONN_STATUS_POOR
	/// ("Your network connection isn't performing well"). Reset the frame and RTP
	/// sequence counters and force an IDR so the resumed client sees a clean stream
	/// starting from frame 1.
	fn apply_reset(&mut self, encoder: &mut impl RequestTarget) -> Option<u32> {
		let epoch = drain(&mut self.reset).0.pop()?;
		tracing::info!("Resetting video frame counter for resumed client and forcing IDR.");
		self.frame_number_base = self.submitted_count;
		self.last_invalidation = None;
		self.force_idr(encoder);
		Some(epoch)
	}

	fn apply_idr_requests(&mut self, encoder: &mut impl RequestTarget) {
		let (requests, lagged) = drain(&mut self.idr);
		if lagged || !requests.is_empty() {
			tracing::debug!("IDR frame requested");
			self.force_idr(encoder);
		}
	}

	/// The next frame predicts from a reference that survived the loss, instead of being an IDR
	/// (the encoder still falls back to an IDR when none did).
	fn apply_invalidations(&mut self, encoder: &mut impl RequestTarget) {
		let (losses, lagged) = drain(&mut self.invalidate);
		if lagged {
			tracing::debug!("Missed some invalidation requests; forcing IDR.");
			self.force_idr(encoder);
		}
		for (first, last) in losses {
			let first_display_order = self.display_order(first);
			if covered_by(self.last_invalidation, first_display_order, self.display_order(last)) {
				tracing::trace!("Skipping reference frame invalidation from client frame {first}, already answered");
				continue;
			}
			tracing::debug!(
				"Reference frame invalidation requested from client frame {first} (display order {first_display_order})"
			);
			encoder.invalidate_reference_frames(first_display_order);
			self.answer_due = true;
			self.last_invalidation = Some((first_display_order, self.submitted_count));
		}
	}

	fn display_order(&self, client_frame_index: u32) -> u64 {
		self.frame_number_base + (u64::from(client_frame_index.max(1)) - 1)
	}

	fn apply_bitrate(&mut self, encoder: &mut impl RequestTarget) {
		if !self.bitrate.has_changed().unwrap_or(false) {
			return;
		}
		let bitrate = *self.bitrate.borrow_and_update();
		match encoder.set_rate_control(rate_control(self.rate_control_mode, bitrate)) {
			Ok(()) => {
				self.encoder_bitrate = bitrate;
				tracing::info!("Encoding video at {} kb/s from now on.", bitrate / 1_000);
			},
			Err(e) => tracing::warn!("Failed to change the video bitrate to {} kb/s: {e}", bitrate / 1_000),
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[derive(Default)]
	struct FakeEncoder {
		idr_requests: usize,
		/// The first lost display order of each invalidation.
		invalidations: Vec<u64>,
		rate_controls: Vec<RateControl>,
		keeps_its_bitrate: bool,
	}

	impl RequestTarget for FakeEncoder {
		fn request_idr(&mut self) {
			self.idr_requests += 1;
		}

		fn invalidate_reference_frames(&mut self, first_lost_display_order: u64) -> bool {
			self.invalidations.push(first_lost_display_order);
			true
		}

		fn set_rate_control(&mut self, rate_control: RateControl) -> Result<(), PixelForgeError> {
			if self.keeps_its_bitrate {
				return Err(PixelForgeError::InvalidInput("too high".to_string()));
			}
			self.rate_controls.push(rate_control);
			Ok(())
		}
	}

	struct Client {
		idr: broadcast::Sender<()>,
		invalidate: broadcast::Sender<(u32, u32)>,
		reset: broadcast::Sender<u32>,
		bitrate: watch::Sender<usize>,
	}

	fn client() -> (Client, EncoderRequests, FakeEncoder) {
		let client = Client {
			idr: broadcast::channel(1).0,
			invalidate: broadcast::channel(16).0,
			reset: broadcast::channel(1).0,
			bitrate: watch::channel(20_000_000).0,
		};
		let requests = EncoderRequests::new(
			client.idr.subscribe(),
			client.invalidate.subscribe(),
			client.reset.subscribe(),
			client.bitrate.subscribe(),
			20_000_000,
			RateControlMode::Cbr,
		);
		(client, requests, FakeEncoder::default())
	}

	#[test]
	fn a_frame_answers_requests_that_came_in_while_waiting_for_it() {
		let (client, mut requests, mut encoder) = client();
		for _ in 0..10 {
			requests.submitted();
		}
		let (frame, reset_epoch) = requests.apply_after(&mut encoder, || {
			client.idr.send(()).unwrap();
			client.invalidate.send((8, 9)).unwrap();
			client.bitrate.send(10_000_000).unwrap();
			"frame"
		});
		assert_eq!((frame, reset_epoch), ("frame", None));
		assert_eq!(encoder.idr_requests, 1);
		assert_eq!(encoder.invalidations, [7]);
		assert_eq!(encoder.rate_controls, [RateControl::Cbr { bitrate: 10_000_000 }]);
	}

	#[test]
	fn a_request_stays_due_until_a_frame_is_submitted() {
		let (client, mut requests, mut encoder) = client();
		let ask_for_idr = |client: &Client| {
			client.idr.send(()).unwrap();
		};
		let ask_for_recovery = |client: &Client| {
			client.invalidate.send((1, 1)).unwrap();
		};
		for ask in [&ask_for_idr as &dyn Fn(&Client), &ask_for_recovery] {
			assert!(!requests.answer_due());
			ask(&client);
			requests.apply_after(&mut encoder, || ());
			assert!(requests.answer_due());
			// The capture was dropped, and the screen is still from then on.
			requests.apply_after(&mut encoder, || ());
			assert!(requests.answer_due());
			requests.submitted();
			requests.apply_after(&mut encoder, || ());
			assert!(!requests.answer_due());
		}
	}

	#[test]
	fn a_failed_repeat_leaves_the_answer_to_the_next_capture() {
		let (client, mut requests, mut encoder) = client();
		client.invalidate.send((1, 1)).unwrap();
		requests.apply_after(&mut encoder, || ());
		requests.repeat_failed(&mut encoder);
		assert!(!requests.answer_due());
		assert_eq!(encoder.idr_requests, 1);
	}

	#[test]
	fn the_encoder_bitrate_is_the_last_one_the_encoder_took() {
		let (client, mut requests, mut encoder) = client();
		assert_eq!(requests.encoder_bitrate(), 20_000_000);
		client.bitrate.send(10_000_000).unwrap();
		requests.apply_after(&mut encoder, || ());
		assert_eq!(requests.encoder_bitrate(), 10_000_000);

		encoder.keeps_its_bitrate = true;
		client.bitrate.send(5_000_000).unwrap();
		requests.apply_after(&mut encoder, || ());
		assert_eq!(requests.encoder_bitrate(), 10_000_000);
	}

	#[test]
	fn a_reset_maps_frame_indices_from_the_next_frame() {
		let (client, mut requests, mut encoder) = client();
		for _ in 0..10 {
			requests.submitted();
		}
		let ((), reset_epoch) = requests.apply_after(&mut encoder, || {
			client.reset.send(1).unwrap();
			client.reset.send(2).unwrap();
		});
		assert_eq!(reset_epoch, Some(2));
		assert_eq!(encoder.idr_requests, 1);
		assert!(requests.answer_due());

		// The reset's own frame has display order 10 and client index 1.
		requests.submitted();
		requests.submitted();
		client.invalidate.send((2, 2)).unwrap();
		requests.apply_after(&mut encoder, || ());
		assert_eq!(encoder.invalidations, [11]);
	}

	#[test]
	fn repeated_reports_of_a_loss_are_answered_once() {
		let (client, mut requests, mut encoder) = client();
		for _ in 0..10 {
			requests.submitted();
		}
		client.invalidate.send((5, 5)).unwrap();
		client.invalidate.send((5, 6)).unwrap();
		requests.apply_after(&mut encoder, || ());
		assert_eq!(encoder.invalidations, [4]);
	}

	#[test]
	fn missed_loss_reports_force_an_idr() {
		let (client, mut requests, mut encoder) = client();
		for index in 0..40 {
			client.invalidate.send((index + 1, index + 1)).unwrap();
		}
		requests.apply_after(&mut encoder, || ());
		assert_eq!(encoder.idr_requests, 1);
	}

	#[test]
	fn covered_by_skips_only_repeats_of_the_answered_loss() {
		// The loss from display order 10 was answered by the frame at 20.
		let answered = Some((10, 20));
		assert!(covered_by(answered, 10, 10));
		assert!(covered_by(answered, 12, 19));
		// The answer itself was lost.
		assert!(!covered_by(answered, 12, 20));
		// Loss from before the answered one.
		assert!(!covered_by(answered, 8, 9));
		assert!(!covered_by(None, 1, 2));
	}
}
