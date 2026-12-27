//! The frame rate the content has, for the encoder's budget of each frame.
//!
//! The encoder gives each frame its bitrate divided by the frame rate it was made for, with a
//! buffer of one frame. Frames come only when the screen changes, so content at 30 fps in a
//! 60 fps stream would get half of the stream's bitrate. [`ContentRate`] counts the frames of
//! each second and tells the encoder the rate it gets, at least half of the stream's, so one
//! frame takes at most twice its share: a mostly still screen does not send a second's worth of
//! bits in one frame.
//!
//! The larger budget must end as soon as the frames come faster again: a second of such frames is
//! up to twice the stream's bitrate, more than the network may take.

use std::time::{Duration, Instant};

/// How long each count of frames lasts.
const WINDOW: Duration = Duration::from_secs(1);

/// The rate the encoder is told is at least the stream's divided by this.
const MAX_STRETCH: u32 = 2;

/// A rate that differs less than this share from the one the encoder has is not sent.
const HYSTERESIS: f64 = 0.1;

/// Frames with a larger budget may take this much more than the stream's bitrate, in frames of the
/// stream. The send queue holds that, and a game that alternates between one and two beats of the
/// stream stays below it.
const MOST_AHEAD: f64 = 3.5;

/// Counts the frames that come to the encoder.
pub(super) struct ContentRate {
	/// The stream's frame rate, in mHz.
	stream_mhz: u32,
	/// The rate the encoder budgets for now, in mHz.
	encoder_mhz: u32,
	window_start: Instant,
	frames: u32,
	/// How long the stream's bitrate needs for the budgets of the frames so far, in seconds after
	/// the last one.
	ahead: f64,
	last_frame: Instant,
}

impl ContentRate {
	/// For an encoder that was made for `stream_mhz`.
	pub fn new(stream_mhz: u32, now: Instant) -> Self {
		Self {
			stream_mhz,
			encoder_mhz: stream_mhz,
			window_start: now,
			frames: 0,
			ahead: 0.0,
			last_frame: now,
		}
	}

	/// Count the budget of a frame that came at `now`. Returns whether the frames take more than
	/// the stream's bitrate, as they came faster than the rate that the encoder budgets for.
	fn is_too_far_ahead(&mut self, now: Instant) -> bool {
		let passed = now.saturating_duration_since(self.last_frame).as_secs_f64();
		self.last_frame = now;
		self.ahead = (self.ahead - passed).max(0.0) + 1000.0 / f64::from(self.encoder_mhz);
		self.encoder_mhz < self.stream_mhz && self.ahead > MOST_AHEAD * 1000.0 / f64::from(self.stream_mhz)
	}

	/// A frame came at `now`. Returns the rate, in mHz, to budget the frames for from now on,
	/// when it changed.
	pub fn frame(&mut self, now: Instant) -> Option<u32> {
		self.frames += 1;
		let too_far_ahead = self.is_too_far_ahead(now);
		let elapsed = now.saturating_duration_since(self.window_start);
		if elapsed < WINDOW && !too_far_ahead {
			return None;
		}
		let measured = (f64::from(self.frames) * 1000.0 / elapsed.as_secs_f64()).round() as u32;
		self.window_start = now;
		self.frames = 0;
		let mut rate = measured.clamp(self.stream_mhz / MAX_STRETCH, self.stream_mhz);
		// Near the stream's own rate, the encoder goes back to it exactly.
		if too_far_ahead || f64::from(rate) >= (1.0 - HYSTERESIS) * f64::from(self.stream_mhz) {
			rate = self.stream_mhz;
		}
		let change = (f64::from(rate) - f64::from(self.encoder_mhz)).abs() / f64::from(self.encoder_mhz);
		if rate == self.encoder_mhz || change < HYSTERESIS && rate != self.stream_mhz {
			return None;
		}
		self.encoder_mhz = rate;
		Some(rate)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// Frames at `hz` for `seconds` from `start`; the last rate set.
	fn feed(rate: &mut ContentRate, start: Instant, hz: f64, seconds: f64) -> Option<u32> {
		let mut last = None;
		let count = (hz * seconds) as u32;
		for i in 1..=count {
			let at = start + Duration::from_secs_f64(f64::from(i) / hz);
			if let Some(mhz) = rate.frame(at) {
				last = Some(mhz);
			}
		}
		last
	}

	#[test]
	fn content_at_half_the_rate_gets_twice_the_budget() {
		let start = Instant::now();
		let mut rate = ContentRate::new(60_000, start);
		let set = feed(&mut rate, start, 30.0, 3.0).unwrap();
		assert!((29_000..=31_000).contains(&set), "{set}");
	}

	#[test]
	fn a_quiet_screen_gets_at_most_twice_the_budget() {
		let start = Instant::now();
		let mut rate = ContentRate::new(60_000, start);
		assert_eq!(feed(&mut rate, start, 5.0, 4.0), Some(30_000));
	}

	#[test]
	fn small_swings_are_not_sent() {
		let start = Instant::now();
		let mut rate = ContentRate::new(60_000, start);
		assert_eq!(feed(&mut rate, start, 56.0, 5.0), None);
	}

	/// The most frames that wait behind the one being sent, for full frames that come at `times`,
	/// in seconds. A frame of a 40 Mb/s stream takes 13.7 ms at `send_rate_mbps = 50` when it has
	/// its share of the bitrate at 60 fps.
	fn most_waiting(times: impl IntoIterator<Item = f64>) -> usize {
		let start = Instant::now();
		let mut rate = ContentRate::new(60_000, start);
		let mut mhz = 60_000;
		let mut sent: Vec<f64> = Vec::new();
		let mut most = 0;
		for time in times {
			mhz = rate.frame(start + Duration::from_secs_f64(time)).unwrap_or(mhz);
			let waiting = sent.iter().filter(|done| **done > time).count().saturating_sub(1);
			most = most.max(waiting);
			let free = sent.last().copied().unwrap_or(0.0).max(time);
			sent.push(free + 0.0137 * 60_000.0 / f64::from(mhz));
		}
		most
	}

	#[test]
	fn a_game_that_goes_on_after_a_hitch_does_not_fill_the_send_queue() {
		// It stands still for 0.2 to 0.7 s, at different times of the count.
		for hitch in [0.2, 0.4, 0.5, 0.7] {
			for before in [5, 15, 30, 50, 70] {
				let times = (1..=400).map(|i| f64::from(i) / 60.0 + if i > before { hitch } else { 0.0 });
				let waiting = most_waiting(times);
				assert!(waiting < 3, "{hitch} s after {before} frames: {waiting} frames wait");
			}
		}
	}

	#[test]
	fn a_game_that_speeds_up_does_not_fill_the_send_queue() {
		for slow in [30.0, 40.0, 45.0] {
			let count = (3.0 * slow) as u32;
			let times = (1..=count)
				.map(|i| f64::from(i) / slow)
				.chain((1..=200).map(|i| 3.0 + f64::from(i) / 60.0));
			let waiting = most_waiting(times);
			assert!(waiting < 3, "from {slow} fps: {waiting} frames wait");
		}
	}

	#[test]
	fn a_frame_never_gets_less_than_its_share_and_a_hitch_adds_no_traffic() {
		let start = Instant::now();
		let mut rate = ContentRate::new(60_000, start);
		let mut mhz = 60_000;
		// Budgets in frames of the stream: 2 s without a pause, a hitch of 0.5 s, and 2 s more.
		let budgets: Vec<f64> = (1..=240)
			.map(|i| f64::from(i) / 60.0 + if i > 120 { 0.5 } else { 0.0 })
			.map(|at| {
				mhz = rate.frame(start + Duration::from_secs_f64(at)).unwrap_or(mhz);
				60_000.0 / f64::from(mhz)
			})
			.collect();
		assert!(budgets.iter().all(|budget| *budget >= 1.0));
		// Steady play gets the bitrate of the stream, and the whole stays within it.
		assert_eq!(budgets[..120].iter().sum::<f64>(), 120.0);
		assert!(budgets.iter().sum::<f64>() <= 240.0 + MOST_AHEAD, "{budgets:?}");
	}

	#[test]
	fn an_uneven_game_keeps_its_budget() {
		// Pictures one and two beats of the stream apart by turns: 40 fps.
		let start = Instant::now();
		let mut rate = ContentRate::new(60_000, start);
		let changes: Vec<u32> = (0..400)
			.filter_map(|i| rate.frame(start + Duration::from_secs_f64(f64::from(i * 3 / 2 + 1) / 60.0)))
			.collect();
		assert_eq!(changes.len(), 1, "{changes:?}");
		assert!((39_000..=41_000).contains(&changes[0]), "{changes:?}");
	}

	#[test]
	fn the_rate_goes_back_to_the_streams() {
		let start = Instant::now();
		let mut rate = ContentRate::new(60_000, start);
		assert!(feed(&mut rate, start, 30.0, 3.0).is_some());
		assert_eq!(feed(&mut rate, start + Duration::from_secs(3), 58.0, 3.0), Some(60_000));
	}
}
