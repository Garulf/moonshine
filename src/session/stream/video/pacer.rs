use std::time::{Duration, Instant};

use mio_timerfd::{ClockId, TimerFd};
use tokio::io::Interest;
use tokio::io::unix::AsyncFd;

/// How far behind its schedule a frame may catch up by sending bursts closer together. It absorbs
/// late timer wake-ups; time lost to a longer stall isn't made up for, as that would be a burst.
const MAX_CATCH_UP: Duration = Duration::from_millis(1);

/// Spreads the packets of a stream over time, so a frame leaves at a steady rate instead of at the
/// speed of the network card.
pub(crate) struct Pacer {
	schedule: Schedule,
	/// Tokio's own timers only have millisecond resolution, about a whole burst.
	timer: AsyncFd<TimerFd>,
}

impl Pacer {
	/// A pacer that sends at `rate` bits per second.
	pub fn new(rate: u64) -> std::io::Result<Self> {
		Ok(Self {
			schedule: Schedule::new(rate, Instant::now()),
			timer: AsyncFd::with_interest(TimerFd::new(ClockId::Monotonic)?, Interest::READABLE)?,
		})
	}

	pub fn rate(&self) -> u64 {
		self.schedule.rate
	}

	/// Send at `rate` bits per second from the next burst on.
	pub fn set_rate(&mut self, rate: u64) {
		self.schedule.rate = rate;
	}

	/// Start a new frame. The time since the previous frame isn't saved up for this one.
	pub fn start_frame(&mut self) {
		self.schedule.start_frame(Instant::now());
	}

	/// Wait until the next `bytes` may be sent.
	pub async fn wait(&mut self, bytes: usize) -> std::io::Result<()> {
		let wait = self.schedule.schedule(Instant::now(), bytes);
		// A timeout of zero would disarm the timer.
		if wait.is_zero() {
			return Ok(());
		}
		self.timer.get_mut().set_timeout(&wait)?;
		self.timer
			.async_io(Interest::READABLE, |timer| match timer.read()? {
				0 => Err(std::io::ErrorKind::WouldBlock.into()),
				_ => Ok(()),
			})
			.await
	}
}

/// When each burst may be sent.
struct Schedule {
	/// Bits per second.
	rate: u64,
	/// When everything scheduled so far has been sent, at `rate`.
	next: Instant,
}

impl Schedule {
	fn new(rate: u64, now: Instant) -> Self {
		Self { rate, next: now }
	}

	fn start_frame(&mut self, now: Instant) {
		self.next = self.next.max(now);
	}

	/// Schedule `bytes`, and return how long to wait before sending them.
	fn schedule(&mut self, now: Instant, bytes: usize) -> Duration {
		let send_at = self.next.max(now - MAX_CATCH_UP);
		self.next = send_at + Duration::from_nanos(bytes as u64 * 8 * 1_000_000_000 / self.rate);
		send_at.saturating_duration_since(now)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// 1000 bytes take a millisecond.
	const RATE: u64 = 8_000_000;
	const BURST: usize = 4_000;
	const BURST_TIME: Duration = Duration::from_millis(4);

	#[test]
	fn bursts_are_spaced_at_the_rate() {
		let start = Instant::now();
		let mut schedule = Schedule::new(RATE, start);
		schedule.start_frame(start);
		assert_eq!(schedule.schedule(start, BURST), Duration::ZERO);
		assert_eq!(schedule.schedule(start, BURST), BURST_TIME);
		assert_eq!(schedule.schedule(start + BURST_TIME, BURST), BURST_TIME);
	}

	#[test]
	fn late_wake_ups_do_not_lower_the_rate() {
		let start = Instant::now();
		let mut schedule = Schedule::new(RATE, start);
		schedule.start_frame(start);
		let late = Duration::from_micros(500);
		let mut now = start;
		for _ in 0..=100 {
			let wait = schedule.schedule(now, BURST);
			if !wait.is_zero() {
				now += wait + late;
			}
		}
		assert_eq!(now - start, BURST_TIME * 100 + late);
	}

	#[test]
	fn a_long_stall_is_not_caught_up_in_a_burst() {
		let start = Instant::now();
		let mut schedule = Schedule::new(RATE, start);
		schedule.start_frame(start);
		schedule.schedule(start, BURST);
		let resumed = start + Duration::from_millis(100);
		assert_eq!(schedule.schedule(resumed, BURST), Duration::ZERO);
		assert_eq!(schedule.schedule(resumed, BURST), BURST_TIME - MAX_CATCH_UP);
	}

	#[test]
	fn idle_time_is_not_saved_up_for_the_next_frame() {
		let start = Instant::now();
		let mut schedule = Schedule::new(RATE, start);
		schedule.start_frame(start);
		schedule.schedule(start, BURST);
		let next_frame = start + Duration::from_millis(16);
		schedule.start_frame(next_frame);
		assert_eq!(schedule.schedule(next_frame, BURST), Duration::ZERO);
		assert_eq!(schedule.schedule(next_frame, BURST), BURST_TIME);
	}

	#[test]
	fn a_frame_waits_for_the_previous_one() {
		let start = Instant::now();
		let mut schedule = Schedule::new(RATE, start);
		schedule.start_frame(start);
		schedule.schedule(start, BURST);
		schedule.start_frame(start);
		assert_eq!(schedule.schedule(start, BURST), BURST_TIME);
	}

	#[tokio::test]
	async fn waits_in_real_time() {
		let mut pacer = Pacer::new(RATE).unwrap();
		let start = Instant::now();
		pacer.start_frame();
		for _ in 0..=5 {
			pacer.wait(BURST).await.unwrap();
		}
		let elapsed = start.elapsed();
		assert!(elapsed >= BURST_TIME * 5 - MAX_CATCH_UP, "took {elapsed:?}");
	}
}
