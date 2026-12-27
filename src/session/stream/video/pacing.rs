//! Pacing of the video packets for a client that tells how fast its link is.
//!
//! A frame normally leaves in one burst, at the speed of the host's link. A client on a slower
//! link then depends on a switch that can hold the burst. A client that knows its wired link's
//! speed (`x-ss-video[0].pyrowaveLinkMbps`) or a pace that it measured
//! (`x-ss-video[0].pyrowavePaceMbps`, for PyroWave) gets each frame in groups of one millisecond
//! at that pace. This costs no time on arrival, as the client's link carries it no faster.
//!
//! A client that loses frames gets a pace too, in smaller groups (see `loss_pace`). The host's
//! config can also set a rate for every client (`send_rate_mbps`).

use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::time::{Duration, Instant};

use tokio::io::unix::AsyncFd;

/// The packets that leave together.
const GROUP: Duration = Duration::from_millis(1);
/// The same at the pace after lost frames: a small buffer on the way must hold them.
const LOSS_GROUP: Duration = Duration::from_micros(250);
/// The share of a link's speed the pace takes.
const LINK_SHARE: f64 = 0.95;
/// A pace stays this far above the stream's bitrate, so the frames cannot queue up.
const ABOVE_BITRATE: f64 = 1.25;
/// UDP and IPv4 headers, and Ethernet with its gap and preamble.
const HEADERS: usize = 8 + 20 + 38;

/// The pace, in bits per second, for a stream of `bitrate` with what its client told: its link's
/// speed and the pace that it measured, in Mb/s (0: unknown). `host_mbps` is the speed of the
/// host's own link; when that is no faster than the client's, it is pace enough.
pub fn pace(link_mbps: u32, measured_mbps: u32, host_mbps: u32, bitrate: usize) -> Option<u64> {
	let mbps = if measured_mbps > 0 {
		f64::from(measured_mbps)
	} else if link_mbps > 0 && (host_mbps == 0 || host_mbps > link_mbps) {
		f64::from(link_mbps) * LINK_SHARE
	} else {
		return None;
	};
	Some((mbps * 1e6).max(bitrate as f64 * ABOVE_BITRATE) as u64)
}

/// The rate that `send_rate_mbps` sets, in bits per second. `None`: it sets none. `bitrate` is the
/// encoder's now, in bits per second.
///
/// `send_rate_mbps` holds for every client, so one that is too low for this stream is raised instead
/// of making the stream drop frames all the time.
pub fn send_rate(send_rate_mbps: u32, bitrate: usize, fec_percent: u8) -> Option<u64> {
	if send_rate_mbps == 0 {
		return None;
	}
	let with_fec = bitrate as u64 * (100 + u64::from(fec_percent)) / 100;
	// A quarter more covers the packet headers and lets frames behind a large one catch up.
	Some((u64::from(send_rate_mbps) * 1_000_000).max(with_fec * 5 / 4))
}

/// Says when each group of packets may leave.
pub(super) struct Pacer {
	/// The pace of the client's link; `None`: as fast as the packets go.
	link: Option<u64>,
	/// Whether lost frames slow the packets down.
	after_loss: bool,
	bits_per_second: u64,
	/// When the packets given out so far are through.
	free_at: Instant,
	timer: Option<Timer>,
}

impl Pacer {
	pub fn new(link: Option<u64>, after_loss: bool) -> Self {
		let timer = Timer::new()
			.map_err(|e| tracing::warn!("No fine timer for the video's pace: {e}"))
			.ok();
		Self {
			link,
			after_loss,
			bits_per_second: 0,
			free_at: Instant::now(),
			timer,
		}
	}

	/// How many packets of `size` bytes make a group, for the next frame, with the pace after
	/// lost frames and the host's own `send_rate`. `None`: the whole frame goes at once.
	pub fn group(&mut self, size: usize, loss_pace: Option<u64>, send_rate: Option<u64>) -> Option<usize> {
		let link = self.link.into_iter().chain(send_rate).min();
		let (pace, group) = match (link, loss_pace.filter(|_| self.after_loss)) {
			(link, Some(pace)) if link.is_none_or(|link| pace < link) => (pace, LOSS_GROUP),
			(Some(link), _) => (link, GROUP),
			(None, _) => return None,
		};
		self.bits_per_second = pace;
		let bytes = pace / 8 * group.as_micros() as u64 / 1_000_000;
		Some((bytes as usize / (size + HEADERS)).max(1))
	}

	/// When `count` packets of `size` bytes may leave, asked at `now`.
	fn reserve(&mut self, count: usize, size: usize, now: Instant) -> Instant {
		let at = self.free_at.max(now);
		let bits = (count * (size + HEADERS) * 8) as f64;
		self.free_at = at + Duration::from_secs_f64(bits / self.bits_per_second as f64);
		at
	}

	/// Wait until `count` packets of `size` bytes may leave.
	pub async fn wait(&mut self, count: usize, size: usize) {
		let now = Instant::now();
		let at = self.reserve(count, size, now);
		if at > now {
			match &self.timer {
				Some(timer) => timer.sleep(at - now).await,
				None => tokio::time::sleep(at - now).await,
			}
		}
	}
}

/// A timer that is more precise than Tokio's, which rounds up to whole milliseconds.
struct Timer(AsyncFd<OwnedFd>);

impl Timer {
	fn new() -> std::io::Result<Self> {
		// SAFETY: timerfd_create takes no pointers; its result is checked.
		let fd = unsafe { libc::timerfd_create(libc::CLOCK_MONOTONIC, libc::TFD_NONBLOCK | libc::TFD_CLOEXEC) };
		if fd < 0 {
			return Err(std::io::Error::last_os_error());
		}
		// SAFETY: a new descriptor that nothing else owns.
		AsyncFd::new(unsafe { OwnedFd::from_raw_fd(fd) }).map(Self)
	}

	async fn sleep(&self, duration: Duration) {
		let zero = libc::timespec { tv_sec: 0, tv_nsec: 0 };
		let spec = libc::itimerspec {
			it_interval: zero,
			it_value: libc::timespec {
				tv_sec: duration.as_secs() as libc::time_t,
				// Zero in both would stop the timer.
				tv_nsec: libc::c_long::from(duration.subsec_nanos().max(1)),
			},
		};
		// SAFETY: the descriptor is an open timer, and `spec` lives through the call.
		if unsafe { libc::timerfd_settime(self.0.as_raw_fd(), 0, &spec, std::ptr::null_mut()) } != 0 {
			return;
		}
		let _ = self
			.0
			.async_io(tokio::io::Interest::READABLE, |fd| {
				let mut expirations = 0u64;
				// SAFETY: the buffer takes the eight bytes a timer gives.
				let read = unsafe { libc::read(fd.as_raw_fd(), (&raw mut expirations).cast(), 8) };
				if read < 0 {
					Err(std::io::Error::last_os_error())
				} else {
					Ok(())
				}
			})
			.await;
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn the_slowest_link_sets_the_pace() {
		const BITRATE: usize = 50_000_000;
		assert_eq!(pace(0, 0, 10_000, BITRATE), None);
		assert_eq!(pace(1000, 0, 2500, BITRATE), Some(950_000_000));
		// The host's link is no faster, or its speed is unknown.
		assert_eq!(pace(1000, 0, 1000, BITRATE), None);
		assert_eq!(pace(1000, 0, 0, BITRATE), Some(950_000_000));
		// A measured pace goes over the link's speed.
		assert_eq!(pace(1000, 700, 1000, BITRATE), Some(700_000_000));
		// Never too slow for the stream.
		assert_eq!(pace(100, 0, 1000, 200_000_000), Some(250_000_000));
	}

	#[tokio::test]
	async fn the_pace_after_lost_frames_has_small_groups() {
		let mut pacer = Pacer::new(None, true);
		assert_eq!(pacer.group(1440, None, None), None);
		assert_eq!(pacer.group(1440, Some(225_000_000), None), Some(4));
		assert_eq!(Pacer::new(None, false).group(1440, Some(225_000_000), None), None);
		// The slower pace counts.
		assert_eq!(
			Pacer::new(Some(100_000_000), true).group(1440, Some(225_000_000), None),
			Some(8)
		);
	}

	#[test]
	fn send_rate_is_raised_to_what_the_stream_needs() {
		assert_eq!(send_rate(0, 20_000_000, 40), None);
		assert_eq!(send_rate(50, 20_000_000, 40), Some(50_000_000));
		// 20 Mb/s with 40% FEC is 28 Mb/s, and a quarter more for headers and catching up.
		assert_eq!(send_rate(10, 20_000_000, 40), Some(35_000_000));
		// A lower live bitrate lowers it again, but not below the configured rate.
		assert_eq!(send_rate(10, 8_000_000, 40), Some(14_000_000));
		assert_eq!(send_rate(10, 500_000, 40), Some(10_000_000));
	}

	#[tokio::test]
	async fn the_send_rate_joins_the_other_paces() {
		// Four packets of 1440 bytes and their headers take a millisecond.
		let rate = Some(50_000_000);
		assert_eq!(Pacer::new(None, true).group(1440, None, rate), Some(4));
		assert_eq!(Pacer::new(None, false).group(1440, None, rate), Some(4));
		// The slowest counts.
		assert_eq!(Pacer::new(Some(25_000_000), true).group(1440, None, rate), Some(2));
		assert_eq!(Pacer::new(Some(100_000_000), true).group(1440, None, rate), Some(4));
	}

	#[tokio::test]
	async fn the_pace_after_lost_frames_adds_nothing_to_a_slower_send_rate() {
		const SHARD: usize = 1408;
		let send_rate = send_rate(50, 23_404_000, 40);
		let mut pacer = Pacer::new(None, true);
		let before = (pacer.group(SHARD, None, send_rate), pacer.bits_per_second);
		assert_eq!(before, (Some(4), 50_000_000));
		// 1.5 times a client's 40 Mb/s.
		let after = (pacer.group(SHARD, Some(60_000_000), send_rate), pacer.bits_per_second);
		assert_eq!(after, before);
		// 1.5 times 30 Mb/s is slower, and the packets go one by one.
		let after = (pacer.group(SHARD, Some(45_000_000), send_rate), pacer.bits_per_second);
		assert_eq!(after, (Some(1), 45_000_000));
	}

	#[tokio::test]
	async fn groups_leave_a_millisecond_apart() {
		let mut pacer = Pacer::new(Some(1_000_000_000), true);
		let group = pacer.group(1440, None, None).unwrap();
		assert_eq!(group, 83);
		let start = Instant::now();
		for _ in 0..11 {
			pacer.wait(group, 1440).await;
		}
		let took = start.elapsed();
		assert!(took >= Duration::from_millis(9), "{took:?}");

		// The upper limit is on the schedule, not on the time above: a busy machine wakes up late.
		let now = Instant::now() + Duration::from_secs(1);
		let last = (0..11).map(|_| pacer.reserve(group, 1440, now)).last().unwrap() - now;
		assert!(last > Duration::from_micros(9_900), "{last:?}");
		assert!(last <= Duration::from_millis(10), "{last:?}");

		// After a pause a group leaves at once, and only that one.
		let now = now + Duration::from_millis(50);
		assert_eq!(pacer.reserve(group, 1440, now), now);
		assert!(pacer.reserve(group, 1440, now) > now);
	}
}
