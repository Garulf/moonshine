//! Slows the video packets down for a client that loses frames.
//!
//! A frame leaves in one burst, at the speed of the host's link. On a slow port or adapter in
//! front of the client, the burst can overflow a small buffer, although the bitrate is well below
//! what the link carries. The client cannot tell that its link is slow, but it tells which frames
//! it lost ([`BlockReport`]). When it loses several frames in a short time, the packets of each
//! frame are spread over most of the frame's time, until the link has been clean for a while.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use super::block_report::BlockReport;

/// This many lost frames...
const FRAMES: usize = 3;
/// ...within this time slow the packets down.
const WITHIN: Duration = Duration::from_secs(2);
/// After this time without a lost frame, the packets go as fast as before. Only once: when the
/// frames get lost again then, the link needs the pace.
const CLEAN: Duration = Duration::from_secs(30);
/// The pace, as a share of the stream's bitrate.
const ABOVE_BITRATE: f64 = 1.5;

/// Whether the packets of a client's stream are slowed down.
#[derive(Default)]
pub(crate) struct LossPace {
	/// When the last frames were lost, the newest last.
	lost: VecDeque<Instant>,
	/// The last lost frame. A frame of several FEC blocks can have several reports.
	last_frame: Option<u32>,
	active: bool,
	lifted: bool,
}

impl LossPace {
	/// Take a report.
	pub fn report(&mut self, report: &BlockReport, now: Instant) {
		// The client also reports a block that it could repair.
		if !report.is_lost() || self.last_frame == Some(report.frame) {
			return;
		}
		self.last_frame = Some(report.frame);
		self.lost.push_back(now);
		if self.lost.len() > FRAMES {
			self.lost.pop_front();
		}
		if !self.active && self.lost.len() == FRAMES && now - self.lost[0] <= WITHIN {
			self.active = true;
			tracing::info!("The client loses frames: sending the video packets more slowly.");
		}
	}

	/// The pace now, in bits per second, for a stream of `kbps`. `None`: as fast as they go.
	pub fn pace(&mut self, kbps: u32, now: Instant) -> Option<u64> {
		if self.active && !self.lifted && self.lost.back().is_some_and(|&last| now - last >= CLEAN) {
			tracing::info!("The client lost no more frames: sending the video packets at full speed again.");
			self.active = false;
			self.lifted = true;
		}
		self.active.then_some((f64::from(kbps) * 1000.0 * ABOVE_BITRATE) as u64)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// A report of a block with 100 data and 20 parity packets.
	fn report(frame: u32, received_data: u16, received_parity: u16) -> BlockReport {
		BlockReport {
			frame,
			data: 100,
			parity: 20,
			received_data,
			received_parity,
		}
	}

	fn lose(pace: &mut LossPace, first: u32, now: Instant) {
		for frame in first..first + 3 {
			pace.report(&report(frame, 60, 10), now);
		}
	}

	#[test]
	fn several_lost_frames_slow_the_packets_down() {
		let now = Instant::now();
		let mut pace = LossPace::default();
		// Repaired, and two blocks of one frame.
		for block in [report(1, 90, 15), report(2, 90, 10), report(3, 60, 0), report(3, 50, 0)] {
			pace.report(&block, now);
		}
		pace.report(&report(4, 60, 0), now);
		assert_eq!(pace.pace(40_000, now), None);
		// The third one, too late and then in time.
		pace.report(&report(5, 60, 0), now + Duration::from_secs(3));
		assert_eq!(pace.pace(40_000, now + Duration::from_secs(3)), None);
		pace.report(&report(6, 60, 0), now + Duration::from_secs(3));
		pace.report(&report(7, 60, 0), now + Duration::from_secs(4));
		assert_eq!(pace.pace(40_000, now + Duration::from_secs(4)), Some(60_000_000));
	}

	#[test]
	fn the_pace_lifts_once() {
		let start = Instant::now();
		let mut pace = LossPace::default();
		lose(&mut pace, 1, start);
		assert!(pace.pace(1000, start + Duration::from_secs(29)).is_some());
		assert!(pace.pace(1000, start + Duration::from_secs(30)).is_none());
		let again = start + Duration::from_secs(40);
		lose(&mut pace, 10, again);
		assert!(pace.pace(1000, again + Duration::from_secs(3600)).is_some());
	}
}
