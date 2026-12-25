//! Picks the share of video FEC for a client that reports each FEC block that missed packets
//! ([`BlockReport`]), as Moonlight does.
//!
//! Parity takes its bits from the picture: the stream keeps the client's bitrate either way. So a
//! link that loses nothing gets little parity, and the host's `fec_percentage` is where the share
//! starts and the most it goes back to. It goes down step by step while nothing is reported, and
//! up at once.
//!
//! The reports come over a reliable channel, so no report means that the packets arrived. That
//! holds only while a client that sends them is watching: [`ReportedFec::poll`] is for that time.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use super::block_report::BlockReport;

/// The least share on a clean link, in percent of the data.
const LEAST_PERCENT: u8 = 10;

/// Losses of this many packets are repaired at any share: each frame has at least two parity
/// packets.
const ALWAYS_REPAIRED: u16 = 2;

/// How long a loss counts.
const HOLD: Duration = Duration::from_secs(30);

/// The most that [`HOLD`] grows to, when lowering the share cost frames.
const LONGEST_HOLD: Duration = Duration::from_secs(600);

/// The share goes down by this much...
const STEP_PERCENT: u8 = 5;
/// ...this often.
const STEP_INTERVAL: Duration = Duration::from_secs(10);

/// A loss asks for this multiple of the parity that repairs it, and [`MARGIN_PERCENT`] more.
const MARGIN: f64 = 1.25;
const MARGIN_PERCENT: f64 = 5.0;

pub(crate) struct ReportedFec {
	most: u8,
	percent: u8,
	/// The shares that recent losses ask for, the highest and oldest first. A loss that asks for
	/// less than a later one is not kept.
	needs: VecDeque<(Instant, u8)>,
	hold: Duration,
	last_change: Instant,
}

impl ReportedFec {
	/// Starts at `most`, the host's share.
	pub fn new(most: u8, now: Instant) -> Self {
		Self {
			most,
			percent: most,
			needs: VecDeque::from([(now, most)]),
			hold: HOLD,
			last_change: now,
		}
	}

	/// The least share for a host whose share is `most`.
	pub fn least(most: u8) -> u8 {
		LEAST_PERCENT.min(most)
	}

	/// Takes a report: the new share, when it goes up.
	pub fn report(&mut self, report: &BlockReport, now: Instant) -> Option<u8> {
		let need = self.need(report)?;
		if report.is_lost() && self.percent < self.most {
			// The higher share would have repaired it: lower it less eagerly from now on.
			self.hold = (self.hold * 2).min(LONGEST_HOLD);
		}
		while self.needs.back().is_some_and(|(_, other)| *other <= need) {
			self.needs.pop_back();
		}
		self.needs.push_back((now, need));
		if need <= self.percent {
			return None;
		}
		self.percent = need;
		self.last_change = now;
		Some(need)
	}

	/// The share that repairs the losses of `report`, with a margin. `None`: it says nothing about
	/// the share.
	fn need(&self, report: &BlockReport) -> Option<u8> {
		let most = f64::from(self.most);
		if report.is_lost() {
			let sent = f64::from(report.data) + f64::from(report.parity);
			let missing = sent - f64::from(report.received_data) - f64::from(report.received_parity);
			// More than the host's share repairs is an outage, not something to spend parity on.
			return (parity_for(missing / sent) <= most).then_some(self.most);
		}
		let missing = report.data.saturating_sub(report.received_data);
		if missing <= ALWAYS_REPAIRED {
			return None;
		}
		let percent = parity_for(f64::from(missing) / f64::from(report.data)) * MARGIN + MARGIN_PERCENT;
		Some(percent.ceil().clamp(f64::from(Self::least(self.most)), most) as u8)
	}

	/// The time went on while the client watches: the new share, when it goes down.
	pub fn poll(&mut self, now: Instant) -> Option<u8> {
		while (self.needs.front()).is_some_and(|(at, _)| now.saturating_duration_since(*at) >= self.hold) {
			self.needs.pop_front();
		}
		let least = self
			.needs
			.front()
			.map_or(Self::least(self.most), |(_, percent)| *percent);
		if self.percent <= least || now.saturating_duration_since(self.last_change) < STEP_INTERVAL {
			return None;
		}
		self.percent = self.percent.saturating_sub(STEP_PERCENT).max(least);
		self.last_change = now;
		Some(self.percent)
	}
}

/// The parity, in percent of the data, that repairs a loss of the share `loss` of all packets.
fn parity_for(loss: f64) -> f64 {
	100.0 * loss / (1.0 - loss)
}

#[cfg(test)]
mod tests {
	use super::*;

	/// A block of 100 data packets, of which `missing` were lost and repaired.
	fn repaired(missing: u16) -> BlockReport {
		BlockReport {
			frame: 1,
			data: 100,
			parity: 40,
			received_data: 100 - missing,
			received_parity: missing,
		}
	}

	/// A block of 100 data and 10 parity packets, of which `received` arrived.
	fn lost(received: u16) -> BlockReport {
		BlockReport {
			frame: 1,
			data: 100,
			parity: 10,
			received_data: received,
			received_parity: 0,
		}
	}

	/// Polls once a second from `from` to `to` seconds after `start`: the share at the end.
	fn watch(fec: &mut ReportedFec, start: Instant, from: u64, to: u64) -> u8 {
		for second in from..=to {
			fec.poll(start + Duration::from_secs(second));
		}
		fec.percent
	}

	#[test]
	fn a_clean_link_gets_little_parity_step_by_step() {
		let start = Instant::now();
		let mut fec = ReportedFec::new(40, start);
		assert_eq!(watch(&mut fec, start, 0, 29), 40);
		assert_eq!(watch(&mut fec, start, 30, 39), 35);
		assert_eq!(watch(&mut fec, start, 40, 80), 10);
		assert_eq!(watch(&mut fec, start, 81, 600), 10);
	}

	#[test]
	fn the_hosts_share_is_the_most_and_can_be_below_the_least() {
		let start = Instant::now();
		let mut fec = ReportedFec::new(5, start);
		assert_eq!(watch(&mut fec, start, 0, 600), 5);
		let mut fec = ReportedFec::new(20, start);
		assert_eq!(watch(&mut fec, start, 0, 600), 10);
		assert_eq!(fec.report(&repaired(30), start + Duration::from_secs(600)), Some(20));
	}

	#[test]
	fn repaired_losses_set_the_share_at_once() {
		let start = Instant::now();
		let at = |second| start + Duration::from_secs(second);
		let mut fec = ReportedFec::new(40, start);
		watch(&mut fec, start, 0, 100);
		// The least parity of a frame repairs them.
		assert_eq!(fec.report(&repaired(2), at(100)), None);
		// 10 of 100 need 11.1%, and with the margin 18.9%.
		assert_eq!(fec.report(&repaired(10), at(100)), Some(19));
		assert_eq!(fec.report(&repaired(5), at(120)), None);
		assert_eq!(watch(&mut fec, start, 100, 129), 19);
		// The larger loss no longer counts, the smaller one does: 5.3%, with the margin 11.6%.
		assert_eq!(watch(&mut fec, start, 130, 149), 12);
		assert_eq!(watch(&mut fec, start, 150, 160), 10);
	}

	#[test]
	fn a_frame_lost_to_a_low_share_brings_back_the_hosts_for_longer() {
		let start = Instant::now();
		let at = |second| start + Duration::from_secs(second);
		let mut fec = ReportedFec::new(40, start);
		assert_eq!(watch(&mut fec, start, 0, 100), 10);
		assert_eq!(fec.report(&lost(85), at(100)), Some(40));
		// Another frame of the same loss changes nothing.
		assert_eq!(fec.report(&lost(85), at(100)), None);
		assert_eq!(watch(&mut fec, start, 101, 159), 40);
		assert_eq!(watch(&mut fec, start, 160, 230), 10);
		// The hold stops growing.
		for round in 1..20 {
			let now = at(round * 1000);
			assert_eq!(fec.report(&lost(85), now), Some(40));
			assert_eq!(watch(&mut fec, now, 0, 900), 10);
		}
	}

	#[test]
	fn an_outage_asks_for_no_parity() {
		let start = Instant::now();
		let mut fec = ReportedFec::new(40, start);
		watch(&mut fec, start, 0, 100);
		// 60 of 110 packets are lost: the host's 40% would not repair that.
		assert_eq!(fec.report(&lost(50), start + Duration::from_secs(100)), None);
		assert_eq!(fec.hold, HOLD);
		let empty = BlockReport {
			frame: 1,
			data: 0,
			parity: 0,
			received_data: 0,
			received_parity: 0,
		};
		assert_eq!(fec.report(&empty, start + Duration::from_secs(100)), None);
	}
}
