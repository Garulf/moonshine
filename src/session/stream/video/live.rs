//! What changes in a client's video stream while it runs, shared by the stream's threads and its
//! control stream. What the client and the host agreed on is the
//! [`VideoStreamContext`](super::VideoStreamContext).

use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};

use super::host_timing::HostTiming;
use super::pipeline_rates::PipelineCounters;

#[derive(Default)]
pub(crate) struct LiveVideo {
	/// Frame counts of the pipeline's stages, for the client's statistics.
	pub counters: PipelineCounters,
	/// The times of the stream's pictures on the host.
	pub timing: HostTiming,
	/// The stream's share of video FEC, in percent of the data.
	fec_percent: AtomicU8,
	/// The encoder's bitrate, in bits per second.
	encoder_bps: AtomicU64,
	/// The bitrate that a client asked for when it joined the running stream, in kb/s, until it
	/// starts. 0: none.
	joined_kbps: AtomicU32,
	/// Whether the client reports each FEC block that missed packets.
	reports_blocks: AtomicBool,
	/// Whether the client is away: its encoder skips the captures until it is back, and then
	/// starts again with a key frame.
	away: AtomicBool,
	/// The pace of the packets after lost frames, in bits per second (see
	/// [`LossPace`](super::loss_pace::LossPace)). 0: none.
	loss_pace: AtomicU64,
}

impl LiveVideo {
	pub fn new(fec_percent: u8, encoder_bps: usize) -> Self {
		Self {
			fec_percent: AtomicU8::new(fec_percent),
			encoder_bps: AtomicU64::new(encoder_bps as u64),
			..Default::default()
		}
	}

	pub fn fec_percentage(&self) -> u8 {
		self.fec_percent.load(Ordering::Relaxed)
	}

	pub fn set_fec_percentage(&self, percent: u8) {
		self.fec_percent.store(percent, Ordering::Relaxed);
	}

	pub fn encoder_bps(&self) -> usize {
		self.encoder_bps.load(Ordering::Relaxed) as usize
	}

	pub fn set_encoder_bps(&self, bps: u32) {
		self.encoder_bps.store(u64::from(bps), Ordering::Relaxed);
	}

	pub fn set_joined_kbps(&self, kbps: u32) {
		self.joined_kbps.store(kbps, Ordering::Relaxed);
	}

	pub fn take_joined_kbps(&self) -> Option<u32> {
		Some(self.joined_kbps.swap(0, Ordering::Relaxed)).filter(|&kbps| kbps > 0)
	}

	pub fn loss_pace(&self) -> Option<u64> {
		Some(self.loss_pace.load(Ordering::Relaxed)).filter(|&pace| pace > 0)
	}

	pub fn set_loss_pace(&self, pace: Option<u64>) {
		self.loss_pace.store(pace.unwrap_or(0), Ordering::Relaxed);
	}

	pub fn reports_blocks(&self) -> bool {
		self.reports_blocks.load(Ordering::Relaxed)
	}

	pub fn set_reports_blocks(&self, reports: bool) {
		self.reports_blocks.store(reports, Ordering::Relaxed);
	}

	pub fn away(&self) -> bool {
		self.away.load(Ordering::Relaxed)
	}

	pub fn set_away(&self, away: bool) {
		self.away.store(away, Ordering::Relaxed);
	}
}
