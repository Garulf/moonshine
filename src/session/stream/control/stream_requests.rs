//! What a client asks of its own stream: its bitrate and frame rate (0x553C, 0x5A01 and
//! `GET /bitrate`),
//! its arrival and FEC reports, and the reports it wants back about the pictures and the link.
//!
//! The owner's device and every guest have their own, which drives their own encoder. The frame
//! rate is the capture's, which every client shares, so only the owner may change it.

use std::time::Instant;

use tokio::sync::{mpsc, oneshot};

use super::FeedbackCommand;
use crate::session::compositor::input::CompositorInput;
use crate::session::stream::video::VideoStreamHandle;
use crate::session::stream::video::block_report::{BlockReport, FEC_STATUS_MESSAGE};
use crate::session::stream::video::client_fec::{FEC_REPORT_MESSAGE, FecReport};
use crate::session::stream::video::congestion::{ArrivalReport, TRANSPORT_FEEDBACK_MESSAGE};
use crate::session::stream::video::host_timing::{self, CLOCK_SYNC_MESSAGE, HOST_TIMING_MESSAGE};
use crate::session::stream::video::http_bitrate::BitrateRequest;
use crate::session::stream::video::link_notice::{self, LINK_NOTICE_MESSAGE, LinkNotices};
use crate::session::stream::video::loss_pace::LossPace;
use crate::session::stream::video::pipeline_rates::{self, PIPELINE_RATES_MESSAGE, RateReports};
use crate::session::stream::video::rate::{Outcome, RATE_CHANGE_MESSAGE, RateRequest, RateResult, Reason, Status};
use crate::session::stream::video::rate_control::RateController;

/// A new bitrate for the whole stream, in kb/s as a little-endian u32. Not part of GameStream;
/// announced as `x-ow-video.liveBitrate` in the RTSP description.
pub(crate) const SET_BITRATE_MESSAGE: u16 = 0x5a01;

pub(crate) struct StreamRequests {
	video: VideoStreamHandle,
	/// Messages to the client.
	feedback_tx: mpsc::Sender<FeedbackCommand>,
	/// The compositor, whose frame rate follows the owner's requests. `None` for a guest.
	compositor: Option<CompositorInput>,
	/// The stream's bitrate, FEC and audio repeats.
	rate: RateController,
	/// Slows the packets down after lost frames.
	loss_pace: LossPace,
	/// Bitrates asked for over HTTP.
	http_requests: Option<mpsc::UnboundedReceiver<BitrateRequest>>,
	/// Reports of the pipeline's frame rates, while the client asks for them.
	rate_reports: Option<RateReports>,
	/// Link notices, while the client asks for them.
	link_notices: Option<LinkNotices>,
}

impl StreamRequests {
	pub(crate) fn new(
		video: VideoStreamHandle,
		feedback_tx: mpsc::Sender<FeedbackCommand>,
		compositor: Option<CompositorInput>,
	) -> Self {
		Self {
			rate: RateController::new(video.rate_config(), Instant::now()),
			loss_pace: LossPace::default(),
			http_requests: video.http_bitrate().take_requests(),
			video,
			feedback_tx,
			compositor,
			rate_reports: None,
			link_notices: None,
		}
	}

	/// The client is gone: the next one starts from its launch, with its own path, clock and
	/// requests.
	pub(crate) fn reset(&mut self) {
		self.rate_reports = None;
		self.link_notices = None;
		self.loss_pace = LossPace::default();
		self.video.set_loss_pace(None);
		self.video.timing().request(host_timing::Request::default());
		self.rate = RateController::new(self.video.rate_config(), Instant::now());
		self.video.apply_plan(&self.rate.plan());
	}

	/// Handle a message of type `kind`. False when it is not about the client's stream.
	pub(crate) fn handle(&mut self, kind: u16, body: &[u8]) -> bool {
		let now = Instant::now();
		let valid = match kind {
			RATE_CHANGE_MESSAGE => self.change_rate(body),
			SET_BITRATE_MESSAGE => body
				.try_into()
				.ok()
				.map(|kbps| drop(self.set_bitrate(u32::from_le_bytes(kbps)))),
			// The bitrate follows what the path takes.
			TRANSPORT_FEEDBACK_MESSAGE => ArrivalReport::parse(body).map(|report| {
				if let Some(plan) = self.rate.arrivals(&report, self.video.send_log(), now) {
					self.video.apply_plan(&plan);
				}
			}),
			// Under `auto`, the share of video FEC follows.
			FEC_REPORT_MESSAGE => FecReport::parse(body).map(|report| {
				tracing::trace!("FEC report: {report:?}");
				if let Some(plan) = self.rate.fec_report(&report, now) {
					self.video.apply_plan(&plan);
				}
			}),
			FEC_STATUS_MESSAGE => BlockReport::parse(body).map(|report| {
				self.loss_pace.report(&report, now);
				if let Some(plan) = self.rate.block_report(&report, now) {
					self.video.apply_plan(&plan);
				}
			}),
			PIPELINE_RATES_MESSAGE => pipeline_rates::parse_request(body).ok().map(|interval| {
				tracing::debug!("Client asks for the pipeline's frame rates: {interval:?}.");
				self.rate_reports = interval.map(|interval| RateReports::new(interval, self.video.counters(), now));
			}),
			HOST_TIMING_MESSAGE => host_timing::Request::parse(body).map(|request| {
				tracing::debug!("Client asks for the pictures' times: {request:?}");
				self.video.timing().request(request);
			}),
			CLOCK_SYNC_MESSAGE => self.video.timing().clock_reply(body, now).map(|body| {
				let _ = self.feedback_tx.try_send(FeedbackCommand::Extension { kind, body });
			}),
			LINK_NOTICE_MESSAGE => link_notice::parse_request(body).map(|wanted| {
				if wanted && self.video.rate_config().adaptive {
					tracing::debug!("Client asks for link notices.");
					self.link_notices.get_or_insert_with(LinkNotices::new);
				} else {
					self.link_notices = None;
				}
			}),
			_ => return false,
		};
		if valid.is_none() {
			tracing::debug!("Ignoring an invalid message 0x{kind:04x} of {} bytes.", body.len());
		}
		true
	}

	/// A request to change the bitrate or frame rate. The encode loop applies it between frames;
	/// its answer goes back to the client then.
	fn change_rate(&mut self, body: &[u8]) -> Option<()> {
		let mut request = RateRequest::parse(body)?;
		tracing::debug!("Client asks for a rate change: {request:?}");
		let refuse_rate = self.compositor.is_none() && request.fps_millihz != 0;
		if refuse_rate {
			request.fps_millihz = 0;
		}
		// Only a bitrate makes the client steer; a query or a frame rate does not.
		let bitrate =
			(request.bitrate_kbps != 0).then(|| self.rate.client_bitrate(request.bitrate_kbps, Instant::now()));
		let answer = self.video.change_rate(request, bitrate, self.rate.stream_kbps());
		let feedback_tx = self.feedback_tx.clone();
		let compositor = self.compositor.clone();
		tokio::spawn(async move {
			let Ok(mut result) = answer.await else {
				return;
			};
			if refuse_rate {
				result.rate = Outcome::new(Status::Refused, Reason::HostLimit);
			}
			if let Some(compositor) = compositor
				&& request.fps_millihz != 0
				&& result.rate.status == Status::Applied
			{
				let (width, height) = compositor.size();
				compositor.set_mode(width, height, result.fps_millihz);
			}
			let _ = feedback_tx
				.send(FeedbackCommand::Extension {
					kind: RATE_CHANGE_MESSAGE,
					body: result.encode(request.serial),
				})
				.await;
		});
		Some(())
	}

	/// A client joined the running stream: it gets the bitrate it asked for in its ANNOUNCE. The
	/// encoder still has the one of the client that launched the session.
	pub(crate) fn use_joined_bitrate(&mut self) {
		if let Some(kbps) = self.video.take_joined_bitrate()
			&& kbps != self.rate.stream_kbps()
		{
			drop(self.set_bitrate(kbps));
		}
	}

	/// Keep the whole stream within `kbps` from the next frame on.
	fn set_bitrate(&mut self, kbps: u32) -> oneshot::Receiver<RateResult> {
		let bitrate = self.rate.client_bitrate(kbps, Instant::now());
		let request = RateRequest {
			serial: 0,
			bitrate_kbps: kbps,
			fps_millihz: 0,
		};
		self.video.change_rate(request, Some(bitrate), self.rate.stream_kbps())
	}

	/// Take the bitrates asked for over HTTP, and show the stream's for `/serverinfo`.
	pub(crate) fn poll_http(&mut self) {
		while let Some(request) = self
			.http_requests
			.as_mut()
			.and_then(|requests| requests.try_recv().ok())
		{
			tracing::debug!("Client asks for {} kb/s over HTTP.", request.kbps);
			let answer = self.set_bitrate(request.kbps);
			tokio::spawn(async move {
				if let Ok(result) = answer.await {
					let _ = request.reply.send(result.bitrate_kbps);
				}
			});
		}
		self.video
			.http_bitrate()
			.set(self.rate.launch_kbps(), self.rate.stream_kbps());
	}

	/// Send the messages that are due now: a link notice, the pipeline's frame rates, and the
	/// pictures' times. Also update the pace after lost frames, and the FEC on a clean link.
	pub(crate) fn poll(&mut self, now: Instant) {
		let pace = self.loss_pace.pace(self.rate.stream_kbps(), now);
		self.video.set_loss_pace(pace);
		// Without the reports, silence says nothing about the link.
		if self.video.is_watched_with_reports()
			&& let Some(plan) = self.rate.watched(now)
		{
			self.video.apply_plan(&plan);
		}
		let notice = self.link_notices.as_mut().and_then(|notices| {
			let notice = self.rate.link_notice();
			let body = notices.poll(notice, now)?;
			tracing::debug!("Sending link notice {notice:?}.");
			Some((LINK_NOTICE_MESSAGE, body.to_vec()))
		});
		let rates = (self.rate_reports.as_mut())
			.and_then(|reports| reports.poll(self.video.counters(), now))
			.map(|report| (PIPELINE_RATES_MESSAGE, report.to_vec()));
		let timing = self.video.timing().report(now).map(|body| (HOST_TIMING_MESSAGE, body));
		for (kind, body) in [notice, rates, timing].into_iter().flatten() {
			let _ = self.feedback_tx.try_send(FeedbackCommand::Extension { kind, body });
		}
	}
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use super::*;
	use crate::session::stream::video::rate::StreamChange;
	use crate::session::stream::video::rate_control::FecPolicy;

	/// The requests of a client that launched at 40 Mb/s with 40% FEC, and what its encoder is told.
	fn requests() -> (StreamRequests, mpsc::UnboundedReceiver<StreamChange>) {
		requests_with(FecPolicy::Fixed(40))
	}

	fn requests_with(fec: FecPolicy) -> (StreamRequests, mpsc::UnboundedReceiver<StreamChange>) {
		let (video, changes) = VideoStreamHandle::for_tests_at(40_000, fec, 96_000);
		(StreamRequests::new(video, mpsc::channel(1).0, None), changes)
	}

	/// The encoder's next bitrate, in bits per second.
	fn next_bitrate(changes: &mut mpsc::UnboundedReceiver<StreamChange>) -> Option<u32> {
		match changes.try_recv().ok()? {
			StreamChange::Rate { bitrate, .. } => Some(bitrate?.plan.encoder_bps),
			_ => None,
		}
	}

	#[test]
	fn a_bitrate_message_leaves_room_for_fec_audio_and_overhead() {
		let (mut requests, mut changes) = requests();
		assert!(requests.handle(SET_BITRATE_MESSAGE, &20_000_u32.to_le_bytes()));
		assert_eq!(next_bitrate(&mut changes), Some(13_506_285));
		// At most the bitrate of the launch, which the encoder was made for.
		assert!(requests.handle(SET_BITRATE_MESSAGE, &80_000_u32.to_le_bytes()));
		assert_eq!(next_bitrate(&mut changes), Some(27_077_714));
	}

	/// The bitrate of the last plan for the encoder, in bits per second.
	fn last_plan(changes: &mut mpsc::UnboundedReceiver<StreamChange>) -> Option<u32> {
		std::iter::from_fn(|| changes.try_recv().ok())
			.filter_map(|change| match change {
				StreamChange::Plan { encoder_bps } => Some(encoder_bps),
				_ => None,
			})
			.last()
	}

	/// Polls once a second for `seconds` after `start`.
	fn watch(requests: &mut StreamRequests, start: Instant, seconds: u64) {
		for second in 0..=seconds {
			requests.poll(start + Duration::from_secs(second));
		}
	}

	/// Moonlight's report of a block of 100 data and 10 parity packets, of which `received` data
	/// packets arrived.
	fn block_report(received: u16) -> Vec<u8> {
		let mut body = 7u32.to_be_bytes().to_vec();
		for value in [900, 850, 100 - received, 100, 10, received, 0] {
			body.extend_from_slice(&value.to_be_bytes());
		}
		body.extend_from_slice(&[10, 0, 1]);
		body
	}

	#[test]
	fn a_clean_link_gives_the_parity_to_the_picture_until_a_frame_is_lost() {
		let (mut requests, mut changes) = requests_with(FecPolicy::Reported(40));
		requests.video.set_reports_blocks(true);
		let start = Instant::now();
		watch(&mut requests, start, 29);
		assert_eq!(last_plan(&mut changes), None);
		watch(&mut requests, start, 120);
		assert_eq!(last_plan(&mut changes), Some(34_462_545));
		assert_eq!(requests.rate.plan().fec_percent, 10);

		assert!(requests.handle(FEC_STATUS_MESSAGE, &block_report(80)));
		assert_eq!(last_plan(&mut changes), Some(27_077_714));
		assert_eq!(requests.rate.plan().fec_percent, 40);
	}

	#[test]
	fn a_live_bitrate_reaches_the_encoder_the_parity_and_the_pace_at_once() {
		let (mut requests, mut changes) = requests_with(FecPolicy::Reported(40));
		let now = Instant::now();
		for frame in 1..=3u32 {
			let mut lost = block_report(80);
			lost[..4].copy_from_slice(&frame.to_be_bytes());
			requests.handle(FEC_STATUS_MESSAGE, &lost);
		}
		requests.poll(now);
		assert_eq!(requests.video.paces_at(27_077_714, 10).1, Some(60_000_000));

		requests.handle(SET_BITRATE_MESSAGE, &20_000_u32.to_le_bytes());
		let encoder_bps = next_bitrate(&mut changes).unwrap();
		assert_eq!(encoder_bps, 13_506_285);
		requests.poll(now);
		// 13.5 Mb/s with 40% FEC and a quarter more is 23.6 Mb/s.
		assert_eq!(
			requests.video.paces_at(encoder_bps, 10),
			(40, Some(30_000_000), Some(23_635_998))
		);
	}

	/// The blocks that the TV lost on 2026-12-27, all sent with 40% FEC.
	#[test]
	fn losses_beyond_the_hosts_parity_do_not_add_traffic() {
		let (mut requests, mut changes) = requests_with(FecPolicy::Reported(40));
		requests.video.set_reports_blocks(true);
		let start = Instant::now();
		for (data, received_data, received_parity) in [(33, 16, 7), (30, 21, 8), (24, 11, 1), (122, 60, 9)] {
			let parity = (data * 40_u16).div_ceil(100);
			let mut body = 7u32.to_be_bytes().to_vec();
			let missing = data + parity - received_data - received_parity;
			for value in [900, 850, missing, data, parity, received_data, received_parity] {
				body.extend_from_slice(&value.to_be_bytes());
			}
			body.extend_from_slice(&[40, 0, 1]);
			assert!(requests.handle(FEC_STATUS_MESSAGE, &body));
			assert_eq!(last_plan(&mut changes), None);
			assert_eq!(requests.rate.plan().fec_percent, 40);
		}
		// They do not hold the share up either; data and parity together stay the same.
		watch(&mut requests, start, 120);
		assert_eq!(requests.rate.plan().fec_percent, 10);
		let sent = |encoder_bps: u32, fec: u32| u64::from(encoder_bps) * u64::from(100 + fec) / 100;
		let lowest_share = last_plan(&mut changes).unwrap();
		assert!(sent(lowest_share, 10).abs_diff(sent(27_077_714, 40)) < 1000);
	}

	#[test]
	fn silence_of_a_client_without_reports_or_away_keeps_the_parity() {
		let (mut requests, mut changes) = requests_with(FecPolicy::Reported(40));
		let start = Instant::now();
		watch(&mut requests, start, 600);
		requests.video.set_reports_blocks(true);
		requests.video.set_away(true);
		watch(&mut requests, start, 600);
		assert_eq!(last_plan(&mut changes), None);
	}

	#[test]
	fn a_bitrate_message_of_the_wrong_size_changes_nothing() {
		let (mut requests, mut changes) = requests();
		for body in [&[0x20, 0x4e][..], &[0x20, 0x4e, 0, 0, 0][..]] {
			assert!(requests.handle(SET_BITRATE_MESSAGE, body));
			assert_eq!(next_bitrate(&mut changes), None);
		}
	}

	#[test]
	fn a_client_that_joins_gets_the_bitrate_it_asked_for() {
		let (mut requests, mut changes) = requests();
		requests.use_joined_bitrate();
		assert_eq!(next_bitrate(&mut changes), None);

		requests.video.set_joined_bitrate(20_000);
		requests.use_joined_bitrate();
		assert_eq!(next_bitrate(&mut changes), Some(13_506_285));
		// Only once: the client can change it after that.
		requests.handle(SET_BITRATE_MESSAGE, &10_000_u32.to_le_bytes());
		assert_eq!(next_bitrate(&mut changes), Some(6_720_571));
		requests.use_joined_bitrate();
		assert_eq!(next_bitrate(&mut changes), None);
	}
}
