use quinn_udp::{Transmit, UdpSockRef, UdpSocketState};
use tokio::net::UdpSocket;

use super::pacer::Pacer;
use super::shard_batch::ShardBatch;

/// Maximum payload of one UDP datagram (65535 minus IPv4/UDP headers).
/// A GSO batch is still one datagram: the kernel rejects anything larger
/// with EMSGSIZE before segmenting. IPv6 allows 20 more bytes; the IPv4
/// value is safe for both.
const MAX_UDP_PAYLOAD: usize = 65507;

/// Number of shards per GSO send: the kernel's segment-count cap or the
/// datagram-size cap, whichever binds first. Never zero, even for a shard
/// larger than a datagram (such a chunk fails at send time and falls back
/// to per-shard sends, which fail visibly instead of silently).
fn gso_segments_per_send(max_gso_segments: usize, shard_size: usize) -> usize {
	max_gso_segments
		.min(MAX_UDP_PAYLOAD.checked_div(shard_size).unwrap_or(0))
		.max(1)
}

/// Shards sent at once when pacing. More would overflow small buffers on the way to the client,
/// fewer would wake the sender more often.
const PACED_SHARDS_PER_BURST: usize = 4;

/// What each packet adds to its payload on Ethernet: the preamble and the gap between frames (20),
/// the Ethernet header and checksum (18), and the IPv4 and UDP headers (28).
const WIRE_OVERHEAD: usize = 66;

/// Bytes that `payload` bytes of shards take up on the network.
fn wire_bytes(payload: usize, shard_size: usize) -> usize {
	payload + payload.div_ceil(shard_size) * WIRE_OVERHEAD
}

/// The usable size of a send buffer whose `SO_SNDBUF` reads as `reported`:
/// the kernel reports double, keeping the other half for bookkeeping.
fn usable_send_buffer(reported: usize) -> usize {
	reported / 2
}

/// UDP socket for the video stream, with Generic Segmentation Offload.
///
/// Wraps a `tokio::net::UdpSocket` and quinn-udp's `UdpSocketState` so shard
/// batches can be sent as GSO super-packets sized to the kernel's segment-count
/// and datagram-size caps. Batches exceeding a cap are split into chunks; chunks
/// the kernel rejects fall back to per-shard sends. Without GSO support, the
/// socket sends everything per-shard.
pub(crate) struct UdpGsoSocket {
	socket: UdpSocket,
	udp_state: UdpSocketState,
	pacer: Option<Pacer>,
}

impl UdpGsoSocket {
	/// Bind a socket to `address:port` and initialize its GSO state.
	pub async fn new(address: &str, port: u16) -> Result<Self, ()> {
		let socket = UdpSocket::bind((address, port))
			.await
			.map_err(|e| tracing::error!("Failed to bind to UDP socket: {e}"))?;
		let udp_state = UdpSocketState::new(UdpSockRef::from(&socket))
			.map_err(|e| tracing::error!("Failed to initialize UDP socket state: {e}"))?;
		if udp_state.max_gso_segments() > 1 {
			tracing::debug!("GSO enabled, max segments: {}", udp_state.max_gso_segments());
		} else {
			tracing::debug!("GSO not available, using per-shard sends");
		}
		Ok(Self {
			socket,
			udp_state,
			pacer: None,
		})
	}

	/// Local address the socket is bound to.
	pub fn local_addr(&self) -> std::io::Result<std::net::SocketAddr> {
		self.socket.local_addr()
	}

	/// Apply QoS marking (IPv4 ToS) to sent packets.
	pub fn set_tos_v4(&self, tos: u32) -> std::io::Result<()> {
		self.socket.set_tos_v4(tos)
	}

	/// Grow the send buffer to `size` bytes if it is smaller, so a frame burst
	/// fits without the sender waiting for the socket to drain.
	///
	/// Best effort: a buffer the host already made larger is kept, and the
	/// kernel caps the request at `net.core.wmem_max`. Logs what it grants.
	pub fn grow_send_buffer(&self, size: usize) {
		let socket = socket2::SockRef::from(&self.socket);
		let current = match socket.send_buffer_size() {
			Ok(reported) => usable_send_buffer(reported),
			Err(e) => {
				tracing::warn!("Failed to read video socket send buffer size: {e}");
				return;
			},
		};
		if current >= size {
			tracing::debug!("Video socket send buffer: {} KiB", current / 1024);
			return;
		}
		self.set_send_buffer(size);
	}

	/// Set the send buffer to `size` bytes, even below the host's default.
	///
	/// Best effort: the kernel caps the request at `net.core.wmem_max`. Logs what
	/// it grants.
	pub fn set_send_buffer(&self, size: usize) {
		let socket = socket2::SockRef::from(&self.socket);
		if let Err(e) = socket.set_send_buffer_size(size) {
			tracing::warn!("Failed to set video socket send buffer size: {e}");
			return;
		}
		match socket.send_buffer_size().map(usable_send_buffer) {
			Ok(granted) if granted < size => tracing::info!(
				"Video socket send buffer capped at {} KiB (requested {} KiB); raise net.core.wmem_max so \
				 large frames don't wait for the socket to drain.",
				granted / 1024,
				size / 1024
			),
			Ok(granted) => tracing::debug!("Video socket send buffer: {} KiB", granted / 1024),
			Err(e) => tracing::warn!("Failed to read video socket send buffer size: {e}"),
		}
	}

	/// Send at `rate` bits per second from now on, instead of as fast as possible.
	pub fn set_pacing(&mut self, rate: u64) -> std::io::Result<()> {
		self.pacer = Some(Pacer::new(rate)?);
		Ok(())
	}

	/// Receive a datagram (e.g. the client's `PING`).
	pub async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, std::net::SocketAddr)> {
		self.socket.recv_from(buf).await
	}

	/// Send a shard batch to `addr`, spread over time when pacing is on.
	///
	/// Returns the number of chunks that fell back to per-shard sends because
	/// the kernel rejected the GSO send (0 on success).
	pub async fn send_batch(&mut self, batch: &ShardBatch, addr: std::net::SocketAddr) -> u32 {
		let shard_size = batch.shard_size();
		if shard_size == 0 {
			return 0;
		}
		let Some(pacer) = &mut self.pacer else {
			return self.send_burst(batch.as_bytes(), shard_size, addr).await;
		};

		pacer.start_frame();
		let mut failed_chunks = 0;
		for burst in batch.as_bytes().chunks(PACED_SHARDS_PER_BURST * shard_size) {
			if let Some(pacer) = &mut self.pacer
				&& let Err(e) = pacer.wait(wire_bytes(burst.len(), shard_size)).await
			{
				tracing::warn!("Failed to pace video packets: {e}");
			}
			failed_chunks += self.send_burst(burst, shard_size, addr).await;
		}
		failed_chunks
	}

	/// Send a contiguous buffer of equal-sized shards as fast as possible.
	///
	/// GSO availability is re-checked on every call: quinn-udp disables it at
	/// runtime if the kernel or NIC rejects a segmented send.
	async fn send_burst(&self, bytes: &[u8], shard_size: usize, addr: std::net::SocketAddr) -> u32 {
		if self.udp_state.max_gso_segments() > 1 {
			self.send_burst_gso(bytes, shard_size, addr).await
		} else {
			self.send_shards(bytes, shard_size, addr).await;
			0
		}
	}

	/// Send a burst as GSO chunks sized to the kernel's segment and datagram
	/// caps; a frame's batch routinely exceeds both. Uses `try_send` because
	/// `send` masks every error except `WouldBlock` as success, silently
	/// discarding the batch.
	async fn send_burst_gso(&self, bytes: &[u8], shard_size: usize, addr: std::net::SocketAddr) -> u32 {
		let segments_per_send = gso_segments_per_send(self.udp_state.max_gso_segments(), shard_size);

		let mut failed_chunks = 0u32;
		for chunk in bytes.chunks(segments_per_send * shard_size) {
			let transmit = Transmit {
				destination: addr,
				ecn: None,
				contents: chunk,
				segment_size: Some(shard_size),
				src_ip: None,
			};
			// Use Tokio's readiness-aware raw-I/O wrapper: a GSO send can
			// return WouldBlock when the socket buffer is full, and async_io
			// clears stale writable readiness before waiting again. Simply
			// awaiting writable() after a raw try_send would spin on that flag.
			let result = self
				.socket
				.async_io(tokio::io::Interest::WRITABLE, || {
					self.udp_state.try_send(UdpSockRef::from(&self.socket), &transmit)
				})
				.await;
			if let Err(e) = result {
				failed_chunks += 1;
				tracing::debug!("GSO send failed ({e}), falling back to per-shard sends for this chunk");
				self.send_shards(chunk, shard_size, addr).await;
			}
		}
		failed_chunks
	}

	/// Send a contiguous buffer of equal-sized shards as individual UDP packets.
	async fn send_shards(&self, bytes: &[u8], shard_size: usize, addr: std::net::SocketAddr) {
		for shard in bytes.chunks(shard_size) {
			if let Err(e) = self.socket.send_to(shard, addr).await {
				tracing::warn!("Failed to send packet to client: {e}");
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use std::time::{Duration, Instant};

	use super::super::shard_batch::ShardBuf;
	use super::*;

	fn usable_send_buffer_size(socket: &UdpGsoSocket) -> usize {
		usable_send_buffer(socket2::SockRef::from(&socket.socket).send_buffer_size().unwrap())
	}

	#[tokio::test]
	async fn grow_send_buffer_never_shrinks() {
		let socket = UdpGsoSocket::new("127.0.0.1", 0).await.unwrap();
		let initial = usable_send_buffer_size(&socket);

		socket.grow_send_buffer(initial / 2);
		assert_eq!(usable_send_buffer_size(&socket), initial);

		// The kernel may cap the growth, but never below what we had.
		socket.grow_send_buffer(initial * 4);
		assert!(usable_send_buffer_size(&socket) >= initial);
	}

	#[tokio::test]
	async fn set_send_buffer_can_shrink() {
		let socket = UdpGsoSocket::new("127.0.0.1", 0).await.unwrap();
		let initial = usable_send_buffer_size(&socket);

		socket.set_send_buffer(initial / 4);
		assert!(usable_send_buffer_size(&socket) < initial);
	}

	/// Send `count` numbered shards of `size` bytes over loopback, and return when each arrived,
	/// counted from the start of the send. Fails if any is lost, reordered or changed.
	async fn send_shards_to_self(socket: &mut UdpGsoSocket, count: usize, size: usize) -> Vec<Duration> {
		let receiver = UdpSocket::bind("127.0.0.1:0").await.unwrap();
		let address = receiver.local_addr().unwrap();
		let mut shards = ShardBuf::new(count, size, 0);
		for index in 0..count {
			shards.shard_mut(index).fill(index as u8);
		}
		let batch = shards.into_batch();

		let start = Instant::now();
		let receive = async {
			let mut arrivals = Vec::new();
			let mut buf = vec![0; size + 1];
			for index in 0..count {
				let (len, _) = receiver.recv_from(&mut buf).await.unwrap();
				arrivals.push(start.elapsed());
				assert_eq!(buf[..len], vec![index as u8; size]);
			}
			arrivals
		};
		let (failed_chunks, arrivals) = tokio::time::timeout(Duration::from_secs(5), async {
			tokio::join!(socket.send_batch(&batch, address), receive)
		})
		.await
		.expect("shards were lost");
		assert_eq!(failed_chunks, 0);
		arrivals
	}

	#[tokio::test]
	async fn paced_batch_is_spread_over_time() {
		let mut socket = UdpGsoSocket::new("127.0.0.1", 0).await.unwrap();
		let (count, size) = (50, 1000);
		// Ten shards, with their headers, every 10 ms.
		socket.set_pacing(wire_bytes(10 * size, size) as u64 * 8 * 100).unwrap();

		let arrivals = send_shards_to_self(&mut socket, count, size).await;

		// Each shard arrives no earlier than its share of the time, give or take a burst and
		// what a late wake-up may catch up.
		for (index, arrival) in arrivals.into_iter().enumerate() {
			let earliest = Duration::from_millis(index as u64).saturating_sub(Duration::from_millis(5));
			assert!(arrival >= earliest, "shard {index} arrived after {arrival:?}");
		}
	}

	#[tokio::test]
	async fn unpaced_batch_arrives_complete() {
		let mut socket = UdpGsoSocket::new("127.0.0.1", 0).await.unwrap();
		assert_eq!(send_shards_to_self(&mut socket, 50, 1000).await.len(), 50);
	}

	#[test]
	fn wire_bytes_count_the_headers_of_every_shard() {
		assert_eq!(wire_bytes(4000, 1000), 4000 + 4 * 66);
		assert_eq!(wire_bytes(2500, 1000), 2500 + 3 * 66);
	}

	#[test]
	fn gso_segment_count_cap_binds() {
		// Payload cap (65507 / 100 = 655) is looser than the segment cap.
		assert_eq!(gso_segments_per_send(8, 100), 8);
	}

	#[test]
	fn gso_payload_cap_binds() {
		// 65507 / 2000 = 32, tighter than the kernel's 64-segment cap.
		assert_eq!(gso_segments_per_send(64, 2000), 32);
	}

	#[test]
	fn gso_boundary_shard_sizes() {
		assert_eq!(gso_segments_per_send(64, MAX_UDP_PAYLOAD), 1);
		assert_eq!(gso_segments_per_send(64, MAX_UDP_PAYLOAD - 1), 1);
		// A shard that cannot fit a datagram at all still yields 1, not 0.
		assert_eq!(gso_segments_per_send(64, MAX_UDP_PAYLOAD + 1), 1);
		assert_eq!(gso_segments_per_send(64, 0), 1);
	}

	#[test]
	fn gso_chunks_respect_kernel_limits() {
		// Shard counts chosen to force a partial final chunk.
		for (shard_count, shard_size) in [(250usize, 1404usize), (47, 1404), (100, 733)] {
			let segments = gso_segments_per_send(64, shard_size);
			let data = vec![0u8; shard_count * shard_size];
			for chunk in data.chunks(segments * shard_size) {
				assert_eq!(chunk.len() % shard_size, 0, "chunk must hold whole shards");
				assert!(chunk.len() <= MAX_UDP_PAYLOAD, "chunk must fit one datagram");
				assert!(chunk.len() / shard_size <= 64, "chunk must respect segment cap");
			}
		}
	}
}
