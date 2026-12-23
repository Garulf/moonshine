use std::io::IoSlice;
use std::mem::offset_of;

use quinn_udp::{UdpSockRef, UdpSocketState};
use socket2::{MsgHdr, SockAddr, SockRef};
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

const SEGMENT_SIZE_MESSAGE_LEN: usize = unsafe { libc::CMSG_LEN(size_of::<u16>() as u32) } as usize;
const SEGMENT_SIZE_MESSAGE_SPACE: usize = unsafe { libc::CMSG_SPACE(size_of::<u16>() as u32) } as usize;

/// The control message that makes the kernel split a datagram into packets of `segment_size` bytes.
fn segment_size_message(segment_size: u16) -> [u8; SEGMENT_SIZE_MESSAGE_SPACE] {
	let mut message = [0; SEGMENT_SIZE_MESSAGE_SPACE];
	let mut write = |offset: usize, bytes: &[u8]| message[offset..offset + bytes.len()].copy_from_slice(bytes);
	write(
		offset_of!(libc::cmsghdr, cmsg_len),
		&SEGMENT_SIZE_MESSAGE_LEN.to_ne_bytes(),
	);
	write(offset_of!(libc::cmsghdr, cmsg_level), &libc::SOL_UDP.to_ne_bytes());
	write(offset_of!(libc::cmsghdr, cmsg_type), &libc::UDP_SEGMENT.to_ne_bytes());
	write(size_of::<libc::cmsghdr>(), &segment_size.to_ne_bytes());
	message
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
/// Shard batches are sent as GSO super-packets sized to the kernel's segment-count
/// and datagram-size caps. Batches exceeding a cap are split into chunks; chunks
/// the kernel rejects fall back to per-shard sends. Without GSO support, the
/// socket sends everything per-shard.
///
/// quinn-udp prepares the socket, but doesn't send on it: it gives every packet a
/// traffic class of its own, which replaces the one from [`Self::set_tos_v4`].
pub(crate) struct UdpGsoSocket {
	socket: UdpSocket,
	/// The most shards one send may hold; 1 without GSO support.
	max_gso_segments: usize,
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
		let max_gso_segments = udp_state.max_gso_segments();
		if max_gso_segments > 1 {
			tracing::debug!("GSO enabled, max segments: {max_gso_segments}");
		} else {
			tracing::debug!("GSO not available, using per-shard sends");
		}
		Ok(Self {
			socket,
			max_gso_segments,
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
		let socket = SockRef::from(&self.socket);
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
		let socket = SockRef::from(&self.socket);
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

	/// Send a contiguous buffer of equal-sized shards as fast as possible, as GSO chunks
	/// sized to the kernel's segment and datagram caps; a frame's batch routinely exceeds both.
	async fn send_burst(&mut self, bytes: &[u8], shard_size: usize, addr: std::net::SocketAddr) -> u32 {
		let mut failed_chunks = 0u32;
		let mut rest = bytes;
		while !rest.is_empty() {
			let chunk_size = gso_segments_per_send(self.max_gso_segments, shard_size) * shard_size;
			let (chunk, unsent) = rest.split_at(chunk_size.min(rest.len()));
			rest = unsent;
			// Some network drivers reject GSO for a single packet.
			if chunk.len() <= shard_size {
				self.send_shards(chunk, shard_size, addr).await;
			} else if let Err(e) = self.send_segments(chunk, shard_size, addr).await {
				failed_chunks += 1;
				tracing::debug!("GSO send failed ({e}), falling back to per-shard sends for this chunk");
				self.remember_gso_rejection(&e);
				self.send_shards(chunk, shard_size, addr).await;
			}
		}
		failed_chunks
	}

	/// Send `chunk` as one datagram that the kernel, or the network card, splits into shards.
	async fn send_segments(&self, chunk: &[u8], shard_size: usize, addr: std::net::SocketAddr) -> std::io::Result<()> {
		let addr = SockAddr::from(addr);
		let control = segment_size_message(shard_size as u16);
		// Use Tokio's readiness-aware raw-I/O wrapper: a GSO send can
		// return WouldBlock when the socket buffer is full, and async_io
		// clears stale writable readiness before waiting again. Simply
		// awaiting writable() after a raw sendmsg would spin on that flag.
		self.socket
			.async_io(tokio::io::Interest::WRITABLE, || {
				let buffers = [IoSlice::new(chunk)];
				let message = MsgHdr::new()
					.with_addr(&addr)
					.with_buffers(&buffers)
					.with_control(&control);
				loop {
					match SockRef::from(&self.socket).sendmsg(&message, 0) {
						Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
						result => return result.map(|_| ()),
					}
				}
			})
			.await
	}

	/// Stop using GSO if `error` is how the kernel reports that a network card can't do it.
	fn remember_gso_rejection(&mut self, error: &std::io::Error) {
		if matches!(error.raw_os_error(), Some(libc::EIO | libc::EINVAL)) && self.max_gso_segments > 1 {
			tracing::info!("Sending video packets one by one from now on: segmentation offload failed with {error}");
			self.max_gso_segments = 1;
		}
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
	use std::mem::MaybeUninit;
	use std::time::{Duration, Instant};

	use socket2::{MaybeUninitSlice, MsgHdrMut};

	use super::super::shard_batch::ShardBuf;
	use super::*;

	fn usable_send_buffer_size(socket: &UdpGsoSocket) -> usize {
		usable_send_buffer(SockRef::from(&socket.socket).send_buffer_size().unwrap())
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

	/// Receive `total` bytes, and return the traffic class of each datagram they came in.
	async fn receive_traffic_classes(receiver: &UdpSocket, total: usize) -> Vec<u8> {
		let mut classes = Vec::new();
		let mut received = 0;
		while received < total {
			let mut data = vec![MaybeUninit::uninit(); MAX_UDP_PAYLOAD];
			let mut control = [MaybeUninit::new(0u8); 64];
			received += receiver
				.async_io(tokio::io::Interest::READABLE, || {
					let mut buffers = [MaybeUninitSlice::new(&mut data)];
					let mut message = MsgHdrMut::new().with_buffers(&mut buffers).with_control(&mut control);
					SockRef::from(receiver).recvmsg(&mut message, 0)
				})
				.await
				.unwrap();
			// The only control message asked for is the traffic class.
			classes.push(unsafe { control[size_of::<libc::cmsghdr>()].assume_init() });
		}
		classes
	}

	/// Send `count` shards from `socket`, and return the traffic classes they arrive with.
	async fn traffic_classes(socket: &mut UdpGsoSocket, count: usize) -> Vec<u8> {
		let receiver = UdpSocket::bind("127.0.0.1:0").await.unwrap();
		SockRef::from(&receiver).set_recv_tos_v4(true).unwrap();
		let address = receiver.local_addr().unwrap();
		let batch = ShardBuf::new(count, 1000, 0).into_batch();
		let (_, classes) = tokio::time::timeout(Duration::from_secs(5), async {
			tokio::join!(
				socket.send_batch(&batch, address),
				receive_traffic_classes(&receiver, count * 1000)
			)
		})
		.await
		.expect("shards were lost");
		classes
	}

	#[test]
	fn segment_size_message_reads_back_as_the_kernel_reads_it() {
		// The kernel's macros need the alignment of a header.
		#[repr(align(8))]
		struct Aligned([u8; SEGMENT_SIZE_MESSAGE_SPACE]);
		let control = Aligned(segment_size_message(1404));
		let mut message: libc::msghdr = unsafe { std::mem::zeroed() };
		message.msg_control = control.0.as_ptr().cast_mut().cast();
		message.msg_controllen = control.0.len() as _;

		let (header, segment_size) = unsafe {
			let header = libc::CMSG_FIRSTHDR(&message);
			(*header, libc::CMSG_DATA(header).cast::<u16>().read_unaligned())
		};
		assert_eq!(header.cmsg_len, SEGMENT_SIZE_MESSAGE_LEN);
		assert_eq!(
			(header.cmsg_level, header.cmsg_type),
			(libc::SOL_UDP, libc::UDP_SEGMENT)
		);
		assert_eq!(segment_size, 1404);
	}

	#[tokio::test]
	async fn every_way_to_send_keeps_the_traffic_class() {
		for class in [160, 0] {
			for (max_gso_segments, paced) in [(64, false), (64, true), (1, false), (1, true)] {
				let mut socket = UdpGsoSocket::new("127.0.0.1", 0).await.unwrap();
				if class != 0 {
					socket.set_tos_v4(class).unwrap();
				}
				if paced {
					socket.set_pacing(1_000_000_000).unwrap();
				}
				// A kernel without GSO sends the chunk as one datagram, which is marked the same way.
				socket.max_gso_segments = max_gso_segments;
				let classes = traffic_classes(&mut socket, 9).await;
				assert!(
					classes.iter().all(|&received| u32::from(received) == class),
					"{class} arrived as {classes:?} with {max_gso_segments} segments, paced: {paced}"
				);
			}
		}
	}

	#[tokio::test]
	async fn gso_batch_arrives_complete_over_ipv6() {
		let Ok(receiver) = UdpSocket::bind("[::1]:0").await else {
			eprintln!("skipped: no IPv6 loopback");
			return;
		};
		let mut socket = UdpGsoSocket::new("::1", 0).await.unwrap();
		let batch = ShardBuf::new(50, 1000, 0).into_batch();
		let failed = socket.send_batch(&batch, receiver.local_addr().unwrap()).await;
		assert_eq!(failed, 0);
		let received = receive_traffic_classes(&receiver, 50 * 1000);
		tokio::time::timeout(Duration::from_secs(5), received)
			.await
			.expect("shards were lost");
	}

	#[tokio::test]
	async fn rejected_gso_is_not_tried_again() {
		let mut socket = UdpGsoSocket::new("127.0.0.1", 0).await.unwrap();
		socket.max_gso_segments = 64;
		let batch = ShardBuf::new(200, 1000, 0).into_batch();
		// The kernel answers a send to port 0 with EINVAL, as it does for GSO it can't do.
		assert_eq!(socket.send_batch(&batch, "127.0.0.1:0".parse().unwrap()).await, 1);
		assert_eq!(socket.max_gso_segments, 1);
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
