//! A client's report of a FEC block that missed packets (control message 0x5502).
//!
//! Moonlight sends one for each block that it had to repair or that it lost. It says so with bit 0
//! of `x-ml-general.featureFlags` in its ANNOUNCE.
//!
//! A report, big-endian: frame u32, highest sequence number u16, next sequence number u16,
//! missing packets u16, data packets u16, parity packets u16, received data packets u16, received
//! parity packets u16, FEC percentage u8, block u8, blocks u8.

/// Control message type of a client's report of a FEC block that missed packets.
pub const FEC_STATUS_MESSAGE: u16 = 0x5502;

/// The bit of `x-ml-general.featureFlags` of a client that sends these reports.
pub const FEC_STATUS_FEATURE: u32 = 1;

/// A FEC block that missed packets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BlockReport {
	pub frame: u32,
	/// The packets of the block.
	pub data: u16,
	pub parity: u16,
	/// The packets of it that arrived.
	pub received_data: u16,
	pub received_parity: u16,
}

impl BlockReport {
	pub fn parse(body: &[u8]) -> Option<Self> {
		let body: &[u8; 21] = body.try_into().ok()?;
		let short = |at: usize| u16::from_be_bytes([body[at], body[at + 1]]);
		Some(Self {
			frame: u32::from_be_bytes([body[0], body[1], body[2], body[3]]),
			data: short(10),
			parity: short(12),
			received_data: short(14),
			received_parity: short(16),
		})
	}

	/// Whether too few packets arrived to repair the block.
	pub fn is_lost(&self) -> bool {
		u32::from(self.received_data) + u32::from(self.received_parity) < u32::from(self.data)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn reports_parse() {
		let mut body = 7u32.to_be_bytes().to_vec();
		for value in [900u16, 850, 30, 100, 20, 60, 10] {
			body.extend_from_slice(&value.to_be_bytes());
		}
		body.extend_from_slice(&[20, 0, 1]);
		let report = BlockReport::parse(&body).unwrap();
		assert_eq!(
			report,
			BlockReport {
				frame: 7,
				data: 100,
				parity: 20,
				received_data: 60,
				received_parity: 10
			}
		);
		assert!(report.is_lost());
		assert_eq!(BlockReport::parse(&body[..20]), None);
	}
}
