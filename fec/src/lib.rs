//! The parity of Moonlight's video FEC: Reed-Solomon over GF(2^8). The browser stream uses it too.
//!
//! A parity shard is a sum of the block's data shards, each times a coefficient of a Cauchy matrix.
//! The coefficients are one lookup each, so they need no table per block size.
//! `fec_rs::ReedSolomon` makes the same ones, but inverts a matrix first, which can take
//! longer than a frame for a large block.

use fec_rs::galois;
use rayon::prelude::*;

/// The bytes to multiply from which more than one thread is worth it.
const PARALLEL_WORK: usize = 1_000_000;
/// The data shards that are multiplied into every row before the next ones: few enough to stay in
/// the fastest cache together with the rows.
const DATA_SHARDS_AT_ONCE: usize = 8;
/// The parity shards of one thread's turn. With fewer, each data shard is read from memory again
/// too often; with more, a block has too few turns to share out.
const ROWS_PER_TURN: usize = 4;

/// Write the parity of the first `data_shards` shards of a block into the rest of its shards.
///
/// The shards have the same size, and there are at most 256 of them.
pub fn write_parity(shards: &mut [&mut [u8]], data_shards: usize) {
	let (data, parity) = shards.split_at_mut(data_shards);
	let data = &*data;
	let parity_shards = parity.len();
	let write_rows = |first_row: usize, rows: &mut [&mut [u8]]| {
		for (group, inputs) in data.chunks(DATA_SHARDS_AT_ONCE).enumerate() {
			for (row, out) in (first_row..).zip(rows.iter_mut()) {
				for (column, input) in (group * DATA_SHARDS_AT_ONCE..).zip(inputs) {
					let coefficient = galois::div(1, ((parity_shards + column) ^ row) as u8);
					if column == 0 {
						galois::mul_slice(coefficient, input, out);
					} else {
						galois::mul_slice_xor(coefficient, input, out);
					}
				}
			}
		}
	};

	let work = parity_shards * data.iter().map(|shard| shard.len()).sum::<usize>();
	if work > PARALLEL_WORK {
		parity
			.par_chunks_mut(ROWS_PER_TURN)
			.enumerate()
			.for_each(|(turn, rows)| write_rows(turn * ROWS_PER_TURN, rows));
	} else {
		write_rows(0, parity);
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn parity_is_that_of_fec_rs() {
		const SHARD_SIZE: usize = 1001;
		for (data_shards, parity_shards) in [
			(1, 1),
			(1, 2),
			(2, 3),
			(30, 6),
			(60, 12),
			(200, 40),
			(127, 128),
			(253, 2),
			(254, 1),
		] {
			let mut expected: Vec<Vec<u8>> = (0..data_shards + parity_shards)
				.map(|shard| (0..SHARD_SIZE).map(|byte| (shard * 7 + byte * 31) as u8).collect())
				.collect();
			let mut shards = expected.clone();
			fec_rs::ReedSolomon::new(data_shards, parity_shards)
				.unwrap()
				.encode(&mut expected)
				.unwrap();
			let mut shards_mut: Vec<&mut [u8]> = shards.iter_mut().map(Vec::as_mut_slice).collect();
			write_parity(&mut shards_mut, data_shards);
			assert!(shards == expected, "{data_shards}+{parity_shards}");
		}
	}
}
