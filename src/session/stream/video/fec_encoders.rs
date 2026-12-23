use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

use fec_rs::{Error, ReedSolomon};

/// How many data and parity shards a block has.
pub(super) type BlockSize = (usize, usize);

static SHARED: LazyLock<Arc<FecEncoders>> = LazyLock::new(Default::default);

/// The Reed-Solomon encoders for each block size. Building the largest takes longer than a frame may.
#[derive(Default)]
pub(super) struct FecEncoders {
	encoders: Mutex<HashMap<BlockSize, Arc<ReedSolomon>>>,
}

impl FecEncoders {
	/// The encoders that every stream of this process uses.
	pub fn shared() -> Arc<Self> {
		SHARED.clone()
	}

	/// The encoder for `size`, built now if no one has yet.
	pub fn get(&self, size: BlockSize) -> Result<Arc<ReedSolomon>, Error> {
		self.get_or_build(size, || ReedSolomon::new(size.0, size.1))
	}

	/// The lock isn't held during `build`, so a frame only ever waits for its own encoder, not for
	/// the one the warm-up is building.
	fn get_or_build(
		&self,
		size: BlockSize,
		build: impl FnOnce() -> Result<ReedSolomon, Error>,
	) -> Result<Arc<ReedSolomon>, Error> {
		if let Some(encoder) = self.lock().get(&size) {
			return Ok(encoder.clone());
		}
		let encoder = Arc::new(build()?);
		Ok(self.lock().entry(size).or_insert(encoder).clone())
	}

	/// Build the encoders for `sizes` in order, on a thread that yields to all others.
	pub fn warm_up_in_background(self: Arc<Self>, sizes: Vec<BlockSize>) {
		let spawned = std::thread::Builder::new()
			.name("fec-warm-up".to_string())
			.spawn(move || {
				// On Linux this only changes the calling thread.
				if let Err(e) = rustix::process::setpriority_process(None, 19) {
					tracing::debug!("Failed to lower the priority of the FEC warm-up: {e}");
				}
				self.warm_up(&sizes);
			});
		if let Err(e) = spawned {
			tracing::warn!("Failed to start the FEC warm-up, building encoders as frames need them: {e}");
		}
	}

	/// Encoders for other sizes, from a stream with other FEC settings, are dropped so that they
	/// don't pile up.
	pub fn warm_up(&self, sizes: &[BlockSize]) {
		let wanted: HashSet<_> = sizes.iter().collect();
		self.lock().retain(|size, _| wanted.contains(size));
		for &size in sizes {
			if let Err(e) = self.get(size) {
				tracing::warn!("Couldn't create the error correction encoder for {size:?} shards: {e}");
			}
		}
		tracing::debug!("FEC encoder cache warmed with {} entries.", sizes.len());
	}

	fn lock(&self) -> MutexGuard<'_, HashMap<BlockSize, Arc<ReedSolomon>>> {
		self.encoders.lock().unwrap_or_else(PoisonError::into_inner)
	}

	#[cfg(test)]
	pub fn sizes(&self) -> Vec<BlockSize> {
		let mut sizes: Vec<_> = self.lock().keys().copied().collect();
		sizes.sort_unstable();
		sizes
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// The parity that `encoder` makes for a block of numbered bytes.
	fn parity(encoder: &ReedSolomon) -> Vec<Vec<u8>> {
		let data = encoder.data_shard_count();
		let mut shards = vec![vec![0u8; 100]; encoder.total_shard_count()];
		for (index, byte) in shards[..data].iter_mut().flatten().enumerate() {
			*byte = (index % 251) as u8;
		}
		encoder.encode(&mut shards).unwrap();
		shards.split_off(data)
	}

	#[test]
	fn shared_encoders_make_the_same_parity_as_new_ones() {
		let encoders = FecEncoders::default();
		let sizes = [(1, 2), (10, 2), (60, 12), (212, 43), (252, 3)];
		encoders.warm_up(&sizes);
		for size in sizes {
			let shared = encoders.get(size).unwrap();
			let fresh = ReedSolomon::new(size.0, size.1).unwrap();
			// Used more than once, as every frame of every stream does.
			assert_eq!(parity(&shared), parity(&fresh), "{size:?}");
			assert_eq!(parity(&shared), parity(&fresh), "{size:?}");
		}
	}

	#[test]
	fn an_encoder_is_built_once() {
		let encoders = FecEncoders::default();
		let first = encoders.get((10, 2)).unwrap();
		let second = encoders
			.get_or_build((10, 2), || panic!("built a second time"))
			.unwrap();
		assert!(Arc::ptr_eq(&first, &second));
	}

	#[test]
	fn a_frame_does_not_wait_for_another_encoder_to_be_built() {
		let encoders = FecEncoders::default();
		encoders
			.get_or_build((10, 2), || {
				assert!(encoders.encoders.try_lock().is_ok(), "locked while building");
				ReedSolomon::new(10, 2)
			})
			.unwrap();
	}

	#[test]
	fn warming_up_for_other_settings_drops_the_old_encoders() {
		let encoders = FecEncoders::default();
		encoders.warm_up(&[(1, 2), (2, 2)]);
		encoders.warm_up(&[(2, 2), (3, 2)]);
		assert_eq!(encoders.sizes(), [(2, 2), (3, 2)]);
	}
}
