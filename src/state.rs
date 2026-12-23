use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use serde::{Deserialize, Serialize};

use crate::atomic_file::{with_suffix, write_atomically};

/// What Moonshine remembers about a paired device, keyed by its certificate fingerprint.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DeviceRecord {
	/// Name the user gave the device. Empty until the user names it.
	pub name: String,

	/// When the device paired, in seconds since the Unix epoch. Zero when unknown.
	pub paired_at: u64,

	/// When the device last made a request, in seconds since the Unix epoch. Zero when unknown.
	pub last_seen: u64,

	/// What the device may do. A device paired before permissions existed may do everything.
	pub permissions: crate::clients::Permissions,

	/// The sandbox profile that Steam uses for this device, with a Steam account of its own.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub steam_profile: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StateData {
	unique_id: String,
	#[serde(default)]
	clients: HashSet<String>,
	#[serde(default)]
	paired_certs: HashSet<String>,
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	devices: BTreeMap<String, DeviceRecord>,
	/// Whether the control panel opens its guide at start. Kept here, not in the browser, so one
	/// choice holds for every browser.
	#[serde(default = "show_guide_default")]
	show_guide: bool,
}

fn show_guide_default() -> bool {
	true
}

impl StateData {
	fn new() -> Self {
		Self {
			unique_id: uuid::Uuid::new_v4().to_string(),
			clients: Default::default(),
			paired_certs: Default::default(),
			devices: Default::default(),
			show_guide: show_guide_default(),
		}
	}
}

#[derive(Clone)]
pub struct PersistentState {
	data: Arc<RwLock<StateData>>,
	path: PathBuf,
	/// Held while saving, so an older state never replaces a newer one.
	saving: Arc<Mutex<()>>,
}

impl PersistentState {
	pub(crate) fn new() -> Result<Self, ()> {
		let path = dirs::data_dir()
			.ok_or_else(|| tracing::error!("Failed to get data directory."))?
			.join("moonshine")
			.join("state.toml");
		Self::load(path)
	}

	/// The state in the file at `path`, or a new state when it does not exist or is damaged.
	pub(crate) fn load(path: PathBuf) -> Result<Self, ()> {
		let stored = read_state(&path)?;
		let is_new = stored.is_none();

		let state = Self {
			data: Arc::new(RwLock::new(stored.unwrap_or_else(StateData::new))),
			path,
			saving: Default::default(),
		};
		if is_new {
			state.save()?;
		}

		Ok(state)
	}

	pub fn get_uuid(&self) -> Result<String, ()> {
		let data = self
			.data
			.read()
			.map_err(|poison| tracing::error!("RwLock poisoned: {poison}"))?;
		Ok(data.unique_id.clone())
	}

	pub(crate) fn save(&self) -> Result<(), ()> {
		let _saving = self.saving.lock().unwrap_or_else(PoisonError::into_inner);
		let serialized = {
			let data = self
				.data
				.read()
				.map_err(|poison| tracing::error!("RwLock poisoned: {poison}"))?;
			toml::to_string_pretty(&*data).map_err(|e| tracing::warn!("Failed to serialize state: {e}"))?
		};
		let parent_dir = self
			.path
			.parent()
			.ok_or_else(|| tracing::warn!("Failed to get state dir for file {:?}", self.path))?;
		std::fs::create_dir_all(parent_dir).map_err(|e| tracing::warn!("Failed to create state dir: {e}"))?;

		write_atomically(&self.path, &serialized).map_err(|e| tracing::warn!("Failed to save state file: {e}"))
	}

	pub(crate) fn has_client(&self, client: String) -> Result<bool, ()> {
		let data = self
			.data
			.read()
			.map_err(|poison| tracing::error!("RwLock poisoned: {poison}"))?;
		Ok(data.clients.contains(&client))
	}

	pub(crate) fn add_client(&self, client: String) -> Result<bool, ()> {
		let has_client = {
			let mut data = self
				.data
				.write()
				.map_err(|poison| tracing::error!("RwLock poisoned: {poison}"))?;
			if data.clients.contains(&client) {
				tracing::warn!("Failed to add client ('{client}'), client already exists.");
				false
			} else {
				data.clients.insert(client);
				true
			}
		};
		if has_client {
			self.save()?;
		}
		Ok(has_client)
	}

	pub(crate) fn has_paired_cert(&self, fingerprint: String) -> Result<bool, ()> {
		let data = self
			.data
			.read()
			.map_err(|poison| tracing::error!("RwLock poisoned: {poison}"))?;
		Ok(data.paired_certs.contains(&fingerprint))
	}

	pub(crate) fn add_paired_cert(&self, fingerprint: String) -> Result<bool, ()> {
		let inserted = {
			let mut data = self
				.data
				.write()
				.map_err(|poison| tracing::error!("RwLock poisoned: {poison}"))?;
			data.paired_certs.insert(fingerprint)
		};
		if inserted {
			self.save()?;
		} else {
			tracing::warn!("Failed to add paired cert, already exists.");
		}
		Ok(inserted)
	}

	/// The paired certificates and what is known about each of them.
	pub(crate) fn paired_devices(&self) -> Result<Vec<(String, DeviceRecord)>, ()> {
		let data = self
			.data
			.read()
			.map_err(|poison| tracing::error!("RwLock poisoned: {poison}"))?;
		let mut devices: Vec<(String, DeviceRecord)> = data
			.paired_certs
			.iter()
			.map(|fingerprint| {
				let record = data.devices.get(fingerprint).cloned().unwrap_or_default();
				(fingerprint.clone(), record)
			})
			.collect();
		devices.sort_by(|a, b| b.1.paired_at.cmp(&a.1.paired_at).then_with(|| a.0.cmp(&b.0)));
		Ok(devices)
	}

	/// Change what is known about a paired certificate, then save when anything changed and
	/// `persist` returns true for the old and new record.
	pub(crate) fn update_device(
		&self,
		fingerprint: &str,
		update: impl FnOnce(&mut DeviceRecord),
		persist: impl FnOnce(&DeviceRecord, &DeviceRecord) -> bool,
	) -> Result<bool, ()> {
		let save = {
			let mut data = self
				.data
				.write()
				.map_err(|poison| tracing::error!("RwLock poisoned: {poison}"))?;
			if !data.paired_certs.contains(fingerprint) {
				return Ok(false);
			}
			let record = data.devices.entry(fingerprint.to_string()).or_default();
			let old = record.clone();
			update(record);
			*record != old && persist(&old, record)
		};
		if save {
			self.save()?;
		}
		Ok(true)
	}

	/// Whether the control panel opens its guide at start.
	pub(crate) fn show_guide(&self) -> Result<bool, ()> {
		let data = self
			.data
			.read()
			.map_err(|poison| tracing::error!("RwLock poisoned: {poison}"))?;
		Ok(data.show_guide)
	}

	/// Set whether the control panel opens its guide at start, and save when it changed.
	pub(crate) fn set_show_guide(&self, show: bool) -> Result<(), ()> {
		let changed = {
			let mut data = self
				.data
				.write()
				.map_err(|poison| tracing::error!("RwLock poisoned: {poison}"))?;
			std::mem::replace(&mut data.show_guide, show) != show
		};
		if changed {
			self.save()?;
		}
		Ok(())
	}

	/// Forget a paired certificate. Returns whether it was paired.
	pub(crate) fn remove_paired_cert(&self, fingerprint: &str) -> Result<bool, ()> {
		let removed = {
			let mut data = self
				.data
				.write()
				.map_err(|poison| tracing::error!("RwLock poisoned: {poison}"))?;
			data.devices.remove(fingerprint);
			data.paired_certs.remove(fingerprint)
		};
		if removed {
			self.save()?;
		}
		Ok(removed)
	}

	// pub fn remove_client(&self, client: String) -> Result<bool, ()> {
	// 	let mut data = self.data.write().map_err(|poison| tracing::error!("RwLock poisoned: {poison}"))?;
	// 	if !data.clients.contains(&client) {
	// 		tracing::error!("Failed to remove client ('{client}'), client doesn't exist.");
	// 		return Ok(false);
	// 	}
	// 	data.clients.shift_remove(&client);
	// 	self.save()?;
	// 	Ok(true)
	// }
}

/// The stored state, or `None` when there is none or it is damaged. A damaged file is set aside.
fn read_state(path: &Path) -> Result<Option<StateData>, ()> {
	let serialized = match std::fs::read(path) {
		Ok(serialized) => serialized,
		Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
		Err(e) => {
			tracing::error!("Failed to read state file '{}': {e}", path.display());
			return Err(());
		},
	};

	match toml::from_slice::<StateData>(&serialized) {
		Ok(data) => {
			tracing::debug!("Successfully loaded state from {path:?}");
			tracing::trace!("State: {data:?}");
			Ok(Some(data))
		},
		Err(e) => {
			let damaged = with_suffix(path, ".damaged");
			std::fs::rename(path, &damaged)
				.map_err(|e| tracing::error!("Failed to set aside state file '{}': {e}", path.display()))?;
			tracing::error!(
				"The state file is damaged, so every device must pair again. It was moved to '{}': {e}",
				damaged.display()
			);
			Ok(None)
		},
	}
}

#[cfg(test)]
mod tests {
	use std::io::Read;
	use std::time::{Duration, SystemTime};

	use super::*;

	fn state_file() -> (tempfile::TempDir, PathBuf) {
		let folder = tempfile::tempdir().unwrap();
		let path = folder.path().join("moonshine").join("state.toml");
		(folder, path)
	}

	#[test]
	fn a_save_never_changes_the_old_file_in_place() {
		let (_folder, path) = state_file();
		let state = PersistentState::load(path.clone()).unwrap();
		let before = std::fs::read_to_string(&path).unwrap();
		let mut old_file = std::fs::File::open(&path).unwrap();

		state.add_paired_cert("aa".to_string()).unwrap();

		let mut old_text = String::new();
		old_file.read_to_string(&mut old_text).unwrap();
		assert_eq!(old_text, before);
		assert!(std::fs::read_to_string(&path).unwrap().contains("aa"));
	}

	#[test]
	fn a_start_does_not_write_a_state_that_did_not_change() {
		let (_folder, path) = state_file();
		PersistentState::load(path.clone()).unwrap();
		let long_ago = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
		std::fs::File::options()
			.write(true)
			.open(&path)
			.unwrap()
			.set_modified(long_ago)
			.unwrap();

		PersistentState::load(path.clone()).unwrap();

		assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), long_ago);
	}

	#[test]
	fn a_damaged_file_is_set_aside_and_moonshine_starts() {
		for damaged in [&b""[..], b"\0\0\0\0", b"unique_id = \"ab", b"\xff\xfe"] {
			let (_folder, path) = state_file();
			std::fs::create_dir_all(path.parent().unwrap()).unwrap();
			std::fs::write(&path, damaged).unwrap();

			let state = PersistentState::load(path.clone()).unwrap();

			assert_eq!(std::fs::read(path.with_extension("toml.damaged")).unwrap(), damaged);
			let restarted = PersistentState::load(path).unwrap();
			assert_eq!(restarted.get_uuid(), state.get_uuid());
		}
	}

	#[test]
	fn saves_at_the_same_time_keep_every_pairing() {
		let (_folder, path) = state_file();
		let state = PersistentState::load(path.clone()).unwrap();

		std::thread::scope(|scope| {
			for thread in 0..8 {
				let state = &state;
				scope.spawn(move || {
					for cert in 0..10 {
						state.add_paired_cert(format!("{thread}-{cert}")).unwrap();
					}
				});
			}
		});

		let restarted = PersistentState::load(path).unwrap();
		assert_eq!(restarted.paired_devices().unwrap().len(), 80);
	}
}
