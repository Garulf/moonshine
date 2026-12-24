use std::{
	collections::HashSet,
	collections::hash_map::DefaultHasher,
	hash::{Hash, Hasher},
	path::{Path, PathBuf},
	str::FromStr,
};

use serde::{Deserialize, Serialize};
use steamlocate::SteamDir;
use walkdir::WalkDir;

use super::store::{SteamFiles, StoreGame};
use super::{SourceFingerprint, source_fingerprint as fingerprint};
use crate::session::application::ApplicationConfig;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SteamApplicationScannerConfig {
	/// Path to a Steam library (ie. `~/.local/share/Steam`).
	pub library: PathBuf,

	/// The command to run.
	pub command: Vec<String>,

	/// Commands to run before launching each scanned application.
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub pre_command: Vec<Vec<String>>,

	/// Commands to run after each scanned application's session ends.
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub post_command: Vec<Vec<String>>,

	/// systemd StandardOutput value for launched applications.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stdout: Option<String>,

	/// systemd StandardError value for launched applications.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stderr: Option<String>,

	/// Seconds to wait for each scanned application to reach an active state after launch.
	#[serde(default = "crate::session::application::default_launch_timeout")]
	pub launch_timeout_secs: u64,

	/// Extra environment variables for each scanned application.
	#[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
	pub env: std::collections::BTreeMap<String, String>,

	/// The profile of the scanned applications (see `ApplicationConfig::profile`). A path in the
	/// home folder then means the same path in the profile's home folder.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub profile: Option<String>,
}

/// The library path with `~` and variables expanded, in the profile's home folder with a profile.
fn library_path(config: &SteamApplicationScannerConfig) -> Result<PathBuf, ()> {
	super::resolve_path(&config.library, config.profile.as_deref())
}

pub(crate) fn scan_steam_applications(config: &SteamApplicationScannerConfig) -> Result<Vec<ApplicationConfig>, ()> {
	let library_root = library_path(config)?;

	// Create SteamDir from the expanded path.
	let steam_dir = SteamDir::from_dir(&library_root)
		.map_err(|e| tracing::warn!("Failed to locate Steam directory at {:?}: {e}", library_root))?;

	// Iterate over all libraries.
	let mut applications = Vec::new();
	for library_result in steam_dir
		.libraries()
		.map_err(|e| tracing::warn!("Failed to list Steam libraries: {e}"))?
	{
		let library = match library_result {
			Ok(lib) => lib,
			Err(e) => {
				tracing::warn!("Failed to read library: {e}");
				continue;
			},
		};

		// Iterate over all installed apps in this library.
		for app_result in library.apps() {
			let app = match app_result {
				Ok(app) => app,
				Err(e) => {
					tracing::warn!("Failed to read app manifest: {e}");
					continue;
				},
			};

			// Skip apps without a name.
			let title = match &app.name {
				Some(name) => name.clone(),
				None => {
					tracing::debug!("Skipping app {} without a name.", app.app_id);
					continue;
				},
			};

			// Skip Proton, Steam Linux Runtime, and Steamworks Common Redistributables.
			if title.starts_with("Proton")
				|| title.starts_with("Steam Linux Runtime")
				|| title.starts_with("Steamworks Common Redistributables")
			{
				continue;
			}

			let game_dir = Path::new(&library_root)
				.join("appcache/librarycache")
				.join(app.app_id.to_string());
			let store = StoreGame {
				hero: search_file(&game_dir, "library_hero.jpg"),
				steam: Some(SteamFiles {
					root: library_root.clone(),
					manifest: library
						.path()
						.join("steamapps")
						.join(format!("appmanifest_{}.acf", app.app_id)),
				}),
				..StoreGame::new("steam", app.app_id.to_string())
			};
			let mut application = steam_application(config, title, u64::from(app.app_id));
			application.store = Some(store);

			// Search for boxart.
			if let Some(boxart) =
				search_file(&game_dir, "library_600x900.jpg").or_else(|| search_file(&game_dir, "library_capsule.jpg"))
			{
				if boxart.exists() {
					application.boxart = Some(boxart);
				} else {
					tracing::warn!("No boxart for game '{}' at '{}'.", application.title, boxart.display());
				}
			} else {
				tracing::debug!(
					"No boxart found for game '{}' in directory '{}'.",
					application.title,
					game_dir.display()
				);
			}

			applications.push(application);
		}
	}

	applications.extend(scan_shortcuts(config, &steam_dir));

	Ok(applications)
}

/// An application that Steam starts by its game id.
fn steam_application(config: &SteamApplicationScannerConfig, title: String, game_id: u64) -> ApplicationConfig {
	ApplicationConfig {
		title,
		pre_command: config.pre_command.clone(),
		post_command: config.post_command.clone(),
		command: config
			.command
			.iter()
			.map(|cmd| cmd.replace("{game_id}", &game_id.to_string()))
			.collect(),
		boxart: None,
		stdout: config.stdout.clone(),
		stderr: config.stderr.clone(),
		launch_timeout_secs: config.launch_timeout_secs,
		env: config.env.clone(),
		// Steam launches these, so Steam's focus contract applies.
		steam_integration: true,
		working_directory: None,
		profile: config.profile.clone(),
		host_gamepads: false,
		stream_limits: Default::default(),
		store: None,
	}
}

/// Non-Steam games added to Steam, from each account's `userdata/<account>/config/shortcuts.vdf`.
///
/// A game in several accounts is listed once. Box art is the library art Steam keeps for it in
/// the account's `config/grid` folder.
fn scan_shortcuts(config: &SteamApplicationScannerConfig, steam_dir: &SteamDir) -> Vec<ApplicationConfig> {
	let shortcuts = match steam_dir.shortcuts() {
		Ok(shortcuts) => shortcuts,
		Err(e) => {
			tracing::debug!("No non-Steam games in '{}': {e}", steam_dir.path().display());
			return Vec::new();
		},
	};

	let grids: Vec<PathBuf> = account_config_directories(steam_dir.path())
		.into_iter()
		.map(|config| config.join("grid"))
		.collect();
	let mut seen = HashSet::new();
	let mut applications = Vec::new();
	for shortcut in shortcuts {
		let shortcut = match shortcut {
			Ok(shortcut) => shortcut,
			Err(e) => {
				tracing::warn!("Failed to read non-Steam games: {e}");
				continue;
			},
		};
		if shortcut.app_name.is_empty() || !seen.insert(shortcut.app_id) {
			continue;
		}

		let mut application = steam_application(config, shortcut.app_name, shortcut_game_id(shortcut.app_id));
		application.boxart = shortcut_boxart(&grids, shortcut.app_id);
		applications.push(application);
	}

	applications
}

/// The game id `steam://rungameid/` takes for a non-Steam game.
///
/// It is built from the app id that `shortcuts.vdf` stores, not recomputed from the executable
/// and name (steamlocate's `Shortcut::steam_id`), since Steam gives games added from its own
/// interface a random app id.
fn shortcut_game_id(app_id: u32) -> u64 {
	(u64::from(app_id) << 32) | 0x0200_0000
}

/// The portrait library art of a non-Steam game, else its wide art.
fn shortcut_boxart(grids: &[PathBuf], app_id: u32) -> Option<PathBuf> {
	["p.png", "p.jpg", ".png", ".jpg"]
		.iter()
		.map(|suffix| format!("{app_id}{suffix}"))
		.find_map(|name| grids.iter().map(|grid| grid.join(&name)).find(|path| path.is_file()))
}

/// The `config` folder of each account in a Steam install, in a stable order.
fn account_config_directories(steam_root: &Path) -> Vec<PathBuf> {
	let Ok(entries) = std::fs::read_dir(steam_root.join("userdata")) else {
		return Vec::new();
	};
	let mut directories: Vec<PathBuf> = entries
		.filter_map(|entry| entry.ok())
		.map(|entry| entry.path().join("config"))
		.filter(|config| config.is_dir())
		.collect();
	directories.sort();
	directories
}

/// Fingerprint of the files the scan reads.
///
/// That is the library list (`steamapps/libraryfolders.vdf`) and every game
/// manifest (`steamapps/appmanifest_*.acf`) in each library, plus each
/// account's non-Steam games and their library art. The steamapps
/// directories are only searched one level deep, so game data and Proton
/// prefixes are never walked.
pub(crate) fn source_fingerprint(config: &SteamApplicationScannerConfig) -> SourceFingerprint {
	let Ok(library) = library_path(config) else {
		return SourceFingerprint::default();
	};
	let Ok(steam_dir) = SteamDir::from_dir(&library) else {
		return SourceFingerprint::default();
	};

	let mut steamapps_directories = vec![steam_dir.path().join("steamapps")];
	if let Ok(libraries) = steam_dir.libraries() {
		steamapps_directories.extend(libraries.flatten().map(|library| library.path().join("steamapps")));
	}

	let installed = fingerprint(&steamapps_directories, 1, |path| {
		let filename = path.file_name().and_then(|filename| filename.to_str());
		filename.is_some_and(|filename| {
			filename == "libraryfolders.vdf" || (filename.starts_with("appmanifest_") && filename.ends_with(".acf"))
		})
	});

	// userdata/<account>/config/shortcuts.vdf and userdata/<account>/config/grid/<art>.
	let shortcuts = fingerprint(&[steam_dir.path().join("userdata")], 4, is_shortcut_file);
	if shortcuts == SourceFingerprint::default() {
		return installed;
	}
	let mut hasher = DefaultHasher::new();
	(installed.0, shortcuts.0).hash(&mut hasher);
	SourceFingerprint(hasher.finish())
}

/// Whether a file under `userdata` is a list of non-Steam games or library art for one.
fn is_shortcut_file(path: &Path) -> bool {
	let parent = path.parent();
	match parent.and_then(file_name) {
		Some("config") => file_name(path) == Some("shortcuts.vdf"),
		Some("grid") => parent.and_then(Path::parent).and_then(file_name) == Some("config"),
		_ => false,
	}
}

fn file_name(path: &Path) -> Option<&str> {
	path.file_name().and_then(|name| name.to_str())
}

fn search_file(directory: &Path, filename: &str) -> Option<PathBuf> {
	let binding = directory.to_string_lossy();
	let directory = match shellexpand::full(&binding) {
		Ok(directory) => directory,
		Err(_) => return None,
	};

	let directory = match PathBuf::from_str(&directory) {
		Ok(directory) => directory,
		Err(_) => return None,
	};

	for entry in WalkDir::new(&directory)
		.follow_links(true)
		.into_iter()
		.filter_map(|e| e.ok())
	{
		let entry_filename = entry.file_name().to_string_lossy();

		if entry_filename == filename {
			return Some(entry.into_path());
		}
	}

	None
}

#[cfg(test)]
mod tests {
	use std::fs;
	use std::thread::sleep;
	use std::time::Duration;

	use tempfile::tempdir;

	use super::*;

	fn scanner_config(library: PathBuf) -> SteamApplicationScannerConfig {
		SteamApplicationScannerConfig {
			library,
			command: vec!["/usr/bin/steam".to_string(), "steam://rungameid/{game_id}".to_string()],
			pre_command: vec![],
			post_command: vec![],
			stdout: None,
			stderr: None,
			launch_timeout_secs: 2,
			env: Default::default(),
			profile: None,
		}
	}

	#[test]
	fn a_profile_moves_the_library_into_the_profile() {
		let mut config = scanner_config("~/.local/share/Steam".into());
		config.profile = Some("alice".to_string());
		let library = library_path(&config).unwrap();
		assert!(
			library.ends_with("moonshine/profiles/alice/.local/share/Steam"),
			"{library:?}"
		);
		config.library = "/mnt/games/Steam".into();
		assert_eq!(library_path(&config).unwrap(), PathBuf::from("/mnt/games/Steam"));
	}

	fn write_library_folders(steam_dir: &Path) {
		let steamapps = steam_dir.join("steamapps");
		fs::create_dir_all(&steamapps).unwrap();
		fs::write(
			steamapps.join("libraryfolders.vdf"),
			format!(
				"\"libraryfolders\"\n{{\n\t\"0\"\n\t{{\n\t\t\"path\"\t\t\"{}\"\n\t}}\n}}\n",
				steam_dir.display()
			),
		)
		.unwrap();
	}

	#[test]
	fn source_fingerprint_tracks_manifest_changes() {
		let tempdir = tempdir().unwrap();
		let steam_dir = tempdir.path().join("Steam");
		write_library_folders(&steam_dir);

		let config = scanner_config(steam_dir.clone());

		// With only the library list present, that file decides the fingerprint.
		let initial = source_fingerprint(&config);

		let manifest = steam_dir.join("steamapps").join("appmanifest_400.acf");
		fs::write(&manifest, "manifest").unwrap();
		let installed = source_fingerprint(&config);
		assert_ne!(installed, initial);

		sleep(Duration::from_millis(10));
		fs::write(&manifest, "changed").unwrap();
		assert_ne!(source_fingerprint(&config), installed);
	}

	#[test]
	fn source_fingerprint_notices_an_uninstalled_game() {
		let tempdir = tempdir().unwrap();
		let steam_dir = tempdir.path().join("Steam");
		write_library_folders(&steam_dir);
		let config = scanner_config(steam_dir.clone());

		let steamapps = steam_dir.join("steamapps");
		fs::write(steamapps.join("appmanifest_400.acf"), "old").unwrap();
		sleep(Duration::from_millis(10));
		fs::write(steamapps.join("appmanifest_500.acf"), "new").unwrap();
		let both = source_fingerprint(&config);

		// Uninstalling the older game leaves the newest timestamp untouched.
		fs::remove_file(steamapps.join("appmanifest_400.acf")).unwrap();
		assert_ne!(source_fingerprint(&config), both);
	}

	/// A binary `shortcuts.vdf` with one entry per `(app id, name, executable)`.
	fn shortcuts_vdf(shortcuts: &[(u32, &str, &str)]) -> Vec<u8> {
		let mut data = b"\x00shortcuts\x00".to_vec();
		for (index, (app_id, name, exe)) in shortcuts.iter().enumerate() {
			data.extend(format!("\x00{index}\x00").as_bytes());
			data.extend(b"\x02appid\x00");
			data.extend(app_id.to_le_bytes());
			data.extend(format!("\x01AppName\x00{name}\x00").as_bytes());
			data.extend(format!("\x01Exe\x00\"{exe}\"\x00").as_bytes());
			data.extend(b"\x01StartDir\x00\"/games\"\x00");
			data.extend(b"\x01LaunchOptions\x00--steam\x00");
			data.push(0x08);
		}
		data.extend(b"\x08\x08");
		data
	}

	fn write_shortcuts(steam_dir: &Path, account: &str, shortcuts: &[(u32, &str, &str)]) -> PathBuf {
		let config = steam_dir.join("userdata").join(account).join("config");
		fs::create_dir_all(&config).unwrap();
		let path = config.join("shortcuts.vdf");
		fs::write(&path, shortcuts_vdf(shortcuts)).unwrap();
		path
	}

	fn write_art(steam_dir: &Path, account: &str, name: &str) -> PathBuf {
		let grid = steam_dir.join("userdata").join(account).join("config").join("grid");
		fs::create_dir_all(&grid).unwrap();
		let path = grid.join(name);
		fs::write(&path, "art").unwrap();
		path
	}

	const LARP_ID: u32 = 0x9e3f_6a1b;

	#[test]
	fn non_steam_games_are_listed_with_their_game_id() {
		let tempdir = tempdir().unwrap();
		let steam_dir = tempdir.path().join("Steam");
		write_library_folders(&steam_dir);
		write_shortcuts(
			&steam_dir,
			"1234",
			&[(LARP_ID, "Grand Theft Auto VI", "/home/stream/Games/larp/play.sh")],
		);

		let applications = scan_steam_applications(&scanner_config(steam_dir)).unwrap();

		assert_eq!(applications.len(), 1);
		let larp = &applications[0];
		assert_eq!(larp.title, "Grand Theft Auto VI");
		// The stored app id, which a random one from Steam's own Add a Non-Steam Game wouldn't match.
		assert_eq!(
			larp.command,
			vec!["/usr/bin/steam", "steam://rungameid/11402949445755600896"]
		);
		assert_eq!(shortcut_game_id(LARP_ID), (u64::from(LARP_ID) << 32) | 0x0200_0000);
		assert!(larp.steam_integration);
		assert_eq!(larp.boxart, None);
	}

	#[test]
	fn non_steam_games_get_their_portrait_art_else_the_wide_art() {
		let tempdir = tempdir().unwrap();
		let steam_dir = tempdir.path().join("Steam");
		write_library_folders(&steam_dir);
		write_shortcuts(
			&steam_dir,
			"1234",
			&[(LARP_ID, "Grand Theft Auto VI", "/games/play.sh")],
		);
		let config = scanner_config(steam_dir.clone());

		let wide = write_art(&steam_dir, "1234", &format!("{LARP_ID}.png"));
		assert_eq!(scan_steam_applications(&config).unwrap()[0].boxart, Some(wide));

		let portrait = write_art(&steam_dir, "1234", &format!("{LARP_ID}p.png"));
		assert_eq!(scan_steam_applications(&config).unwrap()[0].boxart, Some(portrait));
	}

	#[test]
	fn a_non_steam_game_in_two_accounts_is_listed_once() {
		let tempdir = tempdir().unwrap();
		let steam_dir = tempdir.path().join("Steam");
		write_library_folders(&steam_dir);
		write_shortcuts(&steam_dir, "1", &[(LARP_ID, "Grand Theft Auto VI", "/games/play.sh")]);
		write_shortcuts(
			&steam_dir,
			"2",
			&[
				(LARP_ID, "Grand Theft Auto VI", "/games/play.sh"),
				(0x8000_0001, "Other", "/games/other.sh"),
			],
		);

		let mut titles: Vec<String> = scan_steam_applications(&scanner_config(steam_dir))
			.unwrap()
			.into_iter()
			.map(|application| application.title)
			.collect();
		titles.sort();
		assert_eq!(titles, vec!["Grand Theft Auto VI", "Other"]);
	}

	#[test]
	fn source_fingerprint_tracks_non_steam_games_and_their_art() {
		let tempdir = tempdir().unwrap();
		let steam_dir = tempdir.path().join("Steam");
		write_library_folders(&steam_dir);
		let config = scanner_config(steam_dir.clone());
		let initial = source_fingerprint(&config);

		let shortcuts = write_shortcuts(
			&steam_dir,
			"1234",
			&[(LARP_ID, "Grand Theft Auto VI", "/games/play.sh")],
		);
		let added = source_fingerprint(&config);
		assert_ne!(added, initial);

		sleep(Duration::from_millis(10));
		fs::write(&shortcuts, shortcuts_vdf(&[(LARP_ID, "GTA VI", "/games/play.sh")])).unwrap();
		let renamed = source_fingerprint(&config);
		assert_ne!(renamed, added);

		write_art(&steam_dir, "1234", &format!("{LARP_ID}p.png"));
		assert_ne!(source_fingerprint(&config), renamed);
	}

	#[test]
	fn source_fingerprint_skips_other_userdata_files() {
		let tempdir = tempdir().unwrap();
		let steam_dir = tempdir.path().join("Steam");
		write_library_folders(&steam_dir);
		let config = scanner_config(steam_dir.clone());
		let initial = source_fingerprint(&config);

		let remote = steam_dir.join("userdata/1234/1091500/remote");
		fs::create_dir_all(&remote).unwrap();
		fs::write(remote.join("save.dat"), "save").unwrap();
		fs::write(steam_dir.join("userdata/1234/1091500/remotecache.vdf"), "cache").unwrap();
		assert_eq!(source_fingerprint(&config), initial);
	}

	#[test]
	fn source_fingerprint_is_empty_without_a_steam_directory() {
		let tempdir = tempdir().unwrap();
		let config = scanner_config(tempdir.path().join("missing"));

		assert_eq!(source_fingerprint(&config), SourceFingerprint::default());
	}
}
