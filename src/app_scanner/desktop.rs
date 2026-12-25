use std::cell::OnceCell;
use std::collections::HashMap;
use std::env;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use walkdir::WalkDir;

use super::{SourceFingerprint, source_fingerprint as fingerprint};
use crate::session::application::ApplicationConfig;

fn default_true() -> bool {
	true
}

fn default_false() -> bool {
	false
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DesktopApplicationScannerConfig {
	/// Directories to scan recursively for `.desktop` files.
	pub directories: Vec<PathBuf>,

	/// Whether terminal-based entries should be included.
	#[serde(default = "default_false")]
	pub include_terminal: bool,

	/// Whether to resolve desktop entry icons into Moonshine boxart paths.
	#[serde(default = "default_true")]
	pub resolve_icons: bool,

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

const SUPPORTED_IMAGE_EXTENSIONS: [&str; 6] = ["png", "jpg", "jpeg", "webp", "bmp", "ico"];
const SKIPPED_EXEC_FIELD_CODES: [char; 10] = ['f', 'F', 'u', 'U', 'd', 'D', 'n', 'N', 'v', 'm'];

pub(crate) fn scan_desktop_applications(
	config: &DesktopApplicationScannerConfig,
	icons: &IconIndex,
) -> Result<Vec<ApplicationConfig>, ()> {
	let mut applications = Vec::new();
	let mut dedupe_keys = std::collections::HashSet::new();
	let mut desktop_file_ids = std::collections::HashSet::new();

	for directory in &config.directories {
		let Ok(directory) = super::resolve_path(directory, config.profile.as_deref()) else {
			continue;
		};

		if !directory.exists() {
			tracing::debug!(
				"Skipping missing desktop application directory '{}'.",
				directory.display()
			);
			continue;
		}

		for entry in WalkDir::new(&directory)
			.follow_links(true)
			.into_iter()
			.filter_map(|entry| entry.ok())
			.filter(|entry| entry.file_type().is_file())
		{
			if entry
				.path()
				.extension()
				.and_then(|extension| extension.to_str())
				.is_none_or(|extension| !extension.eq_ignore_ascii_case("desktop"))
			{
				continue;
			}

			// The first file with an ID replaces the others, also when it hides the application.
			if desktop_file_id(entry.path()).is_some_and(|id| !desktop_file_ids.insert(id)) {
				continue;
			}

			let Some(application) = parse_desktop_application(entry.path(), config, icons)? else {
				continue;
			};

			let dedupe_key = (
				application.title.trim().to_ascii_lowercase(),
				application.command.join("\u{1f}"),
			);
			if dedupe_keys.insert(dedupe_key) {
				applications.push(application);
			}
		}
	}

	Ok(applications)
}

/// The desktop file ID: the path below the `applications` folder, with dashes for slashes. A file
/// elsewhere has none, and files that share a name there are different applications.
fn desktop_file_id(path: &Path) -> Option<String> {
	let (_, relative) = path.to_str()?.rsplit_once("/applications/")?;
	Some(relative.replace('/', "-"))
}

/// The entry's `Path`, when the application can start there. In a profile, the folder must exist in
/// the profile's home folder too.
fn working_directory(entry: &DesktopEntry, profile: Option<&str>) -> Option<PathBuf> {
	let path = Path::new(entry.path()?.trim());
	let usable = path.is_absolute()
		&& path.is_dir()
		&& super::resolve_path(path, profile).is_ok_and(|in_profile| in_profile.is_dir());
	usable.then(|| path.to_path_buf())
}

/// Fingerprint of the `.desktop` files in the configured directories.
pub(crate) fn source_fingerprint(config: &DesktopApplicationScannerConfig) -> SourceFingerprint {
	let directories: Vec<PathBuf> = config
		.directories
		.iter()
		.filter_map(|directory| super::resolve_path(directory, config.profile.as_deref()).ok())
		.collect();

	fingerprint(&directories, usize::MAX, |path| {
		path.extension()
			.and_then(|extension| extension.to_str())
			.is_some_and(|extension| extension.eq_ignore_ascii_case("desktop"))
	})
}

fn parse_desktop_application(
	path: &Path,
	config: &DesktopApplicationScannerConfig,
	icons: &IconIndex,
) -> Result<Option<ApplicationConfig>, ()> {
	let entry = match DesktopEntry::load(path) {
		Ok(Some(entry)) => entry,
		Ok(None) => return Ok(None),
		Err(()) => return Ok(None),
	};

	if !entry.is_application() || entry.is_hidden() || entry.is_no_display() {
		return Ok(None);
	}

	if entry.is_terminal() && !config.include_terminal {
		return Ok(None);
	}

	check_try_exec(&entry);

	let Some(title) = entry.name() else {
		tracing::debug!("Skipping desktop entry without a name at '{}'.", path.display());
		return Ok(None);
	};

	let Some(command) = parse_exec_command(&entry, path) else {
		tracing::debug!("Skipping desktop entry without a usable Exec at '{}'.", path.display());
		return Ok(None);
	};

	let boxart = entry
		.icon()
		.map(str::trim)
		.filter(|icon| config.resolve_icons && !icon.is_empty())
		.and_then(|icon| icons.resolve(icon, path));

	Ok(Some(ApplicationConfig {
		profile: config.profile.clone(),
		host_gamepads: false,
		stream_limits: Default::default(),
		store: None,
		title,
		boxart,
		command,
		pre_command: config.pre_command.clone(),
		post_command: config.post_command.clone(),
		stdout: config.stdout.clone(),
		stderr: config.stderr.clone(),
		launch_timeout_secs: config.launch_timeout_secs,
		env: config.env.clone(),
		steam_integration: false,
		working_directory: working_directory(&entry, config.profile.as_deref()),
	}))
}

#[derive(Debug, Default)]
struct DesktopEntry {
	fields: HashMap<String, String>,
	localized_names: HashMap<String, String>,
}

impl DesktopEntry {
	fn load(path: &Path) -> Result<Option<Self>, ()> {
		let contents = fs::read_to_string(path)
			.map_err(|e| tracing::warn!("Failed to read desktop entry '{}': {e}", path.display()))?;
		let mut entry = DesktopEntry::default();
		let mut in_desktop_entry = false;
		let mut found_desktop_entry = false;

		for line in contents.lines() {
			let line = line.trim();
			if line.is_empty() || line.starts_with('#') {
				continue;
			}

			if line.starts_with('[') && line.ends_with(']') {
				let section = &line[1..line.len() - 1];
				if section == "Desktop Entry" {
					in_desktop_entry = true;
					found_desktop_entry = true;
					continue;
				}

				if found_desktop_entry {
					break;
				}

				in_desktop_entry = false;
				continue;
			}

			if !in_desktop_entry {
				continue;
			}

			let Some((key, value)) = line.split_once('=') else {
				continue;
			};

			let key = key.trim();
			let value = unescape_desktop_value(value.trim());
			if let Some(locale) = key.strip_prefix("Name[").and_then(|key| key.strip_suffix(']')) {
				entry.localized_names.insert(locale.to_string(), value);
			} else {
				entry.fields.insert(key.to_string(), value);
			}
		}

		if !found_desktop_entry {
			return Ok(None);
		}

		Ok(Some(entry))
	}

	fn is_application(&self) -> bool {
		self.fields.get("Type").is_some_and(|value| value == "Application")
	}

	fn is_hidden(&self) -> bool {
		self.boolean_field("Hidden")
	}

	fn is_no_display(&self) -> bool {
		self.boolean_field("NoDisplay")
	}

	fn is_terminal(&self) -> bool {
		self.boolean_field("Terminal")
	}

	fn boolean_field(&self, key: &str) -> bool {
		self.fields
			.get(key)
			.is_some_and(|value| matches!(value.trim().to_ascii_lowercase().as_str(), "true" | "1" | "yes"))
	}

	fn name(&self) -> Option<String> {
		self.fields.get("Name").cloned().or_else(|| {
			let locale_preferences = locale_preferences();
			for locale in locale_preferences {
				if let Some(name) = self.localized_names.get(&locale) {
					return Some(name.clone());
				}
			}

			None
		})
	}

	fn icon(&self) -> Option<&str> {
		self.fields.get("Icon").map(String::as_str)
	}

	fn exec(&self) -> Option<&str> {
		self.fields.get("Exec").map(String::as_str)
	}

	fn path(&self) -> Option<&str> {
		self.fields.get("Path").map(String::as_str)
	}

	fn try_exec(&self) -> Option<&str> {
		self.fields.get("TryExec").map(String::as_str)
	}
}

fn check_try_exec(entry: &DesktopEntry) {
	let Some(try_exec) = entry.try_exec().map(str::trim).filter(|value| !value.is_empty()) else {
		return;
	};

	match resolve_executable(try_exec) {
		Some(path) if is_executable(&path) => {},
		Some(path) => tracing::debug!(
			"Including desktop entry despite non-executable TryExec '{}', resolved to '{}'.",
			try_exec,
			path.display()
		),
		None => tracing::debug!("Including desktop entry despite unresolved TryExec '{}'.", try_exec),
	}
}

fn parse_exec_command(entry: &DesktopEntry, desktop_file: &Path) -> Option<Vec<String>> {
	let exec = entry.exec()?.trim();
	if exec.is_empty() {
		return None;
	}

	let tokens = shlex::split(exec).or_else(|| split_exec_fallback(exec))?;
	let mut command = Vec::new();

	for token in tokens {
		if token == "%i" {
			if let Some(icon) = entry.icon().map(str::trim).filter(|icon| !icon.is_empty()) {
				command.push("--icon".to_string());
				command.push(icon.to_string());
			}
			continue;
		}

		let expanded = expand_exec_token(&token, entry, desktop_file);
		if !expanded.is_empty() {
			command.push(expanded);
		}
	}

	if command.is_empty() { None } else { Some(command) }
}

fn expand_exec_token(token: &str, entry: &DesktopEntry, desktop_file: &Path) -> String {
	let mut expanded = String::new();
	let mut chars = token.chars();

	while let Some(character) = chars.next() {
		if character != '%' {
			expanded.push(character);
			continue;
		}

		let Some(field_code) = chars.next() else {
			break;
		};

		match field_code {
			'%' => expanded.push('%'),
			'c' => expanded.push_str(entry.name().as_deref().unwrap_or_default()),
			'k' => expanded.push_str(&desktop_file.to_string_lossy()),
			'i' => {
				if let Some(icon) = entry.icon().map(str::trim).filter(|icon| !icon.is_empty()) {
					expanded.push_str(icon);
				}
			},
			field_code if SKIPPED_EXEC_FIELD_CODES.contains(&field_code) => {},
			_ => {},
		}
	}

	expanded
}

fn split_exec_fallback(exec: &str) -> Option<Vec<String>> {
	let mut tokens = Vec::new();
	let mut current = String::new();
	let mut in_single_quotes = false;
	let mut in_double_quotes = false;
	let mut chars = exec.chars().peekable();

	while let Some(character) = chars.next() {
		match character {
			'\'' if !in_double_quotes => in_single_quotes = !in_single_quotes,
			'"' if !in_single_quotes => in_double_quotes = !in_double_quotes,
			'\\' if in_double_quotes || in_single_quotes => {
				if let Some(next) = chars.next() {
					current.push(next);
				}
			},
			character if character.is_whitespace() && !in_single_quotes && !in_double_quotes => {
				if !current.is_empty() {
					tokens.push(std::mem::take(&mut current));
				}
			},
			_ => current.push(character),
		}
	}

	if in_single_quotes || in_double_quotes {
		return None;
	}

	if !current.is_empty() {
		tokens.push(current);
	}

	Some(tokens)
}

fn unescape_desktop_value(value: &str) -> String {
	let mut unescaped = String::new();
	let mut chars = value.chars();

	while let Some(character) = chars.next() {
		if character != '\\' {
			unescaped.push(character);
			continue;
		}

		match chars.next() {
			Some('n') => unescaped.push('\n'),
			Some('t') => unescaped.push('\t'),
			Some('r') => unescaped.push('\r'),
			Some('s') => unescaped.push(' '),
			Some('\\') => unescaped.push('\\'),
			Some(other) => unescaped.push(other),
			None => break,
		}
	}

	unescaped
}

fn locale_preferences() -> Vec<String> {
	let mut locales = Vec::new();
	for key in ["LC_MESSAGES", "LC_ALL", "LANG"] {
		let Ok(locale) = env::var(key) else {
			continue;
		};
		let locale = locale.trim();
		if locale.is_empty() {
			continue;
		}

		let locale = locale
			.split('.')
			.next()
			.unwrap_or(locale)
			.split('@')
			.next()
			.unwrap_or(locale)
			.to_string();

		if !locale.is_empty() {
			locales.push(locale.clone());
			if let Some((language, _)) = locale.split_once('_') {
				locales.push(language.to_string());
			}
		}
	}

	locales.push("C".to_string());
	locales
}

fn resolve_executable(executable: &str) -> Option<PathBuf> {
	if executable.contains('/') {
		return expand_path(Path::new(executable));
	}

	let path = env::var_os("PATH")?;
	for directory in env::split_paths(&path) {
		let candidate = directory.join(executable);
		if candidate.exists() {
			return Some(candidate);
		}
	}

	None
}

fn expand_path(path: &Path) -> Option<PathBuf> {
	let path = path.to_string_lossy();
	let path = shellexpand::full(&path).ok()?;
	Some(PathBuf::from(path.as_ref()))
}

fn is_executable(path: &Path) -> bool {
	if !path.is_file() {
		return false;
	}

	match fs::metadata(path) {
		Ok(metadata) => metadata.permissions().mode() & 0o111 != 0,
		Err(_) => false,
	}
}

/// The icons of the installed icon themes, by lowercase name.
///
/// There can be tens of thousands, so they are listed when the first one is looked up, and one
/// index serves a whole scan.
#[derive(Default)]
pub(crate) struct IconIndex {
	paths: OnceCell<HashMap<String, Vec<PathBuf>>>,
}

impl IconIndex {
	fn paths(&self) -> &HashMap<String, Vec<PathBuf>> {
		self.paths.get_or_init(|| {
			let mut paths: HashMap<String, Vec<PathBuf>> = HashMap::new();
			for root in icon_search_roots() {
				for entry in WalkDir::new(root)
					.follow_links(true)
					.into_iter()
					.filter_map(|entry| entry.ok())
					.filter(|entry| entry.file_type().is_file() && has_image_extension(entry.path()))
				{
					let path = entry.into_path();
					if let Some(name) = path.file_stem().and_then(|stem| stem.to_str()) {
						paths.entry(name.to_ascii_lowercase()).or_default().push(path);
					}
				}
			}
			paths
		})
	}

	/// The file of a desktop entry's `Icon`: a path, or the name of an icon.
	fn resolve(&self, icon: &str, desktop_file: &Path) -> Option<PathBuf> {
		resolve_icon_path(icon, desktop_file).or_else(|| self.find(icon))
	}

	/// The best icon with this name.
	pub(super) fn find(&self, icon: &str) -> Option<PathBuf> {
		// In a name such as org.gimp.GIMP, the last part is no file extension.
		let file = Some(Path::new(icon)).filter(|path| has_image_extension(path));
		let extension = file.and_then(Path::extension);
		let name = file
			.and_then(Path::file_stem)
			.and_then(|stem| stem.to_str())
			.unwrap_or(icon)
			.to_ascii_lowercase();

		let mut best: Option<(i32, &PathBuf)> = None;
		for path in self.paths().get(&name)? {
			if extension.is_some_and(|wanted| !path.extension().is_some_and(|found| found.eq_ignore_ascii_case(wanted)))
			{
				continue;
			}
			let score = score_icon_path(path);
			// The first of equally good icons counts.
			if best.is_none_or(|(best_score, _)| score > best_score) {
				best = Some((score, path));
			}
		}
		best.map(|(_, path)| path.clone())
	}
}

fn resolve_icon_path(icon: &str, desktop_file: &Path) -> Option<PathBuf> {
	let icon_path = Path::new(icon);
	if icon_path.is_absolute() {
		return is_supported_image(icon_path).then(|| icon_path.to_path_buf());
	}

	if icon.contains('/') {
		let path = desktop_file.parent()?.join(icon);
		return is_supported_image(&path).then_some(path);
	}

	None
}

fn icon_search_roots() -> Vec<PathBuf> {
	let mut roots = Vec::new();

	if let Some(data_home) = xdg_data_home() {
		roots.push(data_home.join("icons"));
		roots.push(data_home.join("pixmaps"));
	}

	for data_dir in xdg_data_dirs() {
		roots.push(data_dir.join("icons"));
		roots.push(data_dir.join("pixmaps"));
	}

	roots
}

fn xdg_data_home() -> Option<PathBuf> {
	if let Some(data_home) = env::var_os("XDG_DATA_HOME").filter(|value| !value.is_empty()) {
		return Some(PathBuf::from(data_home));
	}

	let home = env::var_os("HOME")?;
	Some(PathBuf::from(home).join(".local/share"))
}

fn xdg_data_dirs() -> Vec<PathBuf> {
	match env::var_os("XDG_DATA_DIRS") {
		Some(value) if !value.is_empty() => env::split_paths(&value).collect(),
		_ => vec![PathBuf::from("/usr/local/share"), PathBuf::from("/usr/share")],
	}
}

fn is_supported_image(path: &Path) -> bool {
	has_image_extension(path) && path.is_file()
}

fn has_image_extension(path: &Path) -> bool {
	path.extension()
		.and_then(|extension| extension.to_str())
		.is_some_and(|extension| {
			SUPPORTED_IMAGE_EXTENSIONS
				.iter()
				.any(|supported| supported.eq_ignore_ascii_case(extension))
		})
}

fn score_icon_path(path: &Path) -> i32 {
	let mut score = 0;
	let path_string = path.to_string_lossy();

	if path_string.contains("/hicolor/") {
		score += 50;
	}

	if path_string.contains("/apps/") {
		score += 25;
	}

	if path_string.contains("/scalable/") {
		score -= 5;
	}

	for component in path.components() {
		let component = component.as_os_str().to_string_lossy();
		let Some((width, height)) = component.split_once('x') else {
			continue;
		};

		let Ok(width) = width.parse::<i32>() else {
			continue;
		};
		let Ok(height) = height.parse::<i32>() else {
			continue;
		};

		score += std::cmp::min(width, height);
	}

	score
}

#[cfg(test)]
mod tests {
	use std::fs;
	#[cfg(unix)]
	use std::os::unix::fs::PermissionsExt;
	use std::sync::Mutex;
	use std::thread::sleep;
	use std::time::Duration;

	use tempfile::tempdir;

	use super::*;

	fn write_file(path: &Path, contents: &str) {
		fs::create_dir_all(path.parent().unwrap()).unwrap();
		fs::write(path, contents).unwrap();
	}

	static ENV_MUTEX: Mutex<()> = Mutex::new(());

	fn scanner_config(directories: Vec<PathBuf>) -> DesktopApplicationScannerConfig {
		DesktopApplicationScannerConfig {
			directories,
			include_terminal: false,
			resolve_icons: true,
			pre_command: vec![],
			post_command: vec![],
			stdout: None,
			stderr: None,
			launch_timeout_secs: 10,
			env: Default::default(),
			profile: None,
		}
	}

	#[test]
	fn parses_launchable_desktop_entry() {
		let tempdir = tempdir().unwrap();
		let app_dir = tempdir.path().join("applications");
		let desktop_file = app_dir.join("moonshine-game.desktop");
		write_file(
			&desktop_file,
			r#"
[Desktop Entry]
Type=Application
Name=Moonshine Game
Exec=/usr/bin/example --flag %U %%done
"#,
		);

		let applications = scan_desktop_applications(&scanner_config(vec![app_dir]), &IconIndex::default()).unwrap();
		assert_eq!(applications.len(), 1);
		assert_eq!(applications[0].title, "Moonshine Game");
		assert_eq!(applications[0].command, vec!["/usr/bin/example", "--flag", "%done"]);
	}

	#[test]
	fn filters_hidden_terminal_and_invalid_entries() {
		let tempdir = tempdir().unwrap();
		let app_dir = tempdir.path().join("applications");
		write_file(
			&app_dir.join("hidden.desktop"),
			r#"
[Desktop Entry]
Type=Application
Name=Hidden
Exec=/usr/bin/hidden
Hidden=true
"#,
		);
		write_file(
			&app_dir.join("terminal.desktop"),
			r#"
[Desktop Entry]
Type=Application
Name=Terminal
Exec=/usr/bin/terminal
Terminal=true
"#,
		);
		write_file(
			&app_dir.join("link.desktop"),
			r#"
[Desktop Entry]
Type=Link
Name=Link
Exec=/usr/bin/link
"#,
		);

		let applications = scan_desktop_applications(&scanner_config(vec![app_dir]), &IconIndex::default()).unwrap();
		assert!(applications.is_empty());
	}

	#[test]
	fn keeps_first_duplicate_entry() {
		let tempdir = tempdir().unwrap();
		let first_dir = tempdir.path().join("first");
		let second_dir = tempdir.path().join("second");
		let contents = r#"
[Desktop Entry]
Type=Application
Name=Duplicate
Exec=/usr/bin/duplicate --run
"#;
		write_file(&first_dir.join("duplicate.desktop"), contents);
		write_file(&second_dir.join("duplicate.desktop"), contents);

		let applications =
			scan_desktop_applications(&scanner_config(vec![first_dir, second_dir]), &IconIndex::default()).unwrap();
		assert_eq!(applications.len(), 1);
	}

	#[test]
	fn resolves_absolute_and_named_icons() {
		let tempdir = tempdir().unwrap();
		let app_dir = tempdir.path().join("applications");
		let icon_root = tempdir.path().join("data/icons/hicolor/128x128/apps");
		let explicit_icon = tempdir.path().join("explicit.png");
		let named_icon = icon_root.join("moonshine.png");
		write_file(&explicit_icon, "png");
		write_file(&named_icon, "png");

		let _env_lock = ENV_MUTEX.lock().unwrap();
		let previous_data_home = env::var_os("XDG_DATA_HOME");
		unsafe { env::set_var("XDG_DATA_HOME", tempdir.path().join("data")) };

		write_file(
			&app_dir.join("explicit.desktop"),
			&format!(
				r#"
[Desktop Entry]
Type=Application
Name=Explicit Icon
Exec=/usr/bin/explicit
Icon={}
"#,
				explicit_icon.display()
			),
		);
		write_file(
			&app_dir.join("named.desktop"),
			r#"
[Desktop Entry]
Type=Application
Name=Named Icon
Exec=/usr/bin/named
Icon=moonshine
"#,
		);

		let applications = scan_desktop_applications(&scanner_config(vec![app_dir]), &IconIndex::default()).unwrap();
		assert_eq!(applications.len(), 2);
		let explicit_application = applications
			.iter()
			.find(|application| application.title == "Explicit Icon")
			.unwrap();
		assert_eq!(explicit_application.boxart.as_deref(), Some(explicit_icon.as_path()));

		let named_application = applications
			.iter()
			.find(|application| application.title == "Named Icon")
			.unwrap();
		assert_eq!(named_application.boxart.as_deref(), Some(named_icon.as_path()));

		match previous_data_home {
			Some(value) => unsafe { env::set_var("XDG_DATA_HOME", value) },
			None => unsafe { env::remove_var("XDG_DATA_HOME") },
		}
	}

	fn index_of(paths: &[&str]) -> IconIndex {
		let mut index: HashMap<String, Vec<PathBuf>> = HashMap::new();
		for path in paths.iter().map(PathBuf::from) {
			let name = path.file_stem().unwrap().to_str().unwrap().to_ascii_lowercase();
			index.entry(name).or_default().push(path);
		}
		IconIndex {
			paths: OnceCell::from(index),
		}
	}

	#[test]
	fn the_best_icon_with_the_name_is_found() {
		let small = "/share/icons/breeze/16x16/apps/Game.png";
		let large = "/share/icons/breeze/64x64/apps/game.png";
		let twin = "/share/icons/other/64x64/apps/game.png";
		let photo = "/share/icons/breeze/32x32/apps/game.jpg";
		let icons = index_of(&[small, large, twin, photo]);

		// The largest, and the first of two that are equally good.
		assert_eq!(icons.find("GAME"), Some(PathBuf::from(large)));
		// A name with an extension asks for that kind of file.
		assert_eq!(icons.find("game.JPG"), Some(PathBuf::from(photo)));
		assert_eq!(icons.find("game.webp"), None);
		assert_eq!(icons.find("other"), None);
	}

	#[test]
	fn an_icon_name_can_have_dots() {
		let gimp = "/share/icons/hicolor/64x64/apps/org.gimp.GIMP.png";
		let icons = index_of(&[gimp]);
		assert_eq!(icons.find("org.gimp.GIMP"), Some(PathBuf::from(gimp)));
		assert_eq!(icons.find("org.gimp"), None);
	}

	#[test]
	fn a_users_entry_replaces_the_systems() {
		let tempdir = tempdir().unwrap();
		let user = tempdir.path().join("user/applications");
		let system = tempdir.path().join("system/applications");
		let entry = |name: &str, more: &str| {
			format!("[Desktop Entry]\nType=Application\nName={name}\nExec=/usr/bin/{name} {more}\n")
		};
		write_file(&user.join("browser.desktop"), &entry("Browser", "--private"));
		write_file(&user.join("kde/mail.desktop"), &entry("Mail", "\nHidden=true"));
		write_file(&system.join("browser.desktop"), &entry("Browser", ""));
		write_file(&system.join("kde-mail.desktop"), &entry("Mail", ""));
		write_file(&system.join("mail.desktop"), &entry("Other", ""));

		let applications =
			scan_desktop_applications(&scanner_config(vec![user, system]), &IconIndex::default()).unwrap();
		let mut commands: Vec<String> = applications.iter().map(|app| app.command.join(" ")).collect();
		commands.sort();
		assert_eq!(commands, ["/usr/bin/Browser --private", "/usr/bin/Other"]);
	}

	#[test]
	fn files_with_one_name_outside_applications_folders_all_count() {
		let tempdir = tempdir().unwrap();
		let folders = ["a", "b"].map(|name| tempdir.path().join(name));
		for folder in &folders {
			write_file(
				&folder.join("game.desktop"),
				&format!(
					"[Desktop Entry]\nType=Application\nName=Game\nExec={}/run\n",
					folder.display()
				),
			);
		}
		let applications = scan_desktop_applications(&scanner_config(folders.to_vec()), &IconIndex::default()).unwrap();
		assert_eq!(applications.len(), 2);
	}

	#[test]
	fn applications_start_in_the_folder_of_their_entry() {
		let tempdir = tempdir().unwrap();
		let start_in = |path: &str| {
			write_file(
				&tempdir.path().join("game.desktop"),
				&format!("[Desktop Entry]\nType=Application\nName=Game\nExec=game\nPath={path}\n"),
			);
			let config = scanner_config(vec![tempdir.path().to_path_buf()]);
			let applications = scan_desktop_applications(&config, &IconIndex::default()).unwrap();
			applications[0].working_directory.clone()
		};
		assert_eq!(
			start_in(tempdir.path().to_str().unwrap()),
			Some(tempdir.path().to_path_buf())
		);
		// Such a folder would stop the launch.
		assert_eq!(start_in(tempdir.path().join("missing").to_str().unwrap()), None);
		assert_eq!(start_in("relative"), None);
		assert_eq!(start_in(""), None);
	}

	#[test]
	fn icons_are_not_listed_when_none_is_looked_up() {
		let tempdir = tempdir().unwrap();
		let art = tempdir.path().join("art.png");
		write_file(&art, "png");
		write_file(
			&tempdir.path().join("game.desktop"),
			&format!(
				"[Desktop Entry]\nType=Application\nName=Game\nExec=/usr/bin/game\nIcon={}\n",
				art.display()
			),
		);
		let icons = IconIndex::default();
		let applications =
			scan_desktop_applications(&scanner_config(vec![tempdir.path().to_path_buf()]), &icons).unwrap();
		assert_eq!(applications[0].boxart, Some(art));
		assert!(icons.paths.get().is_none());
	}

	#[test]
	fn try_exec_uses_path_lookup() {
		let tempdir = tempdir().unwrap();
		let bin_dir = tempdir.path().join("bin");
		let executable = bin_dir.join("moonshine-test");
		write_file(&executable, "#!/bin/sh\n");

		#[cfg(unix)]
		{
			let mut permissions = fs::metadata(&executable).unwrap().permissions();
			permissions.set_mode(0o755);
			fs::set_permissions(&executable, permissions).unwrap();
		}

		let _env_lock = ENV_MUTEX.lock().unwrap();
		let previous_path = env::var_os("PATH");
		unsafe { env::set_var("PATH", &bin_dir) };

		let app_dir = tempdir.path().join("applications");
		write_file(
			&app_dir.join("path.desktop"),
			r#"
[Desktop Entry]
Type=Application
Name=Path Lookup
Exec=/usr/bin/ok
TryExec=moonshine-test
"#,
		);

		let applications = scan_desktop_applications(&scanner_config(vec![app_dir]), &IconIndex::default()).unwrap();
		assert_eq!(applications.len(), 1);

		match previous_path {
			Some(value) => unsafe { env::set_var("PATH", value) },
			None => unsafe { env::remove_var("PATH") },
		}
	}

	#[test]
	fn source_fingerprint_tracks_desktop_file_changes() {
		let tempdir = tempdir().unwrap();
		let config = scanner_config(vec![tempdir.path().to_path_buf()]);

		let empty = source_fingerprint(&config);

		let desktop_file = tempdir.path().join("app.desktop");
		write_file(&desktop_file, "[Desktop Entry]\nType=Application\nName=App\nExec=app\n");
		let created = source_fingerprint(&config);
		assert_ne!(created, empty);

		sleep(Duration::from_millis(10));
		write_file(
			&desktop_file,
			"[Desktop Entry]\nType=Application\nName=App\nExec=app2\n",
		);
		assert_ne!(source_fingerprint(&config), created);
	}
}
