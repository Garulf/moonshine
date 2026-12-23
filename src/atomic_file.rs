//! Replacing a file so that a crash, a power cut or a full disk leaves either the old or the new text.

use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};

/// Callers must not write the same `path` from two threads at once.
pub(crate) fn write_atomically(path: &Path, text: &str) -> std::io::Result<()> {
	// A rename would replace a symbolic link instead of the file it points to.
	let path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
	let temporary = with_suffix(&path, ".tmp");
	let replaced = write_synced(&temporary, text, &path).and_then(|()| std::fs::rename(&temporary, &path));
	if replaced.is_err() {
		let _ = std::fs::remove_file(&temporary);
		return replaced;
	}
	if let Some(folder) = path.parent() {
		let _ = File::open(folder).and_then(|folder| folder.sync_all());
	}
	Ok(())
}

/// `path` with `suffix` added to its file name.
pub(crate) fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
	let mut name = path.as_os_str().to_owned();
	name.push(suffix);
	PathBuf::from(name)
}

fn write_synced(temporary: &Path, text: &str, permissions_of: &Path) -> std::io::Result<()> {
	let mut file = File::create(temporary)?;
	if let Ok(metadata) = std::fs::metadata(permissions_of) {
		let _ = file.set_permissions(metadata.permissions());
	}
	file.write_all(text.as_bytes())?;
	file.sync_all()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_link_keeps_pointing_to_the_file() {
		let folder = tempfile::tempdir().unwrap();
		let target = folder.path().join("target.toml");
		let link = folder.path().join("link.toml");
		std::fs::write(&target, "old").unwrap();
		std::os::unix::fs::symlink(&target, &link).unwrap();

		write_atomically(&link, "new").unwrap();

		assert!(link.is_symlink());
		assert_eq!(std::fs::read_to_string(&target).unwrap(), "new");
	}

	#[test]
	fn a_failed_write_leaves_the_old_file_and_no_temporary_one() {
		let folder = tempfile::tempdir().unwrap();
		// A folder cannot be replaced by a file, so the rename fails.
		let path = folder.path().join("state.toml");
		std::fs::create_dir(&path).unwrap();

		assert!(write_atomically(&path, "new").is_err());

		assert!(path.is_dir());
		assert_eq!(std::fs::read_dir(folder.path()).unwrap().count(), 1);
	}
}
