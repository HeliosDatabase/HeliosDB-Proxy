//! Private per-user temporary directory and file helpers for unit tests.
//!
//! Avoids world-shared `/tmp` and `/dev/shm` paths, enforces `0o700` directory
//! and `0o600` file permissions on Unix, and uses neutral directory/file
//! prefixes with no product identifiers.

use std::ffi::OsStr;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

fn non_empty_non_shared(val: Option<&OsStr>) -> Option<PathBuf> {
    let raw = val.filter(|v| !v.is_empty())?;
    let path = PathBuf::from(raw);
    if path.starts_with("/tmp") || path.starts_with("/dev/shm") {
        return None;
    }
    Some(path)
}

fn resolve_base_dir(
    hdb_test_tmpdir: Option<&OsStr>,
    xdg_runtime_dir: Option<&OsStr>,
    home: Option<&OsStr>,
) -> PathBuf {
    if let Some(dir) = non_empty_non_shared(hdb_test_tmpdir) {
        return dir;
    }
    if let Some(xdg) = non_empty_non_shared(xdg_runtime_dir) {
        return xdg.join("t");
    }
    if let Some(home_dir) = non_empty_non_shared(home) {
        return home_dir.join(".cache").join("wt-tmp");
    }
    std::env::current_dir()
        .unwrap_or_else(|_| PathBuf::from("."))
        .join(".wt-tmp")
}

#[cfg(unix)]
fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

    let mut builder = fs::DirBuilder::new();
    builder.recursive(true).mode(0o700);
    builder.create(dir)?;
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    fs::create_dir_all(dir)
}

/// Returns the private (`0o700` on Unix) base directory for test artifacts.
pub(crate) fn private_base_dir() -> PathBuf {
    let base = resolve_base_dir(
        std::env::var_os("HDB_TEST_TMPDIR").as_deref(),
        std::env::var_os("XDG_RUNTIME_DIR").as_deref(),
        std::env::var_os("HOME").as_deref(),
    );
    ensure_private_dir(&base).expect("create private test base dir");
    base
}

/// Creates a private (`0o700` on Unix) temporary directory removed on drop.
pub(crate) fn tempdir() -> tempfile::TempDir {
    let dir = tempfile::Builder::new()
        .prefix("t-")
        .tempdir_in(private_base_dir())
        .expect("create private test tempdir");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))
            .expect("set private test tempdir permissions");
    }
    dir
}

/// Creates a private (`0o600` on Unix) named temporary file removed on drop.
pub(crate) fn named_tempfile() -> tempfile::NamedTempFile {
    let file = tempfile::Builder::new()
        .prefix("f-")
        .tempfile_in(private_base_dir())
        .expect("create private test tempfile");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(file.path(), fs::Permissions::from_mode(0o600))
            .expect("set private test tempfile permissions");
    }
    file
}

/// Writes `contents` to `path` with mode `0o600` on Unix.
pub(crate) fn write_private(path: impl AsRef<Path>, contents: impl AsRef<[u8]>) -> io::Result<()> {
    let path = path.as_ref();
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    file.write_all(contents.as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn created_paths_avoid_shared_tmp_and_product_names() {
        let base = private_base_dir();
        assert!(!base.starts_with("/tmp"), "base under /tmp: {base:?}");
        assert!(
            !base.starts_with("/dev/shm"),
            "base under /dev/shm: {base:?}"
        );
        let base_leaf = base
            .file_name()
            .expect("base leaf")
            .to_string_lossy()
            .to_ascii_lowercase();
        assert!(!base_leaf.contains("proxy") && !base_leaf.contains("helios"));

        let dir = tempdir();
        assert!(!dir.path().starts_with("/tmp"));
        assert!(!dir.path().starts_with("/dev/shm"));
        let dir_leaf = dir
            .path()
            .file_name()
            .expect("tempdir leaf")
            .to_string_lossy()
            .to_ascii_lowercase();
        assert!(dir_leaf.starts_with("t-"));
        assert!(!dir_leaf.contains("proxy") && !dir_leaf.contains("helios"));

        let file = named_tempfile();
        assert!(!file.path().starts_with("/tmp"));
        assert!(!file.path().starts_with("/dev/shm"));
        let file_leaf = file
            .path()
            .file_name()
            .expect("tempfile leaf")
            .to_string_lossy()
            .to_ascii_lowercase();
        assert!(file_leaf.starts_with("f-"));
        assert!(!file_leaf.contains("proxy") && !file_leaf.contains("helios"));
    }

    #[cfg(unix)]
    #[test]
    fn unix_modes_are_0700_for_dirs_and_0600_for_files() {
        use std::os::unix::fs::PermissionsExt;

        let base = private_base_dir();
        let base_mode = fs::metadata(&base).unwrap().permissions().mode() & 0o777;
        assert_eq!(base_mode, 0o700);

        let dir = tempdir();
        let dir_mode = fs::metadata(dir.path()).unwrap().permissions().mode() & 0o777;
        assert_eq!(dir_mode, 0o700);

        let file = named_tempfile();
        let file_mode = fs::metadata(file.path()).unwrap().permissions().mode() & 0o777;
        assert_eq!(file_mode, 0o600);

        let secret = dir.path().join("cfg.toml");
        write_private(&secret, b"key = 'v'\n").unwrap();
        assert_eq!(fs::read(&secret).unwrap(), b"key = 'v'\n");
        let secret_mode = fs::metadata(&secret).unwrap().permissions().mode() & 0o777;
        assert_eq!(secret_mode, 0o600);

        fs::set_permissions(&secret, fs::Permissions::from_mode(0o644)).unwrap();
        write_private(&secret, b"key = 'v2'\n").unwrap();
        assert_eq!(fs::read(&secret).unwrap(), b"key = 'v2'\n");
        let tightened = fs::metadata(&secret).unwrap().permissions().mode() & 0o777;
        assert_eq!(tightened, 0o600);
    }

    #[test]
    fn precedence_rejects_shared_roots_and_uses_neutral_names() {
        let p1 = resolve_base_dir(
            Some(OsStr::new("/home/u/custom-tmp")),
            Some(OsStr::new("/run/user/1000")),
            Some(OsStr::new("/home/u")),
        );
        assert_eq!(p1, PathBuf::from("/home/u/custom-tmp"));

        let p2 = resolve_base_dir(
            Some(OsStr::new("/tmp/rejected")),
            Some(OsStr::new("/run/user/1000")),
            Some(OsStr::new("/home/u")),
        );
        assert_eq!(p2, PathBuf::from("/run/user/1000/t"));
        let p2_str = p2.to_string_lossy().to_ascii_lowercase();
        assert!(!p2_str.contains("proxy") && !p2_str.contains("helios"));

        let p3 = resolve_base_dir(
            Some(OsStr::new("/dev/shm/rejected")),
            Some(OsStr::new("")),
            Some(OsStr::new("/home/u")),
        );
        assert_eq!(p3, PathBuf::from("/home/u/.cache/wt-tmp"));
        let p3_str = p3.to_string_lossy().to_ascii_lowercase();
        assert!(!p3_str.contains("proxy") && !p3_str.contains("helios"));
    }
}
