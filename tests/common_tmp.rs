//! Private temporary directory helper shared by integration tests and benchmarks.

use std::ffi::OsStr;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

fn non_empty_non_shared(val: Option<&OsStr>) -> Option<PathBuf> {
    let raw = val.filter(|v| !v.is_empty())?;
    let path = PathBuf::from(raw);
    if path.starts_with("/tmp") || path.starts_with("/dev/shm") {
        return None;
    }
    Some(path)
}

fn private_base_dir() -> PathBuf {
    let base = non_empty_non_shared(std::env::var_os("HDB_TEST_TMPDIR").as_deref())
        .or_else(|| {
            non_empty_non_shared(std::env::var_os("XDG_RUNTIME_DIR").as_deref())
                .map(|xdg| xdg.join("t"))
        })
        .or_else(|| {
            non_empty_non_shared(std::env::var_os("HOME").as_deref())
                .map(|home| home.join(".cache").join("wt-tmp"))
        })
        .unwrap_or_else(|| {
            std::env::current_dir()
                .unwrap_or_else(|_| PathBuf::from("."))
                .join(".wt-tmp")
        });
    ensure_private_dir(&base).expect("create private test base dir");
    base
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

/// Creates a private (`0o700` on Unix) temporary directory removed on drop.
pub fn tempdir() -> tempfile::TempDir {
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

#[cfg(test)]
mod tests {
    #[test]
    fn common_tempdir_is_isolated() {
        let dir = super::tempdir();
        assert!(!dir.path().starts_with("/tmp"));
        assert!(!dir.path().starts_with("/dev/shm"));
    }
}
