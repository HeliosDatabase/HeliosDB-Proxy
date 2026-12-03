//! Repository-wide guard tests for private temporary-directory hygiene,
//! neutral temp naming, and public secret removal.

use std::fs;
use std::path::{Path, PathBuf};

/// Revoked 31-byte credential removed from `scripts/regress/`, stored as raw
/// ASCII byte codes so no secret scanner or `git grep` sees the token in tree.
const REVOKED_NANO_CREDENTIAL: [u8; 31] = [
    79, 84, 80, 90, 55, 77, 120, 104, 57, 70, 74, 69, 101, 101, 75, 70, 51, 113, 113, 83, 75, 109,
    87, 54, 52, 108, 109, 84, 50, 117, 51,
];

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
    paths.sort();
    for path in paths {
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if matches!(name, ".git" | "__pycache__" | "node_modules") || name.starts_with("target") {
            continue;
        }
        if path.is_dir() {
            collect_files(&path, out);
        } else if path.is_file() {
            out.push(path);
        }
    }
}

fn rel_slash(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

fn has_shared_tmp_path(line: &str) -> bool {
    let bytes = line.as_bytes();
    let needle = b"/tmp/";
    bytes
        .windows(needle.len())
        .enumerate()
        .any(|(idx, window)| {
            window == needle
                && bytes.get(idx + needle.len()).is_some_and(|&next| {
                    next.is_ascii_alphanumeric()
                        || matches!(next, b'_' | b'.' | b'$' | b'-' | b'*' | b'{')
                })
        })
}

#[test]
fn rust_tests_and_benches_avoid_shared_temp_apis() {
    let root = repo_root();
    let mut files = Vec::new();
    for sub in ["src", "tests", "benches"] {
        collect_files(&root.join(sub), &mut files);
    }

    let banned = [
        "std::env::temp_dir",
        "env::temp_dir(",
        "tempfile::tempdir(",
        "TempDir::new(",
        "NamedTempFile::new(",
    ];
    let mut violations = Vec::new();

    for path in files {
        if path.extension().and_then(|e| e.to_str()) != Some("rs") {
            continue;
        }
        let rel = rel_slash(&root, &path);
        if matches!(
            rel.as_str(),
            "src/test_tmp.rs" | "tests/common_tmp.rs" | "tests/temp_hygiene.rs"
        ) {
            continue;
        }

        let Ok(contents) = fs::read_to_string(&path) else {
            continue;
        };
        let whole_file_is_test = rel.starts_with("tests/")
            || rel.starts_with("benches/")
            || rel.starts_with("src/server/tests/")
            || rel == "src/gateway_fake_pg.rs";

        let mut in_test_section = whole_file_is_test;
        for (idx, line) in contents.lines().enumerate() {
            let trimmed = line.trim_start();
            if !in_test_section
                && (trimmed.starts_with("#[cfg(test)]") || trimmed.starts_with("#[cfg(all(test,"))
            {
                in_test_section = true;
            }
            if !in_test_section {
                continue;
            }
            let code = line.split("//").next().unwrap_or("");
            for pat in banned {
                if code.contains(pat) {
                    violations.push(format!("{rel}:{}: found `{pat}` in `{trimmed}`", idx + 1));
                }
            }
        }
    }

    assert!(
        violations.is_empty(),
        "shared /tmp Rust temp APIs found in test/bench sources:\n{}",
        violations.join("\n")
    );
}

#[test]
fn scripts_and_harnesses_avoid_shared_tmp_and_product_prefixes() {
    let root = repo_root();
    let mut files = Vec::new();
    for sub in ["scripts", "tests/integration", "tests/docker", "tests/lab"] {
        collect_files(&root.join(sub), &mut files);
    }

    let banned_substrings = [
        ":-/tmp",
        "=/tmp",
        "TemporaryDirectory(",
        "prefix=\"proxy-",
        "prefix='proxy-",
        "prefix=\"helios-",
        "prefix='helios-",
        "docker start codex-pg184-bench",
    ];
    let mut violations = Vec::new();

    for path in files {
        let Some(ext) = path.extension().and_then(|e| e.to_str()) else {
            continue;
        };
        if !matches!(ext, "sh" | "py" | "toml") {
            continue;
        }
        let rel = rel_slash(&root, &path);
        if rel == "scripts/lib/temp.sh" {
            continue;
        }

        let Ok(contents) = fs::read_to_string(&path) else {
            continue;
        };
        for (idx, line) in contents.lines().enumerate() {
            let trimmed = line.trim_start();
            if trimmed.starts_with('#') {
                continue;
            }
            for pat in banned_substrings {
                if line.contains(pat) {
                    violations.push(format!("{rel}:{}: found `{pat}` in `{trimmed}`", idx + 1));
                }
            }
            if has_shared_tmp_path(line) {
                violations.push(format!(
                    "{rel}:{}: found `/tmp/...` path in `{trimmed}`",
                    idx + 1
                ));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "unisolated /tmp paths or product-named temp prefixes found:\n{}",
        violations.join("\n")
    );
}

#[test]
fn repository_contains_no_revoked_credentials_or_internal_lab_ips() {
    let root = repo_root();
    let mut files = Vec::new();
    for sub in [
        "src", "tests", "benches", "scripts", "config", "examples", "docker", ".github",
    ] {
        collect_files(&root.join(sub), &mut files);
    }

    let mut violations = Vec::new();
    for path in files {
        let rel = rel_slash(&root, &path);
        let Ok(bytes) = fs::read(&path) else {
            continue;
        };
        if bytes
            .windows(REVOKED_NANO_CREDENTIAL.len())
            .any(|w| w == REVOKED_NANO_CREDENTIAL)
        {
            violations.push(format!("{rel}: contains revoked Nano credential"));
        }
        if rel.starts_with("scripts/") {
            let text = String::from_utf8_lossy(&bytes);
            for (idx, line) in text.lines().enumerate() {
                if line.contains("100.64.0.2") {
                    violations.push(format!(
                        "{rel}:{}: contains internal lab IP 100.64.0.2",
                        idx + 1
                    ));
                }
            }
        }
    }

    assert!(
        violations.is_empty(),
        "credential or internal-IP hygiene violations:\n{}",
        violations.join("\n")
    );
}
