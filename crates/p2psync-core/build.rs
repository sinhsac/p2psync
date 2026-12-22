use std::process::Command;

fn resolve_short_sha() -> String {
    if let Ok(explicit) = std::env::var("P2PSYNC_GIT_SHA") {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return trimmed.chars().take(12).collect();
        }
    }

    if let Ok(gh_sha) = std::env::var("GITHUB_SHA") {
        let trimmed = gh_sha.trim();
        if trimmed.len() >= 7 {
            return trimmed[..7].to_string();
        }
    }

    if let Ok(out) = Command::new("git")
        .args(["rev-parse", "--short=7", "HEAD"])
        .output()
    {
        if out.status.success() {
            let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !s.is_empty() {
                return s;
            }
        }
    }

    String::new()
}

fn main() {
    println!("cargo:rerun-if-env-changed=P2PSYNC_GIT_SHA");
    println!("cargo:rerun-if-env-changed=GITHUB_SHA");
    println!("cargo:rerun-if-changed=../../.git/HEAD");
    println!("cargo:rerun-if-changed=../../.git/refs");

    let pkg_ver = std::env::var("CARGO_PKG_VERSION").unwrap_or_else(|_| "0.0.0".to_string());
    let short_sha = resolve_short_sha();
    let full_version = if short_sha.is_empty() {
        pkg_ver
    } else {
        format!("{pkg_ver} ({short_sha})")
    };

    println!("cargo:rustc-env=P2PSYNC_GIT_SHA={short_sha}");
    println!("cargo:rustc-env=P2PSYNC_FULL_VERSION={full_version}");
}
