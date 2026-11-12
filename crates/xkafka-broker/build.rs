// Build-script: stamp the release with the source version. `git describe`
// when available (a checkout), else "dev" (a tarball export) — the broker
// prints this via --version, so an operator can always tell which bits
// they are running even after the binary leaves the repo.
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let version = Command::new("git")
        .args(["describe", "--always", "--dirty", "--tags"])
        .output()
        .ok()
        .filter(|out| out.status.success())
        .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_string())
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| "dev".to_string());
    println!("cargo:rustc-env=XKAFKA_BUILD_VERSION={version}");
}
