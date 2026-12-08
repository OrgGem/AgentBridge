use sha2::{Digest, Sha256};
use std::{fs, path::Path};

fn fingerprint(path: &Path, digest: &mut Sha256) {
    println!("cargo:rerun-if-changed={}", path.display());
    if path.is_dir() {
        let mut entries: Vec<_> = fs::read_dir(path)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        entries.sort();
        for entry in entries {
            if entry.is_dir() || entry.extension().is_some_and(|ext| ext == "rs") {
                fingerprint(&entry, digest);
            }
        }
    } else {
        digest.update(path.as_os_str().as_encoded_bytes());
        digest.update([0]);
        digest.update(fs::read(path).unwrap());
        digest.update([0]);
    }
}

fn main() {
    let mut digest = Sha256::new();
    for path in [
        "src",
        "Cargo.lock",
        "Cargo.toml",
        "build.rs",
        "skill/agent-bridge/scripts/mcp_tools.json",
        "skill/agent-bridge/scripts/mcp_phase1_tools.json",
    ] {
        fingerprint(Path::new(path), &mut digest);
    }
    let hex = format!("{:x}", digest.finalize());
    println!("cargo:rustc-env=AGENT_BRIDGE_BUILD={}", &hex[..12]);
}
