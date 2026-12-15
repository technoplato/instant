//! The live-line wire fixture (`protocol/fixtures/live-line`, schema
//! `live-line-fixture/1`): its manifest, and its files read with their hashes
//! checked, so a run never measures frames other than the ones it names.

use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub const FIXTURE_SCHEMA: &str = "live-line-fixture/1";

#[derive(Debug, Clone, Deserialize)]
pub struct FileEntry {
    pub bytes: u64,
    pub sha256: String,
}

// The structs below mirror the manifest whole, including the keys this client
// does not read yet.
#[allow(dead_code)]
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExpectedState {
    pub step: usize,
    pub lines: usize,
    pub state_sha256: String,
    pub window_sha256: String,
    pub order_sha256: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ExpectedHash {
    pub sha256: String,
}

#[allow(dead_code)]
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExpectedDelta {
    pub status: String,
    pub applied_state_sha256: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Expected {
    pub state: Vec<ExpectedState>,
    pub presence: Vec<ExpectedHash>,
    #[serde(default)]
    pub patch_presence: Option<ExpectedHash>,
    #[serde(default)]
    pub refresh_delta: Option<ExpectedDelta>,
}

#[allow(dead_code)]
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub schema: String,
    pub seed: u64,
    pub lines: usize,
    pub steps: usize,
    /// How many presence frames the fixture holds, when not one per step.
    #[serde(default)]
    pub presence_steps: Option<usize>,
    pub namespace: String,
    pub fields: Vec<String>,
    pub window: usize,
    pub query: Value,
    pub room_type: String,
    pub room_id: String,
    pub own_session_id: String,
    pub peer_session_id: String,
    pub sha256: String,
    pub files: BTreeMap<String, FileEntry>,
    pub expected: Expected,
}

impl Manifest {
    /// How many operations a workload has: a presence frame is small, so a
    /// benchmark size carries more of them than it has steps.
    pub fn operations(&self, presence: bool) -> usize {
        if presence {
            self.presence_steps.unwrap_or(self.steps)
        } else {
            self.steps
        }
    }
}

#[derive(Debug, Clone)]
pub struct Fixture {
    pub dir: PathBuf,
    pub manifest: Manifest,
}

impl Fixture {
    /// Reads the manifest and checks every file it names: its size, its
    /// SHA-256, and the fixture hash over all of them.
    pub fn load(dir: &Path) -> Result<Fixture, String> {
        let text = std::fs::read_to_string(dir.join("manifest.json"))
            .map_err(|e| format!("no manifest.json in {}: {e}", dir.display()))?;
        let manifest: Manifest =
            serde_json::from_str(&text).map_err(|e| format!("manifest.json does not parse: {e}"))?;
        if manifest.schema != FIXTURE_SCHEMA {
            return Err(format!(
                "fixture schema is {}, this benchmark reads {FIXTURE_SCHEMA}",
                manifest.schema
            ));
        }
        let fixture = Fixture {
            dir: dir.to_path_buf(),
            manifest,
        };
        let mut listing = String::new();
        for (name, entry) in &fixture.manifest.files {
            fixture.read(name)?;
            listing.push_str(&format!("{name} {}\n", entry.sha256));
        }
        let hash = sha256_hex(listing.as_bytes());
        if hash != fixture.manifest.sha256 {
            return Err(format!(
                "fixture hash is {hash}, the manifest says {}",
                fixture.manifest.sha256
            ));
        }
        Ok(fixture)
    }

    /// One file of the fixture, refused when its bytes are not the manifest's.
    pub fn read(&self, name: &str) -> Result<String, String> {
        let entry = self
            .manifest
            .files
            .get(name)
            .ok_or_else(|| format!("the fixture has no file {name}"))?;
        let bytes =
            std::fs::read(self.dir.join(name)).map_err(|e| format!("cannot read {name}: {e}"))?;
        if bytes.len() as u64 != entry.bytes || sha256_hex(&bytes) != entry.sha256 {
            return Err(format!("{name} is not the file the manifest names (size or SHA-256 differs)"));
        }
        String::from_utf8(bytes).map_err(|e| format!("{name} is not UTF-8: {e}"))
    }

    /// The pin key of this size in `pins.json`: `<lines>x<steps>`.
    pub fn pin_key(&self) -> String {
        format!("{}x{}", self.manifest.lines, self.manifest.steps)
    }
}

/// `refresh-ok-003.json` for (`refresh-ok`, 3).
pub fn step_file(stem: &str, step: usize) -> String {
    format!("{stem}-{step:03}.json")
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// The pinned fixture hash of a size, from `pins.json` beside the generator.
pub fn pinned_hash(pins: &Path, key: &str) -> Result<String, String> {
    let text = std::fs::read_to_string(pins).map_err(|e| format!("cannot read {}: {e}", pins.display()))?;
    let value: Value = serde_json::from_str(&text).map_err(|e| format!("pins.json does not parse: {e}"))?;
    value["sizes"][key]
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| format!("pins.json has no size {key}"))
}
