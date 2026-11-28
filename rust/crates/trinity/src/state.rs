//! ┌─────────────────────────────────────────────────────────┐
//! │  STATE                                                 │
//! │  Trinity state management, persisted to disk           │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                        │
//! │   .trinity/state.json                                  │
//! │   ┌───────────────────────────────────────────┐       │
//! │   │ {                                         │       │
//! │   │   "initialized_at": "2026-03-24T...",     │       │
//! │   │   "last_check": "2026-03-24T...",         │       │
//! │   │   "check_count": 42,                      │       │
//! │   │   "violations_caught": 7,                 │       │
//! │   │   "metrics": {                            │       │
//! │   │     "source_files": 85,                   │       │
//! │   │     "public_items": 320,                  │       │
//! │   │     "documented_items": 280,              │       │
//! │   │     "test_count": 526,                    │       │
//! │   │     "files_with_headers": 60,             │       │
//! │   │     "files_with_module_docs": 75          │       │
//! │   │   }                                       │       │
//! │   │ }                                         │       │
//! │   └───────────────────────────────────────────┘       │
//! │                                                        │
//! │   TrinityState::load()  — Read from disk               │
//! │   TrinityState::save()  — Write to disk                │
//! │   TrinityState::new()   — Create with fresh metrics    │
//! │   TrinityError          — All trinity error variants   │
//! │                                                        │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Persistent state lets trinity track metrics       │
//! │  over time (check count, violations caught) and        │
//! │  detect whether init has been run. Separated from      │
//! │  check/init so state format can evolve independently.  │
//! │                                                        │
//! │  ALTERNATIVES: Environment variables (lost between     │
//! │  runs), git notes (complex), or no persistence         │
//! │  (lose historical tracking).                           │
//! │                                                        │
//! │  TESTED BY: crates/trinity/tests/integration_tests.rs  │
//! │  EDGE CASES: Missing state file (NotInitialized),      │
//! │              corrupt JSON, concurrent writes,          │
//! │              Display formatting for status command      │
//! │                                                        │
//! │  CHANGELOG:                                            │
//! │  • v0.1.0 — Initial implementation                    │
//! │                                                        │
//! │  HISTORY: git log --oneline --follow --                │
//! │           crates/trinity/src/state.rs                  │
//! └─────────────────────────────────────────────────────────┘

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::path::{Path, PathBuf};

/// Error type for Trinity operations.
#[derive(Debug, thiserror::Error)]
pub enum TrinityError {
    #[error("Trinity is not initialized. Run `trinity init` first.")]
    NotInitialized,

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("Git error: {0}")]
    Git(String),

    #[error("Sync violation: {0}")]
    SyncViolation(String),

    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, TrinityError>;

/// Persistent state stored in `.trinity/state.json`.
#[derive(Debug, Serialize, Deserialize)]
pub struct TrinityState {
    /// When Trinity was initialized
    pub initialized_at: DateTime<Utc>,

    /// Last time `trinity check` passed
    pub last_check: Option<DateTime<Utc>>,

    /// Total check runs
    pub check_count: u64,

    /// Total violations caught
    pub violations_caught: u64,

    /// Workspace metrics at last scan
    pub metrics: WorkspaceMetrics,
}

/// Metrics about the workspace at a point in time.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct WorkspaceMetrics {
    /// Total `.rs` source files
    pub source_files: usize,

    /// Total public items (functions, structs, enums, traits)
    pub public_items: usize,

    /// Public items with doc comments
    pub documented_items: usize,

    /// Total `#[test]` functions
    pub test_count: usize,

    /// Files with ASCII art headers
    pub files_with_headers: usize,

    /// Files with `//!` module-level docs
    pub files_with_module_docs: usize,
}

impl TrinityState {
    /// Path to the `.trinity/` directory within a workspace.
    pub fn trinity_dir(workspace: &Path) -> PathBuf {
        workspace.join(".trinity")
    }

    /// Path to `state.json` within the `.trinity/` directory.
    pub fn state_path(workspace: &Path) -> PathBuf {
        Self::trinity_dir(workspace).join("state.json")
    }

    /// Check whether Trinity has been initialized in this workspace.
    pub fn is_initialized(workspace: &Path) -> bool {
        Self::state_path(workspace).exists()
    }

    /// Load state from disk. Returns `NotInitialized` if `.trinity/state.json` is missing.
    pub fn load(workspace: &Path) -> Result<Self> {
        let path = Self::state_path(workspace);
        if !path.exists() {
            return Err(TrinityError::NotInitialized);
        }
        let contents = std::fs::read_to_string(&path)?;
        let state: Self = serde_json::from_str(&contents)?;
        Ok(state)
    }

    /// Save state to disk.
    pub fn save(&self, workspace: &Path) -> Result<()> {
        let dir = Self::trinity_dir(workspace);
        std::fs::create_dir_all(&dir)?;
        let json = serde_json::to_string_pretty(self)?;
        std::fs::write(Self::state_path(workspace), json)?;
        Ok(())
    }

    /// Create a new state with current timestamp.
    pub fn new(metrics: WorkspaceMetrics) -> Self {
        Self {
            initialized_at: Utc::now(),
            last_check: None,
            check_count: 0,
            violations_caught: 0,
            metrics,
        }
    }

    /// Record a successful check.
    pub fn record_check(&mut self, violations: u64) {
        self.last_check = Some(Utc::now());
        self.check_count += 1;
        self.violations_caught += violations;
    }
}

impl fmt::Display for TrinityState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "Trinity Status")?;
        writeln!(f, "==============")?;
        writeln!(f, "Initialized: {}", self.initialized_at.format("%Y-%m-%d %H:%M UTC"))?;
        if let Some(last) = &self.last_check {
            writeln!(f, "Last check:  {}", last.format("%Y-%m-%d %H:%M UTC"))?;
        } else {
            writeln!(f, "Last check:  never")?;
        }
        writeln!(f, "Checks run:  {}", self.check_count)?;
        writeln!(f, "Violations:  {}", self.violations_caught)?;
        writeln!(f)?;
        writeln!(f, "Workspace Metrics")?;
        writeln!(f, "-----------------")?;
        let m = &self.metrics;
        writeln!(f, "Source files:     {}", m.source_files)?;
        writeln!(f, "Public items:     {}", m.public_items)?;
        let doc_pct = if m.public_items > 0 {
            (m.documented_items as f64 / m.public_items as f64 * 100.0) as u32
        } else {
            0
        };
        writeln!(f, "Documented:       {}/{} ({}%)", m.documented_items, m.public_items, doc_pct)?;
        writeln!(f, "Tests:            {}", m.test_count)?;
        writeln!(f, "Files w/ headers: {}/{}", m.files_with_headers, m.source_files)?;
        writeln!(f, "Files w/ mod doc: {}/{}", m.files_with_module_docs, m.source_files)?;
        Ok(())
    }
}
