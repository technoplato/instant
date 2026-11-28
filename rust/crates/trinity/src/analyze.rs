//! ┌─────────────────────────────────────────────────────────┐
//! │  ANALYZE                                               │
//! │  Parse Rust files, extract public items, tests, docs   │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                        │
//! │   .rs file                                             │
//! │   ┌──────────────┐   syn::parse   ┌──────────────┐   │
//! │   │ source text  │───────────────▶│ syn::File    │   │
//! │   └──────────────┘                └──────┬───────┘   │
//! │                                          │            │
//! │                                   Visit trait         │
//! │                                          │            │
//! │                              ┌───────────┼──────────┐│
//! │                              ▼           ▼          ▼││
//! │                         PublicItem   TestItem   FileInfo│
//! │                         (fn,struct,  (#[test])  (header,│
//! │                          enum,trait)            mod_doc)│
//! │                                                        │
//! │   scan_workspace()  — Walk crates/, analyze each .rs   │
//! │   analyze_file()    — Parse one file, return FileInfo  │
//! │   compute_metrics() — Aggregate into WorkspaceMetrics  │
//! │                                                        │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Central analysis engine used by both `init`      │
//! │  and `check` commands. Keeps parsing logic in one      │
//! │  place rather than duplicating across subcommands.     │
//! │                                                        │
//! │  ALTERNATIVES: Regex-based parsing (fragile, misses    │
//! │  nested items), tree-sitter (heavier dep), or manual   │
//! │  line scanning (can't handle macros/attributes).       │
//! │                                                        │
//! │  TESTED BY: crates/trinity/tests/integration_tests.rs  │
//! │  EDGE CASES: Unparseable files (proc-macro crates),    │
//! │              impl blocks with public methods, nested   │
//! │              test modules, #[tokio::test] detection    │
//! │                                                        │
//! │  CHANGELOG:                                            │
//! │  • v0.1.0 — Initial implementation                    │
//! │                                                        │
//! │  HISTORY: git log --oneline --follow --                │
//! │           crates/trinity/src/analyze.rs                │
//! └─────────────────────────────────────────────────────────┘

use std::path::Path;
use syn::visit::Visit;
use syn::{File, ItemConst, ItemEnum, ItemFn, ItemImpl, ItemStruct, ItemTrait, Visibility};
use walkdir::WalkDir;

use crate::state::{Result, TrinityError, WorkspaceMetrics};

/// A public item found in a source file.
#[derive(Debug)]
pub struct PublicItem {
    /// File path relative to workspace root
    pub file: String,
    /// Item name
    pub name: String,
    /// Item kind (function, struct, enum, trait, const, impl method)
    pub kind: ItemKind,
    /// Line number (1-based)
    pub line: usize,
    /// Whether it has a `///` doc comment
    pub has_doc: bool,
    /// Whether the doc comment contains a code example
    pub has_doc_example: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ItemKind {
    Function,
    Struct,
    Enum,
    Trait,
    Const,
    ImplMethod,
}

impl std::fmt::Display for ItemKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Function => write!(f, "fn"),
            Self::Struct => write!(f, "struct"),
            Self::Enum => write!(f, "enum"),
            Self::Trait => write!(f, "trait"),
            Self::Const => write!(f, "const"),
            Self::ImplMethod => write!(f, "method"),
        }
    }
}

/// A test function found in the source.
#[derive(Debug)]
pub struct TestItem {
    /// File path relative to workspace root
    pub file: String,
    /// Test function name
    pub name: String,
    /// Line number (1-based)
    pub line: usize,
    /// Whether it's `#[ignore]`d
    pub ignored: bool,
}

/// Information about a single `.rs` file.
#[derive(Debug)]
pub struct FileInfo {
    /// Path relative to workspace root
    pub relative_path: String,
    /// Whether the file has a `//!` module-level doc comment
    pub has_module_doc: bool,
    /// Whether the file has an ASCII art header (heuristic: `//!` block with box-drawing chars)
    pub has_header: bool,
    /// Public items in this file
    pub public_items: Vec<PublicItem>,
    /// Test functions in this file
    pub tests: Vec<TestItem>,
}

/// Visitor that extracts public items and tests from a syn AST.
struct ItemVisitor {
    file: String,
    public_items: Vec<PublicItem>,
    tests: Vec<TestItem>,
}

impl ItemVisitor {
    fn new(file: String) -> Self {
        Self {
            file,
            public_items: Vec::new(),
            tests: Vec::new(),
        }
    }

    fn is_public(vis: &Visibility) -> bool {
        matches!(vis, Visibility::Public(_))
    }

    fn has_doc_attrs(attrs: &[syn::Attribute]) -> bool {
        attrs.iter().any(|a| a.path().is_ident("doc"))
    }

    fn has_doc_example(attrs: &[syn::Attribute]) -> bool {
        attrs.iter().any(|a| {
            if a.path().is_ident("doc") {
                if let syn::Meta::NameValue(nv) = &a.meta {
                    if let syn::Expr::Lit(lit) = &nv.value {
                        if let syn::Lit::Str(s) = &lit.lit {
                            return s.value().contains("```");
                        }
                    }
                }
            }
            false
        })
    }

    fn has_test_attr(attrs: &[syn::Attribute]) -> bool {
        attrs.iter().any(|a| {
            a.path().is_ident("test")
                || a.path().segments.iter().any(|s| s.ident == "test")
        })
    }

    fn has_ignore_attr(attrs: &[syn::Attribute]) -> bool {
        attrs.iter().any(|a| a.path().is_ident("ignore"))
    }

    fn has_tokio_test_attr(attrs: &[syn::Attribute]) -> bool {
        attrs.iter().any(|a| {
            let path = a.path();
            // Match `#[tokio::test]`
            path.segments.len() == 2
                && path.segments[0].ident == "tokio"
                && path.segments[1].ident == "test"
        })
    }
}

impl<'ast> Visit<'ast> for ItemVisitor {
    fn visit_item_fn(&mut self, node: &'ast ItemFn) {
        let is_test = Self::has_test_attr(&node.attrs)
            || Self::has_tokio_test_attr(&node.attrs);

        if is_test {
            self.tests.push(TestItem {
                file: self.file.clone(),
                name: node.sig.ident.to_string(),
                line: node.sig.ident.span().start().line,
                ignored: Self::has_ignore_attr(&node.attrs),
            });
        }

        if Self::is_public(&node.vis) {
            self.public_items.push(PublicItem {
                file: self.file.clone(),
                name: node.sig.ident.to_string(),
                kind: ItemKind::Function,
                line: node.sig.ident.span().start().line,
                has_doc: Self::has_doc_attrs(&node.attrs),
                has_doc_example: Self::has_doc_example(&node.attrs),
            });
        }

        syn::visit::visit_item_fn(self, node);
    }

    fn visit_item_struct(&mut self, node: &'ast ItemStruct) {
        if Self::is_public(&node.vis) {
            self.public_items.push(PublicItem {
                file: self.file.clone(),
                name: node.ident.to_string(),
                kind: ItemKind::Struct,
                line: node.ident.span().start().line,
                has_doc: Self::has_doc_attrs(&node.attrs),
                has_doc_example: Self::has_doc_example(&node.attrs),
            });
        }
        syn::visit::visit_item_struct(self, node);
    }

    fn visit_item_enum(&mut self, node: &'ast ItemEnum) {
        if Self::is_public(&node.vis) {
            self.public_items.push(PublicItem {
                file: self.file.clone(),
                name: node.ident.to_string(),
                kind: ItemKind::Enum,
                line: node.ident.span().start().line,
                has_doc: Self::has_doc_attrs(&node.attrs),
                has_doc_example: Self::has_doc_example(&node.attrs),
            });
        }
        syn::visit::visit_item_enum(self, node);
    }

    fn visit_item_trait(&mut self, node: &'ast ItemTrait) {
        if Self::is_public(&node.vis) {
            self.public_items.push(PublicItem {
                file: self.file.clone(),
                name: node.ident.to_string(),
                kind: ItemKind::Trait,
                line: node.ident.span().start().line,
                has_doc: Self::has_doc_attrs(&node.attrs),
                has_doc_example: Self::has_doc_example(&node.attrs),
            });
        }
        syn::visit::visit_item_trait(self, node);
    }

    fn visit_item_const(&mut self, node: &'ast ItemConst) {
        if Self::is_public(&node.vis) {
            self.public_items.push(PublicItem {
                file: self.file.clone(),
                name: node.ident.to_string(),
                kind: ItemKind::Const,
                line: node.ident.span().start().line,
                has_doc: Self::has_doc_attrs(&node.attrs),
                has_doc_example: Self::has_doc_example(&node.attrs),
            });
        }
        syn::visit::visit_item_const(self, node);
    }

    fn visit_item_impl(&mut self, node: &'ast ItemImpl) {
        // Extract public methods from impl blocks
        for item in &node.items {
            if let syn::ImplItem::Fn(method) = item {
                let is_test = Self::has_test_attr(&method.attrs)
                    || Self::has_tokio_test_attr(&method.attrs);

                if is_test {
                    self.tests.push(TestItem {
                        file: self.file.clone(),
                        name: method.sig.ident.to_string(),
                        line: method.sig.ident.span().start().line,
                        ignored: Self::has_ignore_attr(&method.attrs),
                    });
                }

                if Self::is_public(&method.vis) {
                    self.public_items.push(PublicItem {
                        file: self.file.clone(),
                        name: method.sig.ident.to_string(),
                        kind: ItemKind::ImplMethod,
                        line: method.sig.ident.span().start().line,
                        has_doc: Self::has_doc_attrs(&method.attrs),
                        has_doc_example: Self::has_doc_example(&method.attrs),
                    });
                }
            }
        }
        syn::visit::visit_item_impl(self, node);
    }
}

/// Analyze a single `.rs` file.
pub fn analyze_file(workspace: &Path, file_path: &Path) -> Result<FileInfo> {
    let relative = file_path
        .strip_prefix(workspace)
        .unwrap_or(file_path)
        .to_string_lossy()
        .to_string();

    let source = std::fs::read_to_string(file_path).map_err(TrinityError::Io)?;

    // Check for module-level doc comments
    let has_module_doc = source.lines().any(|line| line.trim_start().starts_with("//!"));

    // Heuristic for ASCII art header: //! lines with box-drawing characters
    let has_header = source.lines().any(|line| {
        let trimmed = line.trim_start();
        trimmed.starts_with("//!")
            && (trimmed.contains('┌')
                || trimmed.contains('└')
                || trimmed.contains('├')
                || trimmed.contains('│')
                || trimmed.contains('─'))
    });

    // Parse with syn
    let ast: File = match syn::parse_file(&source) {
        Ok(ast) => ast,
        Err(e) => {
            // File may not parse (e.g., proc macro crates) — skip gracefully
            eprintln!("Warning: could not parse {relative}: {e}");
            return Ok(FileInfo {
                relative_path: relative,
                has_module_doc,
                has_header,
                public_items: Vec::new(),
                tests: Vec::new(),
            });
        }
    };

    let mut visitor = ItemVisitor::new(relative.clone());
    syn::visit::visit_file(&mut visitor, &ast);

    Ok(FileInfo {
        relative_path: relative,
        has_module_doc,
        has_header,
        public_items: visitor.public_items,
        tests: visitor.tests,
    })
}

/// Walk the workspace and analyze all `.rs` files under `crates/`.
pub fn scan_workspace(workspace: &Path) -> Result<Vec<FileInfo>> {
    let crates_dir = workspace.join("crates");
    if !crates_dir.exists() {
        return Err(TrinityError::Other(format!(
            "No crates/ directory found at {}",
            workspace.display()
        )));
    }

    let mut files = Vec::new();
    for entry in WalkDir::new(&crates_dir)
        .into_iter()
        .filter_entry(|e| {
            // Skip target directories and hidden dirs
            let name = e.file_name().to_string_lossy();
            !name.starts_with('.') && name != "target"
        })
    {
        let entry = entry.map_err(|e| TrinityError::Io(e.into()))?;
        let path = entry.path();
        if path.extension().is_some_and(|ext| ext == "rs") {
            files.push(analyze_file(workspace, path)?);
        }
    }

    Ok(files)
}

/// Compute workspace metrics from analyzed files.
pub fn compute_metrics(files: &[FileInfo]) -> WorkspaceMetrics {
    let mut metrics = WorkspaceMetrics::default();
    metrics.source_files = files.len();

    for file in files {
        if file.has_module_doc {
            metrics.files_with_module_docs += 1;
        }
        if file.has_header {
            metrics.files_with_headers += 1;
        }
        metrics.public_items += file.public_items.len();
        metrics.documented_items += file
            .public_items
            .iter()
            .filter(|item| item.has_doc)
            .count();
        metrics.test_count += file.tests.len();
    }

    metrics
}
