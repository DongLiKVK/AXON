//! Tree-sitter incremental index, dependency-pruned context packing with dynamic fallback,
//! sandboxed native repo tools, and real `node --test` evaluation.

pub mod eval;
pub mod index;
pub mod packer;
pub mod tools;

pub use eval::{ContextEvalReport, ContextModeEval, TargetEvalResult, run_context_eval};
pub use index::{ContextError, FileIndex, ImportEdge, RepoIndex, SymbolDef};
pub use packer::{ContextMode, PackedContext, pack_context};
pub use tools::{SymbolMatch, list_files, read_slice, search_symbol};
