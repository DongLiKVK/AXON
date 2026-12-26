//! Tree-sitter incremental index, dependency-pruned context packing with dynamic fallback,
//! sandboxed native repo tools, and real `node --test` evaluation.

pub mod cache;
pub mod eval;
pub mod index;
pub mod output_fold;
pub mod packer;
pub mod prefix;
pub mod read_delta;
pub mod rust_index;
pub mod symbol_pack;
pub mod tools;

pub use cache::{
    CACHE_SCHEMA_VERSION, CacheEnvelope, CacheLoadOutcome, RevocationTombstone, SyncStats,
    escape_fence_delimiters, revocation_tombstone_path,
};
pub use eval::{
    ContextEvalReport, ContextModeEval, MultiFileComparisonReport, MultiFileTargetSpec,
    TargetEvalResult, run_context_eval, run_multi_file_comparison,
};
pub use index::{
    ContextError, FileIndex, ImportEdge, RepoIndex, SourceLanguage, SymbolDef, check_js_syntax,
};
pub use output_fold::{FoldReport, OutputFoldProfile, fold_cli_output};
pub use packer::{ContextMode, PackedContext, pack_context};
pub use prefix::{
    DEFAULT_MAX_NEGATIVE_ITEMS, DEFAULT_MAX_NEGATIVE_SUMMARY_BYTES, FrozenPromptAssembly,
    NegativeAttemptNote, assemble_frozen_prompt, assemble_frozen_prompt_with_negatives,
    format_negative_history_suffix,
};
pub use read_delta::{
    MAX_READ_DELTA_ENTRIES, ReadDeltaKind, ReadDeltaResult, ReadDeltaStore, read_file_with_delta,
};
pub use symbol_pack::{
    DEFAULT_CONTEXT_BUDGET_BYTES, SymbolPackResult, pack_rust_symbols, scrub_secret_patterns,
};
pub use tools::{SymbolMatch, list_files, read_slice, search_symbol};
