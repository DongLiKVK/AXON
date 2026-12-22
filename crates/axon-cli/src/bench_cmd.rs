//! Benchmark self-check CLI handler.

use std::path::Path;

use axon_bench::{
    BenchConfig, BenchSuite, SelfCheckReport, load_custom_suite, load_suite_with_metadata,
    run_loaded_self_check,
};

pub fn run_bench_self_check(
    suite: BenchSuite,
    input_dir: Option<&Path>,
    custom_file: Option<&Path>,
    concurrency: usize,
    timeout_ms: u64,
) -> Result<SelfCheckReport, axon_bench::schema::LoadError> {
    let loaded = match (suite, custom_file) {
        (BenchSuite::Custom, Some(path)) => load_custom_suite(path)?,
        _ => load_suite_with_metadata(suite, input_dir)?,
    };
    let cfg = BenchConfig {
        concurrency,
        timeout_ms,
        ..BenchConfig::default()
    };
    Ok(run_loaded_self_check(&loaded, &cfg))
}
