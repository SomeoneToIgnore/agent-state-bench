use std::path::PathBuf;

use clap::Parser;
use tempfile::TempDir;

use agent_state_bench::bench::{BenchScale, print_report, run_benchmarks};
use agent_state_bench::error::StoreResult;
use agent_state_bench::store::BackendKind;
use agent_state_bench::verify::verify_all_backends;

#[derive(Debug, Parser)]
#[command(name = "agent-state-bench")]
struct Args {
    #[arg(long, value_enum, default_value_t = BenchScale::Medium)]
    scale: BenchScale,

    #[arg(long, value_enum, value_delimiter = ',')]
    backends: Option<Vec<BackendKind>>,

    #[arg(long, default_value_t = false)]
    skip_verify: bool,

    #[arg(long, default_value_t = false)]
    verify_only: bool,

    #[arg(long)]
    work_dir: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> StoreResult<()> {
    let args = Args::parse();
    let backends = args.backends.unwrap_or_else(|| Vec::from(BackendKind::ALL));

    let temp_guard;
    let work_path = if let Some(path) = args.work_dir {
        std::fs::create_dir_all(&path).map_err(|source| {
            agent_state_bench::error::StoreError::Io {
                path: path.clone(),
                source,
            }
        })?;
        path
    } else {
        temp_guard = TempDir::new().map_err(|source| agent_state_bench::error::StoreError::Io {
            path: PathBuf::from("tempdir"),
            source,
        })?;
        temp_guard.path().to_path_buf()
    };

    if !args.skip_verify {
        let summary = verify_all_backends(&work_path, &backends).await?;
        println!(
            "Verification PASSED: {} backends, {} differential assertions matched byte-for-byte.",
            summary.backends_checked, summary.assertions_passed
        );
    }

    if !args.verify_only {
        let report = run_benchmarks(&work_path, args.scale, &backends).await?;
        print_report(&report);
    }

    Ok(())
}
