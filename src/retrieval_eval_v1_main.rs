use std::{env, fs::File, process::ExitCode};

use anyhow::{bail, Context, Result};
use nowledge::retrieval_eval::{
    evaluate, join_traces, read_cases, sample, Report, CUTOFFS, STAGES,
};

const USAGE: &str = "retrieval_eval_v1 sample --traces FILE [--limit 100]
retrieval_eval_v1 score --gold FILE [--traces FILE]

Read JSON or JSONL. JSON goes to stdout and the score table to stderr.
See doc/retrieval-eval.md for input schemas and scoring rules.";

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("retrieval_eval_v1 failed: {error:#}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<()> {
    let mut args = env::args().skip(1);
    let mode = args.next().unwrap_or_default();
    if matches!(mode.as_str(), "" | "help" | "-h" | "--help") {
        println!("{USAGE}");
        return Ok(());
    }
    let mut gold = None;
    let mut traces = None;
    let mut limit = None;
    while let Some(option) = args.next() {
        let value = args.next().context("missing option value")?;
        match option.as_str() {
            "--gold" if gold.is_none() && mode == "score" => gold = Some(value),
            "--traces" if traces.is_none() => traces = Some(value),
            "--limit" if limit.is_none() && mode == "sample" => {
                limit = Some(value.parse::<usize>().context("invalid sample limit")?)
            }
            _ => bail!("unknown or duplicate option\n{USAGE}"),
        }
    }
    match mode.as_str() {
        "sample" => {
            let input = File::open(traces.context("--traces is required")?)?;
            let cases = sample(input, limit.unwrap_or(100))?;
            println!("{}", serde_json::to_string_pretty(&cases)?);
        }
        "score" => {
            let mut cases = read_cases(File::open(gold.context("--gold is required")?)?)?;
            if let Some(path) = traces {
                join_traces(&mut cases, File::open(path)?)?;
            }
            let report = evaluate(&cases)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            table(&report);
        }
        _ => bail!("{USAGE}"),
    }
    Ok(())
}

fn table(report: &Report) {
    eprintln!("Queries {}    MRR {:.4}", report.queries, report.mrr);
    eprintln!("   K     Recall@K       NDCG@K");
    for k in CUTOFFS {
        eprintln!(
            "{k:>4} {:>12.4} {:>12.4}",
            report.recall_at_k[&k], report.ndcg_at_k[&k]
        );
    }
    eprintln!("\nLatency (ms)         N        p50        p95       mean");
    for stage in STAGES {
        if let Some(s) = report.latency_ms.get(stage) {
            eprintln!(
                "{stage:<16} {:>5} {:>10.3} {:>10.3} {:>10.3}",
                s.count, s.p50, s.p95, s.mean
            );
        } else {
            eprintln!("{stage:<16}     0          -          -          -");
        }
    }
}
