//! Offline retrieval evaluation. Rankings are observations, never judgments.
//! JSONL exports are streamed so long retention windows need no full trace cache.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io::{BufReader, Read},
};

use anyhow::{ensure, Context, Result};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub const CUTOFFS: [usize; 4] = [1, 3, 5, 10];
pub const STAGES: [&str; 5] = ["lexical", "vector", "rerank", "link_expansion", "total"];

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq, Hash)]
pub struct Query {
    #[serde(default)]
    pub tenant_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_user_id: Option<String>,
    #[serde(alias = "question")]
    pub query: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Case {
    #[serde(flatten)]
    pub key: Query,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    #[serde(default, alias = "retrieved_uris", alias = "retrieved_ids")]
    pub context_uris: Option<Vec<String>>,
    #[serde(default)]
    pub latency_ms: BTreeMap<String, f64>,
    #[serde(
        default,
        alias = "expected_ids",
        alias = "expected_uris",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub expected_context_uris: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub expected_source_document_uris: Vec<String>,
    #[serde(default)]
    pub relevance: BTreeMap<String, u8>,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub queries: usize,
    pub mrr: f64,
    pub recall_at_k: BTreeMap<usize, f64>,
    pub ndcg_at_k: BTreeMap<usize, f64>,
    pub latency_ms: BTreeMap<String, Latency>,
}

#[derive(Debug, Serialize)]
pub struct Latency {
    pub count: usize,
    pub p50: f64,
    pub p95: f64,
    pub mean: f64,
}

fn records<T: DeserializeOwned>(
    reader: impl Read,
    mut accept: impl FnMut(T) -> Result<()>,
) -> Result<()> {
    let mut number = 0;
    let mut row = |value| {
        number += 1;
        let record = serde_json::from_value(value)
            .map_err(|_| anyhow::anyhow!("invalid record {number}"))?;
        accept(record).with_context(|| format!("record {number}"))
    };
    for value in serde_json::Deserializer::from_reader(BufReader::new(reader)).into_iter::<Value>()
    {
        match value.map_err(|e| {
            anyhow::anyhow!("invalid JSON at line {}, column {}", e.line(), e.column())
        })? {
            Value::Array(values) => {
                for value in values {
                    row(value)?;
                }
            }
            value => row(value)?,
        }
    }
    Ok(())
}

/// Read golden cases, including the array from GET /v1/eval/cases.
pub fn read_cases(reader: impl Read) -> Result<Vec<Case>> {
    let mut cases = Vec::new();
    records(reader, |case| {
        cases.push(case);
        Ok(())
    })?;
    ensure!(!cases.is_empty(), "no evaluation cases");
    Ok(cases)
}

// A projection of TraceRecord, accepting both debug HTTP and raw rag_traces
// exports (where the public trace id is stored separately from the storage id).
#[derive(Deserialize)]
struct Trace {
    #[serde(flatten)]
    key: Query,
    id: String,
    logical_id: Option<String>,
    context_uris: Vec<String>,
    #[serde(default)]
    stages: Vec<Value>,
}

impl Trace {
    fn observation(self) -> Result<Case> {
        let id = self.logical_id.unwrap_or(self.id);
        ensure!(
            !id.trim().is_empty()
                && !self.key.tenant_id.trim().is_empty()
                && !self.key.query.trim().is_empty(),
            "trace requires tenant_id, id and query"
        );
        let mut latency_ms = BTreeMap::new();
        if let Some(stage) = self.stages.iter().find(|s| s["stage"] == "retrieval") {
            let times = stage["latency_ms"]
                .as_object()
                .context("invalid retrieval timings")?;
            for name in STAGES {
                if let Some(value) = times.get(name) {
                    latency_ms.insert(
                        name.to_owned(),
                        value.as_f64().context("invalid stage latency")?,
                    );
                }
            }
        }
        Ok(Case {
            key: self.key,
            trace_id: Some(id),
            context_uris: Some(self.context_uris),
            latency_ms,
            expected_context_uris: Vec::new(),
            expected_source_document_uris: Vec::new(),
            relevance: BTreeMap::new(),
        })
    }
}

/// Deterministic bottom-k sample across the full export, independent of file
/// order. Only selected records and the current JSONL record are retained.
pub fn sample(reader: impl Read, limit: usize) -> Result<Vec<Case>> {
    ensure!(limit > 0, "sample limit must be positive");
    let mut selected = BTreeMap::new();
    records(reader, |trace: Trace| {
        let case = trace.observation()?;
        let identity = serde_json::to_vec(&(&case.key.tenant_id, &case.trace_id))?;
        selected.insert(Sha256::digest(identity), case);
        if selected.len() > limit {
            selected.pop_last();
        }
        Ok(())
    })?;
    ensure!(!selected.is_empty(), "no traces to sample");
    Ok(selected.into_values().collect())
}

/// Match against a fresh trace export without retaining unrelated queries.
/// Exact tenant, owner (including absence) and query are always required.
/// A trace id pins one result when the same scoped query occurs repeatedly.
pub fn join_traces(cases: &mut [Case], reader: impl Read) -> Result<()> {
    let mut index = HashMap::new();
    for (i, case) in cases.iter().enumerate() {
        ensure!(
            !case.key.tenant_id.trim().is_empty(),
            "trace matching requires tenant_id"
        );
        ensure!(
            index
                .insert((case.key.clone(), case.trace_id.clone()), i)
                .is_none(),
            "duplicate scoped evaluation case"
        );
    }
    let mut matches = HashMap::new();
    records(reader, |trace: Trace| {
        let observation = trace.observation()?;
        let mut key = (observation.key.clone(), observation.trace_id.clone());
        let exact = index.get(&key);
        key.1 = None;
        let wildcard = index.get(&key);
        ensure!(
            exact.is_none() || wildcard.is_none(),
            "overlapping trace selectors"
        );
        if let Some(&i) = exact.or(wildcard) {
            ensure!(
                matches.insert(i, observation).is_none(),
                "multiple matching traces for case {}, specify trace_id",
                i + 1
            );
        }
        Ok(())
    })?;
    ensure!(
        matches.len() == cases.len(),
        "{} cases have no matching scoped trace",
        cases.len() - matches.len()
    );
    for (i, observation) in matches {
        cases[i].trace_id = observation.trace_id;
        cases[i].context_uris = observation.context_uris;
        cases[i].latency_ms = observation.latency_ms;
    }
    Ok(())
}

fn dcg(grades: &[u8], k: usize) -> f64 {
    grades
        .iter()
        .take(k)
        .enumerate()
        .map(|(i, &grade)| (2.0f64.powi(i32::from(grade)) - 1.0) / ((i + 2) as f64).log2())
        .sum()
}

fn grades(case: &Case) -> Result<(Vec<u8>, Vec<u8>)> {
    ensure!(!case.key.query.trim().is_empty(), "query is required");
    let ranking = case
        .context_uris
        .as_ref()
        .context("missing ranking, provide context_uris or join a trace export")?;
    let mut judgments = case.relevance.clone();
    for id in case
        .expected_context_uris
        .iter()
        .chain(&case.expected_source_document_uris)
    {
        judgments.entry(id.clone()).or_insert(1);
    }
    ensure!(
        judgments.keys().all(|s| !s.trim().is_empty())
            && ranking.iter().all(|s| !s.trim().is_empty()),
        "blank document id"
    );
    let mut ideal: Vec<_> = judgments.values().copied().filter(|g| *g > 0).collect();
    ensure!(
        !ideal.is_empty(),
        "at least one positive relevance judgment is required"
    );
    ideal.sort_unstable_by(|a, b| b.cmp(a));

    // A repeated result still consumes a rank, but earns no additional gain.
    // An explicit fragment judgment takes precedence over its parent document.
    let sources: HashSet<_> = case
        .expected_source_document_uris
        .iter()
        .map(String::as_str)
        .collect();
    let actual = ranking
        .iter()
        .map(|item| {
            let id = if judgments.contains_key(item) {
                item.as_str()
            } else {
                item.rsplit_once("/fragments/")
                    .filter(|(source, suffix)| {
                        suffix.parse::<u32>().is_ok() && sources.contains(source)
                    })
                    .map_or(item.as_str(), |(source, _)| source)
            };
            judgments
                .get_mut(id)
                .map(std::mem::take)
                .unwrap_or_default()
        })
        .collect();
    Ok((actual, ideal))
}

/// Macro-average retrieval quality. Latencies use nearest-rank percentiles and
/// exclude missing measurements, preserving real zero-duration samples.
pub fn evaluate(cases: &[Case]) -> Result<Report> {
    ensure!(!cases.is_empty(), "no evaluation cases");
    let mut report = Report {
        queries: cases.len(),
        mrr: 0.0,
        recall_at_k: BTreeMap::new(),
        ndcg_at_k: BTreeMap::new(),
        latency_ms: BTreeMap::new(),
    };
    let n = cases.len() as f64;
    for (i, case) in cases.iter().enumerate() {
        let (ranked, ideal) = grades(case).with_context(|| format!("case {}", i + 1))?;
        if let Some(index) = ranked.iter().position(|g| *g > 0) {
            report.mrr += 1.0 / (index + 1) as f64;
        }
        for k in CUTOFFS {
            let found = ranked.iter().take(k).filter(|g| **g > 0).count();
            *report.recall_at_k.entry(k).or_default() += found as f64 / ideal.len() as f64;
            *report.ndcg_at_k.entry(k).or_default() += dcg(&ranked, k) / dcg(&ideal, k);
        }
    }
    report.mrr /= n;
    for metric in report
        .recall_at_k
        .values_mut()
        .chain(report.ndcg_at_k.values_mut())
    {
        *metric /= n;
    }
    for stage in STAGES {
        let mut values: Vec<_> = cases
            .iter()
            .filter_map(|case| case.latency_ms.get(stage).copied())
            .collect();
        let count = values.len();
        if count == 0 {
            continue;
        }
        ensure!(
            values.iter().all(|v| v.is_finite() && *v >= 0.0),
            "invalid {stage} latency"
        );
        values.sort_unstable_by(f64::total_cmp);
        let percentile = |p: usize| values[(p * count).div_ceil(100) - 1];
        report.latency_ms.insert(
            stage.to_owned(),
            Latency {
                count,
                p50: percentile(50),
                p95: percentile(95),
                mean: values.iter().sum::<f64>() / count as f64,
            },
        );
    }
    Ok(report)
}
