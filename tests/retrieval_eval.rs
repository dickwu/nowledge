use std::{fs, process::Command};

use nowledge::retrieval_eval::{evaluate, join_traces, read_cases, sample, CUTOFFS, STAGES};
use serde_json::{json, Value};

fn close(actual: f64, expected: f64) {
    assert!((actual - expected).abs() < 1e-12, "{actual} != {expected}");
}

#[test]
fn graded_quality_uses_ideal_order_and_counts_each_document_once() {
    let cases = read_cases(
        br#"[
        {"query":"graded","relevance":{"a":3,"b":1,"c":0},"context_uris":["b","b","a","c"]},
        {"query":"binary","expected_ids":["x","y"],"retrieved_ids":["w","x","v","u","y"]},
        {"query":"miss","expected_uris":["z"],"retrieved_uris":[]}
    ]"#
        .as_slice(),
    )
    .unwrap();
    let result = evaluate(&cases).unwrap();
    assert_eq!(result.queries, 3);
    close(result.mrr, (1.0 + 0.5) / 3.0);
    let discount2 = 1.0 / 3f64.log2();
    let graded = (1.0 + 7.0 / 2.0) / (7.0 + discount2);
    for k in CUTOFFS {
        let recall = match k {
            1 => 0.5,
            3 => 1.5,
            _ => 2.0,
        } / 3.0;
        let ndcg = match k {
            1 => 1.0 / 7.0,
            3 => graded + discount2 / (1.0 + discount2),
            _ => graded + (discount2 + 1.0 / 6f64.log2()) / (1.0 + discount2),
        } / 3.0;
        close(result.recall_at_k[&k], recall);
        close(result.ndcg_at_k[&k], ndcg);
    }
    assert!(result.latency_ms.is_empty());
}

#[test]
fn samples_full_jsonl_deterministically_and_computes_exact_nearest_rank_timings() {
    let traces: Vec<String> = (1..=20)
        .map(|n| {
            let timings =
                json!({"lexical":n,"vector":2*n,"rerank":3*n,"link_expansion":0,"total":6*n});
            json!({
                "tenant_id":"project", "id":format!("storage-{n}"), "logical_id":format!("trace-{n}"),
                "query":format!("query-{n}"), "context_uris":["answer"],
                "stages":[{"stage":"fragments_company","latency_ms":777},
                    {"stage":"retrieval","latency_ms":timings}]
            }).to_string()
        })
        .collect();
    let export = traces.join("\n");
    let reverse = traces.iter().rev().cloned().collect::<Vec<_>>().join("\n");
    let subset = sample(export.as_bytes(), 4).unwrap();
    assert_eq!(subset.len(), 4);
    assert_eq!(
        serde_json::to_value(subset).unwrap(),
        serde_json::to_value(sample(reverse.as_bytes(), 4).unwrap()).unwrap()
    );

    let mut cases = sample(export.as_bytes(), 30).unwrap();
    assert_eq!(cases.len(), 20);
    assert!(
        evaluate(&cases).is_err(),
        "observations cannot grade themselves"
    );
    for case in &mut cases {
        assert!(case.trace_id.as_deref().unwrap().starts_with("trace-"));
        case.relevance.insert("answer".to_owned(), 2);
    }
    let report = evaluate(&cases).unwrap();
    assert_eq!(report.mrr, 1.0);
    for (name, scale) in STAGES.into_iter().zip([1., 2., 3., 0., 6.]) {
        let latency = &report.latency_ms[name];
        assert_eq!(latency.count, 20);
        close(latency.p50, 10.0 * scale);
        close(latency.p95, 19.0 * scale);
        close(latency.mean, 10.5 * scale);
    }
}

#[test]
fn scoped_join_handles_http_eval_cases_and_trace_exports_without_cross_owner_fallback() {
    let gold = br#"[{"id":"case","tenant_id":"t","owner_user_id":"alice","question":"same",
        "expected_source_document_uris":["ctx://a","ctx://b"]}]"#;
    let trace = json!({
        "id":"trace1","query":"same","tenant_id":"t","owner_user_id":"alice",
        "mode":"auto","created_at":"2026-04-02T11:33:00Z",
        "stages":[{"stage":"fragments_personal","latency_ms":1}],
        "context_uris":["ctx://a/fragments/0001","ctx://a/fragments/0002"]
    });
    let _: nowledge::models::TraceRecord = serde_json::from_value(trace.clone()).unwrap();
    let mut wrong_tenant = trace.clone();
    wrong_tenant["tenant_id"] = json!("other");
    let mut wrong_owner = trace.clone();
    wrong_owner["owner_user_id"] = json!("bob");
    let mut cases = read_cases(gold.as_slice()).unwrap();
    assert!(join_traces(
        &mut cases,
        json!([wrong_tenant, wrong_owner]).to_string().as_bytes()
    )
    .is_err());
    let mut other = trace.clone();
    other["id"] = json!("trace2");
    other["context_uris"] = json!([]);
    let duplicates = json!([trace, other, wrong_owner, wrong_tenant]).to_string();
    assert!(join_traces(&mut cases, duplicates.as_bytes()).is_err());
    cases[0].trace_id = Some("trace1".into());
    join_traces(&mut cases, duplicates.as_bytes()).unwrap();
    let report = evaluate(&cases).unwrap();
    assert_eq!(report.recall_at_k[&5], 0.5);
    assert!(report.latency_ms.is_empty(), "legacy timings are absent");
}

#[test]
fn invalid_inputs_do_not_silently_improve_scores() {
    for s in [
        r#"{"query":"q","expected_ids":["x"]}"#,
        r#"{"query":"q","relevance":{"a":0},"context_uris":[]}"#,
        r#"{"query":"q","relevance":{"a":1},"context_uris":["a"],"latency_ms":{"vector":-1}}"#,
    ] {
        assert!(evaluate(&read_cases(s.as_bytes()).unwrap()).is_err());
    }
    assert!(read_cases(b"[]".as_slice()).is_err());
    assert!(sample(b"{}".as_slice(), 0).is_err());
}

#[test]
fn cli_separates_machine_and_human_reports() {
    let path = std::env::temp_dir().join(format!("retrieval-eval-{}.json", uuid::Uuid::now_v7()));
    let fixture = json!({
        "query": "private question", "expected_ids": ["a"],
        "retrieved_ids": ["a"], "latency_ms": {"vector": 0.3}
    });
    fs::write(&path, fixture.to_string()).unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_retrieval_eval_v1"))
        .args(["score", "--gold"])
        .arg(&path)
        .output()
        .unwrap();
    fs::remove_file(&path).unwrap();
    assert!(result.status.success());
    let report: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(report["mrr"], 1.);
    assert_eq!(report["latency_ms"]["vector"]["mean"], 0.3);
    let table = String::from_utf8(result.stderr).unwrap();
    assert!(table.contains("Recall@K") && table.contains("p95") && table.contains("NDCG@K"));
    assert!(
        !table.contains("private question") && !report.to_string().contains("private question")
    );
}
