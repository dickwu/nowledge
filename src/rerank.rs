//! Retrieval scores are computed over an already-authorized candidate list.
//! A remote scorer receives only bounded, sanitized text and cannot inject hits.
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::json;

use crate::{
    config::Config,
    upstream::{read_bounded_response, OperationDeadline},
};

#[async_trait]
pub trait Reranker: Send + Sync {
    /// Scores correspond positionally to the input documents, in [0, 1].
    /// Returning None keeps the local ranking.
    async fn rerank(&self, query: &str, documents: &[String]) -> Option<Vec<f32>>;
}

#[derive(Clone)]
pub(crate) struct HttpReranker {
    client: reqwest::Client,
    endpoint: String,
    timeout: Duration,
}

impl HttpReranker {
    pub(crate) fn from_config(config: &Config) -> Option<Self> {
        let endpoint = config.reranker_url.clone()?;
        let timeout = Duration::from_millis(config.reranker_timeout_ms);
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(timeout)
            .build()
            .ok()?;
        Some(Self {
            client,
            endpoint,
            timeout,
        })
    }
}

#[derive(Deserialize)]
struct Scores {
    scores: Vec<f32>,
}

#[async_trait]
impl Reranker for HttpReranker {
    async fn rerank(&self, query: &str, documents: &[String]) -> Option<Vec<f32>> {
        let deadline = OperationDeadline::from_now(self.timeout)?;
        let response = self
            .client
            .post(&self.endpoint)
            .json(&json!({ "query": query, "documents": documents }))
            .send()
            .await
            .ok()?;
        if !response.status().is_success() {
            return None;
        }
        let body = read_bounded_response(response, 64 * 1024, deadline)
            .await
            .ok()?;
        let Scores { scores } = serde_json::from_slice(&body).ok()?;
        (scores.len() == documents.len() && scores.iter().all(|score| (0.0..=1.0).contains(score)))
            .then_some(scores)
    }
}
