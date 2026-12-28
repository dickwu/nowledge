//! Shared memory and repository retrieval. Network calls happen outside the
//! store's read lock. A trace is recorded only after the final ordering.
use super::*;
use crate::{repository::RepositoryContextSearch, rerank::Reranker, util::redact_egress_text};

struct Search<'a> {
    tenant: &'a str,
    query: String,
    owner: Option<String>,
    filters: ContextStructuredFilters,
    profile: ContextReturnProfile,
    include: ContextIncludeSet,
    request: ContextSearchRequest,
    limit: usize,
    shortlist: usize,
    expand: bool,
    started: Instant,
}

impl<'a> Search<'a> {
    fn new(
        tenant: &'a str,
        mut request: ContextSearchRequest,
        config: &Config,
    ) -> Result<Self, ApiError> {
        let started = Instant::now();
        let query = require_string(request.query.take(), "query")?;
        let owner = resolve_context_owner(request.owner_user_id.take(), &request.filters)?;
        let mut filters = parse_context_filters(&request.filters)?;
        if request.freshness.is_empty() {
            request.freshness = "auto".into();
        }
        if request.scope.is_empty() {
            request.scope = if request.freshness == "auto" {
                "fragments"
            } else {
                "all"
            }
            .into();
        }
        filters.scope = match request.scope.as_str() {
            "fragments" => ContextScope::Fragments,
            "all" => ContextScope::All,
            "state" => ContextScope::State,
            "history" => ContextScope::History,
            "personal" => ContextScope::Personal,
            "company" => ContextScope::Company,
            _ => return Err(ApiError::bad_request("unsupported context scope")),
        };
        if !matches!(request.freshness.as_str(), "auto" | "state" | "history") {
            return Err(ApiError::bad_request("unsupported freshness preference"));
        }
        let limit = request.limit.max(1);
        let shortlist = limit
            .saturating_mul(config.vector_oversample_multiplier)
            .min(config.vector_oversample_cap)
            .max(limit);
        Ok(Self {
            tenant,
            query,
            owner,
            filters,
            limit,
            shortlist,
            started,
            expand: request.expand_links.unwrap_or(config.expand_links),
            profile: ContextReturnProfile::from_request(&request.return_profile)?,
            include: ContextIncludeSet::from_request(&request.include)?,
            request,
        })
    }

    fn repository_query<'b>(
        &'b self,
        store: &'b Store,
        filters: &'b ContextStructuredFilters,
    ) -> RepositoryContextSearchQuery<'b> {
        RepositoryContextSearchQuery {
            tenant_id: self.tenant,
            owner_user_id: self.owner.as_deref(),
            query: if filters.linked_uris.is_empty() {
                &self.query
            } else {
                ""
            },
            mode: &self.request.mode,
            limit: self.shortlist,
            filters,
            resolver: &store.resolver,
        }
    }
}

#[derive(Default)]
struct Timings {
    lexical: f64,
    vector: f64,
    rerank: f64,
    link_expansion: f64,
}

fn elapsed_ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

struct RankedNode {
    node: ContextNode,
    score: f32,
    meili_score: Option<f32>,
    contextual: f32,
    linked: bool,
    superseded: bool,
    cross_encoder: Option<f32>,
}

struct Ranking {
    ranked: Vec<RankedNode>,
    stages: Vec<Value>,
    vectors: VectorScoreMap,
    documents: VectorScoreMap,
    timings: Timings,
    reranker: &'static str,
    superseded: HashSet<String>,
}

impl Store {
    pub fn search_context(
        &self,
        tenant_id: &str,
        req: ContextSearchRequest,
        is_admin: bool,
    ) -> Result<ContextSearchOutcome, ApiError> {
        let search = Search::new(tenant_id, req, &self.redaction_config)?;
        let mut ranking = self.rank_context(&search, None)?;
        if search.expand {
            let start = Instant::now();
            let targets = self.link_targets(&search, &ranking)?;
            if !targets.is_empty() {
                self.expand(&search, &mut ranking, targets, None)?;
            }
            ranking.timings.link_expansion = elapsed_ms(start);
        }
        self.finish_search(search, ranking, is_admin)
    }

    pub async fn search_context_async(
        &self,
        tenant_id: &str,
        req: ContextSearchRequest,
        is_admin: bool,
    ) -> Result<ContextSearchOutcome, ApiError> {
        let search = Search::new(tenant_id, req, &self.redaction_config)?;
        let result = self
            .repository
            .search_context(search.repository_query(self, &search.filters))
            .await?;
        let remote = result.is_some();
        let mut ranking = self.rank_context(&search, result)?;
        if search.expand {
            let start = Instant::now();
            let targets = self.link_targets(&search, &ranking)?;
            if !targets.is_empty() {
                let linked = if remote {
                    // One bounded, filtered fetch across the same indexes, even on
                    // a cold personal cache. No per-link read or owner-wide scan.
                    let mut filters = search.filters.clone();
                    for target in targets.keys() {
                        filters.linked_uris.extend([
                            target.clone(),
                            format!("{target}/detail"),
                            format!("{target}/.abstract"),
                        ]);
                    }
                    let mut request = search.repository_query(self, &filters);
                    request.limit = self.redaction_config.link_expansion_cap * 3;
                    self.repository.search_context(request).await?
                } else {
                    None
                };
                self.expand(&search, &mut ranking, targets, linked)?;
            }
            ranking.timings.link_expansion = elapsed_ms(start);
        }
        if let Some(reranker) = self.reranker.as_deref() {
            let start = Instant::now();
            self.rerank_external(&search, &mut ranking, reranker).await;
            ranking.timings.rerank += elapsed_ms(start);
        }
        self.finish_search(search, ranking, is_admin)
    }

    fn candidates(
        &self,
        search: &Search<'_>,
        backend: Option<Vec<ContextNode>>,
    ) -> Result<Vec<ContextNode>, ApiError> {
        let data = self.read()?;
        let mut nodes = if let Some(mut nodes) = backend {
            nodes.retain(|node| {
                self.validate_repository_context_node(node, search.tenant, search.owner.as_deref())
                    .is_ok()
            });
            if self.redaction_config.write_consistency == WriteConsistency::ReadYourWrites {
                let local =
                    self.context_scope_locked(&data, search.tenant, search.owner.as_deref())?;
                let present: HashSet<_> = local.iter().map(context_node_identity).collect();
                nodes.retain(|node| !present.contains(&context_node_identity(node)));
                nodes.extend(local);
            }
            nodes
        } else {
            self.context_scope_locked(&data, search.tenant, search.owner.as_deref())?
        };
        // Old summaries can survive a rename or expiry. Only current, owner-bound
        // state items and insights may supply state context, even after restart.
        let mut current = HashSet::new();
        if let Some(owner) = search.owner.as_deref() {
            if nodes.iter().any(|n| n.state_parent_uri().is_some()) {
                current = data.current_state_uris(search.tenant, owner);
            }
        }
        nodes.retain(|node| {
            if node.status != "active" || !search.filters.matches_node(node) {
                return false;
            }
            let scope = search.filters.scope;
            if !(retrieval_candidate(node)
                || (scope != ContextScope::Fragments && node.is_state_abstract()))
            {
                return false;
            }
            if node
                .state_parent_uri()
                .is_some_and(|parent| !current.contains(parent))
            {
                return false;
            }
            if node.index_kind == "company" && node.uri.starts_with("ctx://company/docs/") {
                if let Some(source) = node.source_id.as_ref().and_then(|id| data.sources.get(id)) {
                    if source.active_revision_id != node.revision_id {
                        return false;
                    }
                }
            }
            match scope {
                ContextScope::Company => node.owner_user_id.is_none(),
                ContextScope::Personal => node.owner_user_id.is_some(),
                ContextScope::State => !node.is_history(),
                ContextScope::History => node.is_history(),
                ContextScope::Fragments | ContextScope::All => true,
            }
        });
        Ok(nodes)
    }

    fn rank_context(
        &self,
        search: &Search<'_>,
        backend: Option<RepositoryContextSearch>,
    ) -> Result<Ranking, ApiError> {
        let (nodes, relevance, mut stages) = match backend {
            Some(result) => (Some(result.nodes), Some(result.relevance), result.stages),
            None => (None, None, Vec::new()),
        };
        let candidates = self.candidates(search, nodes)?;
        let lexical = candidates
            .iter()
            .map(|node| {
                (
                    text_score(&node_match_text(node), &search.query),
                    contextual_score(node, &search.query),
                )
            })
            .collect::<Vec<_>>();
        let mut timings = Timings {
            lexical: elapsed_ms(search.started),
            ..Default::default()
        };
        let start = Instant::now();
        let vectors = self.vector_score_map(&search.query, &candidates, search.shortlist);
        let documents = {
            let data = self.read()?;
            self.vector_doc_score_map(&search.query, &data, &candidates)
        };
        timings.vector = elapsed_ms(start);
        let start = Instant::now();
        let superseded = match search.owner.as_deref() {
            Some(owner) if search.expand || candidates.iter().any(ContextNode::is_history) => {
                self.superseded_history_uris(search.tenant, owner)?
            }
            _ => HashSet::new(),
        };
        let scorer = LocalReranker {
            relevance: relevance.as_ref(),
            vectors: &vectors,
            documents: &documents,
            freshness: &search.request.freshness,
            superseded: &superseded,
        };
        let mut ranked = candidates
            .into_iter()
            .zip(lexical)
            .filter_map(|(node, (text, context))| scorer.score(node, text, context))
            .collect::<Vec<_>>();
        sort_ranked(&mut ranked);
        ranked.truncate(search.shortlist);
        if relevance.is_none() {
            stages.push(json!({
                "stage":"fragments", "owner_scoped": search.owner.is_some(),
                "hits":ranked.iter().take(search.limit).map(|hit| json!({
                    "uri":hit.node.uri,"layer":hit.node.layer,"score":hit.score,"index_alias":hit.node.index_kind,
                })).collect::<Vec<_>>()
            }));
        }
        timings.rerank = elapsed_ms(start);
        Ok(Ranking {
            ranked,
            stages,
            vectors,
            documents,
            timings,
            superseded,
            reranker: "local",
        })
    }

    pub(crate) fn superseded_history_uris(
        &self,
        tenant: &str,
        owner: &str,
    ) -> Result<HashSet<String>, ApiError> {
        Ok(self
            .read()?
            .links
            .values()
            .filter(|link| {
                link.tenant_id == tenant
                    && link.status == "active"
                    && link.owner_user_id.as_deref() == Some(owner)
                    && link.relation == "supersedes"
                    && link.target_uri.starts_with("ctx://user/history/")
            })
            .map(|link| canonical_link_uri(&link.target_uri))
            .collect())
    }

    /// Seed only the strongest direct hits. A link can name an exact fragment,
    /// a canonical L0/L1/L2 URI, or a document that owns retrieval fragments.
    fn link_targets(
        &self,
        search: &Search<'_>,
        ranking: &Ranking,
    ) -> Result<BTreeMap<String, f32>, ApiError> {
        let mut seeds = HashMap::<String, f32>::new();
        for hit in ranking
            .ranked
            .iter()
            .filter(|hit| !hit.superseded)
            .take(search.limit.min(3))
        {
            seeds
                .entry(canonical_link_uri(&hit.node.uri))
                .or_insert(hit.score);
            if let Some(uri) = &hit.node.source_document_uri {
                seeds.entry(uri.clone()).or_insert(hit.score);
            }
        }
        let mut targets = HashMap::<String, f32>::new();
        if !seeds.is_empty() {
            let data = self.read()?;
            for link in data.links.values().filter(|link| {
                link.tenant_id == search.tenant
                    && link.status == "active"
                    && link.relation != "part_of"
                    && link.has_valid_owner_scope()
                    && link_visible_to_owner(link, search.owner.as_deref())
            }) {
                let (seed, target) = if let Some(score) = seeds.get(&link.source_uri) {
                    (*score, &link.target_uri)
                } else if let Some(score) = seeds.get(&link.target_uri) {
                    (*score, &link.source_uri)
                } else {
                    continue;
                };
                if seeds.contains_key(target) {
                    continue;
                }
                let relevance = text_score(&link_search_text(link), &search.query).min(10.0);
                let weight =
                    seed * (0.35 + 0.25 * link.confidence.clamp(0.0, 1.0) + 0.02 * relevance);
                let best = targets.entry(target.clone()).or_default();
                *best = best.max(weight);
            }
        }
        let mut targets = targets.into_iter().collect::<Vec<_>>();
        targets.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        Ok(targets
            .into_iter()
            .take(self.redaction_config.link_expansion_cap)
            .collect())
    }

    fn expand(
        &self,
        search: &Search<'_>,
        ranking: &mut Ranking,
        targets: BTreeMap<String, f32>,
        backend: Option<RepositoryContextSearch>,
    ) -> Result<(), ApiError> {
        let candidates = self.candidates(search, backend.map(|result| result.nodes))?;
        let mut best: HashMap<&str, RankedNode> = HashMap::new();
        for node in candidates {
            let uri = canonical_link_uri(&node.uri);
            let Some((target, weight)) = targets.get_key_value(&uri).or_else(|| {
                node.source_document_uri
                    .as_ref()
                    .and_then(|u| targets.get_key_value(u))
            }) else {
                continue;
            };
            if ranking.superseded.contains(&uri) {
                continue;
            }
            let lexical = text_score(&node_match_text(&node), &search.query);
            let score = weight
                * (1.0 + 0.02 * lexical.min(10.0))
                * freshness_weight(&node, &search.request.freshness);
            let hit = RankedNode {
                node,
                score,
                meili_score: None,
                contextual: 0.0,
                linked: true,
                superseded: false,
                cross_encoder: None,
            };
            if best.get(target.as_str()).is_none_or(|old| {
                score > old.score || (score == old.score && hit.node.uri < old.node.uri)
            }) {
                best.insert(target.as_str(), hit);
            }
        }
        for hit in best.into_values() {
            if let Some(existing) = ranking
                .ranked
                .iter_mut()
                .find(|r| r.node.uri == hit.node.uri)
            {
                existing.linked = true;
                existing.score = existing.score.max(hit.score);
            } else {
                ranking.ranked.push(hit);
            }
        }
        sort_ranked(&mut ranking.ranked);
        Ok(())
    }

    async fn rerank_external(
        &self,
        search: &Search<'_>,
        ranking: &mut Ranking,
        reranker: &dyn Reranker,
    ) {
        let count = ranking
            .ranked
            .len()
            .min(search.shortlist)
            .min(self.redaction_config.vector_oversample_cap);
        if count == 0 || search.limit > self.redaction_config.vector_oversample_cap {
            return;
        }
        let secrets = self.redaction_config.configured_secret_values();
        let documents = ranking
            .ranked
            .iter()
            .take(count)
            .map(|hit| {
                let title = redact_egress_text(&hit.node.title, &secrets);
                let body =
                    mask_secret_fragment_projection_preserving_chars(&hit.node.body, &secrets);
                truncate_chars(&format!("{title}\n{body}"), 1024)
            })
            .collect::<Vec<_>>();
        let query = redact_egress_text(&search.query, &secrets);
        if let Some(scores) = reranker.rerank(&query, &documents).await {
            for (hit, score) in ranking.ranked.iter_mut().zip(scores) {
                hit.cross_encoder = Some(score);
                hit.score = score * 0.8 + squash_local_score(hit.score) * 0.2;
            }
            sort_ranked(&mut ranking.ranked[..count]);
            ranking.reranker = "http";
        } else {
            ranking.reranker = "local_fallback";
        }
    }

    fn finish_search(
        &self,
        search: Search,
        mut ranking: Ranking,
        is_admin: bool,
    ) -> Result<ContextSearchOutcome, ApiError> {
        ranking.ranked.truncate(search.limit);
        let linked_count = ranking.ranked.iter().filter(|r| r.linked).count();
        let secrets = self.redaction_config.configured_secret_values();
        let mut hits = Vec::with_capacity(ranking.ranked.len());
        let mut nodes = Vec::with_capacity(ranking.ranked.len());
        for row in ranking.ranked {
            let mut hit = context_hit_from_node(&row.node, row.score, &secrets);
            if row.superseded {
                hit.freshness_tier = "superseded".into();
                hit.superseded = true;
                hit.active_state = false;
            }
            if search.include.score_breakdown || search.profile != ContextReturnProfile::Compact {
                let mut breakdown = score_breakdown_value(
                    &row.node,
                    &search.query,
                    &ranking.vectors,
                    &ranking.documents,
                    row.score,
                );
                if let Some(score) = row.meili_score {
                    breakdown["meili"] = json!(score);
                }
                if let Some(score) = row.cross_encoder {
                    breakdown["cross_encoder"] = json!(score);
                }
                breakdown["contextual"] = json!(row.contextual);
                breakdown["linked"] = json!(row.linked);
                hit.score_breakdown = Some(breakdown);
            }
            nodes.push(row.node);
            hits.push(hit);
        }
        {
            let data = self.read()?;
            enrich_context_hits_locked(
                &data,
                search.tenant,
                search.owner.as_deref(),
                &nodes,
                &mut hits,
                &search.include,
                search.profile,
            );
        }
        let groups = context_source_groups(search.profile, &hits);
        let hits = shape_context_hits(hits, search.profile, &search.include);
        let durations = ranking.timings;
        ranking.stages.push(json!({
            "stage": "retrieval", "shortlist_limit":search.shortlist,
            "vector_candidates":ranking.vectors.candidate_count(), "reranker":ranking.reranker,
            "scope": search.request.scope, "freshness": search.request.freshness,
            "expand_links": search.expand, "linked_hits": linked_count,
            "latency_ms": {"lexical":durations.lexical,"vector":durations.vector,"rerank":durations.rerank,
                "link_expansion":durations.link_expansion,"total":elapsed_ms(search.started)}
        }));
        let stages: Vec<_> =
            sanitize_context_stages(ranking.stages, search.request.debug, is_admin)
                .iter()
                .map(|stage| crate::util::redact_secrets(stage, &secrets))
                .collect();
        let trace = TraceRecord {
            id: new_id("trace"),
            tenant_id: search.tenant.into(),
            owner_user_id: search.owner,
            query: redact_egress_text(&search.query, &secrets),
            mode: redact_egress_text(&search.request.mode, &secrets),
            stages: stages.clone(),
            context_uris: hits.iter().map(|hit| hit.uri.clone()).collect(),
            created_at: now(),
        };
        let response = ContextSearchResponse {
            trace_id: trace.id.clone(),
            hits,
            groups,
            stages,
        };
        self.record_trace(trace.clone());
        Ok(ContextSearchOutcome {
            response,
            trace,
            nodes,
        })
    }
}

const LOCAL_SCORE_ADJUSTMENT_WEIGHT: f32 = 0.05;

fn squash_local_score(score: f32) -> f32 {
    let score = score.max(0.0);
    score / (score + 10.0)
}

fn freshness_weight(node: &ContextNode, preference: &str) -> f32 {
    match (node.is_history(), preference) {
        (false, "history") | (true, "state") => 0.5,
        (true, "history") | (false, _) => 1.0,
        (true, _) => 0.85,
    }
}

fn contextual_score(node: &ContextNode, query: &str) -> f32 {
    let term = query.trim();
    if node.uri == term
        || node.source_id.as_deref() == Some(term)
        || node.revision_id.as_deref() == Some(term)
        || node.source_document_uri.as_deref() == Some(term)
        || canonical_link_uri(&node.uri)
            .rsplit_once('/')
            .is_some_and(|(_, id)| id == term)
    {
        return 12.0;
    }
    if node.title.eq_ignore_ascii_case(term) {
        return 3.0;
    }
    if node
        .section_path
        .iter()
        .any(|section| text_score(section, term) >= 10.0)
    {
        return 2.0;
    }
    0.0
}

struct LocalReranker<'a> {
    relevance: Option<&'a HashMap<(String, u8), f32>>,
    vectors: &'a VectorScoreMap,
    documents: &'a VectorScoreMap,
    freshness: &'a str,
    superseded: &'a HashSet<String>,
}

impl LocalReranker<'_> {
    fn score(&self, node: ContextNode, lexical: f32, contextual: f32) -> Option<RankedNode> {
        let local = hybrid_node_score(&node, lexical + contextual, self.vectors, self.documents)
            .filter(|score| *score > 0.0);
        let meili_score = self
            .relevance
            .and_then(|scores| scores.get(&(node.uri.clone(), node.layer)).copied());
        let base = match (meili_score, local) {
            (Some(meili), local) => {
                meili + LOCAL_SCORE_ADJUSTMENT_WEIGHT * squash_local_score(local.unwrap_or(0.0))
            }
            (None, Some(score)) if self.relevance.is_some() => squash_local_score(score),
            (None, Some(score)) => score,
            (None, None) => return None,
        };
        let superseded =
            node.is_history() && self.superseded.contains(&canonical_link_uri(&node.uri));
        let score = base
            * if superseded {
                0.05
            } else {
                freshness_weight(&node, self.freshness)
            };
        Some(RankedNode {
            node,
            score,
            meili_score,
            contextual,
            linked: false,
            superseded,
            cross_encoder: None,
        })
    }
}

fn sort_ranked(ranked: &mut [RankedNode]) {
    ranked.sort_by(|a, b| {
        a.superseded
            .cmp(&b.superseded)
            .then_with(|| b.score.total_cmp(&a.score))
            .then_with(|| b.node.updated_at.cmp(&a.node.updated_at))
            .then_with(|| a.node.uri.cmp(&b.node.uri))
    });
}

#[cfg(test)]
mod repository_ranking_tests {
    use super::*;

    fn fragment(uri: &str, title: &str, body: &str) -> ContextNode {
        ContextNode {
            uri: uri.to_string(),
            title: title.to_string(),
            layer: 2,
            body: body.to_string(),
            tenant_id: "tenant-a".to_string(),
            owner_user_id: None,
            index_uid: "rag_company_context".to_string(),
            index_kind: "company".to_string(),
            ancestor_uris: Vec::new(),
            node_kind: "fragment".to_string(),
            retrieval_role: "fragment".to_string(),
            retrieval_enabled: true,
            parent_uri: None,
            source_document_uri: None,
            fragment_index: None,
            char_start: None,
            char_end: None,
            token_estimate: None,
            checksum: None,
            source_id: None,
            revision_id: None,
            block_type: None,
            page_idx: None,
            bbox: None,
            section_path: Vec::new(),
            heading_level: None,
            asset_refs: Vec::new(),
            artifact_refs: Vec::new(),
            status: "active".to_string(),
            privacy: "company".to_string(),
            updated_at: now(),
        }
    }

    #[test]
    fn contextual_projection_preserves_source_text_and_omits_opaque_history_ids() {
        let mut node = fragment("ctx://company/manual/fragments/0001", "Manual", "Restart");
        node.source_document_uri = Some("ctx://company/manual".into());
        node.section_path = vec!["Operations".into(), "Recovery".into()];
        assert_eq!(
            crate::fragmenter::contextual_text(&node),
            "Manual\nctx://company/manual\nOperations > Recovery\nRestart"
        );
        assert_eq!(node.body, "Restart");
        let event = fragment(
            "ctx://user/history/note/opaque-id/detail",
            "note.created deploying",
            "deploying",
        );
        assert_eq!(
            crate::fragmenter::contextual_text(&event),
            "note.created deploying\ndeploying"
        );
    }

    fn rank(
        nodes: Vec<ContextNode>,
        relevance: &[(&str, f32)],
        query: &str,
        limit: usize,
    ) -> Vec<RankedNode> {
        let relevance = relevance
            .iter()
            .map(|(uri, score)| ((uri.to_string(), 2), *score))
            .collect();
        let scorer = LocalReranker {
            relevance: Some(&relevance),
            vectors: &VectorScoreMap::default(),
            documents: &VectorScoreMap::default(),
            freshness: "auto",
            superseded: &HashSet::new(),
        };
        let mut ranked = nodes
            .into_iter()
            .filter_map(|node| {
                let text = text_score(&node_match_text(&node), query);
                let context = contextual_score(&node, query);
                scorer.score(node, text, context)
            })
            .collect::<Vec<_>>();
        sort_ranked(&mut ranked);
        ranked.truncate(limit);
        ranked
    }

    #[test]
    fn meili_typo_hits_survive_without_any_local_lexical_match() {
        let ranked = rank(
            vec![
                fragment(
                    "ctx://a",
                    "Document handling",
                    "How a document is archived.",
                ),
                fragment("ctx://b", "Unrelated", "Nothing in common."),
            ],
            &[("ctx://a", 0.82)],
            "documnet",
            5,
        );
        assert_eq!(ranked.len(), 1, "unranked zero-score rows stay excluded");
        assert_eq!(ranked[0].node.uri, "ctx://a");
        assert_eq!(ranked[0].meili_score, Some(0.82));
        assert!((ranked[0].score - 0.82).abs() < 1e-6);
    }

    #[test]
    fn meili_relevance_is_primary_and_local_substring_score_cannot_override_it() {
        // "cat" is a substring of "category": the local scorer gives the
        // category fragment the higher lexical score, but Meilisearch ranks
        // the exact-word fragment clearly higher, and that wins.
        let ranked = rank(
            vec![
                fragment("ctx://category", "category category", "category listing"),
                fragment("ctx://cat", "Cat care", "feeding a cat"),
            ],
            &[("ctx://category", 0.40), ("ctx://cat", 0.95)],
            "cat",
            5,
        );
        let order: Vec<_> = ranked.iter().map(|r| r.node.uri.as_str()).collect();
        assert_eq!(order, ["ctx://cat", "ctx://category"]);
    }

    #[test]
    fn local_score_only_breaks_near_ties_between_meili_hits() {
        let ranked = rank(
            vec![
                fragment("ctx://weak", "Other", "unrelated words"),
                fragment("ctx://strong", "Rollback", "deploy rollback steps"),
            ],
            &[("ctx://weak", 0.900), ("ctx://strong", 0.899)],
            "deploy rollback",
            5,
        );
        assert_eq!(ranked[0].node.uri, "ctx://strong");
        for scored in &ranked {
            let meili = scored.meili_score.unwrap();
            assert!(scored.score >= meili);
            assert!(scored.score < meili + LOCAL_SCORE_ADJUSTMENT_WEIGHT);
        }
    }

    #[test]
    fn unranked_local_candidates_use_the_squashed_local_score_and_limit_applies() {
        let ranked = rank(
            vec![
                fragment("ctx://local", "Fresh", "deploy rollback written locally"),
                fragment("ctx://meili", "Indexed", "deploy rollback indexed"),
                fragment("ctx://third", "Third", "deploy only"),
            ],
            &[("ctx://meili", 0.97)],
            "deploy rollback",
            2,
        );
        assert_eq!(ranked.len(), 2);
        assert_eq!(ranked[0].node.uri, "ctx://meili");
        assert_eq!(ranked[1].node.uri, "ctx://local");
        assert_eq!(ranked[1].meili_score, None);
        assert!(ranked[1].score > 0.5 && ranked[1].score < 1.0);
    }
}
