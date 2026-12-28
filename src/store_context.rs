use super::*;

impl Store {
    pub fn fs_ls(
        &self,
        tenant_id: &str,
        uri: Option<&str>,
        owner_user_id: Option<&str>,
        include_all_private: bool,
    ) -> Result<Value, ApiError> {
        let data = self.read()?;
        let prefix = uri.unwrap_or("ctx://");
        let nodes = self.context_scope_for_acl_locked(
            &data,
            tenant_id,
            owner_user_id,
            include_all_private,
        )?;
        let mut children: Vec<_> = nodes
            .into_iter()
            .filter(|node| node.status == "active")
            .filter(|node| node.uri.starts_with(prefix))
            .map(|node| {
                json!({
                    "uri": node.uri,
                    "title": node.title,
                    "layer": node.layer,
                    "index_kind": node.index_kind
                })
            })
            .collect();
        children.sort_by_key(|node| node["uri"].as_str().unwrap_or("").to_string());
        Ok(json!({ "uri": prefix, "children": children }))
    }

    pub fn fs_tree(
        &self,
        tenant_id: &str,
        uri: Option<&str>,
        depth: Option<usize>,
        owner_user_id: Option<&str>,
        include_all_private: bool,
    ) -> Result<Value, ApiError> {
        let mut tree = self.fs_ls(tenant_id, uri, owner_user_id, include_all_private)?;
        tree["depth"] = json!(depth.unwrap_or(2));
        Ok(tree)
    }

    pub fn fs_read(
        &self,
        tenant_id: &str,
        uri: &str,
        owner_user_id: Option<&str>,
        include_all_private: bool,
    ) -> Result<ContextNode, ApiError> {
        let data = self.read()?;
        if let Some(node) = self.context_node_for_acl_locked(
            &data,
            tenant_id,
            owner_user_id,
            include_all_private,
            |node| node.uri == uri && node.status == "active",
        )? {
            return Ok(node);
        }
        self.source_document_for_acl_locked(
            &data,
            tenant_id,
            uri,
            owner_user_id,
            include_all_private,
        )?
        .map(source_document_context_node)
        .ok_or_else(|| ApiError::not_found("context uri not found"))
    }

    pub fn fs_layer(
        &self,
        tenant_id: &str,
        uri: &str,
        layer: u8,
        owner_user_id: Option<&str>,
        include_all_private: bool,
    ) -> Result<ContextNode, ApiError> {
        let target = strip_layer_suffix(uri);
        let data = self.read()?;
        self.context_node_for_acl_locked(
            &data,
            tenant_id,
            owner_user_id,
            include_all_private,
            |node| {
                strip_layer_suffix(&node.uri) == target
                    && node.layer == layer
                    && node.status == "active"
            },
        )?
        .ok_or_else(|| ApiError::not_found("context layer not found"))
    }

    pub fn traceback(
        &self,
        tenant_id: &str,
        req: ContextTracebackRequest,
        include_all_private: bool,
    ) -> Result<ContextTracebackResponse, ApiError> {
        let uri = require_string(req.uri, "uri")?;
        let owner_user_id = req.owner_user_id.as_deref();
        let data = self.read()?;
        let fragment = self
            .context_node_for_acl_locked(
                &data,
                tenant_id,
                owner_user_id,
                include_all_private,
                |node| node.uri == uri && node.status == "active",
            )?
            .ok_or_else(|| ApiError::not_found("fragment uri not found"))?;
        if fragment.node_kind != "fragment" {
            return Err(ApiError::bad_request(
                "traceback uri must identify a fragment",
            ));
        }

        let part_of = data
            .links
            .values()
            .find(|link| {
                link.tenant_id == tenant_id
                    && link.status == "active"
                    && link.relation == "part_of"
                    && link.source_uri == fragment.uri
                    && link_visible_to_owner(link, fragment.owner_user_id.as_deref())
            })
            .cloned();
        let source_document_uri = fragment
            .source_document_uri
            .clone()
            .or_else(|| part_of.map(|link| link.target_uri))
            .ok_or_else(|| ApiError::not_found("source document link not found"))?;
        let source_document = self
            .source_document_for_acl_locked(
                &data,
                tenant_id,
                &source_document_uri,
                owner_user_id,
                include_all_private,
            )?
            .ok_or_else(|| ApiError::not_found("source document not found"))?;

        Ok(ContextTracebackResponse {
            fragment_uri: fragment.uri,
            fragment_title: fragment.title,
            fragment_index: fragment.fragment_index,
            checksum: fragment.checksum,
            token_estimate: fragment.token_estimate,
            source_document_uri: source_document.uri,
            source_id: source_document.source_id,
            revision_id: source_document.revision_id,
            page_idx: fragment.page_idx,
            bbox: fragment.bbox,
            block_type: fragment.block_type,
            section_path: fragment.section_path,
            asset_refs: fragment.asset_refs,
            artifact_refs: fragment.artifact_refs,
            char_start: fragment.char_start,
            char_end: fragment.char_end,
            source_title: source_document.title,
        })
    }

    pub fn reveal_context(
        &self,
        tenant_id: &str,
        req: ContextRevealRequest,
        owner_user_id: Option<&str>,
        include_all_private: bool,
    ) -> Result<ContextRevealResponse, ApiError> {
        let layer = req.next_layer.unwrap_or(1);
        let uri = if let Some(uri) = req.uri {
            uri
        } else if let Some(trace_id) = req.trace_id {
            self.cached_trace(tenant_id, &trace_id)
                .and_then(|trace| trace.context_uris.first().cloned())
                .ok_or_else(|| ApiError::not_found("trace has no context to reveal"))?
        } else {
            return Err(ApiError::bad_request("uri or trace_id is required"));
        };
        let node = self.fs_layer(tenant_id, &uri, layer, owner_user_id, include_all_private)?;
        Ok(ContextRevealResponse {
            uri: node.uri,
            layer: node.layer,
            content: node.body,
            source_ref: SourceRef {
                kind: node.index_kind,
                id: node.source_id.unwrap_or_default(),
                uri: Some(uri),
                meta: None,
            },
        })
    }

    pub fn answer_rag(
        &self,
        tenant_id: &str,
        req: RagAnswerRequest,
    ) -> Result<RagAnswerResponse, ApiError> {
        let question = require_string(req.question, "question")?;
        let owner_user_id = req.owner_user_id.or_else(|| {
            req.session_id.as_ref().and_then(|session_id| {
                self.read().ok().and_then(|data| {
                    data.sessions
                        .get(session_id)
                        .map(|s| s.owner_user_id.clone())
                })
            })
        });
        let outcome = self.search_context(
            tenant_id,
            ContextSearchRequest {
                query: Some(question.clone()),
                mode: req.mode,
                owner_user_id,
                debug: req.debug,
                ..ContextSearchRequest::default()
            },
            false,
        )?;
        Ok(self.answer_from_context(outcome))
    }
}

impl Store {
    pub async fn answer_rag_async(
        &self,
        tenant_id: &str,
        req: RagAnswerRequest,
        is_admin: bool,
    ) -> Result<RagAnswerResponse, ApiError> {
        let question = require_string(req.question.clone(), "question")?;
        let owner_user_id = req.owner_user_id.clone().or_else(|| {
            req.session_id
                .as_ref()
                .and_then(|session_id| self.session_owner(session_id).ok().flatten())
        });
        let outcome = self
            .search_context_async(
                tenant_id,
                ContextSearchRequest {
                    query: Some(question),
                    mode: req.mode,
                    owner_user_id,
                    debug: req.debug,
                    ..ContextSearchRequest::default()
                },
                is_admin,
            )
            .await?;
        Ok(self.answer_from_context(outcome))
    }
}
