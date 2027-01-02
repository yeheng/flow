use crate::journal::{JournalBackend, JournalError};
use flow_domain::journal_state::ExecutionSnapshot;
use flow_journal::{Error, StoredValue};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy)]
pub(crate) enum RevisionSelection {
    Published(Option<u64>),
    Saved(u64),
}

impl JournalBackend {
    pub(crate) async fn freeze_execution(
        &self,
        workflow: &str,
        selection: RevisionSelection,
    ) -> Result<
        (
            u64,
            StoredValue,
            Option<ExecutionSnapshot>,
            BTreeSet<String>,
        ),
        JournalError,
    > {
        let _metadata = self.workflow_metadata.read().await;
        // A preview pins one saved root revision. Child workflows must still be published.
        let root = match selection {
            RevisionSelection::Saved(version) => self
                .definition_version(workflow, Some(version))
                .await?
                .ok_or_else(|| Error::NotFound("preview version not found".into()))?,
            RevisionSelection::Published(version) => {
                self.published_definition(workflow, version).await?
            }
        };
        let selected = root.version;
        let root_key = format!("{workflow}@{selected}");
        let mut definitions = BTreeMap::from([(root_key.clone(), root.clone())]);
        let mut bindings = BTreeMap::new();
        let mut todo = vec![root_key.clone()];
        let mut plugin_types = BTreeSet::new();
        let mut agent_selection = None;
        while let Some(key) = todo.pop() {
            let version = &definitions[&key];
            let def = self
                .cached_definition(
                    &format!("dependency:{key}:{}", version.checksum),
                    &version.definition,
                )
                .await?;
            plugin_types.extend(
                def.nodes
                    .iter()
                    .filter_map(flow_domain::Node::plugin_type)
                    .map(str::to_owned),
            );
            if key == root_key && def.semantics == 1 {
                return Ok((selected, root.definition, None, plugin_types));
            }
            if let Some(selection) = &def.runs_on {
                let tags = agent_selection
                    .get_or_insert_with(|| flow_domain::model::AgentSelection { tags: Vec::new() });
                tags.tags.extend(selection.tags.iter().cloned());
            }
            for node in &def.nodes {
                if node.kind() != Some(flow_domain::NodeType::SubWorkflow) {
                    continue;
                }
                let child = node.params["workflow_id"]
                    .as_str()
                    .filter(|s| !s.contains("${"))
                    .ok_or_else(|| {
                        Error::Invalid("semantics 2 requires a static child workflow_id".into())
                    })?;
                let selected = node
                    .params
                    .get("version")
                    .map(|v| {
                        v.as_u64().ok_or_else(|| {
                            Error::Invalid("child version must be an integer".into())
                        })
                    })
                    .transpose()?;
                let version = self.published_definition(child, selected).await.map_err(
                    |error| match error {
                        JournalError::Journal(Error::NotFound(_)) => JournalError::Journal(
                            Error::Invalid("child published definition missing".into()),
                        ),
                        other => other,
                    },
                )?;
                let child_key = format!("{child}@{}", version.version);
                let unseen = !definitions.contains_key(&child_key);
                if unseen && definitions.len() >= 128 {
                    return Err(
                        Error::Limit("dependency closure exceeds 128 definitions".into()).into(),
                    );
                }
                let child_version = unseen.then_some(version);
                bindings.insert(format!("{key}/{}", node.id), child_key.clone());
                if let Some(version) = child_version {
                    definitions.insert(child_key.clone(), version);
                    todo.push(child_key);
                }
            }
        }
        if let Some(selection) = &mut agent_selection {
            selection.tags.sort_unstable();
            selection.tags.dedup();
        }
        Ok((
            selected,
            root.definition,
            Some(ExecutionSnapshot {
                agent_selection,
                agent_assignment: None,
                offline_grant: None,
                environment: None,
                runtime: flow_dispatcher::execution_protocol::contract::RUNTIME_ID.into(),
                clock_ms: chrono::Utc::now().timestamp_millis(),
                seed: crate::journal_commands::id(),
                path: Vec::new(),
                definitions,
                bindings,
                regression: None,
                correlation_id: None,
                agent: self.harness_agent_config(),
                agent_plugin: self.harness_agent_meta().map(|meta| {
                    flow_domain::journal_state::AgentPluginSnapshot {
                        id: meta.id,
                        version: meta.version,
                        ui: meta.ui,
                        permissions: meta.permissions,
                        content_hash: meta.content_hash,
                    }
                }),
                plugins: Vec::new(),
            }),
            plugin_types,
        ))
    }

    /// Caller holds workflow_metadata read guard across the complete dependency
    /// closure. Old explicitly pinned versions are read cold, not cached forever.
    async fn published_definition(
        &self,
        workflow: &str,
        version: Option<u64>,
    ) -> Result<flow_domain::journal_state::DefinitionVersion, JournalError> {
        let selected = self
            .inspect_committed(|state| {
                let metadata = state
                    .workflows
                    .get(workflow)
                    .filter(|w| !w.deleted)
                    .ok_or_else(|| Error::NotFound("workflow not found".into()))?;
                version
                    .or_else(|| {
                        metadata
                            .versions
                            .values()
                            .rev()
                            .find(|v| v.published)
                            .map(|v| v.version)
                    })
                    .ok_or_else(|| Error::Invalid("no published version".into()))
            })
            .await?;
        let definition = self
            .definition_version(workflow, Some(selected))
            .await?
            .ok_or_else(|| Error::NotFound("workflow version not found".into()))?;
        if !definition.published {
            return Err(Error::Invalid("version not published".into()).into());
        }
        Ok(definition)
    }
}
