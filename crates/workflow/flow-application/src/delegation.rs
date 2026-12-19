//! Whole-run admission. Snapshot filtering is advisory. Ownership evidence
//! must be read in the transaction that releases an earlier assignment.
use flow_domain::journal_state::Run;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CustomNodeOffer {
    pub node_type: String,
    pub package_id: String,
    pub content_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentReport {
    pub runtime: String,
    pub slots: u32,
    pub tags: Vec<String>,
    pub custom_nodes: Vec<CustomNodeOffer>,
}

impl AgentReport {
    pub fn validate(&self) -> Result<(), &'static str> {
        if !valid_name(&self.runtime)
            || !(1..=256).contains(&self.slots)
            || self.tags.len() > 128
            || self.custom_nodes.len() > 256
            || self
                .tags
                .iter()
                .any(|tag| !valid_tag(tag) || !(tag.starts_with("os:") || tag.starts_with("arch:")))
            || self.custom_nodes.iter().any(|node| {
                !valid_name(&node.node_type)
                    || !valid_name(&node.package_id)
                    || !valid_digest(&node.content_hash)
            })
        {
            return Err("invalid workflow agent capability report");
        }
        let mut node_types = std::collections::BTreeSet::new();
        if self
            .custom_nodes
            .iter()
            .any(|node| !node_types.insert(&node.node_type))
        {
            return Err("duplicate custom node in workflow agent capability report");
        }
        Ok(())
    }

    pub fn offered_tags(&self) -> impl Iterator<Item = String> + '_ {
        self.tags.iter().cloned().chain(
            self.custom_nodes
                .iter()
                .map(|node| format!("custom-node:{}", node.package_id)),
        )
    }
}

pub fn valid_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

pub fn valid_tag(value: &str) -> bool {
    value.len() <= 256
        && value
            .split_once(':')
            .is_some_and(|(key, value)| valid_name(key) && valid_name(value))
}

pub fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

pub struct DelegationService<'a> {
    agent: &'a str,
    report: &'a AgentReport,
    tags: BTreeSet<String>,
    owners: HashMap<String, String>,
    allowed: HashSet<(&'a str, &'a str)>,
    slots: u32,
}

impl<'a> DelegationService<'a> {
    /// The configured quota and advertised capacity are independent ceilings.
    pub fn available_limit(report: &AgentReport, limit: u32, used: usize) -> Option<u32> {
        let slots = limit.min(report.slots);
        (used < slots as usize).then_some(slots)
    }

    pub fn for_pickup(
        agent: &'a str,
        report: &'a AgentReport,
        labels: &[String],
        limit: u32,
        owners: HashMap<String, String>,
        allowed: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Option<Self> {
        let used = owners
            .values()
            .filter(|owner| owner.as_str() == agent)
            .count();
        let slots = Self::available_limit(report, limit, used)?;
        Some(Self {
            agent,
            report,
            slots,
            owners,
            allowed: allowed.into_iter().collect(),
            tags: report
                .offered_tags()
                .chain(labels.iter().cloned())
                .collect(),
        })
    }

    pub fn slots(&self) -> u32 {
        self.slots
    }

    fn available(&self, id: &str, workflow: &str) -> bool {
        self.allowed.contains(&(self.agent, workflow))
            && !self
                .owners
                .get(id)
                .is_some_and(|owner| self.allowed.contains(&(owner.as_str(), workflow)))
    }

    pub fn accepts(&self, run: &Run) -> bool {
        self.available(&run.run_id, &run.workflow_id)
            && matches_requirements(run, self.report, &self.tags)
    }
}

/// Snapshot of the root command queue and trigger in the lease transaction.
pub struct LeaseEvidence {
    pub root_started: bool,
    pub pending_command: bool,
    pub pending_cancel: bool,
}

impl LeaseEvidence {
    /// Before first execution, deliver all root commands in order. Renewals
    /// may overlap ordinary delivery, but must never bypass a queued cancel.
    pub fn blocks_execution(&self) -> bool {
        self.pending_cancel || (!self.root_started && self.pending_command)
    }
}

/// An old approval is reusable only for the identical operation fingerprint.
/// A new or pending request still has to pass the normal policy evaluation.
#[derive(Debug, PartialEq, Eq)]
pub enum OperationReview {
    Evaluate,
    Approved,
    Reject,
}

impl OperationReview {
    pub fn from_prior(fingerprint: &str, prior: Option<(&str, &str)>) -> Self {
        match prior {
            None => Self::Evaluate,
            Some((old, _)) if old != fingerprint => Self::Reject,
            Some((_, "approved" | "granted")) => Self::Approved,
            Some((_, "pending")) => Self::Evaluate,
            Some(_) => Self::Reject,
        }
    }
}

/// A received offer may be reassigned only before any execution authority was issued.
pub struct OwnerEvidence {
    pub finished: bool,
    pub offline_grant: bool,
    pub permission: bool,
    pub triggered: bool,
    pub operation_grant: bool,
}

impl OwnerEvidence {
    pub fn reclaimable(&self, owner: &str, candidate: &str) -> bool {
        owner != candidate
            && !self.finished
            && !self.offline_grant
            && !self.permission
            && !self.triggered
            && !self.operation_grant
    }
}

fn matches_requirements(
    run: &Run,
    report: &AgentReport,
    tags: &std::collections::BTreeSet<String>,
) -> bool {
    let Some(snapshot) = &run.execution else {
        return false;
    };
    let Some(selection) = &snapshot.agent_selection else {
        return false;
    };
    report.runtime == snapshot.runtime
        && selection.tags.iter().all(|tag| tags.contains(tag))
        && run
            .plugin_bindings
            .iter()
            .flat_map(|bindings| bindings.iter())
            .all(|(kind, binding)| {
                report.custom_nodes.iter().any(|node| {
                    node.node_type == *kind
                        && node.package_id == binding.plugin_id
                        && node.content_hash == binding.content_hash
                })
            })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn root_commands_gate_first_execution_and_cancel_blocks_renewal() {
        for root_started in [false, true] {
            let mut evidence = LeaseEvidence {
                root_started,
                pending_command: false,
                pending_cancel: false,
            };
            assert!(!evidence.blocks_execution());
            evidence.pending_command = true;
            assert_eq!(evidence.blocks_execution(), !root_started);
            evidence.pending_cancel = true;
            assert!(evidence.blocks_execution());
        }
    }

    #[test]
    fn approval_cannot_cross_operation_fingerprints() {
        use OperationReview::*;
        assert_eq!(OperationReview::from_prior("new", None), Evaluate);
        for (decision, expected) in [
            ("approved", Approved),
            ("granted", Approved),
            ("pending", Evaluate),
            ("denied", Reject),
            ("unknown", Reject),
        ] {
            assert_eq!(
                OperationReview::from_prior("new", Some(("new", decision))),
                expected
            );
            assert_eq!(
                OperationReview::from_prior("new", Some(("old", decision))),
                Reject
            );
        }
    }

    #[test]
    fn any_authority_prevents_reassignment() {
        for flags in 0..32 {
            let facts = OwnerEvidence {
                finished: flags & 1 != 0,
                offline_grant: flags & 2 != 0,
                permission: flags & 4 != 0,
                triggered: flags & 8 != 0,
                operation_grant: flags & 16 != 0,
            };
            assert_eq!(facts.reclaimable("old", "new"), flags == 0);
            assert!(!facts.reclaimable("old", "old"));
        }
    }

    #[test]
    fn pickup_respects_both_limits_and_current_permissions() {
        let report = AgentReport {
            runtime: "test".into(),
            slots: 2,
            tags: vec![],
            custom_nodes: vec![],
        };
        let owners = HashMap::from([
            ("r".to_string(), "old".to_string()),
            ("other".into(), "new".into()),
        ]);
        let allowed = [("old", "w"), ("new", "w"), ("new", "w2")];
        assert!(
            DelegationService::for_pickup("new", &report, &[], 1, owners.clone(), allowed)
                .is_none()
        );
        let view = DelegationService::for_pickup("new", &report, &[], 3, owners, allowed).unwrap();
        assert_eq!(view.slots(), 2);
        assert!(!view.available("r", "w"));
        assert!(view.available("r", "w2"));
        assert!(!view.available("r", "forbidden"));
    }
}
