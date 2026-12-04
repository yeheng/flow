//! Managed worker plugin inventory carried in existing v8 capability vectors.

/// Optional v8 advertisement. An absent inventory denotes an older peer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CustomNodeInventory {
    entries: std::collections::BTreeMap<String, (String, String)>,
}

impl CustomNodeInventory {
    pub fn entries(&self) -> impl Iterator<Item = (&str, &str, &str)> {
        self.entries
            .iter()
            .map(|(node, (id, hash))| (node.as_str(), id.as_str(), hash.as_str()))
    }

    pub const MAX_ENTRIES: usize = 256;
    const MARKER: &'static str = "plugin-inventory-v1";
    const PREFIX: &'static str = "plugin-node-v1:";

    pub fn insert(&mut self, node: &str, id: &str, hash: &str) -> Result<(), &'static str> {
        let name = |value: &str| {
            !value.is_empty()
                && value.len() <= 128
                && value
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        };
        if !name(node)
            || !name(id)
            || hash.len() != 64
            || !hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err("invalid custom-node inventory identity");
        }
        if self.entries.len() >= Self::MAX_ENTRIES || self.entries.contains_key(node) {
            return Err("custom-node inventory exceeds its limit or repeats a node type");
        }
        self.entries.insert(node.into(), (id.into(), hash.into()));
        Ok(())
    }

    pub fn from_capabilities(capabilities: &[String]) -> Result<Option<Self>, &'static str> {
        let has_marker = capabilities.iter().any(|value| value == Self::MARKER);
        let mut inventory = Self::default();
        for entry in capabilities
            .iter()
            .filter_map(|value| value.strip_prefix(Self::PREFIX))
        {
            let mut parts = entry.splitn(3, ':');
            let (Some(node), Some(id), Some(hash)) = (parts.next(), parts.next(), parts.next())
            else {
                return Err("malformed custom-node inventory entry");
            };
            if !has_marker {
                return Err("custom-node inventory marker missing");
            }
            inventory.insert(node, id, hash)?;
        }
        Ok(has_marker.then_some(inventory))
    }

    pub fn capabilities(&self) -> impl Iterator<Item = String> + '_ {
        std::iter::once(Self::MARKER.to_owned()).chain(
            self.entries
                .iter()
                .map(|(node, (id, hash))| format!("{}{node}:{id}:{hash}", Self::PREFIX)),
        )
    }

    pub fn matches(&self, node: &str, id: &str, hash: &str) -> bool {
        self.entries
            .get(node)
            .is_some_and(|(actual_id, actual_hash)| actual_id == id && actual_hash == hash)
    }
}

/// A probe result and the shared publication revision visible when probing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CustomNodeOffer {
    pub inventory: Option<CustomNodeInventory>,
    pub revision: Option<String>,
}

impl CustomNodeOffer {
    const PREFIX: &'static str = "plugin-revision-v1:";

    pub fn from_capabilities(capabilities: &[String]) -> Result<Self, &'static str> {
        let inventory = CustomNodeInventory::from_capabilities(capabilities)?;
        let mut revision = None;
        for token in capabilities
            .iter()
            .filter_map(|cap| cap.strip_prefix(Self::PREFIX))
        {
            if inventory.is_none()
                || revision.is_some()
                || token.is_empty()
                || token.len() > 64
                || !token
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
            {
                return Err("invalid custom-node publication revision");
            }
            revision = Some(token.to_owned());
        }
        Ok(Self {
            inventory,
            revision,
        })
    }

    pub fn capabilities(&self) -> impl Iterator<Item = String> + '_ {
        self.inventory
            .iter()
            .flat_map(CustomNodeInventory::capabilities)
            .chain(
                self.revision
                    .iter()
                    .map(|revision| format!("{}{revision}", Self::PREFIX)),
            )
    }
}

#[cfg(test)]
mod custom_node_inventory_tests {
    use super::{CustomNodeInventory, CustomNodeOffer};

    #[test]
    fn publication_revision_requires_an_inventory() {
        let offer = CustomNodeOffer {
            inventory: Some(CustomNodeInventory::default()),
            revision: Some("1234-abcd".into()),
        };
        let caps: Vec<_> = offer.capabilities().collect();
        assert_eq!(CustomNodeOffer::from_capabilities(&caps), Ok(offer));
        assert_eq!(
            CustomNodeOffer::from_capabilities(&[]),
            Ok(CustomNodeOffer::default())
        );
        assert!(CustomNodeOffer::from_capabilities(&caps[1..]).is_err());
    }

    #[test]
    fn inventory_distinguishes_legacy_empty_and_exact_matches() {
        assert_eq!(CustomNodeInventory::from_capabilities(&[]), Ok(None));
        let empty = CustomNodeInventory::default();
        let caps: Vec<_> = empty.capabilities().collect();
        assert_eq!(
            CustomNodeInventory::from_capabilities(&caps),
            Ok(Some(empty))
        );

        let hash = "3".repeat(64);
        let mut inventory = CustomNodeInventory::default();
        inventory.insert("ocr", "vision", &hash).unwrap();
        assert!(inventory.matches("ocr", "vision", &hash));
        assert!(!inventory.matches("ocr", "vision", &"4".repeat(64)));

        let mut caps: Vec<_> = inventory.capabilities().collect();
        assert_eq!(
            CustomNodeInventory::from_capabilities(&caps),
            Ok(Some(inventory))
        );
        assert!(CustomNodeInventory::from_capabilities(&caps[1..]).is_err());
        caps.push(caps[1].clone());
        assert!(CustomNodeInventory::from_capabilities(&caps).is_err());
    }
}
