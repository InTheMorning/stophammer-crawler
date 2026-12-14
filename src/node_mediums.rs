//! Read the group admissions that the node exposes for one crawler pass.

use serde::Deserialize;
use stophammer_parser::medium_group::{self, Admission, MediumGroup, NodeMedium};

#[derive(Debug, Deserialize)]
struct NodeInfoResponse {
    mediums: Option<Vec<NodeMedium>>,
}

/// The groups and admissions that one pass reads from its node.
#[derive(Debug, Clone)]
pub(crate) struct NodeMediums(Vec<NodeMedium>);

impl NodeMediums {
    /// Parse the discovery groups, which default to `music`.
    pub(crate) fn discover_groups_from_env() -> Result<Vec<MediumGroup>, String> {
        parse_discover_groups(std::env::var("DISCOVER_GROUPS").ok().as_deref())
    }

    #[cfg(test)]
    pub(crate) fn from_entries(entries: Vec<NodeMedium>) -> Self {
        Self(entries)
    }
    pub(crate) fn default_node() -> Self {
        Self(medium_group::node_mediums_or_default(None))
    }
    /// Read `GET /node/info`; older nodes default to `music/open`.
    pub(crate) async fn read(client: &reqwest::Client, origin: &str) -> Result<Self, String> {
        let response = client
            .get(format!("{origin}/node/info"))
            .send()
            .await
            .map_err(|err| format!("GET /node/info failed: {err}"))?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(format!("GET /node/info returned {status}: {body}"));
        }
        let info = response
            .json::<NodeInfoResponse>()
            .await
            .map_err(|err| format!("GET /node/info returned an unreadable body: {err}"))?;
        Ok(Self(medium_group::node_mediums_or_default(info.mediums)))
    }

    pub(crate) fn is_open_medium(&self, raw: &str) -> bool {
        let medium_group::MediumClass::Group(group) = medium_group::classify(Some(raw)) else {
            return false;
        };
        self.0
            .iter()
            .any(|entry| entry.group == group.name() && entry.admission == Admission::Open)
    }

    pub(crate) fn is_open_group(&self, group: MediumGroup) -> bool {
        self.0
            .iter()
            .any(|entry| entry.group == group.name() && entry.admission == Admission::Open)
    }

    pub(crate) fn open_groups(&self) -> impl Iterator<Item = MediumGroup> + '_ {
        MediumGroup::ALL
            .into_iter()
            .filter(|group| self.is_open_group(*group))
    }

    pub(crate) fn feeds_recent_path(group: MediumGroup) -> String {
        if group == MediumGroup::Music {
            "/v1/feeds/recent".to_string()
        } else {
            format!("/{}/v1/feeds/recent", group.name())
        }
    }

    pub(crate) fn selects_medium(&self, medium: &str) -> bool {
        matches!(
            medium_group::classify(Some(medium)),
            medium_group::MediumClass::Publisher | medium_group::MediumClass::Person
        ) || self.is_open_medium(medium)
    }
}

fn parse_discover_groups(value: Option<&str>) -> Result<Vec<MediumGroup>, String> {
    let value = value.unwrap_or("music");
    let mut groups = Vec::new();
    for name in value.split(',').map(str::trim) {
        let group = MediumGroup::from_name(name)
            .ok_or_else(|| format!("DISCOVER_GROUPS has unknown group: {name}"))?;
        if !groups.contains(&group) {
            groups.push(group);
        }
    }
    if groups.is_empty() {
        return Err("DISCOVER_GROUPS must name at least one group".to_string());
    }
    Ok(groups)
}

#[cfg(test)]
mod tests {
    use super::parse_discover_groups;
    use stophammer_parser::medium_group::MediumGroup;

    #[test]
    fn selects_person_without_an_open_group() {
        let groups = super::NodeMediums::from_entries(Vec::new());
        for medium in ["person", " Person ", "PERSON", "publisher"] {
            assert!(groups.selects_medium(medium));
        }
        assert!(!groups.selects_medium("music"));
    }

    #[test]
    fn discover_groups_defaults_to_music() {
        assert_eq!(parse_discover_groups(None), Ok(vec![MediumGroup::Music]));
    }

    #[test]
    fn discover_groups_accepts_comma_separated_group_names() {
        assert_eq!(
            parse_discover_groups(Some("music,podcast")),
            Ok(vec![MediumGroup::Music, MediumGroup::Podcast])
        );
    }

    #[test]
    fn discover_groups_rejects_unknown_names() {
        assert!(parse_discover_groups(Some("music,video")).is_err());
    }
}
