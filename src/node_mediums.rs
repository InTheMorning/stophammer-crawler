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
        medium.eq_ignore_ascii_case("publisher") || self.is_open_medium(medium)
    }
}
