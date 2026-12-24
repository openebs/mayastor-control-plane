pub struct NodeDrain {}
pub struct NodeDrains {}
pub struct PoolDrain {}
pub struct PoolDrains {}

use async_trait::async_trait;
use openapi::models::{CordonDrainState, PoolDrainStats};
use prettytable::Row;

use crate::{
    operations::{Get, List, PluginResult},
    resources::{
        error::Error,
        node::{node_display_print, node_display_print_one, NodeDisplayFormat},
        utils::{optional_cell, print_table, CreateRow, GetHeaderRow, OutputFormat},
        NodeId, PoolId,
    },
    rest_wrapper::RestClient,
};

#[async_trait(?Send)]
impl Get for NodeDrain {
    type ID = NodeId;
    async fn get(id: &Self::ID, output: &OutputFormat) -> PluginResult {
        match RestClient::client().nodes_api().get_node(id).await {
            Ok(node) => node_display_print_one(node.into_body(), output, NodeDisplayFormat::Drain),
            Err(e) => {
                return Err(Error::GetNodeError {
                    id: id.to_string(),
                    source: e,
                });
            }
        }
        Ok(())
    }
}

#[async_trait(?Send)]
impl List for NodeDrains {
    async fn list(output: &OutputFormat) -> PluginResult {
        match RestClient::client().nodes_api().get_nodes(None).await {
            Ok(nodes) => {
                // iterate through the nodes and filter for only those that have drain labels
                // then print with the format NodeDisplayFormat::Drain
                let nodelist = nodes.into_body();
                let mut filteredlist = nodelist;
                // remove nodes with no drain labels
                filteredlist.retain(|i| {
                    i.spec.is_some()
                        && match &i.spec.as_ref().unwrap().cordondrainstate {
                            Some(ds) => match ds {
                                CordonDrainState::cordonedstate(_) => false,
                                CordonDrainState::drainingstate(_) => true,
                                CordonDrainState::drainedstate(_) => true,
                            },
                            None => false,
                        }
                });
                node_display_print(filteredlist, output, NodeDisplayFormat::Drain);
            }
            Err(e) => {
                return Err(Error::ListNodesError { source: e });
            }
        }
        Ok(())
    }
}

impl GetHeaderRow for openapi::models::PoolDrain {
    fn get_header_row(&self) -> Row {
        row![
            "ID",
            "PHASE",
            "REASON",
            "REPLICAS",
            "SNAPSHOTS",
            "ALLOCATED"
        ]
    }
}

/// Pool drain progress, displayed as a single row of columns.
/// The full state, including the moving replicas, is available in the json/yaml output.
impl CreateRow for openapi::models::PoolDrain {
    fn row(&self) -> Row {
        let state = &self.state;
        let initial = state.initial.as_ref();
        let current = state.current.as_ref();
        let pair = |value: fn(&PoolDrainStats) -> String| {
            format!(
                "{}/{}",
                optional_cell(initial.map(value)),
                optional_cell(current.map(value))
            )
        };
        row![
            self.id,
            state.phase,
            optional_cell(state.reason),
            pair(|u| u.replica_count.to_string()),
            pair(|u| u.snapshot_count.to_string()),
            pair(|u| ::utils::bytes::into_human(u.used)),
        ]
    }
}

#[async_trait(?Send)]
impl Get for PoolDrain {
    type ID = PoolId;
    async fn get(id: &Self::ID, output: &OutputFormat) -> PluginResult {
        let drain = RestClient::client()
            .pools_api()
            .get_drain_pool(id)
            .await
            .map_err(|source| Error::GetPoolDrainError {
                id: id.to_string(),
                source,
            })?
            .into_body();
        print_table(output, drain);
        Ok(())
    }
}

#[async_trait(?Send)]
impl List for PoolDrains {
    async fn list(output: &OutputFormat) -> PluginResult {
        let drains = RestClient::client()
            .pools_api()
            .get_drain_pools()
            .await
            .map_err(|source| Error::ListPoolDrainsError { source })?
            .into_body();
        print_table(output, drains);
        Ok(())
    }
}
