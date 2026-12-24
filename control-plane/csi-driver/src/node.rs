/// Our control plane's node plugin service, which runs within the node-plugin csi driver container.
pub mod internal {
    pub use grpc::csi_node_plugin::*;
}
