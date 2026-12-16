fn main() {
    tonic_build::configure()
        // NvmeSmartInfo is much larger than AtaSmartInfo, but boxing it would leak into every consumer.
        .type_attribute(
            ".v1.pool.SmartDataInfo.protocol",
            "#[allow(clippy::large_enum_variant)]",
        )
        // A pair dwarfs the ReplyError it shares its oneof with, as every error-carrying
        // reply does; boxing it would leak into every consumer for no gain.
        .type_attribute(
            ".v1.dr.ClusterPairReply.reply",
            "#[allow(clippy::large_enum_variant)]",
        )
        .type_attribute(
            ".v1.dr.ClusterPairsReply.reply",
            "#[allow(clippy::large_enum_variant)]",
        )
        .type_attribute(
            ".v1.dr.VolumeReply.reply",
            "#[allow(clippy::large_enum_variant)]",
        )
        .type_attribute(
            ".v1.dr.VolumesReply.reply",
            "#[allow(clippy::large_enum_variant)]",
        )
        .type_attribute(
            ".v1.dr.PointReply.reply",
            "#[allow(clippy::large_enum_variant)]",
        )
        // A pair's keys, and the mover's job with the store's keys and its CA as kilobytes of
        // PEM, get a hand-written Debug in `crate::dr` and `crate::dr_mover`, so neither the
        // secret nor the PEM reaches a log by way of a span.
        // A mover keys its jobs by what they move; this reaches the types nested in it too.
        .type_attribute(".v1.dr_mover.JobId", "#[derive(Eq, Hash)]")
        .skip_debug(".v1.dr.S3Keys")
        .skip_debug(".v1.dr_mover.StoreKeys")
        .skip_debug(".v1.dr_mover.Store")
        .compile_protos(
            &[
                "proto/v1/pool/pool.proto",
                "proto/v1/replica/replica.proto",
                "proto/v1/misc/common.proto",
                "proto/v1/nexus/nexus.proto",
                "proto/v1/volume/volume.proto",
                "proto/v1/node/target_node.proto",
                "proto/v1/blockdevice/blockdevice.proto",
                "proto/v1/registry/registry.proto",
                "proto/v1/jsongrpc/jsongrpc.proto",
                "proto/v1/watch/watch.proto",
                "proto/v1/ha/cluster_agent.proto",
                "proto/v1/ha/node_agent.proto",
                "proto/v1/ha/csi_node_nvme.proto",
                "proto/v1/snapshot/snapshot.proto",
                "proto/v1/node/app_node.proto",
                "proto/v1/registration/app_node_registration.proto",
                "proto/v1/dr/dr.proto",
                "proto/v1/dr/mover.proto",
            ],
            &["proto/"],
        )
        .unwrap();
}
