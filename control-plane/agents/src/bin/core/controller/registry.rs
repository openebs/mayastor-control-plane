//! Registry containing all io-engine instances which register themselves via the
//! `Register` Message.
//! Said instances may also send `Deregister` to unregister themselves
//! during node/pod shutdown/restart. When this happens the node state is
//! set as `Unknown`. It's TBD how to detect when a node is really going
//! away for good.
//!
//! An io-engine instance sends `Register` every N seconds as sort of a keep
//! alive message.
//! A watchful watchdog is started for each node and it will change the
//! state of said node to `Offline` if it is not petted before its
//! `deadline`.
//!
//! Each instance also contains the known nexus, pools and replicas that live in
//! said instance.
use super::{resources::operations_helper::*, wrapper::NodeWrapper};
use crate::{
    controller::{
        pstor_cache::PStorCache,
        reconciler::ReconcilerControl,
        resources::VolumeHealthWatcher,
        task_poller::{PollEvent, PollTriggerEvent},
        wrapper::InternalOps,
    },
    SimArgs, ThinArgs,
};
use agents::errors::SvcError;
use grpc::tls::IoEngineTls;
use std::{
    collections::HashMap,
    future::Future,
    ops::{Deref, DerefMut},
    sync::Arc,
};
use stor_port::{
    pstor::{
        detect_product_v1_prefix, etcd::Etcd, Error as StoreError, ObjectKey, StorableObject,
        Store, StoreKey, StoreKv, StoreObj,
    },
    types::v0::{
        store::{
            nexus_persistence::{delete_all_v1_nexus_info, NexusInfo},
            pool::POOL_BS_CLUSTER_SIZE_DEFAULT,
            registry::{ControlPlaneService, CoreRegistryConfig, NodeRegistration},
            volume::InitiatorAC,
        },
        transport::{DeregisterAppNode, HostNqn, NexusVersion, NodeId, RegisterAppNode},
    },
    HostAccessControl,
};
use tokio::sync::{watch, Mutex, RwLock};
use tracing::warn;

/// Registry containing all io-engine instances (aka nodes).
#[derive(Clone, Debug)]
pub(crate) struct Registry {
    inner: Arc<RegistryInner<Etcd>>,
}

/// Map that stores the actual state of the nodes.
pub(crate) type NodesMapLocked = Arc<RwLock<HashMap<NodeId, Arc<RwLock<NodeWrapper>>>>>;

impl Deref for Registry {
    type Target = Arc<RegistryInner<Etcd>>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

/// Number of rebuilds.
pub(crate) type NumRebuilds = u32;

#[derive(Debug)]
struct StoreWrite {
    /// A prefix deletion conflicts with every mutation.
    key: Option<String>,
    /// The request holds the only receiver until it completes or is cancelled.
    completion: watch::Sender<()>,
}

/// Generic Registry Inner with a Store trait.
#[derive(Debug)]
pub(crate) struct RegistryInner<S: Store> {
    /// the actual state of the nodes.
    nodes: NodesMapLocked,
    /// spec (aka desired state) of the various resources.
    specs: ResourceSpecsLocked,
    health: Option<VolumeHealthWatcher>,
    /// period to refresh the cache.
    cache_period: std::time::Duration,
    store: Arc<Mutex<S>>,
    /// Pending store mutations in arrival order.
    store_writes: parking_lot::Mutex<Vec<StoreWrite>>,
    /// store gRPC operation timeout.
    store_timeout: std::time::Duration,
    /// reconciliation period when no work is being done.
    reconcile_idle_period: std::time::Duration,
    /// reconciliation period when work is pending.
    reconcile_period: std::time::Duration,
    /// The duration for which the reconciler waits for the replica to
    /// be healthy again before attempting to online the faulted child.
    faulted_child_wait_period: Option<std::time::Duration>,
    /// When the pool creation gRPC times out, the actual call in the io-engine
    /// may still progress.
    /// We wait up to this period before considering the operation a failure and
    /// GC'ing the pool.
    pool_async_creat_tmo: std::time::Duration,
    /// Disable partial rebuild for volume targets.
    disable_partial_rebuild: bool,
    /// Disable nvmf target access control gates.
    disable_target_acc: bool,
    reconciler: ReconcilerControl,
    config: parking_lot::RwLock<CoreRegistryConfig>,
    /// system-wide maximum number of concurrent rebuilds allowed.
    max_rebuilds: Option<NumRebuilds>,
    /// The maximum number of concurrent create volume requests.
    create_volume_limit: usize,
    /// Enablement of host access control.
    host_acl: Vec<HostAccessControl>,
    /// Check for the legacy product version's key prefix present.
    legacy_prefix_present: bool,
    /// Thin provisioning parameters.
    thin_args: ThinArgs,
    /// Check if the HA feature is enabled.
    ha_disabled: bool,
    /// Etcd max page size.
    etcd_max_page_size: i64,
    /// Allow pool creation using non-persistent devlinks.
    allow_non_persistent_devlinks: bool,
    /// Prefer encrypted pools for volume replicas.
    encrypted_pools_soft_scheduling: bool,
    /// Blobstore cluster size(in bytes) required for pool creation and replica scheduling.
    /// This is not per-pool.
    pool_cluster_size: Option<u32>,
    deprecated_access_mode: bool,
    /// Running in simulation mode.
    sim_args: Option<SimArgs>,
    /// Enable the OfflineRebuildReconciler. Off by default until the
    /// feature is fully tested and ready for general use.
    offline_rebuild_enabled: bool,
    /// Grace period before initiating an offline rebuild for a degraded
    /// unpublished volume. Prevents unnecessary rebuilds for transient failures.
    offline_rebuild_grace_period: std::time::Duration,
    /// Cap on offline rebuilds running at once, so they cannot consume every
    /// slot allowed by `max_rebuilds` and starve published volumes.
    max_offline_rebuilds: Option<NumRebuilds>,
    /// The maximum number of concurrent pool drain allowed.
    max_concurrent_pool_drain: u16,
    /// The gRPC TLS client policy towards the io-engines.
    grpc_tls: IoEngineTls,
    /// Number of replicas can be moved concurrently from a pool during drain process.
    pool_replica_move_limit: u32,
}

impl Registry {
    /// Create a new registry with the `cache_period` to reload the cache, the
    /// `store_url` to connect to, a `store_timeout` for store operations
    /// and a `reconcile_period` for reconcile operations.
    /// todo: move cmdline args into it's own config container.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn new(
        cache_period: std::time::Duration,
        store_url: String,
        store_timeout: std::time::Duration,
        store_lease_tll: std::time::Duration,
        reconcile_period: std::time::Duration,
        reconcile_idle_period: std::time::Duration,
        faulted_child_wait_period: Option<std::time::Duration>,
        pool_async_creat_tmo: std::time::Duration,
        disable_partial_rebuild: bool,
        disable_target_acc: bool,
        max_rebuilds: Option<NumRebuilds>,
        create_volume_limit: usize,
        host_acl: Vec<HostAccessControl>,
        thin_args: ThinArgs,
        ha_enabled: bool,
        etcd_max_page_size: i64,
        no_volume_health: bool,
        allow_non_persistent_devlinks: bool,
        encrypted_pools_soft_scheduling: bool,
        pool_cluster_size: Option<u32>,
        deprecated_access_mode: bool,
        sim_args: Option<SimArgs>,
        offline_rebuild_enabled: bool,
        offline_rebuild_grace_period: std::time::Duration,
        max_offline_rebuilds: Option<NumRebuilds>,
        max_concurrent_pool_drain: u16,
        grpc_tls: IoEngineTls,
        pool_replica_move_limit: u32,
    ) -> Result<Self, SvcError> {
        let store_endpoint = Self::format_store_endpoint(&store_url);
        tracing::info!("Connecting to persistent store at {}", store_endpoint);
        let mut store = Etcd::new_leased(
            [&store_endpoint],
            ControlPlaneService::CoreAgent.to_string(),
            store_lease_tll,
        )
        .await
        .map_err(|error| StoreError::Generic {
            source: Box::new(error),
            description: "Could not connect to the persistent store".to_string(),
        })?;

        tracing::info!("Connected to persistent store at {}", store_endpoint);

        // Check for the product v1 prefix presence.
        let legacy_prefix_present =
            detect_product_v1_prefix(&mut store)
                .await
                .map_err(|error| StoreError::Generic {
                    source: Box::new(error),
                    description: "Product v1 prefix detection failed".to_string(),
                })?;

        let mut registry = Self {
            inner: Arc::new(RegistryInner {
                nodes: Default::default(),
                store_writes: Default::default(),
                specs: ResourceSpecsLocked::new(),
                health: if no_volume_health {
                    None
                } else {
                    Some(VolumeHealthWatcher::new(&store))
                },
                cache_period,
                store: Arc::new(Mutex::new(store.clone())),
                store_timeout,
                reconcile_period,
                reconcile_idle_period,
                faulted_child_wait_period,
                pool_async_creat_tmo,
                disable_partial_rebuild,
                disable_target_acc,
                reconciler: ReconcilerControl::new(),
                config: parking_lot::RwLock::new(
                    Self::get_config(&mut store, legacy_prefix_present)
                        .await
                        .map_err(|error| StoreError::Generic {
                            source: Box::new(error),
                            description: "Could not get the config".to_string(),
                        })?,
                ),
                max_rebuilds,
                create_volume_limit,
                host_acl,
                legacy_prefix_present,
                thin_args,
                ha_disabled: ha_enabled,
                etcd_max_page_size,
                allow_non_persistent_devlinks,
                encrypted_pools_soft_scheduling,
                pool_cluster_size: pool_cluster_size.or(Some(POOL_BS_CLUSTER_SIZE_DEFAULT)),
                deprecated_access_mode,
                sim_args,
                offline_rebuild_enabled,
                offline_rebuild_grace_period,
                max_offline_rebuilds,
                max_concurrent_pool_drain,
                grpc_tls,
                pool_replica_move_limit,
            }),
        };
        registry.init().await?;

        // Disable v1 compat if nexus_info keys are migrated.
        if registry.config().mayastor_compat_v1() && registry.nexus_info_v1_migrated().await? {
            // Delete the v1 nexus_info keys by brute force.
            delete_all_v1_nexus_info(&mut store, etcd_max_page_size)
                .await
                .map_err(|error| StoreError::Generic {
                    source: Box::new(error),
                    description: "Deletion of the v1 nexus_info failed".to_string(),
                })?;
            // Disable the v1 compat mode.
            registry
                .disable_v1_compat(&mut store)
                .await
                .map_err(|error| StoreError::Generic {
                    source: Box::new(error),
                    description: "Disabling of the v1 compatibility mode failed".to_string(),
                })?;
        }

        registry.update_label_version_(&mut store).await?;

        Ok(registry)
    }

    /// Reconcile the configuration if it is dirty.
    pub(crate) async fn reconcile_dirty_config(&self) -> bool {
        let config = {
            let config = self.config();
            if !config.is_dirty() {
                return false;
            }
            config.clone()
        };
        let store = self.store.clone();
        let mut store = store.lock().await;
        self.update_config(config, store.deref_mut()).await.is_err()
    }

    /// Probe all nodes and update the label version to the minimum version of all nodes.
    pub(crate) async fn update_label_version(&self) -> Result<(), SvcError> {
        let store = self.store.clone();
        let mut store = store.lock().await;
        self.update_label_version_(store.deref_mut()).await
    }
    async fn update_label_version_<S: Store>(&self, store: &mut S) -> Result<(), SvcError> {
        if let Some(version) = self
            .specs()
            .nodes_rsc()
            .into_iter()
            .map(|n| n.lock().label_version())
            .min()
        {
            self.set_label_version(version, store).await?;
        }
        Ok(())
    }

    // Check if we allow single access mode for an empty list of hostnqn (any access).
    pub(crate) fn deprecated_access_mode(&self) -> bool {
        self.deprecated_access_mode
    }

    /// Check if the HA feature is disabled.
    pub(crate) fn ha_disabled(&self) -> bool {
        self.ha_disabled
    }

    /// The gRPC TLS client policy towards the io-engines.
    pub(crate) fn grpc_tls(&self) -> &IoEngineTls {
        &self.grpc_tls
    }

    /// Check if pool creation using non-persistent devlink is allowed.
    pub(crate) fn allow_non_persistent_devlinks(&self) -> bool {
        self.allow_non_persistent_devlinks
    }

    /// Get the configured pool cluster_size.
    pub(crate) fn pool_cluster_size(&self) -> Option<u32> {
        self.pool_cluster_size
    }

    /// Check if the partial rebuilds are disabled.
    pub(crate) fn partial_rebuild_disabled(&self) -> bool {
        self.disable_partial_rebuild
    }

    /// Check if the target acc is disabled.
    pub(crate) fn target_acc_disabled(&self) -> bool {
        self.disable_target_acc
    }

    /// Get the conccurent pool drain limit.
    pub(crate) fn max_concurrent_pool_drain(&self) -> u16 {
        self.max_concurrent_pool_drain
    }

    /// Number of replicas can be moved concurrently from a pool during drain process.
    pub(crate) fn pool_replica_move_limit(&self) -> u32 {
        self.pool_replica_move_limit
    }

    /// Get the simulation Args.
    pub(crate) fn sim_args(&self) -> Option<&SimArgs> {
        self.sim_args.as_ref()
    }

    /// Formats the store endpoint with a default port if one isn't supplied.
    fn format_store_endpoint(endpoint: &str) -> String {
        match endpoint.contains(':') {
            true => endpoint.to_string(),
            false => format!("{}:{}", endpoint, "2379"),
        }
    }

    /// Get the `CoreRegistryConfig` from etcd, if it exists, or use the default.
    /// If the mayastor_v1 config exists, then reuse it.
    async fn get_config<S: Store>(
        store: &mut S,
        legacy_prefix_present: bool,
    ) -> Result<CoreRegistryConfig, StoreError> {
        let config = CoreRegistryConfig::new(NodeRegistration::Automatic);
        let mut config = match store.get_obj(&config.key()).await {
            Ok((config, _mod_rev)) => config,
            Err(StoreError::MissingEntry { .. }) => {
                store.put_obj(&config).await?;
                config
            }
            Err(error) => return Err(error),
        };

        if legacy_prefix_present && !config.mayastor_compat_v1() {
            config.set_mayastor_compat_v1(legacy_prefix_present);
            store.put_obj(&config).await?;
            warn!("Legacy V1 prefix present, enabling compatibility mode");
        }

        Ok(config)
    }

    /// Disable the v1 compat mode, once all nexus info keys are migrated and update
    /// the config.
    pub(crate) async fn disable_v1_compat<S: Store>(
        &mut self,
        store: &mut S,
    ) -> Result<(), StoreError> {
        let mut config = self.config().deref().clone();
        config.set_mayastor_compat_v1(false);
        store.put_obj(&config).await?;
        self.set_config(config);
        Ok(())
    }

    /// Set the maximum label version.
    pub(crate) async fn set_label_version<S: Store>(
        &self,
        version: NexusVersion,
        store: &mut S,
    ) -> Result<(), StoreError> {
        let mut config = self.config().deref().clone();
        match config.set_volume_version(version) {
            Ok(None) => return Ok(()),
            Ok(Some(old)) => {
                tracing::info!("Updating label version from {old:?} to {version:?}")
            }
            Err(existing) => {
                tracing::error!(
                    "Attempted to set label version to {version:?}, but existing version {existing:?} is greater!"
                );
                // should we error out or just log?
                return Ok(());
            }
        }
        self.update_config(config, store).await
    }

    /// Get the thin provisioning configuration parameters.
    pub(crate) fn thin_args(&self) -> &ThinArgs {
        &self.thin_args
    }

    /// Get the `CoreRegistryConfig`.
    pub(crate) fn config(&self) -> parking_lot::RwLockReadGuard<'_, CoreRegistryConfig> {
        self.config.read()
    }

    /// Set the `CoreRegistryConfig`.
    /// # Consistency
    /// When using immutable references to the registry, must use the store taken from the registry itself.
    pub(crate) async fn update_config<S: Store>(
        &self,
        mut new_config: CoreRegistryConfig,
        store: &mut S,
    ) -> Result<(), StoreError> {
        // stores config as not dirty, but if the store fails to update, we set it back to dirty.
        new_config.set_dirty(false);

        if let Err(error) = store.put_obj(&new_config).await {
            let mut config = self.config.write();
            config.set_dirty(true);
            return Err(error);
        }
        let mut config = self.config.write();
        *config = new_config;
        Ok(())
    }

    /// Set the `CoreRegistryConfig`.
    pub(crate) fn set_config(&mut self, new_config: CoreRegistryConfig) {
        let mut config = self.config.write();
        *config = new_config
    }

    /// reconciliation period when no work is being done.
    pub(crate) fn reconcile_idle_period(&self) -> std::time::Duration {
        self.reconcile_idle_period
    }
    /// reconciliation period when work is pending.
    pub(crate) fn reconcile_period(&self) -> std::time::Duration {
        self.reconcile_period
    }
    /// Wait period before attempting to online a faulted child.
    pub(crate) fn faulted_child_wait_period(&self) -> Option<std::time::Duration> {
        self.faulted_child_wait_period
    }
    /// Whether the OfflineRebuildReconciler is enabled.
    pub(crate) fn offline_rebuild_enabled(&self) -> bool {
        self.offline_rebuild_enabled
    }
    /// Grace period before initiating an offline rebuild.
    pub(crate) fn offline_rebuild_grace_period(&self) -> std::time::Duration {
        self.offline_rebuild_grace_period
    }
    /// Maximum number of offline rebuilds allowed to run at once.
    pub(crate) fn max_offline_rebuilds(&self) -> Option<NumRebuilds> {
        self.max_offline_rebuilds
    }
    /// Allow for this given time before assuming failure and allowing the pool to get deleted.
    pub(crate) fn pool_async_creat_tmo(&self) -> std::time::Duration {
        self.pool_async_creat_tmo
    }
    /// The maximum number of concurrent create volume requests.
    pub(crate) fn create_volume_limit(&self) -> usize {
        self.create_volume_limit
    }

    /// Get a reference to the actual state of the nodes.
    pub(crate) fn nodes(&self) -> &NodesMapLocked {
        &self.nodes
    }
    /// Get a reference to the locked resource specs object.
    pub(crate) fn specs(&self) -> &ResourceSpecsLocked {
        &self.specs
    }
    /// Get a reference to the volume health watcher.
    pub(crate) fn health(&self) -> Option<&VolumeHealthWatcher> {
        self.health.as_ref()
    }
    /// Retain health info as per the given retain closure.
    pub(crate) fn health_retain<F: FnMut(&uuid::Uuid, &mut Arc<NexusInfo>) -> bool>(
        &self,
        retain: F,
    ) {
        if let Some(h) = self.health() {
            h.retain(retain)
        }
    }
    /// If we should enforce encrypted pool requirement softly, i.e. if encrypted pool not
    /// found, go ahead with non-encrypted one.
    pub(crate) fn encryption_preference_soft(&self) -> bool {
        self.encrypted_pools_soft_scheduling
    }

    /// Clone the client inside the operation timeout and release the mutex before the RPC.
    async fn store_handle(&self) -> Etcd {
        self.store.lock().await.clone()
    }

    async fn store_write_guard(&self, key: Option<String>) -> watch::Receiver<()> {
        let (completion, guard) = watch::channel(());
        {
            let mut writes = self.store_writes.lock();
            writes.retain(|write| !write.completion.is_closed());
            writes.push(StoreWrite {
                key: key.clone(),
                completion: completion.clone(),
            });
        }
        loop {
            let previous = self
                .store_writes
                .lock()
                .iter()
                .take_while(|write| !write.completion.same_channel(&completion))
                .filter(|write| key.is_none() || write.key.is_none() || write.key == key)
                .filter(|write| !write.completion.is_closed())
                .last()
                .map(|write| write.completion.clone());
            let Some(previous) = previous else {
                return guard;
            };
            // A cancelled waiter can finish before its own predecessors. Recheck the queue.
            previous.closed().await;
        }
    }

    /// Write to the persistent store.
    pub(crate) async fn store_obj<O: StorableObject>(&self, object: &O) -> Result<(), SvcError> {
        match tokio::time::timeout(self.store_timeout, async move {
            let _guard = self.store_write_guard(Some(object.key().key())).await;
            let mut store = self.store_handle().await;
            Self::op_with_threshold(async move { store.put_obj(object).await }).await
        })
        .await
        {
            Ok(result) => result.map_err(Into::into),
            Err(_) => Err(StoreError::Timeout {
                operation: "Put".to_string(),
                timeout: self.store_timeout,
            }
            .into()),
        }
    }

    /// Write to the persistent store. Compare and Swap with expected value.
    pub(crate) async fn store_obj_cas<O: StorableObject>(
        &self,
        object: &O,
        expected_mod_rev: i64,
    ) -> Result<(), SvcError> {
        match tokio::time::timeout(self.store_timeout, async move {
            let _guard = self.store_write_guard(Some(object.key().key())).await;
            let mut store = self.store_handle().await;
            Self::op_with_threshold(
                async move { store.put_obj_cas(object, expected_mod_rev).await },
            )
            .await
        })
        .await
        {
            Ok(result) => result.map_err(Into::into),
            Err(_) => Err(StoreError::Timeout {
                operation: "Put_CAS".to_string(),
                timeout: self.store_timeout,
            }
            .into()),
        }
    }

    /// Read from the persistent store.
    pub(crate) async fn load_obj<O: StorableObject>(
        &self,
        key: &O::Key,
    ) -> Result<(O, i64), SvcError> {
        match tokio::time::timeout(self.store_timeout, async move {
            let mut store = self.store_handle().await;
            Self::op_with_threshold(async move { store.get_obj(key).await }).await
        })
        .await
        {
            Ok(obj) => Ok(obj?),
            Err(_) => Err(StoreError::Timeout {
                operation: "Get".to_string(),
                timeout: self.store_timeout,
            }
            .into()),
        }
    }

    /// Delete from the persistent store.
    pub(crate) async fn delete_kv<K: StoreKey>(&self, key: &K) -> Result<(), SvcError> {
        match tokio::time::timeout(self.store_timeout, async move {
            let _guard = self.store_write_guard(Some(key.to_string())).await;
            let mut store = self.store_handle().await;
            Self::op_with_threshold(async move { store.delete_kv(key).await }).await
        })
        .await
        {
            Ok(result) => match result {
                Ok(_) => Ok(()),
                // already deleted, no problem
                Err(StoreError::MissingEntry { .. }) => {
                    tracing::warn!("Entry with key {} missing from store.", key.to_string());
                    Ok(())
                }
                Err(error) => Err(SvcError::from(error)),
            },
            Err(_) => Err(SvcError::from(StoreError::Timeout {
                operation: "Delete".to_string(),
                timeout: self.store_timeout,
            })),
        }
    }

    /// Delete from the persistent store, with a prefix.
    pub(crate) async fn delete_kv_prefix<K: StoreKey>(&self, key: &K) -> Result<(), SvcError> {
        match tokio::time::timeout(self.store_timeout, async move {
            let _guard = self.store_write_guard(None).await;
            let key = key.to_string();
            let mut store = self.store_handle().await;
            Self::op_with_threshold(async move { store.delete_values_prefix(&key).await }).await
        })
        .await
        {
            Ok(result) => match result {
                Ok(_) => Ok(()),
                // already deleted, no problem
                Err(StoreError::MissingEntry { .. }) => {
                    tracing::warn!("Entry with key {} missing from store.", key.to_string());
                    Ok(())
                }
                Err(error) => Err(SvcError::from(error)),
            },
            Err(_) => Err(SvcError::from(StoreError::Timeout {
                operation: "Delete".to_string(),
                timeout: self.store_timeout,
            })),
        }
    }

    async fn op_with_threshold<F, O>(future: F) -> O
    where
        F: Future<Output = O>,
    {
        let start = std::time::Instant::now();
        let result = future.await;
        let warn_threshold = std::time::Duration::from_secs(1);
        if start.elapsed() > warn_threshold {
            // todo: ratelimit this warning?
            tracing::warn!("Store operation took longer than {:?}", warn_threshold);
        }
        result
    }

    /// Get a reference to the persistent store
    pub(crate) fn store(&self) -> &Arc<Mutex<Etcd>> {
        &self.store
    }

    /// Check if the persistent store is currently online.
    pub(crate) async fn store_online(&self) -> bool {
        tokio::time::timeout(self.store_timeout, async move {
            self.store_handle().await.online().await
        })
        .await
        .unwrap_or(false)
    }

    /// Start the worker thread which updates the registry.
    pub(crate) async fn start(&self) {
        let registry = self.clone();
        tokio::spawn(async move {
            registry.poller().await;
        });
        let registry = self.clone();
        self.reconciler.start(registry).await;
    }

    /// Stops the core registry, which at the moment only revokes the persistent store lease.
    pub(crate) async fn stop(&self) {
        tokio::time::timeout(std::time::Duration::from_secs(1), async move {
            let store = self.store.lock().await;
            store.revoke().await
        })
        .await
        .ok();
    }

    /// Initialise the registry with the content of the persistent store.
    async fn init(&self) -> Result<(), SvcError> {
        {
            let store = self.store.clone();
            let mut store = store.lock().await;
            self.specs
                .init(
                    store.deref_mut(),
                    self.legacy_prefix_present,
                    self.etcd_max_page_size,
                )
                .await?;
        }
        self.init_health().await?;

        Ok(())
    }

    async fn init_health(&self) -> Result<(), SvcError> {
        let Some(health) = &self.health else {
            return Ok(());
        };
        health.init().await?;
        let mut store = self.store.lock().await;
        let mut pstor_cache = PStorCache::new(
            store.deref_mut(),
            self.etcd_max_page_size,
            health.key_prefix(),
        )
        .await?;
        for volume in self.specs.volumes_rsc() {
            let Some(nexus_info_key) = volume.immutable_ref().health_info_key() else {
                continue;
            };
            let nexus_info_key = nexus_info_key.nexus_info_key();
            let Ok(mut info) = pstor_cache.get_obj::<NexusInfo>(&nexus_info_key).await else {
                continue;
            };
            info.0.uuid = nexus_info_key.nexus_id().clone();
            info.0.volume_uuid = Some(volume.uuid().clone());
            health.if_empty_insert(info.0);
        }
        Ok(())
    }

    /// Send a triggered event signal to the reconciler module.
    pub(crate) async fn notify(&self, event: PollTriggerEvent) {
        self.reconciler.notify(PollEvent::Triggered(event)).await
    }

    /// Poll each node for resource updates.
    async fn poller(&self) {
        loop {
            {
                // Clone the nodes so we don't hold the read lock on the nodes list while
                // we may be busy or waiting on node information being fetched.
                let nodes = self.nodes().read().await.clone();

                let polled = nodes.into_values().map(Self::poll_node).collect::<Vec<_>>();

                // Polls all nodes "concurrently".
                // This means we still have to wait for all of them, would it be better to have
                // a completely separate poll task for each node?
                futures::future::join_all(polled).await;
            }
            tokio::time::sleep(self.cache_period).await;
        }
    }

    /// Poll the given node for resource updates.
    async fn poll_node(node: Arc<RwLock<NodeWrapper>>) {
        let (id, online) = {
            let node = node.read().await;
            (node.id().clone(), node.is_online())
        };
        if online {
            if let Err(error) = node.update_all(false).await {
                tracing::error!(node.id = %id, %error, "Failed to reload node");
            }
        }
    }

    /// Determine if a rebuild is allowed to start.
    /// Constrain the number of system-wide rebuilds to the maximum specified.
    /// If a maximum is not specified, do not limit the number of rebuilds.
    pub(crate) async fn rebuild_allowed(&self) -> Result<(), SvcError> {
        match self.max_rebuilds {
            Some(max_rebuilds) => {
                let mut num_rebuilds = 0;
                for node_wrapper in self.nodes.read().await.values() {
                    num_rebuilds += node_wrapper.read().await.num_rebuilds();
                }

                if num_rebuilds < max_rebuilds {
                    Ok(())
                } else {
                    Err(SvcError::MaxRebuilds { max_rebuilds })
                }
            }
            None => Ok(()),
        }
    }

    /// Returns whether or not the node with the given ID is cordoned.
    pub(crate) fn node_cordoned(&self, node_id: &NodeId) -> Result<bool, SvcError> {
        Ok(self.specs.node(node_id)?.cordoned())
    }

    /// Get the allowed host nqn for the given dataplane node.
    pub(crate) async fn node_nqn(&self, node_id: &NodeId) -> Result<Vec<HostNqn>, SvcError> {
        Ok(match self.host_acl.contains(&HostAccessControl::Replicas) {
            true => {
                let node = self.node_state(node_id).await?.node_nqn;
                node.into_iter().collect::<Vec<_>>()
            }
            false => vec![],
        })
    }

    /// Get the allowed nqn's for the given request, if enabled.
    pub(crate) fn host_acl_nodename(
        &self,
        req: HostAccessControl,
        nodes: &[String],
    ) -> Vec<InitiatorAC> {
        match self.host_acl.contains(&req) {
            true => nodes
                .iter()
                .map(|nodename| {
                    InitiatorAC::new(nodename.clone(), HostNqn::from_nodename(nodename))
                })
                .collect(),
            false => vec![],
        }
    }

    /// Register a app node (ex: a csi node) with the control-plane.
    pub(crate) async fn register_app_node(
        &self,
        app_node_spec: &RegisterAppNode,
    ) -> Result<(), SvcError> {
        self.specs().register_app_node(self, app_node_spec).await?;
        Ok(())
    }

    /// Deregister a app node (ex: a csi node) with the control-plane.
    pub(crate) async fn deregister_app_node(
        &self,
        app_node: &DeregisterAppNode,
    ) -> Result<(), SvcError> {
        self.specs().deregister_app_node(self, app_node).await?;
        Ok(())
    }
}
