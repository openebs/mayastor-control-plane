mod deserializer;

/// Tests which start containers, so test.sh runs them one at a time.
mod deployer {
    mod app_node;
    mod controller;
    mod event;
    mod nexus;
    mod node;
    mod pool;
    mod rebuild;
    mod snapshot;
    mod volume;
    mod watch;
}
