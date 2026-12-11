mod common;

/// Tests which start containers, so test.sh runs them one at a time.
#[path = "deployer/s3.rs"]
mod deployer;
