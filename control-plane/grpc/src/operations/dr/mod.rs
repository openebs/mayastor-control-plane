/// Dr grpc Client related code
pub mod client;

/// Dr grpc Server related code
pub mod server;

/// Dr traits for the transport
pub mod traits;

#[cfg(test)]
mod tests {
    use crate::dr;
    use stor_port::types::v0::transport::DrS3Keys;

    #[test]
    fn a_pair_never_prints_its_secret() {
        let keys = DrS3Keys {
            access_key: "AKID".to_string(),
            secret_key: "hunter2".to_string(),
        };
        let printed = format!("{keys:?}");
        assert!(printed.contains("AKID"), "{printed}");
        assert!(!printed.contains("hunter2"), "{printed}");
        assert!(printed.contains("secret_key: <redacted>"), "{printed}");

        let transport = dr::S3Transport {
            credentials: Some(dr::S3Credentials {
                credentials: Some(dr::s3_credentials::Credentials::Keys(dr::S3Keys {
                    access_key: "AKID".to_string(),
                    secret_key: "hunter2".to_string(),
                })),
            }),
            ..Default::default()
        };
        let printed = format!("{transport:?}");
        assert!(printed.contains("AKID"), "{printed}");
        assert!(!printed.contains("hunter2"), "{printed}");
        assert!(printed.contains("secret_key: <redacted>"), "{printed}");
    }
}
