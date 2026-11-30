//! Shared Greeter protocol and example configuration.
use rpc_rs::naming::static_registry::StaticRegistry;

pub mod pb {
    tonic::include_proto!("example.v1");
}

/// Directory bundled with the example for its default loopback listener.
const DEFAULT_SERVICES_JSON: &str = include_str!("../../services.json");

/// Parse the directory supplied by the application, falling back to the embedded demo JSON.
pub fn static_directory() -> Result<StaticRegistry, Box<dyn std::error::Error + Send + Sync>> {
    match std::env::var("GREETER_SERVICES_JSON") {
        Ok(json) => Ok(StaticRegistry::from_json(&json)?),
        Err(std::env::VarError::NotPresent) => {
            Ok(StaticRegistry::from_json(DEFAULT_SERVICES_JSON)?)
        }
        Err(error) => Err(error.into()),
    }
}

/// Read this example's optional endpoint. The library itself takes its backend from the caller.
pub fn etcd_config() -> Result<Option<rpc_rs::naming::etcd::EtcdConfig>, std::env::VarError> {
    match std::env::var("GREETER_ETCD_ENDPOINT") {
        Ok(endpoint) => Ok(Some(rpc_rs::naming::etcd::EtcdConfig {
            endpoints: vec![endpoint],
            ..Default::default()
        })),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(error),
    }
}
