use std::num::{NonZeroU16, NonZeroU64, NonZeroUsize};
use std::path::PathBuf;

use anyhow::Result;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub storage: StorageConfig,
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub incremental: IncrementalConfig,
}

/// The DBSP runtime pool shared by all incremental queries. Storage and CDC settings are not part of it.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IncrementalConfig {
    /// Foreground pool threads, which run every circuit step.
    pub threads: NonZeroUsize,
    pub merger_threads: NonZeroU16,
    pub cache_mib: NonZeroUsize,
}

impl Default for IncrementalConfig {
    fn default() -> Self {
        Self {
            threads: std::thread::available_parallelism()
                .unwrap_or(NonZeroUsize::MIN)
                .div_ceil(NonZeroUsize::new(2).unwrap()),
            merger_threads: NonZeroU16::MIN,
            cache_mib: NonZeroUsize::new(256).unwrap(),
        }
    }
}

fn default_region() -> String {
    "eu-central-1".to_string()
}

fn default_wal_flush_interval_us() -> NonZeroU64 {
    NonZeroU64::new(200_000).unwrap()
}

fn default_cdc_poll_interval_us() -> NonZeroU64 {
    NonZeroU64::new(200_000).unwrap()
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum StorageConfig {
    /// Per-connection ephemeral `DevServer`.
    Dev,
    Memory,
    Local {
        path: PathBuf,
    },
    Remote(RemoteStorageConfig),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteStorageConfig {
    pub endpoint: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
    #[serde(default = "default_region")]
    pub region: String,
    /// On-disk root for the SlateDB object-store cache and the dbsp scratch
    /// directory (`{cache_path}/cache`, `{cache_path}/dbsp`).
    pub cache_path: PathBuf,
    /// Writer WAL flush interval in microseconds; must be positive.
    #[serde(default = "default_wal_flush_interval_us")]
    pub wal_flush_interval_us: NonZeroU64,
    /// CDC poll interval when caught up, in microseconds; must be positive.
    #[serde(default = "default_cdc_poll_interval_us")]
    pub cdc_poll_interval_us: NonZeroU64,
}

impl std::fmt::Debug for RemoteStorageConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RemoteStorageConfig([REDACTED])")
    }
}

fn default_host() -> String {
    "127.0.0.1".to_string()
}

fn default_port() -> u16 {
    5490
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            host: default_host(),
            port: default_port(),
        }
    }
}

/// A validated storage configuration ready to construct a node.
#[derive(Debug)]
pub enum NodeConfig {
    Dev,
    Memory,
    Local { storage_path: PathBuf },
    Remote { storage: RemoteStorageConfig },
}

impl NodeConfig {
    /// The node kind as a static string. Safe to log (carries no secrets).
    pub fn mode(&self) -> &'static str {
        match self {
            NodeConfig::Dev => "dev",
            NodeConfig::Memory => "memory",
            NodeConfig::Local { .. } => "local",
            NodeConfig::Remote { .. } => "remote",
        }
    }
}

impl Config {
    /// Resolve the storage configuration into a [`NodeConfig`].
    pub fn resolve(self) -> Result<NodeConfig> {
        Ok(match self.storage {
            StorageConfig::Dev => NodeConfig::Dev,
            StorageConfig::Memory => NodeConfig::Memory,
            StorageConfig::Local { path } => NodeConfig::Local { storage_path: path },
            StorageConfig::Remote(storage) => NodeConfig::Remote { storage },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incremental_pool_requires_positive_resource_budgets() {
        let config: IncrementalConfig =
            toml::from_str("threads = 2\nmerger_threads = 1\ncache_mib = 4096").unwrap();
        assert_eq!(config.threads.get(), 2);
        assert_eq!(config.cache_mib.get(), 4096);
        for field in ["threads", "merger_threads", "cache_mib"] {
            assert!(toml::from_str::<IncrementalConfig>(&format!("{field} = 0")).is_err());
        }
        assert!(toml::from_str::<IncrementalConfig>("merger_threads = 65536").is_err());
    }

    #[test]
    fn incremental_config_defaults_unset_fields() {
        let config: IncrementalConfig = toml::from_str("threads = 3").unwrap();
        let defaults = IncrementalConfig::default();
        assert_eq!(config.threads.get(), 3);
        assert_eq!(config.merger_threads, defaults.merger_threads);
        assert_eq!(config.cache_mib, defaults.cache_mib);
        // A full input queue always terminates the lagging subscription; there is no setting.
        assert!(toml::from_str::<IncrementalConfig>("overflow = 'terminate'").is_err());
        assert!(toml::from_str::<IncrementalConfig>("runtime = 'pooled'").is_err());
    }

    #[test]
    fn resolves_memory() {
        let config: Config = toml::from_str(
            r#"
            [storage]
            type = "memory"
            "#,
        )
        .unwrap();
        assert!(matches!(config.resolve().unwrap(), NodeConfig::Memory));
    }

    #[test]
    fn resolves_local() {
        let config: Config = toml::from_str(
            r#"
            [storage]
            type = "local"
            path = "./data"
            "#,
        )
        .unwrap();
        let NodeConfig::Local { storage_path } = config.resolve().unwrap() else {
            panic!("expected local node");
        };
        assert_eq!(storage_path, PathBuf::from("./data"));
        assert_eq!(storage_path.join("dbsp"), PathBuf::from("./data/dbsp"));
    }

    #[test]
    fn resolves_remote_with_cache_path_and_defaults() {
        let config: Config = toml::from_str(
            r#"
            [storage]
            type = "remote"
            endpoint = "http://localhost:9000"
            bucket = "triplox"
            access_key = "triplox"
            secret_key = "triplox123"
            cache_path = "/tmp/triplox-disk"
            "#,
        )
        .unwrap();
        let NodeConfig::Remote { storage } = config.resolve().unwrap() else {
            panic!("expected remote node");
        };
        assert_eq!(storage.region, "eu-central-1");
        assert_eq!(storage.wal_flush_interval_us.get(), 200_000);
        assert_eq!(storage.cdc_poll_interval_us.get(), 200_000);
        assert_eq!(storage.cache_path, PathBuf::from("/tmp/triplox-disk"));
        assert_eq!(
            storage.cache_path.join("cache"),
            PathBuf::from("/tmp/triplox-disk/cache")
        );
        assert_eq!(
            storage.cache_path.join("dbsp"),
            PathBuf::from("/tmp/triplox-disk/dbsp")
        );
    }

    #[test]
    fn resolves_custom_wal_flush_interval() {
        let input = include_str!("../config/triplox-remote.toml").replacen(
            "[storage]",
            "[storage]\nwal_flush_interval_us = 25000",
            1,
        );
        let config: Config = toml::from_str(&input).unwrap();
        let NodeConfig::Remote { storage } = config.resolve().unwrap() else {
            panic!("expected remote node");
        };
        assert_eq!(storage.wal_flush_interval_us.get(), 25_000);
    }

    #[test]
    fn rejects_invalid_wal_flush_intervals() {
        for value in ["0", "-1", "1.5", "\"100\""] {
            let input = include_str!("../config/triplox-remote.toml").replacen(
                "[storage]",
                &format!("[storage]\nwal_flush_interval_us = {value}"),
                1,
            );
            let err = toml::from_str::<Config>(&input).unwrap_err().to_string();
            assert!(err.contains("nonzero u64"), "got: {err}");
        }
    }

    #[test]
    fn resolves_custom_cdc_poll_interval() {
        let input = include_str!("../config/triplox-remote.toml").replacen(
            "[storage]",
            "[storage]\ncdc_poll_interval_us = 250",
            1,
        );
        let config: Config = toml::from_str(&input).unwrap();
        let NodeConfig::Remote { storage } = config.resolve().unwrap() else {
            panic!("expected remote node");
        };
        assert_eq!(storage.cdc_poll_interval_us.get(), 250);
    }

    #[test]
    fn rejects_invalid_cdc_poll_intervals() {
        for value in ["0", "-1", "1.5", "\"100\""] {
            let input = include_str!("../config/triplox-remote.toml").replacen(
                "[storage]",
                &format!("[storage]\ncdc_poll_interval_us = {value}"),
                1,
            );
            let err = toml::from_str::<Config>(&input).unwrap_err().to_string();
            assert!(err.contains("nonzero u64"), "got: {err}");
        }
    }

    #[test]
    fn dev_storage_resolves() {
        let config: Config = toml::from_str(
            r#"
            [storage]
            type = "dev"
            "#,
        )
        .unwrap();
        assert!(matches!(config.resolve().unwrap(), NodeConfig::Dev));
    }

    #[test]
    fn rejects_legacy_log_section() {
        let result: std::result::Result<Config, _> = toml::from_str(
            r#"
            [storage]
            type = "memory"

            [log]
            type = "memory"
            "#,
        );
        assert!(result.is_err());
    }

    #[test]
    fn missing_storage_fails_to_parse() {
        let result: std::result::Result<Config, _> = toml::from_str(
            r#"
            [server]
            port = 5490
            "#,
        );
        assert!(result.is_err());
    }

    #[test]
    fn remote_storage_missing_cache_path_fails_to_parse() {
        let result: std::result::Result<Config, _> = toml::from_str(
            r#"
            [storage]
            type = "remote"
            endpoint = "http://localhost:9000"
            bucket = "triplox"
            access_key = "triplox"
            secret_key = "triplox123"
            "#,
        );
        assert!(result.is_err());
    }
}
