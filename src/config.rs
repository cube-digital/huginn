//! Configuration loading and validation.

use std::collections::HashSet;
use std::path::Path;

use anyhow::{Context, bail};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: String,
    pub max_body_bytes: usize,
    pub queue_capacity: usize,
    /// Maximum number of ingest requests that Huginn handles at the same time.
    #[serde(default = "default_max_in_flight")]
    pub max_in_flight: usize,
    /// Maximum number of encoded bytes in the export queue and the batch in flight.
    #[serde(default = "default_queue_max_bytes")]
    pub queue_max_bytes: usize,
    pub exporter: ExporterConfig,
    #[serde(rename = "tenant", default)]
    pub tenants: Vec<TenantConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExporterConfig {
    pub endpoint: String,
    #[serde(default)]
    pub headers_env: Option<String>,
    pub batch_max_requests: usize,
    pub batch_max_wait_ms: u64,
    /// Maximum size of one merged batch in encoded bytes.
    #[serde(default = "default_batch_max_bytes")]
    pub batch_max_bytes: usize,
}

fn default_max_in_flight() -> usize {
    256
}

fn default_queue_max_bytes() -> usize {
    64 * 1024 * 1024
}

fn default_batch_max_bytes() -> usize {
    4 * 1024 * 1024
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TenantConfig {
    pub name: String,
    pub token_env: String,
    pub records_per_second: u32,
    pub burst: u32,
}

/// Reads and parses the configuration file.
pub fn load(path: &Path) -> anyhow::Result<Config> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("cannot read config file {}", path.display()))?;
    toml::from_str(&text).with_context(|| format!("cannot parse config file {}", path.display()))
}

/// Returns `(tenant name, token)` pairs. Errors name the variable, never the value.
pub fn resolve_tokens(
    cfg: &Config,
    env: impl Fn(&str) -> Option<String>,
) -> anyhow::Result<Vec<(String, String)>> {
    let mut names = HashSet::new();
    let mut tokens = HashSet::new();
    let mut out = Vec::with_capacity(cfg.tenants.len());
    for t in &cfg.tenants {
        let token = match env(&t.token_env) {
            Some(v) if !v.is_empty() => v,
            _ => bail!(
                "environment variable {} for tenant {} is missing or empty",
                t.token_env,
                t.name
            ),
        };
        if !names.insert(t.name.clone()) {
            bail!("duplicate tenant name {}", t.name);
        }
        if !tokens.insert(token.clone()) {
            bail!(
                "tenant {} shares a token with another tenant (variable {})",
                t.name,
                t.token_env
            );
        }
        out.push((t.name.clone(), token));
    }
    Ok(out)
}

/// Parses `k1=v1,k2=v2` from the variable named by `headers_env`.
/// An absent variable gives an empty list.
pub fn exporter_headers(
    cfg: &Config,
    env: impl Fn(&str) -> Option<String>,
) -> anyhow::Result<Vec<(String, String)>> {
    let Some(var) = &cfg.exporter.headers_env else {
        return Ok(Vec::new());
    };
    let Some(raw) = env(var) else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for pair in raw.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let Some((k, v)) = pair.split_once('=') else {
            bail!("invalid header entry in environment variable {var}: expected key=value");
        };
        let k = k.trim();
        if k.is_empty() {
            bail!("empty header name in environment variable {var}");
        }
        out.push((k.to_string(), v.trim().to_string()));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn example() -> Config {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("huginn.example.toml");
        load(&path).expect("example config parses")
    }

    #[test]
    fn example_config_parses() {
        let cfg = example();
        assert_eq!(cfg.listen, "0.0.0.0:4318");
        assert_eq!(cfg.queue_capacity, 1024);
        assert_eq!(cfg.exporter.batch_max_requests, 512);
        assert_eq!(cfg.max_in_flight, 256);
        assert_eq!(cfg.queue_max_bytes, 64 * 1024 * 1024);
        assert_eq!(cfg.exporter.batch_max_bytes, 4 * 1024 * 1024);
        assert_eq!(cfg.tenants.len(), 1);
        assert_eq!(cfg.tenants[0].name, "billing-api");
        assert_eq!(cfg.tenants[0].burst, 4000);
    }

    #[test]
    fn config_without_the_memory_keys_uses_defaults() {
        let text = "listen = \"127.0.0.1:0\"\nmax_body_bytes = 1024\nqueue_capacity = 4\n\
                    [exporter]\nendpoint = \"http://localhost\"\n\
                    batch_max_requests = 1\nbatch_max_wait_ms = 10\n";
        let cfg: Config = toml::from_str(text).unwrap();
        assert_eq!(cfg.max_in_flight, 256);
        assert_eq!(cfg.queue_max_bytes, 64 * 1024 * 1024);
        assert_eq!(cfg.exporter.batch_max_bytes, 4 * 1024 * 1024);
    }

    #[test]
    fn missing_token_variable_fails_without_leaking_a_value() {
        let cfg = example();
        let err = resolve_tokens(&cfg, |_| None).unwrap_err().to_string();
        assert!(err.contains("HUGINN_TOKEN_BILLING_API"));
        let env = |k: &str| (k == "OTHER").then(|| "secret-token-value".to_string());
        let err = resolve_tokens(&cfg, env).unwrap_err().to_string();
        assert!(!err.contains("secret-token-value"));
    }
}
