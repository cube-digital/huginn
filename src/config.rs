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
    /// Time limit for one export HTTP request in milliseconds.
    #[serde(default = "default_request_timeout_ms")]
    pub request_timeout_ms: u64,
}

fn default_max_in_flight() -> usize {
    256
}

fn default_queue_max_bytes() -> usize {
    64 * 1024 * 1024
}

fn default_request_timeout_ms() -> u64 {
    10_000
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
    parse(&text).with_context(|| format!("invalid config file {}", path.display()))
}

/// Parses config text and rejects values that would make Huginn misbehave.
pub fn parse(text: &str) -> anyhow::Result<Config> {
    let cfg: Config = toml::from_str(text).context("cannot parse config")?;
    if cfg.exporter.request_timeout_ms == 0 {
        // A zero timeout fails every export at once, and ingest still returns 200,
        // so all telemetry would be dropped silently.
        bail!("exporter.request_timeout_ms must be above 0");
    }
    Ok(cfg)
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
/// Values are percent-decoded (`%20` gives a space), as in `OTEL_EXPORTER_OTLP_HEADERS`.
/// An absent variable gives an empty list. Errors name the variable, never a value.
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
        let Some(v) = percent_decode(v.trim()) else {
            bail!("invalid percent-encoding in a header value in environment variable {var}");
        };
        out.push((k.to_string(), v));
    }
    Ok(out)
}

/// Decodes `%XX` escapes. Returns `None` for a bad escape or for bytes that are not UTF-8.
fn percent_decode(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hi = hex_digit(*bytes.get(i + 1)?)?;
            let lo = hex_digit(*bytes.get(i + 2)?)?;
            out.push(hi << 4 | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn hex_digit(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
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
        // Existing deployments have no request_timeout_ms key: pin its default.
        assert_eq!(cfg.exporter.request_timeout_ms, 10_000);
    }

    #[test]
    fn zero_request_timeout_is_rejected_naming_the_key() {
        let text = include_str!("../huginn.example.toml")
            .replace("request_timeout_ms = 10000", "request_timeout_ms = 0");
        assert!(
            text.contains("request_timeout_ms = 0"),
            "example config changed shape"
        );
        let err = parse(&text).expect_err("zero timeout must be rejected");
        assert!(
            format!("{err:#}").contains("exporter.request_timeout_ms"),
            "{err:#}"
        );
        // The unmodified example still parses.
        parse(include_str!("../huginn.example.toml")).expect("example config is valid");
    }

    fn headers_for(raw: &str) -> anyhow::Result<Vec<(String, String)>> {
        let mut cfg = example();
        cfg.exporter.headers_env = Some("H".to_string());
        let raw = raw.to_string();
        exporter_headers(&cfg, |k| (k == "H").then(|| raw.clone()))
    }

    #[test]
    fn header_values_are_percent_decoded() {
        let got =
            headers_for("Authorization=Basic%20abc, x-plain=v1,x-pct=100%25%2Fa%2fb").unwrap();
        assert_eq!(
            got,
            vec![
                ("Authorization".to_string(), "Basic abc".to_string()),
                ("x-plain".to_string(), "v1".to_string()),
                ("x-pct".to_string(), "100%/a/b".to_string()),
            ]
        );
    }

    #[test]
    fn invalid_percent_escape_is_a_config_error_without_the_value() {
        for raw in [
            "Authorization=Basic%2",
            "Authorization=Basic%zz-SECRET",
            "Authorization=Basic%",
            "Authorization=%ff-SECRET",
        ] {
            let err = headers_for(raw).unwrap_err().to_string();
            assert!(err.contains("variable H"), "{err}");
            assert!(!err.contains("Basic"), "{err}");
            assert!(!err.contains("SECRET"), "{err}");
        }
    }

    fn tenant(name: &str, var: &str) -> TenantConfig {
        TenantConfig {
            name: name.to_string(),
            token_env: var.to_string(),
            records_per_second: 1,
            burst: 1,
        }
    }

    fn two_tenants(a: (&str, &str), b: (&str, &str)) -> Config {
        let mut cfg = example();
        cfg.tenants = vec![tenant(a.0, a.1), tenant(b.0, b.1)];
        cfg
    }

    #[test]
    fn missing_token_variable_fails_without_leaking_a_value() {
        let cfg = two_tenants(("alpha", "TOKEN_ALPHA"), ("beta", "TOKEN_BETA"));
        let env = |k: &str| (k == "TOKEN_ALPHA").then(|| "fake-token-alpha-1111".to_string());
        let err = resolve_tokens(&cfg, env).unwrap_err().to_string();
        assert!(err.contains("TOKEN_BETA"), "{err}");
        assert!(!err.contains("fake-token-alpha-1111"), "{err}");
    }

    #[test]
    fn duplicate_token_is_rejected_without_printing_it() {
        let cfg = two_tenants(("alpha", "TOKEN_ALPHA"), ("beta", "TOKEN_BETA"));
        let env = |_: &str| Some("fake-shared-token-2222".to_string());
        let err = resolve_tokens(&cfg, env).unwrap_err().to_string();
        assert!(err.contains("TOKEN_BETA"), "{err}");
        assert!(!err.contains("fake-shared-token-2222"), "{err}");
    }

    #[test]
    fn duplicate_tenant_name_is_rejected() {
        let cfg = two_tenants(("alpha", "TOKEN_ONE"), ("alpha", "TOKEN_TWO"));
        let env = |k: &str| Some(format!("fake-token-for-{k}"));
        let err = resolve_tokens(&cfg, env).unwrap_err().to_string();
        assert!(err.contains("duplicate tenant name alpha"), "{err}");
    }
}
