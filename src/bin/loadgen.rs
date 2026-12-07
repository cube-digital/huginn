//! Open-loop OTLP log load generator.
//!
//! Request `i` is scheduled at `start + i / rate`. Latency is measured from the
//! scheduled time, not the send time. This corrects coordinated omission: a slow
//! server cannot hide delay by slowing the sender.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use hdrhistogram::Histogram;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value::Value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use prost::Message;
use tokio::sync::Semaphore;
use tokio::time::Instant;

struct Args {
    url: String,
    token: String,
    rate: f64,
    duration: u64,
    records: usize,
    connections: usize,
    out: Option<String>,
}

/// Environment variable read for the token when `--token` is absent. Prefer it:
/// a command-line argument is visible to other local users in `ps`.
const TOKEN_ENV: &str = "HUGINN_LOADGEN_TOKEN";

fn parse_args() -> Result<Args> {
    parse_from(std::env::args().skip(1), |name| std::env::var(name).ok())
}

fn parse_from(
    args: impl Iterator<Item = String>,
    env: impl Fn(&str) -> Option<String>,
) -> Result<Args> {
    let mut url = None;
    let mut token = None;
    let mut rate = None;
    let mut duration = None;
    let mut records = 50usize;
    let mut connections = 64usize;
    let mut out = None;
    let mut it = args.enumerate();
    while let Some((pos, flag)) = it.next() {
        let mut value = || {
            it.next()
                .map(|(_, v)| v)
                .with_context(|| format!("missing value for {flag}"))
        };
        match flag.as_str() {
            "--url" => url = Some(value()?),
            "--token" => token = Some(value()?),
            "--rate" => rate = Some(value()?.parse::<f64>().context("bad --rate")?),
            "--duration" => duration = Some(value()?.parse::<u64>().context("bad --duration")?),
            "--records" => records = value()?.parse().context("bad --records")?,
            "--connections" => connections = value()?.parse().context("bad --connections")?,
            "--out" => out = Some(value()?),
            // Never print the argument. A misplaced value can be the token.
            _ => bail!(
                "unknown argument at position {} (counted from 1); expected one of \
                 --url --token --rate --duration --records --connections --out",
                pos + 1
            ),
        }
    }
    let rate = rate.context("--rate is required")?;
    if !(rate.is_finite() && rate > 0.0) {
        bail!("--rate must be above 0");
    }
    if connections == 0 {
        bail!("--connections must be above 0");
    }
    Ok(Args {
        url: url.context("--url is required")?,
        token: token
            .or_else(|| env(TOKEN_ENV).filter(|t| !t.is_empty()))
            .with_context(|| format!("set {TOKEN_ENV} or pass --token"))?,
        rate,
        duration: duration.context("--duration is required")?,
        records,
        connections,
        out,
    })
}

fn build_body(records: usize) -> Vec<u8> {
    let log_records = (0..records)
        .map(|n| LogRecord {
            body: Some(AnyValue {
                value: Some(Value::StringValue(format!(
                    "user user{n}@example.com logged in from the test client"
                ))),
            }),
            ..Default::default()
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

struct Bucket {
    hist: Histogram<u64>,
    sent: u64,
    status: BTreeMap<String, u64>,
}

impl Bucket {
    fn new() -> Self {
        Self {
            hist: Histogram::new(3).expect("valid sigfigs"),
            sent: 0,
            status: BTreeMap::new(),
        }
    }

    fn record(&mut self, micros: u64, status: &str) {
        self.sent += 1;
        let _ = self.hist.record(micros.max(1));
        *self.status.entry(status.to_string()).or_default() += 1;
    }

    fn row(&self, label: &str) -> String {
        let h = &self.hist;
        let status = self
            .status
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(";");
        format!(
            "{label},{},{},{},{},{},{},{status}",
            self.sent,
            h.value_at_quantile(0.50),
            h.value_at_quantile(0.90),
            h.value_at_quantile(0.99),
            h.value_at_quantile(0.999),
            h.max(),
        )
    }
}

const CSV_HEADER: &str = "second,requests,p50_us,p90_us,p99_us,p999_us,max_us,status_counts";

#[derive(Default)]
struct State {
    seconds: BTreeMap<u64, Bucket>,
    total: Option<Bucket>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = parse_args()?;
    let body = bytes::Bytes::from(build_body(args.records));
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(args.connections)
        .timeout(Duration::from_secs(30))
        .build()?;
    let state = Arc::new(Mutex::new(State {
        seconds: BTreeMap::new(),
        total: Some(Bucket::new()),
    }));
    // The permit count bounds in-flight requests and the tool's own memory.
    let permits = Arc::new(Semaphore::new(args.connections));
    let total_requests = (args.rate * args.duration as f64).floor() as u64;
    let start = Instant::now();
    let mut tasks = Vec::new();

    for i in 0..total_requests {
        let scheduled = start + Duration::from_secs_f64(i as f64 / args.rate);
        tokio::time::sleep_until(scheduled).await;
        // If all connections are busy this waits. Latency still counts from `scheduled`.
        let permit = permits.clone().acquire_owned().await?;
        let second = (i as f64 / args.rate) as u64;
        let (client, url, token, body, state) = (
            client.clone(),
            args.url.clone(),
            args.token.clone(),
            body.clone(),
            state.clone(),
        );
        tasks.push(tokio::spawn(async move {
            let result = client
                .post(&url)
                .header("content-type", "application/x-protobuf")
                .header("x-huginn-token", token)
                .body(body)
                .send()
                .await;
            let status = match result {
                Ok(resp) => resp.status().as_u16().to_string(),
                Err(_) => "error".to_string(),
            };
            let micros = scheduled.elapsed().as_micros() as u64;
            drop(permit);
            let mut st = state.lock().expect("state lock");
            st.seconds
                .entry(second)
                .or_insert_with(Bucket::new)
                .record(micros, &status);
            if let Some(total) = st.total.as_mut() {
                total.record(micros, &status);
            }
        }));
        // Keep the task list small on long runs.
        if tasks.len() >= 4096 {
            tasks.retain(|t| !t.is_finished());
        }
    }
    for t in tasks {
        let _ = t.await;
    }

    let st = state.lock().expect("state lock");
    let total = st.total.as_ref().expect("total bucket");
    let mut csv = String::from(CSV_HEADER);
    csv.push('\n');
    for (sec, bucket) in &st.seconds {
        csv.push_str(&bucket.row(&sec.to_string()));
        csv.push('\n');
    }
    csv.push_str(&total.row("total"));
    csv.push('\n');

    println!("requests: {}", total.sent);
    if total.sent > 0 {
        let h = &total.hist;
        println!("p50_us:  {}", h.value_at_quantile(0.50));
        println!("p90_us:  {}", h.value_at_quantile(0.90));
        println!("p99_us:  {}", h.value_at_quantile(0.99));
        println!("p999_us: {}", h.value_at_quantile(0.999));
        println!("max_us:  {}", h.max());
    }
    for (code, n) in &total.status {
        println!("status {code}: {n}");
    }
    if let Some(path) = &args.out {
        std::fs::write(path, csv).with_context(|| format!("write {path}"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Args> {
        parse_with_env(args, None)
    }

    fn parse_with_env(args: &[&str], token_env: Option<&str>) -> Result<Args> {
        parse_from(args.iter().map(|a| (*a).to_string()), |name| {
            (name == TOKEN_ENV)
                .then(|| token_env.map(str::to_string))
                .flatten()
        })
    }

    const BASE: [&str; 6] = ["--url", "http://x", "--rate", "5", "--duration", "2"];

    #[test]
    fn token_comes_from_the_environment_when_the_flag_is_absent() {
        let args = parse_with_env(&BASE, Some("env-token")).ok().unwrap();
        assert_eq!(args.token, "env-token");
    }

    #[test]
    fn token_flag_overrides_the_environment() {
        let mut argv = BASE.to_vec();
        argv.extend(["--token", "flag-token"]);
        let args = parse_with_env(&argv, Some("env-token")).ok().unwrap();
        assert_eq!(args.token, "flag-token");
    }

    #[test]
    fn missing_or_empty_token_is_an_error_naming_the_variable() {
        for env in [None, Some("")] {
            let err = parse_with_env(&BASE, env).err().unwrap();
            assert!(format!("{err:#}").contains(TOKEN_ENV), "{err:#}");
        }
    }

    #[test]
    fn unknown_argument_error_names_the_position_and_never_the_text() {
        let err = parse(&["--url", "http://x", "--token=SECRET-VALUE"])
            .err()
            .unwrap();
        let text = format!("{err:#}");
        assert!(text.contains("position 3"), "{text}");
        assert!(!text.contains("SECRET-VALUE"), "{text}");
        // A value that shifts into the flag position is not echoed either.
        let err = parse(&["--url", "http://x", "SECRET-VALUE"]).err().unwrap();
        assert!(!format!("{err:#}").contains("SECRET-VALUE"));
    }

    #[test]
    fn known_arguments_parse() {
        let args = parse(&[
            "--url",
            "http://x",
            "--token",
            "t",
            "--rate",
            "5",
            "--duration",
            "2",
        ])
        .ok()
        .unwrap();
        assert_eq!(args.url, "http://x");
        assert_eq!(args.duration, 2);
    }
}
