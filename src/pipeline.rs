//! Redaction and enrichment pipeline.

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::resource::v1::Resource;
use regex::Regex;

const PROJECT_KEY: &str = "huginn.project";

/// Redacts email addresses and tags every resource with the project name.
pub struct Pipeline {
    email: Regex,
}

impl Default for Pipeline {
    fn default() -> Self {
        Self::new()
    }
}

impl Pipeline {
    pub fn new() -> Self {
        let email =
            Regex::new(r"(?i)[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}").expect("email regex is valid");
        Self { email }
    }

    pub fn count_logs(req: &ExportLogsServiceRequest) -> u32 {
        let n: usize = req
            .resource_logs
            .iter()
            .flat_map(|r| &r.scope_logs)
            .map(|s| s.log_records.len())
            .sum();
        u32::try_from(n).unwrap_or(u32::MAX)
    }

    pub fn count_spans(req: &ExportTraceServiceRequest) -> u32 {
        let n: usize = req
            .resource_spans
            .iter()
            .flat_map(|r| &r.scope_spans)
            .map(|s| s.spans.len())
            .sum();
        u32::try_from(n).unwrap_or(u32::MAX)
    }

    /// Redacts and tags the request. Returns the record count.
    pub fn process_logs(&self, req: &mut ExportLogsServiceRequest, project: &str) -> u32 {
        for rl in &mut req.resource_logs {
            set_project(&mut rl.resource, project);
            for sl in &mut rl.scope_logs {
                for rec in &mut sl.log_records {
                    if let Some(body) = &mut rec.body {
                        self.redact_value(body);
                    }
                    self.redact_attrs(&mut rec.attributes);
                }
            }
        }
        Self::count_logs(req)
    }

    /// Redacts and tags the request. Returns the span count.
    pub fn process_traces(&self, req: &mut ExportTraceServiceRequest, project: &str) -> u32 {
        for rs in &mut req.resource_spans {
            set_project(&mut rs.resource, project);
            for ss in &mut rs.scope_spans {
                for span in &mut ss.spans {
                    self.redact_attrs(&mut span.attributes);
                    for ev in &mut span.events {
                        self.redact_attrs(&mut ev.attributes);
                    }
                }
            }
        }
        Self::count_spans(req)
    }

    fn redact_attrs(&self, attrs: &mut [KeyValue]) {
        for kv in attrs {
            if let Some(v) = &mut kv.value {
                self.redact_value(v);
            }
        }
    }

    fn redact_value(&self, v: &mut AnyValue) {
        match &mut v.value {
            Some(Value::StringValue(s)) => {
                if self.email.is_match(s) {
                    *s = self.email.replace_all(s, "<email>").into_owned();
                }
            }
            Some(Value::ArrayValue(a)) => {
                for item in &mut a.values {
                    self.redact_value(item);
                }
            }
            Some(Value::KvlistValue(l)) => self.redact_attrs(&mut l.values),
            _ => {}
        }
    }
}

fn set_project(resource: &mut Option<Resource>, project: &str) {
    let res = resource.get_or_insert_with(Default::default);
    let value = Some(AnyValue {
        value: Some(Value::StringValue(project.to_string())),
    });
    match res.attributes.iter_mut().find(|kv| kv.key == PROJECT_KEY) {
        Some(kv) => kv.value = value,
        None => res.attributes.push(KeyValue {
            key: PROJECT_KEY.to_string(),
            value,
            ..Default::default()
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::KeyValueList;
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};

    fn s(v: &str) -> AnyValue {
        AnyValue {
            value: Some(Value::StringValue(v.into())),
        }
    }

    fn kv(k: &str, v: AnyValue) -> KeyValue {
        KeyValue {
            key: k.into(),
            value: Some(v),
            ..Default::default()
        }
    }

    fn request() -> ExportLogsServiceRequest {
        let nested = AnyValue {
            value: Some(Value::KvlistValue(KeyValueList {
                values: vec![kv("who", s("contact bob@example.com now"))],
            })),
        };
        let rec = LogRecord {
            body: Some(s("user alice@example.com logged in")),
            attributes: vec![
                kv("nested", nested),
                kv(
                    "count",
                    AnyValue {
                        value: Some(Value::IntValue(42)),
                    },
                ),
            ],
            ..Default::default()
        };
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![kv(PROJECT_KEY, s("old"))],
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    log_records: vec![rec],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    #[test]
    fn emails_in_body_and_nested_values_are_redacted() {
        let mut req = request();
        let n = Pipeline::new().process_logs(&mut req, "billing-api");
        assert_eq!(n, 1);
        let rec = &req.resource_logs[0].scope_logs[0].log_records[0];
        assert_eq!(rec.body, Some(s("user <email> logged in")));
        let Some(Value::KvlistValue(l)) = rec.attributes[0].value.clone().unwrap().value else {
            panic!("expected kvlist");
        };
        assert_eq!(l.values[0].value, Some(s("contact <email> now")));
    }

    #[test]
    fn non_string_values_are_unchanged() {
        let mut req = request();
        Pipeline::new().process_logs(&mut req, "billing-api");
        let rec = &req.resource_logs[0].scope_logs[0].log_records[0];
        assert_eq!(
            rec.attributes[1].value,
            Some(AnyValue {
                value: Some(Value::IntValue(42))
            })
        );
    }

    #[test]
    fn project_resource_attribute_is_set_and_overwritten() {
        let mut req = request();
        Pipeline::new().process_logs(&mut req, "billing-api");
        let attrs = &req.resource_logs[0].resource.as_ref().unwrap().attributes;
        assert_eq!(attrs.len(), 1);
        assert_eq!(attrs[0].value, Some(s("billing-api")));
    }
}
