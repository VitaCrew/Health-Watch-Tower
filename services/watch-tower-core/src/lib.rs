//! Domain-neutral contracts shared by Super Planet adapters and the MCP host.
//! Domain payloads and validation rules remain in their owning adapters.

#[cfg(feature = "postgres-bootstrap")]
pub mod database;

#[cfg(feature = "state-machine")]
pub mod state_machine;

#[cfg(all(feature = "postgres-bootstrap", feature = "state-machine"))]
pub mod state_journal;

pub mod series {
    use chrono::{DateTime, Duration, Utc};

    #[cfg(feature = "series-schema")]
    pub fn validate_values<'a>(
        schema: &serde_json::Value,
        values: impl IntoIterator<Item = &'a serde_json::Value>,
    ) -> Result<(), String> {
        let validator = jsonschema::validator_for(schema).map_err(|error| error.to_string())?;
        if values.into_iter().all(|value| validator.is_valid(value)) {
            Ok(())
        } else {
            Err("sample value does not match the registered JSON Schema".into())
        }
    }

    #[derive(Clone, Copy, Debug)]
    pub struct Window {
        pub start: DateTime<Utc>,
        pub end: DateTime<Utc>,
        pub offset: i64,
        pub limit: i64,
    }

    impl Window {
        pub fn new(
            start: DateTime<Utc>,
            end: DateTime<Utc>,
            offset: i64,
            limit: Option<i64>,
            maximum_span: Duration,
        ) -> Option<Self> {
            (start < end && end - start <= maximum_span && (0..=100_000).contains(&offset))
                .then_some(Self {
                    start,
                    end,
                    offset,
                    limit: limit.unwrap_or(200).clamp(1, 1000),
                })
        }
    }
}

pub mod followups {
    /// A cross-domain review intent. The referenced record stays in its
    /// adapter; review responses and deadlines stay in OpenHuman Workflow.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct FollowupRequest {
        pub idempotency_key: String,
        pub subject_id: String,
        pub adapter_id: String,
        pub record_id: String,
        pub record_revision: i64,
        pub reason_code: String,
        pub role: String,
        pub urgency: String,
    }

    impl FollowupRequest {
        pub fn is_valid(&self) -> bool {
            (1..=160).contains(&self.idempotency_key.len())
                && !self.idempotency_key.trim().is_empty()
                && (1..=160).contains(&self.subject_id.len())
                && !self.subject_id.trim().is_empty()
                && (1..=64).contains(&self.adapter_id.len())
                && self.adapter_id.bytes().all(|byte| {
                    byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'_' | b'-')
                })
                && (1..=160).contains(&self.record_id.len())
                && !self.record_id.trim().is_empty()
                && self.record_revision > 0
                && valid_code(&self.reason_code)
                && valid_role(&self.role)
                && matches!(self.urgency.as_str(), "routine" | "soon" | "urgent")
        }
    }

    pub fn valid_role(role: &str) -> bool {
        valid_code(role)
    }

    fn valid_code(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= 64
            && value
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    }

    /// A link from a cross-domain follow-up request to its OpenHuman Workflow.
    /// Response, timeout, and retry state stay in that Workflow execution.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct WorkflowExecutionRef {
        pub workflow_id: Option<String>,
        pub run_id: String,
        pub task_key: String,
        pub assignee_id: Option<String>,
        pub deadline_at: Option<chrono::DateTime<chrono::Utc>>,
    }

    impl WorkflowExecutionRef {
        pub fn is_valid(&self) -> bool {
            self.workflow_id
                .as_deref()
                .is_none_or(|id| !id.trim().is_empty())
                && !self.run_id.trim().is_empty()
                && !self.task_key.trim().is_empty()
        }
    }
}

pub mod policy {
    /// Stable identity asserted by a configured identity provider.
    #[derive(Clone, Debug, Eq, Hash, PartialEq)]
    pub struct ExternalIdentity {
        pub issuer: String,
        pub subject: String,
        pub client_id: String,
    }

    /// A consent grant is evaluated at request time; revocation or expiry
    /// immediately makes it inactive for subsequent reads and writes.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct ConsentGrant {
        pub grant_id: String,
        pub subject_id: String,
        pub client_id: String,
        pub scope: String,
        pub version: i64,
        pub expires_at_unix: Option<i64>,
        pub revoked_at_unix: Option<i64>,
    }

    impl ConsentGrant {
        pub fn is_active_at(&self, now_unix: i64) -> bool {
            self.version > 0
                && self.revoked_at_unix.is_none()
                && self
                    .expires_at_unix
                    .is_none_or(|expires| expires > now_unix)
        }
    }

    /// Minimal audit metadata. Never put health payloads, credentials, or tool
    /// arguments in this event.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct AuditEvent {
        pub actor_id: String,
        pub subject_id: Option<String>,
        pub operation: String,
        pub resource_id: String,
        pub allowed: bool,
        pub consent_version: Option<i64>,
    }
}
