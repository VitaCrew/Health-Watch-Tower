use std::collections::HashMap;

use deadpool_postgres::Pool;
use serde_json::Value;
use watch_tower_core::policy::ConsentGrant;

use crate::{
    auth::{Authenticator, Principal},
    store,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Policy {
    DomainRead,
    DomainWrite,
    DomainReadWrite,
    CorrectionReviewer,
    TypeRegistry,
    Dispatcher,
    Delegated,
}

pub(super) struct Tool {
    pub(super) definition: Value,
    pub(super) policy: Policy,
}

impl Tool {
    pub(super) fn new(definition: Value, policy: Policy) -> Self {
        Self { definition, policy }
    }

    pub(super) fn domain(definition: Value) -> Option<Self> {
        let policy = match definition["name"].as_str()? {
            "list_data_types" => Policy::TypeRegistry,
            "decide_record_correction" => Policy::CorrectionReviewer,
            "check_followup_delegation" => Policy::Delegated,
            "issue_followup_delegation" => Policy::DomainReadWrite,
            "describe_data_type"
            | "check_data_contract_change"
            | "get_data_source_overview"
            | "get_record_correction_proposal"
            | "get_data_events"
            | "get_data_records"
            | "get_record_attachments"
            | "get_data_record_history"
            | "get_record_changes"
            | "get_record_validity"
            | "get_daily_event_counts"
            | "get_data_series"
            | "query_data_sql"
            | "read_shared_records"
            | "export_shared_records"
            | "summarize_shared_records"
            | "get_data_habits"
            | "get_data_timetable"
            | "summarize_data_intervals"
            | "get_state_machine_state" => Policy::DomainRead,
            "write_data_event"
            | "activate_data_contract"
            | "write_data_series"
            | "register_data_series"
            | "register_data_source"
            | "begin_data_connection"
            | "get_data_connection"
            | "revoke_data_connection"
            | "create_data_habit"
            | "write_data_habit"
            | "write_data_plan"
            | "write_data_record"
            | "register_event_type"
            | "register_record_type" => Policy::DomainWrite,
            "evaluate_data_habit" | "register_state_machine" | "submit_data_followup"
            | "review_data_record_overlap" | "propose_record_correction"
            | "manage_record_import" | "set_record_validity" | "set_private_count_consent" => {
                Policy::DomainReadWrite
            }
            _ => return None,
        };
        Some(Self::new(definition, policy))
    }
}

impl Policy {
    pub(super) fn action(self) -> &'static str {
        match self {
            Self::DomainRead | Self::TypeRegistry | Self::Delegated => "read",
            _ => "write",
        }
    }

    fn allows(self, access: &DomainAccess) -> bool {
        if access.erasure_hold && !matches!(self, Self::TypeRegistry | Self::Dispatcher) {
            return false;
        }
        match self {
            Self::DomainRead | Self::TypeRegistry => access.read,
            Self::DomainReadWrite | Self::CorrectionReviewer => access.read && access.write,
            _ => access.write,
        }
    }
}

struct DomainAccess {
    read: bool,
    write: bool,
    erasure_hold: bool,
}

pub(super) struct Access<'a> {
    pub(super) authenticator: &'a Authenticator,
    pub(super) pool: &'a Pool,
    pub(super) principal: &'a Principal,
    pub(super) subject: Option<&'a str>,
}

impl Access<'_> {
    fn dispatcher(&self) -> bool {
        self.principal.actor_id == "service:control" && self.principal.can_write
    }

    fn unscoped_registry(&self) -> bool {
        self.principal.has_scope("records.read")
    }

    async fn erasure_hold(&self, domain: &str) -> anyhow::Result<bool> {
        match self.subject {
            Some(subject) => store::has_pending_record_erasure(self.pool, subject, domain).await,
            None => Ok(false),
        }
    }

    async fn domain(
        &self,
        domain: &str,
        action: &str,
    ) -> anyhow::Result<(bool, Option<ConsentGrant>)> {
        let Some(subject) = self.subject else { return Ok((false, None)); };
        if domain.is_empty() || domain.len() > 160 || domain.chars().any(char::is_control) {
            return Ok((false, None));
        }
        let scope = if action == "write" {
            "records.write"
        } else {
            "records.read"
        };
        if !self.principal.has_scope(scope) || (action == "write" && !self.principal.can_write) {
            return Ok((false, None));
        }
        let Some((consent, active)) = store::current_domain_consent(
            self.pool,
            subject,
            &self.principal.client_id,
            domain,
            scope,
        )
        .await?
        else {
            return Ok((false, None));
        };
        let allowed = active
            && self
                .authenticator
                .has_resource_relationship(self.principal, subject, domain, action)
                .await?;
        Ok((allowed, Some(consent)))
    }

    pub(super) async fn list(&self, catalog: Vec<Tool>) -> anyhow::Result<Vec<Value>> {
        let registered = crate::ingest::domains(self.pool).await?;
        let mut domains = HashMap::new();
        for domain in registered.iter().map(String::as_str) {
            let read = matches!(self.domain(domain, "read").await, Ok((true, _)));
            let write = self.principal.can_write
                && matches!(self.domain(domain, "write").await, Ok((true, _)));
            if read || write {
                domains.insert(domain, DomainAccess {
                    read,
                    write,
                    erasure_hold: self.erasure_hold(domain).await.unwrap_or(true),
                });
            }
        }
        Ok(catalog
            .into_iter()
            .filter(|tool| match tool.policy {
                Policy::Dispatcher => self.dispatcher(),
                Policy::Delegated => self.subject.is_some(),
                Policy::TypeRegistry => self.unscoped_registry(),
                Policy::CorrectionReviewer if !super::correction_approval::reviewer(self.principal) => false,
                policy => registered.iter().filter_map(|domain| domains.get(domain.as_str()))
                    .any(|access| policy.allows(access)),
            })
            .map(|tool| tool.definition)
            .collect())
    }

    pub(super) async fn call(
        &self,
        policy: Policy,
        requested_domain: &str,
    ) -> anyhow::Result<(bool, Option<ConsentGrant>)> {
        if policy == Policy::Dispatcher {
            return Ok((self.dispatcher(), None));
        }
        if policy == Policy::Delegated {
            return Ok((self.subject.is_some(), None));
        }
        if policy == Policy::TypeRegistry && requested_domain.is_empty() {
            return Ok((self.unscoped_registry(), None));
        }
        if policy == Policy::CorrectionReviewer && !super::correction_approval::reviewer(self.principal) {
            return Ok((false, None));
        }
        let action = policy.action();
        let domain = requested_domain;
        let (allowed, consent) = self.domain(domain, action).await?;
        let mut access = DomainAccess {
            read: action == "read" && allowed,
            write: action == "write" && allowed,
            erasure_hold: policy != Policy::TypeRegistry && self.erasure_hold(domain).await?,
        };
        if matches!(policy, Policy::DomainReadWrite | Policy::CorrectionReviewer) && allowed {
            access.read = self.domain(domain, "read").await?.0;
            if !access.read {
                return Ok((false, None));
            }
        }
        // The primary grant is the write grant for mutations, even when read consent is also needed.
        Ok((policy.allows(&access), consent))
    }
}
