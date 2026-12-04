mod sql_query;
mod tool_policy;
mod data_management;
pub(crate) mod data_contracts;
mod correction_approval;
mod resources;
mod files_http;
pub(crate) use files_http::router as files_router;
mod reconciliation;

use std::sync::Arc;

use anyhow::Context;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use axum::{
    http::{header::WWW_AUTHENTICATE, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use deadpool_postgres::Pool;
use serde_json::{json, Value};
use std::net::SocketAddr;
use watch_tower_core::policy::AuditEvent;

use crate::auth::Authenticator;
use crate::store;
use tool_policy::{Access, Policy, Tool};

pub async fn handle(
    policy_pool: Pool,
    authenticator: Arc<Authenticator>,
    peer: SocketAddr,
    headers: HeaderMap,
    message: Value,
) -> Response {
    let supplied = headers
        .get("Authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or_default();
    if headers.get("Origin").is_some() {
        return StatusCode::FORBIDDEN.into_response();
    }

    let id = message["id"].clone();
    let method = message["method"].as_str().unwrap_or_default();
    if message["jsonrpc"] != "2.0"
        || method.is_empty()
        || (!id.is_null() && !id.is_number() && !id.is_string())
    {
        return rpc_error(id, -32600, "Invalid request");
    }
    let header_version = headers
        .get("MCP-Protocol-Version")
        .and_then(|value| value.to_str().ok());
    let body_version =
        message["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"].as_str();
    let declared_version = header_version.or(body_version);
    if declared_version.is_some_and(|version| {
        !matches!(
            version,
            "2026-07-28" | "2025-11-25" | "2025-06-18" | "2025-03-26"
        )
    }) {
        return unsupported_protocol(id, declared_version.unwrap_or_default());
    }
    let modern = header_version == Some("2026-07-28") || body_version == Some("2026-07-28");
    if modern {
        let expected_name = match method {
            "tools/call" => message["params"]["name"].as_str(),
            "resources/read" => message["params"]["uri"].as_str(),
            _ => None,
        };
        let actual_name = headers
            .get("Mcp-Name")
            .and_then(|value| value.to_str().ok());
        let protocol_header = header_version.unwrap_or_default();
        let protocol_body = body_version.unwrap_or_default();
        let method_header = headers
            .get("Mcp-Method")
            .and_then(|value| value.to_str().ok());
        let capabilities =
            message["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"].is_object();
        if protocol_header != protocol_body
            || method_header != Some(method)
            || !capabilities
            || expected_name.is_some_and(|name| actual_name != Some(name))
            || (expected_name.is_none() && actual_name.is_some())
        {
            return rpc_error_status(
                id,
                -32020,
                "MCP HTTP headers or request metadata do not match",
                StatusCode::BAD_REQUEST,
            );
        }
    }
    let principal = match authenticator.authenticate(supplied, peer.ip()).await {
        Ok(Some(principal)) => principal,
        Ok(None) => {
            audit_denial(
                &policy_pool,
                "unauthenticated",
                "unknown",
                None,
                method,
                "authentication",
            )
            .await;
            return unauthorized(&authenticator);
        }
        Err(_) => {
            audit_denial(
                &policy_pool,
                "authentication_unavailable",
                "unknown",
                None,
                method,
                "authentication",
            )
            .await;
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    };
    let (subject_id, account_bindings) = if let Some(identity) = &principal.identity {
        match store::resolve_identity(&policy_pool, identity).await {
            Ok(Some(mapping)) => (mapping.subject_id, mapping.bindings),
            Ok(None) => {
                audit_denial(
                    &policy_pool,
                    &principal.actor_id,
                    &principal.client_id,
                    None,
                    method,
                    "identity_mapping",
                )
                .await;
                return StatusCode::FORBIDDEN.into_response();
            }
            Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        }
    } else {
        (String::new(), store::AccountBindings::new())
    };
    if let Some(expected) = headers.get("x-watch-tower-expected-subject") {
        let matches = !subject_id.is_empty()
            && expected.as_bytes() == URL_SAFE_NO_PAD.encode(&subject_id).as_bytes();
        if !matches {
            audit_denial(
                &policy_pool, &principal.actor_id, &principal.client_id,
                principal.identity.as_ref().map(|_| subject_id.as_str()),
                method, "subject_scope",
            ).await;
            return rpc_error_status(id, -32003, "Authenticated subject does not match expected scope",
                StatusCode::FORBIDDEN);
        }
    }
    if id.is_null() {
        if modern {
            return rpc_error_status(id, -32601, "Method not found", StatusCode::NOT_FOUND);
        }
        return StatusCode::ACCEPTED.into_response();
    }

    let catalog: Vec<Tool> = followup_service_tools()
        .into_iter()
        .chain(crate::data_flow::operator_tools())
        .map(|definition| Tool::new(definition, Policy::Dispatcher))
        .chain(
            crate::ingest::mcp_tools()
                .into_iter()
                .chain(crate::state_machine::tools())
                .chain(data_management::tools())
                .chain(data_contracts::tools())
                .chain(correction_approval::tools())
                .chain(std::iter::once(resources::attachment_tool()))
                .chain(crate::data_flow::tools())
                .chain(std::iter::once(overlap_review_tool()))
                .chain(std::iter::once(sql_query::tool()))
                .filter_map(Tool::domain),
        )
        .collect();
    let access = Access {
        authenticator: &authenticator,
        pool: &policy_pool,
        principal: &principal,
        subject: principal.identity.as_ref().map(|_| subject_id.as_str()),
    };
    let resource_capability = if access.subject.is_some() {
        json!({"tools":{},"resources":{}})
    } else {
        json!({"tools":{}})
    };
    let output = match method {
        "initialize" => {
            let offered = message["params"]["protocolVersion"]
                .as_str()
                .unwrap_or_default();
            let version = match offered {
                "2025-03-26" | "2025-06-18" | "2025-11-25" => offered,
                _ => "2025-06-18",
            };
            json!({
                "protocolVersion": version,
                "capabilities": resource_capability,
                "serverInfo": server_info(version != "2025-03-26")
            })
        }
        "server/discover" if modern => json!({
            "resultType": "complete",
            "supportedVersions": ["2026-07-28"],
            "capabilities": resource_capability,
            "ttlMs": 0,
            "cacheScope": "private"
        }),
        "server/discover" => return rpc_error(id, -32601, "Method not found"),
        "ping" if !modern => json!({}),
        "resources/list" => json!({"resources":[]}),
        "resources/templates/list" => {
            if access.subject.is_some() { resources::templates() }
            else { json!({"resourceTemplates":[]}) }
        }
        "resources/read" => {
            if headers.contains_key("x-watch-tower-source-token") {
                return rpc_error(id, -32002, "Resource unavailable");
            }
            let Some(uri) = message["params"]["uri"].as_str() else {
                return rpc_error(id, -32602, "Missing resource URI");
            };
            let Ok(uri) = resources::parse(uri) else {
                return rpc_error(id, -32602, "Invalid resource URI");
            };
            match resources::read(&access,&account_bindings,uri).await {
                Ok(Some(contents)) => contents,
                Ok(None) => return rpc_error(id,-32002,"Resource unavailable"),
                Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
            }
        }
        "tools/list" => {
            let tools = match access.list(catalog).await {
                Ok(tools) => tools,
                Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
            };
            json!({ "tools": tools, "resultType": "complete", "ttlMs": 0, "cacheScope": "private" })
        }
        "tools/call" => {
            let params = &message["params"];
            let Some(name) = params["name"].as_str() else {
                return rpc_error(id, -32602, "Missing tool name");
            };
            let domain_arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let policy = catalog
                .iter()
                .rev()
                .find(|tool| tool.definition["name"] == name)
                .map(|tool| {
                    if name == "write_data_series"
                        && (domain_arguments.get("parent_record_id").is_some()
                            || domain_arguments.get("parent_source_identity").is_some())
                    {
                        Policy::DomainReadWrite
                    } else {
                        tool.policy
                    }
                });
            let required_action = policy.map(Policy::action).unwrap_or("read");
            let request_domain = arg_string(&domain_arguments, "domain_id");
            let policy_result = match policy {
                Some(policy) => access.call(policy, &request_domain).await,
                None => Ok((false, None)),
            };
            let (policy_allowed, consent) = policy_result.as_ref()
                .map(|(allowed, consent)| (*allowed, consent.as_ref()))
                .unwrap_or((false,None));
            let consent_version = consent.map(|grant| grant.version);
            let allowed = policy_allowed;
            let event = AuditEvent {
                actor_id: principal.actor_id.clone(),
                subject_id: access.subject.map(str::to_owned),
                operation: method.to_owned(),
                resource_id: name.to_owned(),
                allowed,
                consent_version,
            };
            let audit_id =
                match store::begin_audit(&policy_pool, &event, &principal.client_id).await {
                    Ok(audit_id) => audit_id,
                    Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
                };
            if !allowed {
                if store::finish_audit(&policy_pool, audit_id, false)
                    .await
                    .is_err()
                {
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
                if policy_result.is_err() {
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
                return forbidden(id, required_action);
            }
            let opt_in_workload = matches!(name, "write_data_record" | "write_data_series" | "write_data_event")
                && domain_arguments.get("workload").is_some();
            let backfill = opt_in_workload && domain_arguments["workload"] == "backfill";
            let apply = || async {
                let source_hash = crate::ingest::mcp_source_hash(&headers)?;
                anyhow::ensure!(source_hash.is_none() || matches!(name, "get_data_records" | "write_data_record"),
                    "record source tokens apply only to record calls");
                if name == "check_followup_delegation" {
                    return crate::execution_grants::verify(&policy_pool,&principal,&domain_arguments).await;
                }
                if !request_domain.is_empty() && access.subject.is_some()
                    && crate::sharing::restricted(&policy_pool,&subject_id,&principal.client_id,&request_domain).await?.is_some() {
                    anyhow::ensure!(source_hash.is_none() && matches!(name,"get_data_records"|"read_shared_records"|"export_shared_records"|"summarize_shared_records"),
                        "this client can only use the scoped record view");
                    return crate::sharing::read(&policy_pool,&subject_id,&principal.client_id,name,&domain_arguments,&account_bindings).await;
                }
                if matches!(name,"read_shared_records"|"export_shared_records"|"summarize_shared_records") {
                    anyhow::bail!("no sharing policy grants a record view to this client");
                }
                if name == "issue_followup_delegation" {
                    let grant = consent.context("delegation needs write consent")?;
                    return crate::execution_grants::issue(&policy_pool,&subject_id,&principal,&grant.grant_id,&domain_arguments).await;
                }
                if let Some(result)=crate::data_flow::execute(&policy_pool,&subject_id,&principal.client_id,
                    &principal.actor_id,&account_bindings,name,&domain_arguments).await? {
                    return Ok(result);
                }
                if matches!(name, "write_data_record" | "propose_record_correction")
                    && domain_arguments.get("restore_attachments_from").is_some()
                {
                    anyhow::ensure!(source_hash.is_none(), "attachment restore requires a linked user");
                    anyhow::ensure!(access.call(Policy::DomainRead, &request_domain).await?.0,
                        "attachment restore requires domain read access");
                    if name == "write_data_record" {
                        return resources::restore_attachments(
                            &access, &account_bindings, &domain_arguments,
                            consent.context("attachment restore requires write consent")?,
                        ).await;
                    }
                }
                if name=="get_data_record_history" {
                    return crate::historical_records::read(&policy_pool,&subject_id,&account_bindings,&domain_arguments).await;
                }
                if name == "query_data_sql" {
                    return sql_query::run(&policy_pool, &subject_id, &request_domain, &domain_arguments).await;
                }
                if matches!(name, "check_data_contract_change" | "activate_data_contract") {
                    data_contracts::change(&policy_pool, &subject_id, &domain_arguments, name=="activate_data_contract").await
                } else if name == "describe_data_type" {
                    data_management::describe_type(&policy_pool, &domain_arguments).await
                } else if name == "get_data_source_overview" {
                    data_management::source_overview(&policy_pool, &subject_id, &domain_arguments).await
                } else if name == "propose_record_correction" {
                    correction_approval::propose(
                        &access, &domain_arguments, consent.context("correction requires write consent")?,
                    ).await
                } else if name == "get_record_correction_proposal" {
                    correction_approval::get(&access, &domain_arguments).await
                } else if name == "decide_record_correction" {
                    correction_approval::decide(&access, &domain_arguments).await
                } else if name == "list_data_types" {
                    let requested = domain_arguments["domain_id"].as_str().filter(|domain| !domain.is_empty());
                    if let Some(domain) = requested {
                        crate::ingest::list_types(&policy_pool, Some(domain)).await
                    } else {
                        let mut types = Vec::new();
                        for domain in crate::ingest::domains(&policy_pool).await? {
                            let (allowed, _) = access.call(Policy::TypeRegistry, &domain).await?;
                            if allowed {
                                let Value::Array(entries) =
                                    crate::ingest::list_types(&policy_pool, Some(&domain)).await?
                                else {
                                    anyhow::bail!("invalid data type list");
                                };
                                types.extend(entries);
                            }
                        }
                        Ok(Value::Array(types))
                    }
                } else if name == "register_record_type" {
                    crate::ingest::register_record_type(&policy_pool, &domain_arguments).await
                } else if name == "register_event_type" {
                    crate::ingest::register_type_mcp(
                        &policy_pool,
                        &domain_arguments,
                        &principal.actor_id,
                    )
                    .await
                } else if name == "register_state_machine" {
                    crate::state_machine::register(
                        &policy_pool,
                        &principal,
                        &subject_id,
                        consent.map(|grant| grant.grant_id.as_str()),
                        &domain_arguments,
                    )
                    .await
                } else if name == "get_state_machine_state" {
                    crate::state_machine::get_state(&policy_pool, &subject_id, &domain_arguments)
                        .await
                } else if name == "write_data_event" {
                    crate::ingest::write_mcp_event(
                        &policy_pool,
                        &subject_id,
                        &domain_arguments,
                    )
                    .await
                } else if matches!(name,"get_data_events"|"get_data_series")
                    && (domain_arguments.get("pagination").is_some() || domain_arguments.get("cursor").is_some()) {
                    let read_grant = consent.context("query requires a scoped read grant")?;
                    let reader = format!("{}:{}:{}", principal.actor_id,principal.client_id,read_grant.grant_id);
                    crate::pagination::read(&policy_pool,&subject_id,&reader,&domain_arguments,name=="get_data_series").await
                } else if name == "get_data_events" {
                    crate::ingest::read_events(&policy_pool, &subject_id, &domain_arguments).await
                } else if name == "register_data_series" {
                    crate::series::register(&policy_pool, &domain_arguments).await
                } else if matches!(name, "begin_data_connection" | "get_data_connection" | "revoke_data_connection") {
                    crate::ingest::connections::call(
                        &policy_pool, name, &subject_id,
                        principal.identity.as_ref().context("connection requires an identity")?,
                        &consent.context("connection requires scoped consent")?.grant_id,
                        &domain_arguments,
                    ).await
                } else if name == "register_data_source" {
                    crate::ingest::register_data_source(
                        &policy_pool, &subject_id,
                        principal.identity.as_ref().context("source registration requires an identity")?,
                        &consent.context("source registration requires scoped consent")?.grant_id,
                        &domain_arguments,
                    ).await
                } else if name == "write_data_series" {
                    let domain = arg_string(&domain_arguments, "domain_id");
                    let kind = arg_string(&domain_arguments, "kind");
                    let mut client = policy_pool.get().await?;
                    let tx = client.transaction().await?;
                    let result = crate::series::ingest(
                        &tx,
                        &subject_id,
                        &principal.actor_id,
                        &domain,
                        &kind,
                        &domain_arguments,
                        crate::series::WriteOrigin::Mcp,
                    )
                    .await?;
                    tx.commit().await?;
                    Ok(result)
                } else if name == "get_data_series" {
                    let domain = arg_string(&domain_arguments, "domain_id");
                    let kind = arg_string(&domain_arguments, "kind");
                    crate::series::query(&policy_pool, &subject_id, &domain, &kind, &domain_arguments).await
                } else if name == "create_data_habit" {
                    crate::ingest::create_habit(
                        &policy_pool,
                        &subject_id,
                        &domain_arguments,
                    )
                    .await
                } else if name == "write_data_habit" {
                    crate::timetable::goals::change(
                        &policy_pool, &subject_id, &arg_string(&domain_arguments,"domain_id"),
                        &principal.actor_id,&domain_arguments,
                    ).await
                } else if name == "get_data_habits" {
                    crate::ingest::read_habits(&policy_pool, &subject_id, &domain_arguments).await
                } else if name == "summarize_data_intervals" {
                    crate::timetable::interval_summary::summarize(
                        &policy_pool, &subject_id, domain_arguments.clone(),
                    ).await
                } else if name == "get_data_records" {
                    crate::timetable::domain_records::query(&policy_pool, &subject_id, &domain_arguments, source_hash.as_deref()).await
                } else if name == "get_record_attachments" {
                    resources::attachments(&access, &account_bindings, &domain_arguments).await
                } else if name == "get_data_timetable" {
                    let domain_id = arg_string(&domain_arguments, "domain_id");
                    crate::timetable::domain_records::timeline(
                        &policy_pool,
                        &subject_id,
                        &domain_id,
                        &account_bindings,
                        &domain_arguments,
                    )
                    .await
                } else if name == "write_data_record" {
                    crate::ingest::write_registered_record_from_source(
                        &policy_pool,&subject_id,&principal.actor_id,&domain_arguments,
                        &account_bindings,source_hash.as_deref(),
                    ).await
                } else if name == "write_data_plan" {
                    crate::ingest::write_plan(
                        &policy_pool, &subject_id, &principal.actor_id, &domain_arguments, &account_bindings,
                    ).await
                } else if name == "evaluate_data_habit" {
                    crate::ingest::evaluate_habit(
                        &policy_pool,
                        &subject_id,
                        &principal.client_id,
                        consent.context("habit evaluation requires scoped consent")?,
                        &domain_arguments,
                    )
                    .await
                } else if name == "submit_data_followup" {
                    store::submit_record_followup(
                        &policy_pool, &subject_id, &principal.client_id,
                        &consent.context("follow-up requires scoped consent")?.grant_id, &domain_arguments,
                    ).await
                } else if name == "review_data_record_overlap" {
                    let args = &domain_arguments;
                    store::review_record_overlap(
                        &policy_pool,
                        &subject_id,
                        &request_domain,
                        &arg_string(args, "idempotency_key"),
                        &arg_string(args, "canonical_record_id"),
                        args["canonical_revision"].as_i64().unwrap_or_default(),
                        &arg_string(args, "candidate_record_id"),
                        args["candidate_revision"].as_i64().unwrap_or_default(),
                        &arg_string(args, "decision"),
                        &principal.actor_id,
                    )
                    .await
                } else if name == "claim_followups" {
                    let args = &params["arguments"];
                    let worker_id = arg_string(args, "worker_id");
                    let limit = args["limit"].as_i64().unwrap_or(20);
                    if worker_id.trim().is_empty() {
                        Err(anyhow::anyhow!("missing follow-up dispatcher id"))
                    } else {
                        claim_authorized_followups(&policy_pool, &authenticator, &worker_id, limit)
                            .await
                    }
                } else if name == "bind_followup_workflow" {
                    let args = &params["arguments"];
                    let deadline_at = match args["deadline_at"].as_str() {
                        Some(value) => Some(
                            chrono::DateTime::parse_from_rfc3339(value)?
                                .with_timezone(&chrono::Utc),
                        ),
                        None => None,
                    };
                    let workflow = watch_tower_core::followups::WorkflowExecutionRef {
                        workflow_id: args["workflow_id"].as_str().map(str::to_owned),
                        run_id: arg_string(args, "run_id"),
                        task_key: arg_string(args, "task_key"),
                        assignee_id: args["assignee_id"].as_str().map(str::to_owned),
                        deadline_at,
                    };
                    store::bind_followup_workflow(
                        &policy_pool,
                        &arg_string(args, "idempotency_key"),
                        &arg_string(args, "worker_id"),
                        &workflow,
                    )
                    .await
                    .and_then(|bound| {
                        if bound {
                            Ok(json!({"bound": true}))
                        } else {
                            Err(anyhow::anyhow!(
                                "follow-up dispatch lease is stale or not owned"
                            ))
                        }
                    })
                } else if name == "finish_followup_workflow" {
                    let args = &params["arguments"];
                    let key = arg_string(args, "idempotency_key");
                    let run_id = arg_string(args, "workflow_run_id");
                    store::finish_followup_workflow(&policy_pool, &key, &run_id)
                        .await
                        .map(|finished| json!({"finished": finished}))
                } else if name == "heartbeat_followup_workflow" {
                    let args = &params["arguments"];
                    store::heartbeat_followup_workflow(
                        &policy_pool,
                        &arg_string(args, "idempotency_key"),
                        &arg_string(args, "workflow_run_id"),
                    )
                    .await
                    .map(|accepted| json!({"heartbeat_accepted":accepted}))
                } else if name == "ack_followup_cancellation" {
                    let args = &params["arguments"];
                    store::acknowledge_followup_cancellation(
                        &policy_pool,
                        &arg_string(args, "idempotency_key"),
                        args["workflow_run_id"].as_str(),
                        &arg_string(args, "outcome"),
                    )
                    .await
                    .map(|acknowledged| json!({"acknowledged":acknowledged}))
                } else if name == "get_runtime_reconciliation" {
                    reconciliation::inspect(&policy_pool,&domain_arguments).await
                } else if name == "get_followup_delivery_alerts" {
                    store::list_followup_delivery_alerts(&policy_pool,&params["arguments"]).await
                } else {
                    anyhow::bail!("No handler for tool {name}")
                }
            };
            // The consent guard holds a pool slot while a mutation runs.
            static MUTATIONS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
            let result = if required_action == "write" {
                let workload = if opt_in_workload {
                    let scope = serde_json::to_vec(&(&subject_id, &request_domain, &principal.client_id))
                        .expect("serializable workload scope");
                    crate::workload::acquire(backfill, &scope).map(Some)
                } else {
                    Ok(None)
                };
                match workload {
                    Err(busy) => Err(busy.into()),
                    Ok(_workload) => {
                        let _write_permit = if backfill {
                            None
                        } else {
                            Some(MUTATIONS.acquire().await.expect("mutation semaphore stays open"))
                        };
                        if let Some(grant) = consent {
                            store::with_domain_write_consent(
                                &policy_pool,
                                &subject_id,
                                &principal.client_id,
                                &request_domain,
                                &grant.grant_id,
                                apply,
                            )
                            .await
                        } else {
                            apply().await
                        }
                    }
                }
            } else {
                apply().await
            };
            if store::finish_audit(&policy_pool, audit_id, result.is_ok())
                .await
                .is_err()
            {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            match result {
                Ok(value) => json!({
                    "content": if declared_version == Some("2025-03-26") {
                        vec![json!({"type":"text","text":value.to_string()})]
                    } else { resources::content(name, &domain_arguments, &value) },
                    "structuredContent": value
                }),
                Err(error) => tool_execution_error(&error),
            }
        }
        "notifications/initialized" => json!({}),
        _ if modern => {
            return rpc_error_status(id, -32601, "Method not found", StatusCode::NOT_FOUND);
        }
        _ => return rpc_error(id, -32601, "Method not found"),
    };
    let mut output = output;
    if modern {
        if let Some(result) = output.as_object_mut() {
            result.entry("resultType").or_insert(json!("complete"));
            if method.starts_with("resources/") {
                result.insert("ttlMs".into(), json!(0));
                result.insert("cacheScope".into(), json!("private"));
            }
            result.insert(
                "_meta".into(),
                json!({
                    "io.modelcontextprotocol/serverInfo": server_info(true)
                }),
            );
        }
    }
    Json(json!({ "jsonrpc": "2.0", "id": id, "result": output })).into_response()
}

fn server_info(with_title: bool) -> Value {
    // This identifier predates the display title and is used by existing clients.
    let mut info = json!({ "name": "health-watch-tower", "version": env!("CARGO_PKG_VERSION") });
    if with_title {
        info["title"] = json!("Super Planet");
    }
    info
}

fn tool_execution_error(error: &anyhow::Error) -> Value {
    if error.is::<crate::workload::Busy>() {
        return json!({"isError":true,"content":[{"type":"text","text":error.to_string()}],
            "structuredContent":{"code":"workload_busy","retryable":true,"retry_after_seconds":1}});
    }
    if error.is::<crate::workload::BudgetExceeded>() || error.is::<crate::jetstream::BrokerUnavailable>() {
        let broker = error.is::<crate::jetstream::BrokerUnavailable>();
        let code = if broker { "event_ingest_temporarily_unavailable" } else { "query_budget_exceeded" };
        return json!({"isError":true,"content":[{"type":"text","text":error.to_string()}],
            "structuredContent":{"code":code,"retryable":broker}});
    }
    let retryable = crate::storage_failure::retryable(error);
    let (code, message) = if retryable {
        ("storage_temporarily_unavailable", "Storage is temporarily unavailable".to_owned())
    } else if let Some(rejection) = error.downcast_ref::<crate::ingest::admission::RejectedEvent>() {
        (rejection.code, rejection.to_string())
    } else if error.is::<crate::timetable::domain_records::RecordRevisionUnavailable>() {
        ("record_revision_unavailable", error.to_string())
    } else if error.is::<crate::series::InvalidSampleValue>() {
        ("sample_value_invalid", error.to_string())
    } else if crate::storage_failure::postgres_error(error).is_some() {
        ("storage_operation_failed", "Storage could not complete the operation".to_owned())
    } else {
        ("tool_execution_failed", error.to_string())
    };
    json!({
        "isError": true,
        "content": [{"type": "text", "text": message}],
        "structuredContent": {"code": code, "retryable": retryable}
    })
}

fn rpc_error(id: Value, code: i32, message: &str) -> Response {
    Json(json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message }
    }))
    .into_response()
}

fn rpc_error_status(id: Value, code: i32, message: &str, status: StatusCode) -> Response {
    let mut response = rpc_error(id, code, message);
    *response.status_mut() = status;
    response
}

fn unsupported_protocol(id: Value, requested: &str) -> Response {
    Json(json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": -32022,
            "message": "Unsupported protocol version",
            "data": {
                "supported": ["2026-07-28", "2025-11-25", "2025-06-18", "2025-03-26"],
                "requested": requested
            }
        }
    }))
    .into_response()
}

fn forbidden(id: Value, action: &str) -> Response {
    let scope = if action == "write" {
        "records.write"
    } else {
        "records.read"
    };
    let mut response =
        rpc_error_status(id, -32003, "Insufficient permission", StatusCode::FORBIDDEN);
    if let Ok(value) = HeaderValue::from_str(&format!(
        "Bearer error=\"insufficient_scope\", scope=\"{scope}\""
    )) {
        response.headers_mut().insert(WWW_AUTHENTICATE, value);
    }
    response
}

async fn audit_denial(
    pool: &Pool,
    actor_id: &str,
    client_id: &str,
    subject_id: Option<&str>,
    method: &str,
    resource: &str,
) {
    let event = AuditEvent {
        actor_id: actor_id.to_owned(),
        subject_id: subject_id.map(str::to_owned),
        operation: method.to_owned(),
        resource_id: resource.to_owned(),
        allowed: false,
        consent_version: None,
    };
    if let Ok(id) = store::begin_audit(pool, &event, client_id).await {
        let _ = store::finish_audit(pool, id, false).await;
    }
}

fn unauthorized(authenticator: &Authenticator) -> Response {
    let mut response = StatusCode::UNAUTHORIZED.into_response();
    if let Some(url) = authenticator.resource_metadata_url() {
        let challenge = format!("Bearer resource_metadata=\"{url}\"");
        if let Ok(value) = HeaderValue::from_str(&challenge) {
            response.headers_mut().insert(WWW_AUTHENTICATE, value);
        }
    }
    response
}

fn arg_string(args: &Value, key: &str) -> String {
    args[key].as_str().unwrap_or_default().to_owned()
}

async fn claim_authorized_followups(
    pool: &Pool,
    authenticator: &Authenticator,
    worker_id: &str,
    limit: i64,
) -> anyhow::Result<Value> {
    let mut items = store::claim_followups(pool, worker_id, limit).await?;
    let mut refreshed = Vec::new();
    for mut item in items.drain(..) {
        let subject = item["subject_id"].as_str().unwrap_or_default();
        let role = item["role"].as_str().unwrap_or_default();
        let domain = item["domain_id"].as_str().unwrap_or_default();
        let assignees = authenticator
            .users_for_domain_role(pool,domain, role, subject)
            .await?;
        let key = item["idempotency_key"].as_str().unwrap_or_default();
        if !store::refresh_claimed_followup_assignees(pool, key, worker_id, &assignees).await? {
            continue;
        }
        if !assignees.is_empty() {
            item["assignees"] = json!(assignees);
            refreshed.push(item);
        }
    }
    Ok(json!({ "items": refreshed }))
}

fn overlap_review_tool() -> Value {
    json!({
            "name":"review_data_record_overlap",
            "description":"Persist an audited human decision for two current, approximately overlapping records of a type with interval deduplication enabled. The first record remains canonical when decision is duplicate. Decisions are bound to both revisions; correcting either record makes the old decision inapplicable. A new idempotency key can append a superseding review decision. This does not alter either source record.",
            "inputSchema":{
                "type":"object",
                "properties":{
                    "domain_id":{"type":"string","minLength":1},
                    "idempotency_key":{"type":"string","minLength":1,"maxLength":160},
                    "canonical_record_id":{"type":"string","minLength":1,"maxLength":160},
                    "canonical_revision":{"type":"integer","minimum":1},
                    "candidate_record_id":{"type":"string","minLength":1,"maxLength":160},
                    "candidate_revision":{"type":"integer","minimum":1},
                    "decision":{"type":"string","enum":["duplicate","distinct"]}
                },
                "required":["domain_id","idempotency_key","canonical_record_id","canonical_revision","candidate_record_id","candidate_revision","decision"],
                "additionalProperties":false
            }
        })
}

fn followup_service_tools() -> Vec<Value> {
    vec![
        json!({
            "name":"claim_followups",
            "description":"Claim eligible generic follow-up dispatches for the AI Agent Workflow scheduler. Claims contain references only; Workflow owns responses and deadlines.",
            "inputSchema":{
                "type":"object",
                "properties":{
                    "worker_id":{"type":"string","minLength":1,"maxLength":120},
                    "limit":{"type":"integer","minimum":1,"maximum":100}
                },
                "required":["worker_id"],
                "additionalProperties":false
            }
        }),
        json!({
            "name":"bind_followup_workflow",
            "description":"Link a claimed follow-up request to its already-started AI Agent Workflow execution. Pass deadline_at when the user-response workflow has a due time. The separate heartbeat lease is always started and monitored.",
            "inputSchema":{
                "type":"object",
                "properties":{
                    "idempotency_key":{"type":"string","minLength":1},
                    "worker_id":{"type":"string","minLength":1},
                    "workflow_id":{"type":"string","minLength":1},
                    "run_id":{"type":"string","minLength":1},
                    "task_key":{"type":"string","minLength":1},
                    "assignee_id":{"type":"string"},
                    "deadline_at":{"type":"string","format":"date-time"}
                },
                "required":["idempotency_key","worker_id","workflow_id","run_id","task_key"],
                "additionalProperties":false
            }
        }),
        json!({
            "name":"finish_followup_workflow",
            "description":"Record that the AI Agent observed the linked Workflow run reach a terminal state. The response and deadline outcome remain in Workflow.",
            "inputSchema":{
                "type":"object",
                "properties":{
                    "idempotency_key":{"type":"string","minLength":1},
                    "workflow_run_id":{"type":"string","minLength":1}
                },
                "required":["idempotency_key","workflow_run_id"],
                "additionalProperties":false
            }
        }),
        json!({
            "name":"heartbeat_followup_workflow",
            "description":"Signal that the linked AI Agent Workflow run is alive. Call at least once before the Super Planet heartbeat timeout; this changes only liveness metadata and never extends a user-response deadline or stores a response.",
            "inputSchema":{
                "type":"object",
                "properties":{
                    "idempotency_key":{"type":"string","minLength":1},
                    "workflow_run_id":{"type":"string","minLength":1}
                },
                "required":["idempotency_key","workflow_run_id"],
                "additionalProperties":false
            }
        }),
        reconciliation::tool(),
        json!({
            "name":"get_followup_delivery_alerts",
            "description":"List pending, overdue, stalled, or superseded follow-up Workflows and delayed or failed processing, including event storage, rule evaluation, state application, and result delivery. Record corrections, erasure requests, and changed rule versions may require stopping stale work and reporting cancellation or compensation.",
            "inputSchema":{"type":"object","properties":{
                "processing_cursor":{"type":"string","maxLength":4096,"description":"Use processing_next_cursor from the previous response."},
                "workflow_cursor":{"type":"string","maxLength":4096,"description":"Use workflow_next_cursor from the previous response."}
            },"additionalProperties":false}
        }),
        json!({
            "name":"ack_followup_cancellation",
            "description":"Acknowledge a record-correction, erasure, or superseded-rule Workflow request after stopping stale work, removing erased record data when applicable, and assessing side effects. Keep compensation_required alerts open until compensation is complete.",
            "inputSchema":{
                "type":"object",
                "properties":{
                    "idempotency_key":{"type":"string","minLength":1},
                    "workflow_run_id":{"type":"string","minLength":1},
                    "outcome":{"type":"string","enum":["cancelled","completed_without_effect","compensation_required","compensation_completed"]}
                },
                "required":["idempotency_key","outcome"],
                "additionalProperties":false
            }
        }),
    ]
}

#[cfg(test)]
async fn test_openfga_allow() -> anyhow::Result<(String, tokio::task::JoinHandle<()>)> {
    let router = axum::Router::new().route(
        "/stores/fixture/check",
        axum::routing::post(|| async { Json(json!({"allowed":true})) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    Ok((url, task))
}

#[cfg(test)]
mod tool_policy_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
    async fn study_mcp_reuses_goals_without_inheriting_health_access() -> anyhow::Result<()> {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let subject = "timetable-mcp-owner";
        let pool = store::connect(&url).await?;
        for (domain, kind, quantity) in [
            ("study", "study.focus_session", "seconds"),
            ("health", "water", "ml"),
            ("health", "sleep", "seconds"),
        ] {
            crate::ingest::register_record_type(&pool, &json!({
                "domain_id":domain,"kind":kind,"unit":"entry","retention_seconds":315360000,
                "quantity_field":quantity,"deduplicate_interval":kind=="sleep",
                "schema":{"type":"object","properties":{(quantity):{"type":"integer","minimum":1}}}
            })).await?;
        }
        crate::series::register(&pool, &json!({
            "domain_id":"study","kind":"study.focus_activity","unit":"flag",
            "retention_seconds":2592000,"schema":{"type":"integer","enum":[0,1]}
        })).await?;
        let (fga_url, fga) = test_openfga_allow().await?;
        let authenticator = Arc::new(crate::auth::tests::gateway_authenticator(
            fga_url, "test-read", "test-write",
        ));
        let token = crate::auth::tests::signed_token("gemini-watch-tower", "records.read records.write");
        let send = |bearer: String, method: &'static str, params: Value| {
            let (pool, auth) = (pool.clone(), authenticator.clone());
            async move {
                let mut headers = HeaderMap::new();
                headers.insert(
                    "Authorization",
                    HeaderValue::from_str(&format!("Bearer {bearer}"))?,
                );
                if params["_meta"]["io.modelcontextprotocol/protocolVersion"] == "2026-07-28" {
                    headers.insert("MCP-Protocol-Version", HeaderValue::from_static("2026-07-28"));
                    headers.insert("Mcp-Method", HeaderValue::from_static(method));
                    if let Some(name) = params["name"].as_str().or_else(|| params["uri"].as_str()) {
                        headers.insert("Mcp-Name", HeaderValue::from_str(name)?);
                    }
                }
                let response = Box::pin(handle(
                    pool,
                    auth,
                    "127.0.0.1:11200".parse()?,
                    headers,
                    json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}),
                ))
                .await;
                let body = axum::body::to_bytes(response.into_body(), 2_000_000).await?;
                Ok::<_, anyhow::Error>(serde_json::from_slice::<Value>(&body)?)
            }
        };
        let client = pool.get().await?;
        client.execute(
            "INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'Asia/Seoul'),('different-fixture-owner','UTC')",
            &[&subject],
        ).await?;
        client.execute(
            "INSERT INTO watch_tower.identity_link(issuer,client_id,external_subject,subject_id)
             VALUES ('https://identity.example/realms/health','gemini-watch-tower','person-oidc-42',$1)",
            &[&subject],
        ).await?;
        client.execute(
            "INSERT INTO watch_tower.external_subject_binding(subject_id,binding_type,authority,external_id,confirmed_by)
             VALUES ($1,$2,watch_tower.identity_link_authority(
                'https://identity.example/realms/health','gemini-watch-tower','person-oidc-42'),
                'fitness-fixture','fixture')",
            &[&subject,&crate::store::TEST_OWNER_BINDING],
        ).await?;
        client.execute(
            "INSERT INTO watch_tower.identity_link(issuer,client_id,external_subject,subject_id)
             VALUES ('https://fixture.example','study-client','study-user',$1)", &[&subject],
        ).await?;
        let study_identity = watch_tower_core::policy::ExternalIdentity {
            issuer: "https://fixture.example".into(),
            client_id: "study-client".into(),
            subject: "study-user".into(),
        };
        let study_mapping = store::resolve_identity(&pool, &study_identity)
            .await?
            .expect("study identity resolves");
        assert_eq!(study_mapping.subject_id, subject);
        assert!(study_mapping.external_binding(crate::store::TEST_OWNER_BINDING).is_none());
        client.execute(
            "INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
             VALUES ('health-test-read',$1,'gemini-watch-tower','health.read',1,'operator'),
                    ('health-test-write',$1,'gemini-watch-tower','health.write',1,'operator')", &[&subject],
        ).await?;
        let date = json!({"domain_id":"study","start":"2026-11-23","end":"2026-11-29"});
        let rpc = |method, params| send(token.clone(), method, params);
        let dispatch = |name, arguments| {
            send("test-write".into(), "tools/call", json!({"name":name,"arguments":arguments}))
        };
        let call = |name: &'static str, arguments: Value| {
            rpc("tools/call", json!({"name":name,"arguments":arguments}))
        };
        let list = rpc("tools/list", json!({})).await?;
        assert!(!list["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "get_habit_timetable"));
        assert!(!list["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "get_study_timetable"));
        assert!(call("get_data_timetable", date.clone()).await?["error"].is_object());
        client.execute(
            "INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
             VALUES ('study-test-read',$1,'gemini-watch-tower','study.read',1,'operator'),
                    ('study-test-write',$1,'gemini-watch-tower','study.write',1,'operator')", &[&subject],
        ).await?;
        let write = |mut args: Value| {
            args["domain_id"] = json!("study");
            let operation = args["operation"].as_str().unwrap_or_default();
            let tool = match operation {
                "ingest_series" => {
                    args["kind"] = json!("study.focus_activity");
                    "write_data_series"
                }
                "create_habit" => {
                    args["aggregation"] = json!("sum");
                    args["record_type"] = json!("study.focus_session");
                    args["quantity_field"] = json!("seconds");
                    "create_data_habit"
                }
                "evaluate_goal" => "evaluate_data_habit",
                "create_plan" | "update_plan" | "delete_plan" => {
                    args["record_type"] = json!("study.focus_session");
                    "write_data_plan"
                }
                _ => {
                    args["record_type"] = json!("study.focus_session");
                    "write_data_record"
                }
            };
            if matches!(tool, "write_data_series" | "create_data_habit" | "evaluate_data_habit") {
                args.as_object_mut().unwrap().remove("operation");
            }
            call(tool, args)
        };
        let series_anchor = (chrono::Utc::now() - chrono::Duration::days(1))
            .date_naive()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        let samples: Vec<Value> = (0..1000)
            .map(|i| {
                json!({
                    "occurred_at":series_anchor+chrono::Duration::seconds(i),
                    "sample_key":format!("sample-{i}"),"value":i%2
                })
            })
            .collect();
        let mut ingest = json!({"operation":"ingest_series","source_id":"fixture-timer",
            "request_key":"batch-1","samples":samples});
        let accepted = write(ingest.clone()).await?;
        assert_eq!(
            accepted["result"]["structuredContent"]["inserted_count"], 1000,
            "{accepted}"
        );
        ingest["samples"].as_array_mut().unwrap().reverse();
        let replay = write(ingest.clone()).await?;
        assert_eq!(
            replay["result"]["structuredContent"]["status"], "replayed",
            "{replay}"
        );
        ingest["samples"][0]["value"] = json!(0);
        assert_eq!(write(ingest.clone()).await?["result"]["isError"], true);
        ingest["request_key"] = json!("conflicting-batch");
        assert_eq!(write(ingest).await?["result"]["isError"], true);
        let range = json!({"domain_id":"study","kind":"study.focus_activity","source_id":"fixture-timer","start":series_anchor,
            "end":series_anchor+chrono::Duration::days(1),"limit":2});
        let page = call("get_data_series", range.clone()).await?;
        assert_eq!(
            page["result"]["structuredContent"]["samples"][1]["sample_key"], "sample-1",
            "{page}"
        );
        assert_eq!(page["result"]["structuredContent"]["next_offset"], 2);
        let mut next = range.clone();
        next["offset"] = json!(2);
        let page_two = call("get_data_series", next).await?;
        assert_eq!(
            page_two["result"]["structuredContent"]["samples"][0]["sample_key"], "sample-2",
            "{page_two}"
        );
        let old = series_anchor - chrono::Duration::days(31);
        client.execute(
            "INSERT INTO watch_tower.series_sample(subject_id,domain_id,kind,source_id,occurred_at,sample_key,value)
             VALUES ($1,'study','study.focus_activity','fixture-timer',$2,'expired','0'::jsonb),
                    ('different-fixture-owner','study','study.focus_activity','fixture-timer',$3,'private','1'::jsonb)",
            &[&subject,&old,&series_anchor],
        ).await?;
        let hidden = call(
            "get_data_series",
            json!({"domain_id":"study","kind":"study.focus_activity","source_id":"fixture-timer","start":old,
            "end":old+chrono::Duration::hours(1)}),
        )
        .await?;
        assert_eq!(
            hidden["result"]["structuredContent"]["samples"],
            json!([]),
            "{hidden}"
        );
        crate::series::purge_expired(&pool).await?;
        let counts=client.query_one(
            "SELECT count(*) FILTER(WHERE sample_key='expired'),count(*) FILTER(WHERE sample_key='private')
             FROM watch_tower.series_sample WHERE source_id='fixture-timer'",&[],
        ).await?;
        assert_eq!((counts.get::<_, i64>(0), counts.get::<_, i64>(1)), (0, 1));
        let visible = call("get_data_series", range.clone()).await?;
        assert_eq!(
            visible["result"]["structuredContent"]["samples"][0]["sample_key"], "sample-0",
            "{visible}"
        );
        let goal_args = json!({"operation":"create_habit","title":"Focus","cadence":"weekly","target_value":1800,
            "timezone":"Asia/Seoul","starts_on":"2025-11-24",
            "filter":"data.seconds >= 900 && data.seconds <= 1800"});
        let progress_only = write(goal_args.clone()).await?;
        let progress_only_id = &progress_only["result"]["structuredContent"]["recurring_action_id"];
        assert!(progress_only_id.is_string(),"{progress_only}");
        let retired_identifier = write(json!({"operation":"evaluate_goal","habit_id":progress_only_id,
            "period_start":"2025-11-24"})).await?;
        assert_eq!(retired_identifier["result"]["isError"], true, "{retired_identifier}");
        let progress_only = write(json!({"operation":"evaluate_goal","recurring_action_id":progress_only_id,
            "period_start":"2025-11-24"})).await?;
        assert_eq!(progress_only["result"]["structuredContent"]["met"], false, "{progress_only}");
        assert!(progress_only["result"]["structuredContent"]["follow_up"].is_null());
        let mut goal_args = goal_args;
        goal_args["followup_role"] = json!("study_reviewer");
        assert_eq!(write(goal_args.clone()).await?["result"]["isError"], true);
        client.execute(
            "INSERT INTO watch_tower.followup_role(domain_id,role) VALUES ('study','study_reviewer')",
            &[],
        ).await?;
        let goal = write(goal_args).await?;
        assert_eq!(
            goal["result"]["structuredContent"]["status"], "created",
            "{goal}"
        );
        let health_plan = call("write_data_plan",json!({"domain_id":"health","operation":"create_plan",
            "record_type":"water","request_key":"shared-plan-key","planned_at":"2026-11-24T09:00:00Z","payload":{"ml":300}
        })).await?;
        assert_eq!(
            health_plan["result"]["structuredContent"]["status"], "created",
            "{health_plan}"
        );
        let plan = write(
            json!({"operation":"create_plan","request_key":"shared-plan-key",
            "planned_at":"2026-11-24T09:00:00Z","payload":{"seconds":1800}}),
        )
        .await?;
        assert_eq!(
            plan["result"]["structuredContent"]["status"], "created",
            "{plan}"
        );
        let plan_id = &plan["result"]["structuredContent"]["id"];
        let revised_plan = write(
            json!({"operation":"update_plan","id":plan_id,"expected_revision":1,
            "planned_at":"2026-11-24T09:00:00Z","payload":{"seconds":1500}}),
        )
        .await?;
        assert_eq!(
            revised_plan["result"]["structuredContent"]["revision"], 2,
            "{revised_plan}"
        );
        let attempted_cross_delete = call(
            "write_data_plan",
            json!({"domain_id":"health","record_type":"water","operation":"delete_plan",
                "id":plan_id,"expected_revision":2
            }),
        )
        .await?;
        assert_eq!(
            attempted_cross_delete["result"]["isError"], true,
            "{attempted_cross_delete}"
        );
        let entry = json!({"operation":"create_record","request_key":"first-focus","plan_id":plan_id,
            "occurred_at":"2026-11-24T09:00:00Z","payload":{"seconds":1800}});
        let create = write(entry.clone()).await?;
        assert_eq!(
            create["result"]["structuredContent"]["status"], "created",
            "{create}"
        );
        let record_id = &create["result"]["structuredContent"]["id"];
        assert_eq!(
            write(entry.clone()).await?["result"]["structuredContent"]["status"],
            "replayed"
        );
        let replays = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let (a, b, c, d, e, f, g, h) = tokio::join!(
                write(entry.clone()),
                write(entry.clone()),
                write(entry.clone()),
                write(entry.clone()),
                write(entry.clone()),
                write(entry.clone()),
                write(entry.clone()),
                write(entry.clone())
            );
            [a, b, c, d, e, f, g, h]
        })
        .await?;
        for response in replays {
            assert_eq!(
                response?["result"]["structuredContent"]["status"],
                "replayed"
            );
        }
        let timeline = |args| call("get_data_timetable", args);
        let linked = timeline(date.clone()).await?;
        let linked = &linked["result"]["structuredContent"];
        assert_eq!(linked["plans"][0]["actual_id"], *record_id);
        assert_eq!(linked["items"][0]["plan_revision"], 2);
        assert_eq!(
            write(json!({"operation":"delete_plan","id":plan_id,"expected_revision":2})).await?
                ["result"]["isError"],
            true
        );
        assert_eq!(
            timeline(date.clone()).await?["result"]["structuredContent"]["habits"][0]["periods"][0]
                ["actual"],
            1800
        );
        assert!(call("get_habit_timetable", date.clone()).await?["error"].is_object());
        let corrected = write(
            json!({"operation":"update_record","id":record_id,"expected_revision":1,
            "occurred_at":"2026-11-24T09:00:00Z","payload":{"seconds":900}}),
        )
        .await?;
        assert_eq!(
            corrected["result"]["structuredContent"]["revision"], 2,
            "{corrected}"
        );
        assert_eq!(
            timeline(date.clone()).await?["result"]["structuredContent"]["habits"][0]["periods"][0]
                ["actual"],
            900
        );
        let study_query = json!({
            "domain_id":"study","start":"2026-11-24T00:00:00Z","end":"2026-11-25T00:00:00Z",
            "sql":"SELECT SUM(CAST(payload ->> 'seconds' AS BIGINT)) AS seconds FROM records WHERE kind = 'study.focus_session'"
        });
        let contract = call("describe_data_type",json!({"domain_id":"study","storage":"record","type_id":"study.focus_session"})).await?;
        let contract_link = contract["result"]["content"].as_array().unwrap().iter()
            .find(|item| item["type"]=="resource_link").context("contract resource link")?;
        let contract_read = rpc("resources/read",json!({"uri":contract_link["uri"]})).await?;
        let version: Value = serde_json::from_str(contract_read["result"]["contents"][0]["text"]
            .as_str().with_context(|| format!("read contract: {contract_read}"))?)?;
        assert_eq!(version["contract_version"],1);
        assert_eq!(version["type_id"],"study.focus_session");
        let summary = call("query_data_sql", study_query.clone()).await?;
        assert_eq!(summary["result"]["structuredContent"]["rows"], json!([{"seconds":900}]), "{summary}");
        let resource_args = json!({"uri": format!("watchtower://record/{}/{}/2",
            URL_SAFE_NO_PAD.encode("study"), URL_SAFE_NO_PAD.encode(record_id.as_str().unwrap()))});
        let resource = rpc("resources/read",resource_args.clone()).await?;
        let contents: Value = serde_json::from_str(resource["result"]["contents"][0]["text"]
            .as_str().with_context(|| format!("read evidence: {resource}"))?)?;
        assert_eq!(contents["revision"],2);
        assert_eq!(&contents["id"],record_id);
        let modern_resource = rpc("resources/read",json!({"uri":resource_args["uri"],
            "_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28",
                     "io.modelcontextprotocol/clientCapabilities":{}}})).await?;
        assert_eq!(modern_resource["result"]["ttlMs"],0,"{modern_resource}");
        assert_eq!(modern_resource["result"]["cacheScope"],"private");
        assert!(send("test-write".into(),"resources/read",resource_args.clone()).await?["error"].is_object());
        let modern = |arguments: Value| rpc("tools/call",json!({
            "name":"query_data_sql","arguments":arguments,
            "_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28",
                     "io.modelcontextprotocol/clientCapabilities":{}}
        }));
        assert_eq!(modern(study_query.clone()).await?["result"]["resultType"],"complete");
        let invalid = modern(json!({"domain_id":"study"})).await?;
        assert_eq!(invalid["result"]["resultType"],"complete");
        assert_eq!(invalid["result"]["isError"],true);
        assert_eq!(invalid["result"]["structuredContent"]["retryable"],false);
        let stale =
            write(json!({"operation":"delete_record","id":record_id,"expected_revision":1}))
                .await?;
        assert_eq!(stale["result"]["isError"], true, "{stale}");
        assert_eq!(stale["result"]["structuredContent"]["code"],"record_revision_unavailable");
        let deleted =
            write(json!({"operation":"delete_record","id":record_id,"expected_revision":2}))
                .await?;
        assert_eq!(
            deleted["result"]["structuredContent"]["status"], "deleted",
            "{deleted}"
        );
        assert!(rpc("resources/read",resource_args).await?["error"].is_object());
        let after = timeline(date.clone()).await?;
        assert_eq!(after["result"]["structuredContent"]["items"], json!([]));
        assert_eq!(
            after["result"]["structuredContent"]["habits"][0]["periods"][0]["actual"],
            0
        );
        assert_eq!(
            after["result"]["structuredContent"]["plans"][0]["actual_id"],
            Value::Null
        );
        let deleted_plan =
            write(json!({"operation":"delete_plan","id":plan_id,"expected_revision":2})).await?;
        assert_eq!(
            deleted_plan["result"]["structuredContent"]["status"], "deleted",
            "{deleted_plan}"
        );
        let habit_id = &goal["result"]["structuredContent"]["recurring_action_id"];
        let evaluate =
            json!({"operation":"evaluate_goal","recurring_action_id":habit_id,"period_start":"2025-11-24"});
        let missed = write(evaluate.clone()).await?;
        assert_eq!(
            missed["result"]["structuredContent"]["met"], false,
            "{missed}"
        );
        let followup = &missed["result"]["structuredContent"]["follow_up"];
        let key = &followup["idempotency_key"];
        assert_eq!(followup["role"], "study_reviewer");
        assert_eq!(
            write(evaluate.clone()).await?["result"]["structuredContent"]["follow_up"]
                ["idempotency_key"],
            *key
        );
        let claimed = store::claim_followups(&pool, "fixture-workflow-worker", 10).await?;
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0]["idempotency_key"], *key);
        let bound = dispatch("bind_followup_workflow",json!({
            "idempotency_key":key,"worker_id":"fixture-workflow-worker","workflow_id":"fixture-workflow",
            "task_key":key,"run_id":"fixture-run",
        })).await?;
        assert_eq!(
            bound["result"]["structuredContent"]["bound"], true,
            "{bound}"
        );
        let excluded = write(
            json!({"operation":"create_record","request_key":"late-focus",
            "occurred_at":"2025-11-24T09:00:00Z","payload":{"seconds":3600}}),
        )
        .await?;
        assert_eq!(
            excluded["result"]["structuredContent"]["status"], "created",
            "{excluded}"
        );
        let still_missed = write(evaluate.clone()).await?;
        assert_eq!(still_missed["result"]["structuredContent"]["actual"], 0);
        assert_eq!(
            still_missed["result"]["structuredContent"]["follow_up"]["idempotency_key"],
            *key
        );
        let qualifying = write(json!({
            "operation":"update_record",
            "id":excluded["result"]["structuredContent"]["id"],
            "expected_revision":1,
            "occurred_at":"2025-11-24T09:00:00Z","payload":{"seconds":1800}
        }))
        .await?;
        assert_eq!(
            qualifying["result"]["structuredContent"]["revision"], 2,
            "{qualifying}"
        );
        assert!(call("get_followup_delivery_alerts", json!({})).await?["error"].is_object());
        let alerts = dispatch("get_followup_delivery_alerts", json!({})).await?;
        assert_eq!(
            alerts["result"]["structuredContent"]["alerts"][0]["cancellation_reason"],
            "record_corrected",
            "{alerts}"
        );
        assert_eq!(
            alerts["result"]["structuredContent"]["alerts"][0]["workflow_run_id"],
            "fixture-run"
        );
        client.batch_execute(
            "INSERT INTO watch_tower.ingest_event_failure(stream_sequence,published_at,reason_code,attempts)
             SELECT i,'2025-01-01T00:00:00Z','fixture',1 FROM generate_series(1,201) i",
        ).await?;
        let first = dispatch("get_followup_delivery_alerts",json!({})).await?;
        let first = &first["result"]["structuredContent"];
        let group = first["incident_groups"].as_array().unwrap().iter()
            .find(|group| group["stage"]=="event_storage" && group["cause"]=="fixture").context("incident group")?;
        assert_eq!(group["count"],200);
        assert_eq!(group["item_keys"].as_array().unwrap().len(),200);
        let cursor = first["processing_next_cursor"].as_str().context("MCP processing cursor")?;
        let next = dispatch("get_followup_delivery_alerts",json!({"processing_cursor":cursor})).await?;
        let next = &next["result"]["structuredContent"];
        let sequences: std::collections::BTreeSet<u64> = [first,next].into_iter().flat_map(|page|
            page["processing_alerts"].as_array().into_iter().flatten()
                .filter_map(|row| row["stream_sequence"].as_u64())
        ).collect();
        assert_eq!(sequences,(1..=201).collect());
        assert!(next["processing_next_cursor"].is_null());
        assert!(next["incident_groups"].as_array().unwrap().iter()
            .any(|next_group| group["group_key"]==next_group["group_key"] && next_group["count"]==1));
        let scan = json!({"subject_id":subject,"domain_id":"study",
            "start":"2026-11-23T00:00:00Z","end":"2026-11-29T00:00:00Z"});
        assert!(call("get_runtime_reconciliation",scan.clone()).await?["error"].is_object());
        let scan_result = dispatch("get_runtime_reconciliation",scan).await?;
        assert!(scan_result["result"]["structuredContent"]["items"].is_array(),"{scan_result}");
        let ack = dispatch(
            "ack_followup_cancellation",
            json!({
                "idempotency_key":key,"workflow_run_id":"fixture-run","outcome":"cancelled"
            }),
        )
        .await?;
        assert_eq!(
            ack["result"]["structuredContent"]["acknowledged"], true,
            "{ack}"
        );
        let met = write(evaluate.clone()).await?;
        assert_eq!(met["result"]["structuredContent"]["met"], true, "{met}");
        assert!(met["result"]["structuredContent"]["follow_up"].is_null());
        let pending = write(
            json!({"operation":"evaluate_goal","recurring_action_id":habit_id,"period_start":"2025-12-01"}),
        )
        .await?;
        let revoked_key = pending["result"]["structuredContent"]["follow_up"]["idempotency_key"]
            .as_str()
            .context("expected a second pending request")?;
        client.execute("UPDATE watch_tower.consent_grant SET revoked_at=now() WHERE grant_id='study-test-read'",&[]).await?;
        assert!(write(evaluate).await?["error"].is_object());
        client.execute("UPDATE watch_tower.consent_grant SET revoked_at=now() WHERE grant_id='study-test-write'",&[]).await?;
        assert!(store::claim_followups(&pool, "fixture-workflow-worker", 10)
            .await?
            .is_empty());
        store::monitor_followup_deadlines(&pool).await?;
        let reason: String = client.query_one(
            "SELECT cancellation_reason FROM watch_tower.followup_request WHERE idempotency_key=$1",&[&revoked_key]
        ).await?.get(0);
        assert_eq!(reason, "consent_revoked");
        assert!(timeline(date).await?["error"].is_object());
        assert!(call("query_data_sql",study_query).await?["error"].is_object());
        assert!(call("get_data_series", range).await?["error"].is_object());
        assert!(write(entry).await?["error"].is_object());

        let domain = "research-intervals";
        let mut review = json!({
            "domain_id":domain,"idempotency_key":"same-span-review",
            "canonical_record_id":"overlap-a","canonical_revision":1,
            "candidate_record_id":"overlap-c","candidate_revision":1,"decision":"duplicate"
        });
        assert!(call("review_data_record_overlap",review.clone()).await?["error"].is_object());
        client.execute(
            "INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
             VALUES ('research-test-write',$1,'gemini-watch-tower','research-intervals.write',1,'operator')",
            &[&subject],
        ).await?;
        assert!(call("review_data_record_overlap",review.clone()).await?["error"].is_object());
        client.execute(
            "INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
             VALUES ('research-test-read',$1,'gemini-watch-tower','research-intervals.read',1,'operator')",
            &[&subject],
        ).await?;
        let registration = call("register_record_type",json!({
            "domain_id":domain,"kind":"observed-session","unit":"session","retention_seconds":86400,
            "deduplicate_interval":true,"quantity_field":"seconds",
            "schema":{"type":"object","properties":{"seconds":{"type":"integer"}}}
        })).await?;
        let kind = registration["result"]["structuredContent"]["record_type"].as_str()
            .with_context(|| format!("record registration failed: {registration}"))?;
        let anchor = chrono::Utc::now().date_naive().and_hms_opt(0,0,0).unwrap().and_utc();
        client.execute(
            "INSERT INTO watch_tower.record_source_priority(source_prefix,priority)
             VALUES ('fixture-a',10),('fixture-b',40)",
            &[],
        ).await?;
        client.execute(
            "INSERT INTO watch_tower.record(subject_id,domain_id,id,record_type,occurred_at,
                started_at,ended_at,source,source_record_id,payload)
             SELECT $1,field.domain,id,field.kind,$4::timestamptz+begins,$4::timestamptz+begins,
                    $4::timestamptz+ends,source,id,jsonb_build_object('seconds',seconds)
             FROM (VALUES ($2::text,$3::text),('health','sleep')) field(domain,kind)
             CROSS JOIN (VALUES
                ('overlap-a',interval '0 minutes',interval '30 minutes','fixture-a:watch',10),
                ('overlap-b',interval '0 minutes',interval '30 minutes','fixture-b:watch',80),
                ('overlap-c',interval '5 minutes',interval '35 minutes','fixture-b:watch',20)
             ) spans(id,begins,ends,source,seconds)",
            &[&subject,&domain,&kind,&anchor],
        ).await?;
        let day = anchor.date_naive().to_string();
        let read_scope = json!({"domain_id":domain,"start":day,"end":day});
        for (title,aggregation,filter) in [("Count","count",None),("Total","sum",None),
            ("Filtered count","count",Some("data.seconds > 0")),
            ("Filtered total","sum",Some("data.seconds > 0"))] {
            let mut goal = json!({"domain_id":domain,"title":title,"record_type":kind,"aggregation":aggregation,
                "cadence":"daily","target_value":100,"timezone":"UTC","starts_on":day});
            if aggregation=="sum" { goal["quantity_field"]=json!("seconds"); }
            if let Some(filter)=filter { goal["filter"]=json!(filter); }
            let created = call("create_data_habit",goal).await?;
            assert!(created["result"]["structuredContent"]["recurring_action_id"].is_string(),"{created}");
        }
        let habit_actual = |timetable: &Value,title: &str| {
            timetable["result"]["structuredContent"]["habits"].as_array()
                .and_then(|habits| habits.iter().find(|habit| habit["title"]==title))
                .and_then(|habit| habit["periods"][0]["actual"].as_i64())
        };
        let before = call("get_data_timetable",read_scope.clone()).await?;
        let items = before["result"]["structuredContent"]["items"].as_array().context("missing items")?;
        assert_eq!(items.len(),2);
        assert_eq!(items[0]["id"],"overlap-a");
        assert_eq!(items[0]["also_reported_by"],json!(["fixture-a:watch","fixture-b:watch"]));
        assert_eq!(items[0]["possible_overlap_candidates"][0]["record_id"],"overlap-c");
        for (title,actual) in [("Count",2),("Total",30),("Filtered count",2),("Filtered total",30)] {
            assert_eq!(habit_actual(&before,title),Some(actual),"{before}");
        }
        let request = json!({
            "domain_id":domain,
            "start":anchor,"end":anchor+chrono::Duration::days(1),
            "sql":"SELECT SUM(CAST(payload ->> 'seconds' AS BIGINT)) AS seconds FROM records"
        });
        let summary = call("query_data_sql",request.clone()).await?;
        assert_eq!(summary["result"]["structuredContent"]["rows"][0]["seconds"].as_f64(),
            Some(30.0),"{summary}");
        let saved = call("review_data_record_overlap",review.clone()).await?;
        assert_ne!(saved["result"]["isError"],true,"{saved}");
        let after = call("get_data_timetable",read_scope.clone()).await?;
        let items = after["result"]["structuredContent"]["items"].as_array().context("missing items after review")?;
        assert_eq!(items.len(),1);
        assert_eq!(items[0]["reviewed_duplicates"][0]["record_id"],"overlap-c");
        for (title,actual) in [("Count",1),("Total",10),("Filtered count",1),("Filtered total",10)] {
            assert_eq!(habit_actual(&after,title),Some(actual),"{after}");
        }
        let summary = call("query_data_sql",request).await?;
        assert_eq!(summary["result"]["structuredContent"]["rows"][0]["seconds"].as_f64(),
            Some(10.0),"{summary}");
        assert!(call("get_personal_health_timeline",json!({})).await?["error"].is_object());
        let health = call("get_data_timetable",json!({
            "domain_id":"health","start":anchor.date_naive(),"end":anchor.date_naive()
        })).await?;
        let health_items = health["result"]["structuredContent"]["items"].as_array().context("missing health items")?;
        assert!(health_items.iter().any(|item|item["id"]=="overlap-a"));
        assert!(health_items.iter().any(|item|item["id"]=="overlap-c"));
        review["idempotency_key"] = json!("superseding-review");
        review["decision"] = json!("distinct");
        assert_ne!(call("review_data_record_overlap",review).await?["result"]["isError"],true);
        assert_eq!(call("get_data_timetable",read_scope).await?["result"]["structuredContent"]["items"]
            .as_array().context("missing items after superseding review")?.len(),2);

        let registered = call("register_record_type",json!({
            "domain_id":domain,"kind":"checklist","unit":"item","retention_seconds":86400,
            "schema":{"type":"object","required":["note"],"properties":{"note":{"type":"string"}},"additionalProperties":false},
            "plan_schema":{"type":"object","required":["targets"]},
            "item_schema":{"type":"object","required":["label","minutes"],"properties":{
                "label":{"type":"string"},"minutes":{"type":"integer","minimum":1}}},
            "plan_item_policy":{"match_fields":["label"],"positive_quantity_field":"minutes"}
        })).await?;
        let kind = registered["result"]["structuredContent"]["record_type"]
            .as_str().with_context(|| format!("checklist registration failed: {registered}"))?;
        let time = chrono::DateTime::from_timestamp(chrono::Utc::now().timestamp(),0).unwrap();
        let mut planned = json!({
            "domain_id":domain,"record_type":kind,"operation":"create_plan","request_key":"checklist",
            "planned_at":time,"payload":{"targets":[{"label":"Chapter 1"},{"label":"Chapter 2"}],
                "response_window":{"opens_at":time,"closes_at":time+chrono::Duration::minutes(5)}}
        });
        let saved = call("write_data_plan",planned.clone()).await?;
        let plan_id = saved["result"]["structuredContent"]["id"]
            .as_str().with_context(|| format!("missing checklist plan: {saved}"))?;
        client.execute(
            "INSERT INTO watch_tower.timetable_plan
                (subject_id,domain_id,id,request_key,record_type,planned_at,payload)
             VALUES ($1,'health',$2,'checklist','water',$3,'{\"ml\":300}')",
            &[&subject, &plan_id, &time],
        ).await?;
        let original_plan = planned.clone();
        let mut actual = json!({
            "domain_id":domain,"record_type":kind,"operation":"create_record","request_key":"checklist-record","occurred_at":time,
            "payload":{"note":"reading log"},"items":[
                {"payload":{"label":"Chapter 3","minutes":20},"plan_target":{"plan_id":plan_id,"plan_revision":1,"position":1}}
            ]
        });
        let rejected = call("write_data_record",actual.clone()).await?;
        assert!(rejected["result"]["structuredContent"]["id"].is_null(),"{rejected}");
        actual["items"][0]["payload"]["label"] = json!("Chapter 1");
        let mut invalid_item = actual.clone();
        invalid_item["items"][0]["payload"]["minutes"] = json!("20");
        let invalid = call("write_data_record",invalid_item).await?;
        assert_eq!(invalid["result"]["isError"],true,"{invalid}");
        assert!(invalid["result"]["content"][0]["text"].as_str().unwrap_or_default()
            .contains("registered JSON Schema"));
        let saved = call("write_data_record",actual.clone()).await?;
        let record_id = saved["result"]["structuredContent"]["id"]
            .as_str().with_context(|| format!("missing checklist record: {saved}"))?;
        let saved = call("write_data_record",actual.clone()).await?;
        assert_eq!(saved["result"]["structuredContent"]["id"],record_id);
        let mut conflicting = actual.clone();
        conflicting["items"][0]["payload"]["minutes"] = json!(21);
        let rejected = call("write_data_record",conflicting).await?;
        assert!(rejected["result"]["structuredContent"]["id"].is_null(),"{rejected}");
        let whole = call("write_data_record",json!({
            "domain_id":domain,"record_type":kind,"operation":"create_record","request_key":"whole-checklist",
            "occurred_at":time,"plan_id":plan_id,"payload":{"note":"already has an item actual"}
        })).await?;
        assert!(whole["result"]["structuredContent"]["id"].is_null(),"{whole}");
        let checklist_day = time.date_naive().to_string();
        let range = json!({"domain_id":domain,"start":checklist_day,"end":checklist_day});
        let get_checklist = |response: &Value| -> anyhow::Result<Value> {
            response["result"]["structuredContent"]["plans"].as_array()
                .and_then(|plans| plans.iter().find(|plan| plan["id"]==plan_id))
                .cloned().with_context(|| format!("missing checklist timeline: {response}"))
        };
        let before = get_checklist(&call("get_data_timetable",range.clone()).await?)?;
        assert_eq!(before["source"],"record_item");
        assert_eq!(before["actuals"][0]["target_key"],"1");
        let item_id = before["actuals"][0]["record_id"].as_str().context("missing linked item ID")?;
        let corrected = call("write_data_record",json!({
            "domain_id":domain,"record_type":kind,"operation":"update_record","id":record_id,"expected_revision":1,
            "occurred_at":time,"payload":{"note":"reading log"},
            "items":[{"payload":{"label":"Chapter 1","minutes":22},
                "plan_target":{"plan_id":plan_id,"plan_revision":1,"position":1}}]
        })).await?;
        assert_eq!(corrected["result"]["structuredContent"]["revision"],2,"{corrected}");
        let mut patch = json!({
            "domain_id":domain,"record_type":kind,"operation":"update_record","id":record_id,"expected_revision":2,
            "occurred_at":time-chrono::Duration::seconds(1),"payload":{"note":"corrected reading log"}
        });
        let rejected = call("write_data_record",patch.clone()).await?;
        assert!(rejected["result"]["structuredContent"]["id"].is_null(),"{rejected}");
        patch["occurred_at"] = json!(time);
        let corrected = call("write_data_record",patch).await?;
        assert_eq!(corrected["result"]["structuredContent"]["revision"],3,"{corrected}");
        planned["operation"] = json!("update_plan");
        planned["id"] = json!(plan_id);
        planned["expected_revision"] = json!(1);
        planned["payload"]["title"] = json!("Reading checklist");
        let revised = call("write_data_plan",planned).await?;
        assert_eq!(revised["result"]["structuredContent"]["revision"],2,"{revised}");
        let replay = call("write_data_plan", original_plan).await?;
        assert_eq!(replay["result"]["structuredContent"]["revision"],1,"{replay}");
        assert_eq!(replay["result"]["structuredContent"]["status"],"replayed","{replay}");
        let sibling = client.query_one(
            "SELECT r.snapshot->'payload' FROM watch_tower.timetable_plan_revision r
             WHERE (r.subject_id,r.domain_id,r.plan_id,r.revision)=($1,'health',$2,1)
               AND NOT EXISTS (SELECT FROM watch_tower.timetable_plan_revision edited
                 WHERE (edited.subject_id,edited.domain_id,edited.plan_id,edited.revision)
                   =($1,'health',$2,2))",
            &[&subject,&plan_id],
        ).await?;
        assert_eq!(sibling.get::<_,Value>(0),json!({"ml":300}));
        let after = get_checklist(&call("get_data_timetable",range.clone()).await?)?;
        assert_eq!(after["actuals"][0]["record_id"],item_id);
        assert_eq!(after["actuals"][0]["revision"],2);
        let deleted = call("write_data_record",json!({
            "domain_id":domain,"record_type":kind,"operation":"delete_record","id":record_id,"expected_revision":3
        })).await?;
        assert_eq!(deleted["result"]["structuredContent"]["status"],"deleted","{deleted}");
        let after = get_checklist(&call("get_data_timetable",range.clone()).await?)?;
        assert_eq!(after["actuals"],json!([]));
        actual["request_key"] = json!("new-checklist-record");
        actual["items"][0]["plan_target"]["plan_revision"] = json!(2);
        let later = call("write_data_record",actual).await?;
        assert!(later["result"]["structuredContent"]["id"].is_string(),"{later}");
        fga.abort();
        Ok(())
    }


}
