use std::sync::Arc;

use anyhow::Context;
use axum::{
    http::{header::WWW_AUTHENTICATE, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use deadpool_postgres::Pool;
use serde_json::{json, Value};
use std::{
    net::SocketAddr,
    time::{SystemTime, UNIX_EPOCH},
};
use watch_tower_core::policy::AuditEvent;
use watch_tower_core::records::RecordEnvelope;

use crate::auth::{Authenticator, Principal};
use crate::store;
use avatar_fitness::mcp::{self as fitness_mcp, App as FitnessApp, Surface as FitnessSurface};
use avatar_hsm::mcp::{self, App as HsmApp, Surface as HsmSurface};

pub async fn handle(
    hsm: Arc<HsmApp>,
    fitness: Arc<FitnessApp>,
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
        let expected_name = if method == "tools/call" {
            message["params"]["name"].as_str()
        } else {
            None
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
    let mut principal = match authenticator.authenticate(supplied, peer.ip()).await {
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
    let openhuman_user_header = headers
        .get("X-OpenHuman-User-Id")
        .and_then(|value| value.to_str().ok());
    let service_principal = matches!(
        principal.actor_id.as_str(),
        "service:read" | "service:control"
    );
    if let Some(openhuman_user_id) = openhuman_user_header {
        if principal.identity.is_some()
            || !authenticator.permits_openhuman_user_assertion(&principal, peer.ip())
        {
            return forbidden(id, "records.read");
        }
        match store::resolve_openhuman_user_id(&policy_pool, openhuman_user_id).await {
            Ok(Some((_mapping, identity))) => principal.identity = Some(identity),
            Ok(None) => {
                audit_denial(
                    &policy_pool,
                    &principal.actor_id,
                    &principal.client_id,
                    None,
                    method,
                    "openhuman_identity_mapping",
                )
                .await;
                return forbidden(id, "records.read");
            }
            Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        }
    } else if service_principal && authenticator.requires_openhuman_identity() {
        audit_denial(
            &policy_pool,
            &principal.actor_id,
            &principal.client_id,
            None,
            method,
            "openhuman_identity_missing",
        )
        .await;
        return forbidden(id, "records.read");
    }
    let (subject_id, fitness_owner_id) = if let Some(identity) = &principal.identity {
        match store::resolve_identity(&policy_pool, identity).await {
            Ok(Some(mapping)) => (mapping.subject_id, mapping.fitness_owner_id),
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
        (
            avatar_hsm::store::SUBJECT.to_owned(),
            fitness.owner_id.clone(),
        )
    };
    let can_write = principal.can_write;
    if id.is_null() {
        if modern {
            return rpc_error_status(id, -32601, "Method not found", StatusCode::NOT_FOUND);
        }
        return StatusCode::ACCEPTED.into_response();
    }

    let hsm_read = mcp::list(HsmSurface::Read)
        .into_iter()
        .filter(|tool| {
            tool["name"].as_str().is_some_and(|name| {
                name != "get_plan_actual_links"
                    && hsm_tool_is_subject_scoped(HsmSurface::Read, name)
            })
        })
        .collect::<Vec<_>>();
    let fitness_read = fitness_mcp::tools(FitnessSurface::Read)
        .into_iter()
        .filter(|tool| tool["name"] != "get_plan_actual_links")
        .collect::<Vec<_>>();
    let common_read = common_read_tools();
    let mut hsm_write = mcp::list(HsmSurface::Control)
        .into_iter()
        .filter(|tool| {
            tool["name"]
                .as_str()
                .is_some_and(|name| hsm_tool_is_subject_scoped(HsmSurface::Control, name))
        })
        .collect::<Vec<_>>();
    if principal.client_id == "openhuman-local" {
        hsm_write.push(crate::clinical::write_tool());
        hsm_write.push(crate::clinical::bind_tool());
    }
    let mut fitness_write = fitness_mcp::tools(FitnessSurface::Write);
    for tool in hsm_write.iter_mut().chain(fitness_write.iter_mut()) {
        attach_followup_attachment(tool);
    }
    let followup_write = followup_write_tools();
    let timetable_write = timetable_write_tools(&hsm_write, &fitness_write);
    let followup_service = followup_service_tools();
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
                "capabilities": { "tools": {} },
                "serverInfo": { "name": "health-watch-tower", "version": env!("CARGO_PKG_VERSION") }
            })
        }
        "server/discover" if modern => json!({
            "resultType": "complete",
            "supportedVersions": ["2026-07-28"],
            "capabilities": { "tools": {} },
            "ttlMs": 0,
            "cacheScope": "private"
        }),
        "server/discover" => return rpc_error(id, -32601, "Method not found"),
        "ping" if !modern => json!({}),
        "tools/list" => {
            let mut tools = Vec::new();
            let read_policy = match authorize(
                &authenticator,
                &policy_pool,
                &principal,
                &subject_id,
                "read",
            )
            .await
            {
                Ok(decision) => decision,
                Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
            };
            if read_policy.0 {
                tools.extend(hsm_read.clone());
                tools.extend(fitness_read.clone());
                tools.extend(common_read.clone());
            }
            if can_write {
                let write_policy = match authorize(
                    &authenticator,
                    &policy_pool,
                    &principal,
                    &subject_id,
                    "write",
                )
                .await
                {
                    Ok(decision) => decision,
                    Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
                };
                if write_policy.0 {
                    tools.extend(
                        hsm_write
                            .iter()
                            .chain(fitness_write.iter())
                            .filter(|tool| {
                                !is_timetable_managed_write(
                                    tool["name"].as_str().unwrap_or_default(),
                                )
                            })
                            .cloned(),
                    );
                    tools.extend(timetable_write.clone());
                    tools.extend(followup_write.clone());
                }
            }
            if principal.actor_id == "service:control" {
                tools.extend(followup_service.clone());
            }
            json!({ "tools": tools, "resultType": "complete", "ttlMs": 0, "cacheScope": "private" })
        }
        "tools/call" => {
            let params = &message["params"];
            let Some(name) = params["name"].as_str() else {
                return rpc_error(id, -32602, "Missing tool name");
            };
            let raw_arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let timetable_command = if name == "timetable_write" {
                match timetable_command(&raw_arguments) {
                    Ok(command) => Some(command),
                    Err(error) => return rpc_error(id, -32602, &error),
                }
            } else {
                None
            };
            let dispatch_name = timetable_command
                .as_ref()
                .map(|command| command.operation.as_str())
                .unwrap_or(name);
            let dispatch_arguments = timetable_command
                .as_ref()
                .map(|command| command.arguments.clone())
                .unwrap_or_else(|| raw_arguments.clone());
            let service_tool = followup_service.iter().any(|tool| tool["name"] == name);
            let erasure_hold = if service_tool {
                false
            } else {
                match store::subject_has_pending_record_erasure(&policy_pool, &subject_id).await {
                    Ok(pending) => pending,
                    Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
                }
            };
            let required_action = if fitness_write.iter().any(|tool| tool["name"] == name)
                || hsm_write.iter().any(|tool| tool["name"] == name)
                || timetable_write.iter().any(|tool| tool["name"] == name)
                || followup_write.iter().any(|tool| tool["name"] == name)
                || service_tool
            {
                "write"
            } else {
                "read"
            };
            let known_tool = direct_tool_call_allowed(
                name,
                fitness_read
                    .iter()
                    .chain(fitness_write.iter())
                    .chain(hsm_read.iter())
                    .chain(hsm_write.iter())
                    .chain(timetable_write.iter())
                    .chain(followup_write.iter())
                    .chain(followup_service.iter())
                    .chain(common_read.iter())
                    .any(|tool| tool["name"] == name),
            );
            let trusted_dispatcher = principal.actor_id == "service:control" && can_write;
            let tier_allows = if service_tool {
                trusted_dispatcher
            } else {
                required_action != "write" || can_write
            };
            let policy_result = if service_tool && trusted_dispatcher {
                Ok((true, None))
            } else if known_tool && tier_allows {
                authorize(
                    &authenticator,
                    &policy_pool,
                    &principal,
                    &subject_id,
                    required_action,
                )
                .await
            } else {
                Ok((false, None))
            };
            let (policy_allowed, consent_version) =
                policy_result.as_ref().copied().unwrap_or((false, None));
            let allowed = known_tool && tier_allows && policy_allowed && !erasure_hold;
            let event = AuditEvent {
                actor_id: principal.actor_id.clone(),
                subject_id: Some(subject_id.clone()),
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
                if authenticator.is_external(&principal) {
                    return forbidden(id, required_action);
                }
                return rpc_error(id, -32602, "Tool is not available to this bearer");
            }
            let fitness = FitnessApp {
                store: fitness.store.clone(),
                owner_id: fitness_owner_id,
                read_token: fitness.read_token.clone(),
                write_token: fitness.write_token.clone(),
            };
            let arguments = raw_arguments;
            let attached_followup = arguments.get("follow_up").cloned();
            if attached_followup.is_some() && !supports_followup_attachment(name) {
                let _ = store::finish_audit(&policy_pool, audit_id, false).await;
                return rpc_error(
                    id,
                    -32602,
                    "This tool does not support an attached follow-up",
                );
            }
            let mut domain_arguments = dispatch_arguments.clone();
            if let Some(object) = domain_arguments.as_object_mut() {
                object.remove("follow_up");
            }
            let envelope = record_write_envelope(
                dispatch_name,
                &domain_arguments,
                &subject_id,
                &principal.actor_id,
            );
            let fingerprint = record_write_fingerprint(dispatch_name, &domain_arguments);
            let apply = || async {
                let result = if name == "submit_followup" {
                    let args = &params["arguments"];
                    let request = watch_tower_core::followups::FollowupRequest {
                        idempotency_key: arg_string(args, "idempotency_key"),
                        subject_id: subject_id.clone(),
                        adapter_id: arg_string(args, "adapter_id"),
                        record_id: arg_string(args, "record_id"),
                        record_revision: args["record_revision"].as_i64().unwrap_or_default(),
                        reason_code: arg_string(args, "reason_code"),
                        role: arg_string(args, "role"),
                        urgency: arg_string(args, "urgency"),
                    };
                    dispatch_followup_request(&policy_pool, &authenticator, &hsm, &fitness, request)
                        .await
                } else if name == "review_record_overlap" {
                    let args = &params["arguments"];
                    store::review_record_overlap(
                        &policy_pool,
                        &subject_id,
                        &arg_string(args, "idempotency_key"),
                        &arg_string(args, "canonical_record_id"),
                        args["canonical_revision"].as_i64().unwrap_or_default(),
                        &arg_string(args, "candidate_record_id"),
                        args["candidate_revision"].as_i64().unwrap_or_default(),
                        &arg_string(args, "decision"),
                        &principal.actor_id,
                    )
                    .await
                } else if dispatch_name == "get_plan_actual_timeline" {
                    get_plan_actual_timeline(&hsm, &fitness, &subject_id, &domain_arguments).await
                } else if dispatch_name == "get_personal_health_timeline" {
                    get_personal_health_timeline(
                        &policy_pool,
                        &hsm,
                        &fitness,
                        &subject_id,
                        &domain_arguments,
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
                } else if name == "get_followup_delivery_alerts" {
                    store::list_followup_delivery_alerts(&policy_pool).await
                } else if name == "bind_fhir_patient" {
                    match consent_version {
                        Some(version) => {
                            crate::clinical::bind_patient(
                                &policy_pool,
                                &subject_id,
                                &principal.actor_id,
                                &principal.client_id,
                                version,
                                &domain_arguments,
                            )
                            .await
                        }
                        None => Err(anyhow::anyhow!(
                            "hospital patient binding requires an active, versioned records.write consent"
                        )),
                    }
                } else if name == "import_fhir_bundle" {
                    match consent_version {
                        Some(version) => {
                            crate::clinical::import_bundle(
                                &policy_pool,
                                &subject_id,
                                &principal.actor_id,
                                &principal.client_id,
                                version,
                                &domain_arguments,
                            )
                            .await
                        }
                        None => Err(anyhow::anyhow!(
                            "clinical import requires an active, versioned records.write consent"
                        )),
                    }
                } else if name == "get_clinical_records" {
                    crate::clinical::list_records(
                        &policy_pool,
                        &subject_id,
                        domain_arguments["limit"].as_i64().unwrap_or(25),
                    )
                    .await
                } else if fitness_read
                    .iter()
                    .any(|tool| tool["name"] == dispatch_name)
                {
                    fitness_mcp::call(
                        &fitness,
                        FitnessSurface::Read,
                        dispatch_name,
                        &domain_arguments,
                    )
                    .await
                    .map_err(anyhow::Error::msg)
                } else if matches!(dispatch_name, "replace_workout_set" | "delete_workout_set")
                    && can_write
                {
                    let set_id = domain_arguments["set_id"].as_str().unwrap_or_default();
                    let revision = domain_arguments["expected_revision"]
                        .as_i64()
                        .and_then(|value| i32::try_from(value).ok())
                        .unwrap_or_default();
                    let replacement = if dispatch_name == "replace_workout_set" {
                        serde_json::from_value::<avatar_fitness::store::WorkoutSetInput>(
                            domain_arguments["replacement"].clone(),
                        )
                        .ok()
                    } else {
                        None
                    };
                    if dispatch_name == "replace_workout_set" && replacement.is_none() {
                        Err(anyhow::anyhow!("invalid replacement workout set"))
                    } else {
                        fitness
                            .store
                            .change_workout_set_for_subject(
                                &fitness.owner_id,
                                Some(&subject_id),
                                set_id,
                                revision,
                                replacement.as_ref(),
                            )
                            .await
                    }
                } else if fitness_write
                    .iter()
                    .any(|tool| tool["name"] == dispatch_name)
                    && can_write
                {
                    fitness_mcp::call_for_subject(
                        &fitness,
                        FitnessSurface::Write,
                        dispatch_name,
                        &domain_arguments,
                        &subject_id,
                    )
                    .await
                    .map_err(anyhow::Error::msg)
                } else if hsm_read.iter().any(|tool| tool["name"] == dispatch_name) {
                    if matches!(dispatch_name, "food_catalog" | "medication_catalog") {
                        mcp::call(&hsm, HsmSurface::Read, dispatch_name, &domain_arguments).await
                    } else {
                        avatar_hsm::mcp::scoped_call(
                            &hsm.db,
                            HsmSurface::Read,
                            &subject_id,
                            dispatch_name,
                            &domain_arguments,
                        )
                        .await
                    }
                } else {
                    avatar_hsm::mcp::scoped_call(
                        &hsm.db,
                        HsmSurface::Control,
                        &subject_id,
                        dispatch_name,
                        &domain_arguments,
                    )
                    .await
                };
                let mut result = result?;
                if let Some(intent) = attached_followup.as_ref() {
                    let envelope = envelope
                        .as_ref()
                        .context("attached follow-up requires a durable record-write envelope")?;
                    anyhow::ensure!(
                        result["status"] != "conflict",
                        "domain adapter rejected the write; follow-up was not created"
                    );
                    let record_id = attached_followup_record_id(
                        dispatch_name,
                        &domain_arguments,
                        &result,
                        intent,
                    )
                    .context("attached follow-up needs a durable record ID")?;
                    let request = watch_tower_core::followups::FollowupRequest {
                        idempotency_key: attached_followup_idempotency_key(
                            &subject_id,
                            &envelope.adapter_id,
                            &record_id,
                            envelope.revision,
                            &arg_string(intent, "reason_code"),
                            &arg_string(intent, "role"),
                            &arg_string(intent, "urgency"),
                        ),
                        subject_id: subject_id.clone(),
                        adapter_id: envelope.adapter_id.clone(),
                        record_id,
                        record_revision: envelope.revision,
                        reason_code: arg_string(intent, "reason_code"),
                        role: arg_string(intent, "role"),
                        urgency: arg_string(intent, "urgency"),
                    };
                    let followup = dispatch_followup_request(
                        &policy_pool,
                        &authenticator,
                        &hsm,
                        &fitness,
                        request,
                    )
                    .await?;
                    if let Some(object) = result.as_object_mut() {
                        object.insert("follow_up".into(), followup);
                    } else {
                        result = json!({"domain_result": result, "follow_up": followup});
                    }
                }
                Ok(result)
            };
            let run_write = || async {
                if let Some(envelope) = envelope.as_ref() {
                    store::with_record_write(&policy_pool, envelope, &fingerprint, apply).await
                } else {
                    apply().await
                }
            };
            let result = if required_action == "write" {
                if let Some(version) = consent_version {
                    store::with_write_consent(
                        &policy_pool,
                        &subject_id,
                        &principal.client_id,
                        version,
                        run_write,
                    )
                    .await
                } else {
                    run_write().await
                }
            } else {
                run_write().await
            }
            .map_err(|error| error.to_string());
            if store::finish_audit(&policy_pool, audit_id, result.is_ok())
                .await
                .is_err()
            {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            match result {
                Ok(value) => json!({
                    "content": [{"type": "text", "text": value.to_string()}],
                    "structuredContent": value
                }),
                Err(error) => json!({
                    "isError": true,
                    "content": [{"type": "text", "text": error.to_string()}]
                }),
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
            result.insert(
                "_meta".into(),
                json!({
                    "io.modelcontextprotocol/serverInfo": {
                        "name": "health-watch-tower",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }),
            );
        }
    }
    Json(json!({ "jsonrpc": "2.0", "id": id, "result": output })).into_response()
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

async fn authorize(
    authenticator: &Authenticator,
    pool: &Pool,
    principal: &Principal,
    subject_id: &str,
    action: &str,
) -> anyhow::Result<(bool, Option<i64>)> {
    if !authenticator.is_external(principal) {
        return Ok((action != "write" || principal.can_write, None));
    }
    let scope = if action == "write" {
        "records.write"
    } else {
        "records.read"
    };
    if !principal.has_scope(scope) {
        return Ok((false, None));
    }
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let Some(consent) =
        store::current_consent(pool, subject_id, &principal.client_id, scope).await?
    else {
        return Ok((false, None));
    };
    if !consent.is_active_at(now) {
        return Ok((false, Some(consent.version)));
    }
    let related = authenticator
        .has_relationship(principal, subject_id, action)
        .await?;
    Ok((related, Some(consent.version)))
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

fn record_write_envelope(
    name: &str,
    args: &Value,
    subject_id: &str,
    actor_id: &str,
) -> Option<RecordEnvelope> {
    let (adapter_id, source_id, record_id, revision, idempotency_key) = match name {
        "import_fhir_bundle" => {
            let key = args["idempotency_key"].as_str()?;
            let source = args["source_system"].as_str()?;
            (
                "clinical",
                source,
                key.to_owned(),
                1,
                format!("clinical-import:{subject_id}:{key}"),
            )
        }
        "bind_fhir_patient" => {
            let source = args["source_system"].as_str()?;
            let reference = args["patient_reference"].as_str()?;
            (
                "clinical",
                source,
                reference.to_owned(),
                1,
                format!("clinical-patient-binding:{subject_id}:{source}:{reference}"),
            )
        }
        "record_confirmed_workout" => {
            let run_id = args["workflow_run_id"].as_str()?;
            (
                "fitness",
                "openhuman-workflow",
                run_id.to_owned(),
                1,
                format!("workflow:{run_id}"),
            )
        }
        "record_manual_workout" => {
            let key = args["request_key"].as_str()?;
            (
                "fitness",
                "manual",
                key.to_owned(),
                1,
                format!("manual:{key}"),
            )
        }
        "import_workout_csv" => {
            let batch_key = record_write_fingerprint(name, args);
            (
                "fitness",
                "workout-csv-import",
                batch_key.clone(),
                1,
                format!("csv-import:{batch_key}"),
            )
        }
        "commit_health_connect_snapshot" => {
            let snapshot_key = record_write_fingerprint(name, args);
            (
                "hsm",
                "mobile-wearable-snapshot",
                snapshot_key.clone(),
                1,
                format!("wearable-snapshot:{snapshot_key}"),
            )
        }
        "replace_workout_set" | "delete_workout_set" => {
            let id = args["set_id"].as_str()?;
            let expected_revision = args["expected_revision"].as_i64()?;
            (
                "fitness",
                "watch-tower-mcp",
                id.to_owned(),
                expected_revision.checked_add(1)?,
                format!("workout-set-change:{id}:{expected_revision}"),
            )
        }
        "change_workout_session" => {
            let id = args["id"].as_str()?;
            let expected_revision = args["expected_revision"].as_i64()?;
            (
                "fitness",
                "watch-tower-mcp",
                id.to_owned(),
                expected_revision.checked_add(1)?,
                format!("workout-session-change:{id}:{expected_revision}"),
            )
        }
        "create_training_plan" => {
            let key = args["request_key"].as_str()?;
            (
                "fitness",
                "watch-tower-mcp",
                key.to_owned(),
                1,
                format!("training-plan-create:{key}"),
            )
        }
        "revise_training_plan" => {
            let id = args["plan_id"].as_str()?;
            let expected_revision = args["expected_revision"].as_i64()?;
            (
                "fitness",
                "watch-tower-mcp",
                id.to_owned(),
                expected_revision.checked_add(1)?,
                format!("training-plan-revision:{id}:{expected_revision}"),
            )
        }
        "delete_training_plan" => {
            let id = args["plan_id"].as_str()?;
            let expected_revision = args["expected_revision"].as_i64()?;
            (
                "fitness",
                "watch-tower-mcp",
                id.to_owned(),
                expected_revision.checked_add(1)?,
                format!("training-plan-delete:{id}:{expected_revision}"),
            )
        }
        "link_training_execution" => {
            let id = args["plan_id"].as_str()?;
            let expected_revision = args["expected_revision"].as_i64()?;
            let position = args["target_position"].as_i64()?;
            let set_id = args["set_id"].as_str().unwrap_or("unlink");
            (
                "fitness",
                "watch-tower-mcp",
                id.to_owned(),
                expected_revision.checked_add(1)?,
                format!("training-plan-link:{id}:{expected_revision}:{position}:{set_id}"),
            )
        }
        "record_medication_response_v1" => {
            let id = args["dose_id"].as_str()?;
            (
                "hsm",
                "watch-tower-mcp",
                id.to_owned(),
                1,
                format!("dose-response:{subject_id}:{id}"),
            )
        }
        "confirm_diary_entry" => {
            let id = args["id"].as_str()?;
            (
                "hsm",
                "watch-tower-mcp",
                id.to_owned(),
                1,
                format!("diary-entry:{id}"),
            )
        }
        "change_diary_entry" => {
            let id = args["id"].as_str()?;
            let current_revision = args["revision"].as_i64()?;
            (
                "hsm",
                "watch-tower-mcp",
                id.to_owned(),
                current_revision.checked_add(1)?,
                format!("diary-change:{id}:{current_revision}"),
            )
        }
        "change_personal_health_record" => {
            let id = args["id"].as_str()?;
            let current_revision = args["expected_revision"].as_i64()?;
            (
                "hsm",
                "watch-tower-mcp",
                id.to_owned(),
                current_revision.checked_add(1)?,
                format!("personal-record-change:{id}:{current_revision}"),
            )
        }
        "store_sleep_session" => {
            let id = args["id"].as_str()?;
            (
                "hsm",
                "watch-tower-mcp",
                id.to_owned(),
                1,
                format!("sleep-session:{id}"),
            )
        }
        _ => return None,
    };
    Some(RecordEnvelope {
        subject_id: subject_id.to_owned(),
        actor_id: actor_id.to_owned(),
        adapter_id: adapter_id.to_owned(),
        source_id: source_id.to_owned(),
        record_id,
        revision,
        run_id: None,
        observed_at_unix: SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs() as i64,
        idempotency_key,
    })
}

fn record_write_fingerprint(name: &str, args: &Value) -> String {
    let canonical = serde_json::to_vec(&json!({"tool": name, "arguments": args}))
        .expect("JSON values always serialize");
    sha256_hex(&canonical)
}

fn sha256_hex(value: &[u8]) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, value);
    digest
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

async fn get_plan_actual_timeline(
    hsm: &HsmApp,
    fitness: &FitnessApp,
    subject_id: &str,
    arguments: &Value,
) -> anyhow::Result<Value> {
    let start =
        chrono::DateTime::parse_from_rfc3339(arguments["start"].as_str().unwrap_or_default())?
            .with_timezone(&chrono::Utc);
    let end = chrono::DateTime::parse_from_rfc3339(arguments["end"].as_str().unwrap_or_default())?
        .with_timezone(&chrono::Utc);
    anyhow::ensure!(
        start < end && end - start <= chrono::Duration::days(366),
        "select a range of up to 366 days"
    );
    let requested_adapter = arguments["adapter_id"].as_str();
    anyhow::ensure!(
        requested_adapter.is_none_or(|adapter| matches!(adapter, "hsm" | "fitness")),
        "unsupported plan/actual adapter"
    );
    let query = json!({"start":start,"end":end});
    let fitness = FitnessApp {
        store: fitness.store.clone(),
        owner_id: fitness.owner_id.clone(),
        read_token: fitness.read_token.clone(),
        write_token: fitness.write_token.clone(),
    };
    let mut links = Vec::new();
    if requested_adapter.is_none_or(|adapter| adapter == "hsm") {
        let value = avatar_hsm::mcp::scoped_call(
            &hsm.db,
            HsmSurface::Read,
            subject_id,
            "get_plan_actual_links",
            &query,
        )
        .await?;
        append_plan_links(&mut links, &value, subject_id, subject_id)?;
    }
    if requested_adapter.is_none_or(|adapter| adapter == "fitness") {
        let value = fitness_mcp::call(
            &fitness,
            FitnessSurface::Read,
            "get_plan_actual_links",
            &query,
        )
        .await
        .map_err(anyhow::Error::msg)?;
        append_plan_links(&mut links, &value, &fitness.owner_id, subject_id)?;
    }
    Ok(json!({"items":links,"start":start,"end":end,"adapters":
        if requested_adapter.is_some() { vec![requested_adapter.unwrap()] } else { vec!["hsm","fitness"] }
    }))
}

async fn get_personal_health_timeline(
    policy_pool: &Pool,
    hsm: &HsmApp,
    fitness: &FitnessApp,
    subject_id: &str,
    arguments: &Value,
) -> anyhow::Result<Value> {
    let start =
        chrono::DateTime::parse_from_rfc3339(arguments["start"].as_str().unwrap_or_default())?
            .with_timezone(&chrono::Utc);
    let end = chrono::DateTime::parse_from_rfc3339(arguments["end"].as_str().unwrap_or_default())?
        .with_timezone(&chrono::Utc);
    anyhow::ensure!(
        start < end && end - start <= chrono::Duration::days(7),
        "select a range of up to 7 days"
    );

    let common_client = policy_pool.get().await?;
    let common_records = common_client.query(
        "WITH eligible AS (
             SELECT r.*,
                    CASE WHEN record_type IN ('exercise','sleep') AND source_record_id IS NOT NULL
                               AND started_at IS NOT NULL AND ended_at IS NOT NULL
                         THEN record_type||':'||started_at::text||':'||ended_at::text
                         ELSE 'record:'||id END AS identity_key
               FROM watch_tower.personal_health_record r
              WHERE subject_id=$1 AND deleted_at IS NULL AND erasure_requested_at IS NULL
                AND occurred_at >= $2 AND occurred_at < $3
         ), source_groups AS (
             SELECT identity_key,
                    array_agg(source ORDER BY source) AS reported_sources,
                    array_agg(source_record_id ORDER BY source,source_record_id) AS reported_source_ids
               FROM eligible
              GROUP BY identity_key
         ), ranked AS (
             SELECT e.*,
                    row_number() OVER (PARTITION BY identity_key ORDER BY
                        CASE WHEN EXISTS (
                            SELECT 1 FROM watch_tower.record_overlap_review review
                             WHERE review.subject_id=e.subject_id AND review.decision='duplicate'
                               AND review.canonical_record_id=e.id AND review.canonical_revision=e.revision
                               AND EXISTS (SELECT 1 FROM watch_tower.personal_health_record candidate
                                            WHERE candidate.subject_id=review.subject_id
                                              AND candidate.id=review.candidate_record_id
                                              AND candidate.revision=review.candidate_revision
                                              AND candidate.deleted_at IS NULL
                                              AND candidate.erasure_requested_at IS NULL)
                               AND review.review_id=(SELECT max(latest.review_id)
                                   FROM watch_tower.record_overlap_review latest
                                  WHERE latest.subject_id=review.subject_id
                                    AND ((latest.canonical_record_id=review.canonical_record_id
                                          AND latest.canonical_revision=review.canonical_revision
                                          AND latest.candidate_record_id=review.candidate_record_id
                                          AND latest.candidate_revision=review.candidate_revision)
                                      OR (latest.canonical_record_id=review.candidate_record_id
                                          AND latest.canonical_revision=review.candidate_revision
                                          AND latest.candidate_record_id=review.canonical_record_id
                                          AND latest.candidate_revision=review.canonical_revision)))
                        ) THEN 0 ELSE 1 END,
                        coalesce((SELECT priority FROM watch_tower.record_source_priority p
                                   WHERE p.source_prefix=split_part(e.source,':',1)),50),
                        e.source,e.id) AS canonical_rank,
                    coalesce((
                        SELECT jsonb_agg(jsonb_build_object(
                            'record_id',candidate.id,
                            'source',candidate.source,
                            'source_record_id',candidate.source_record_id,
                            'started_at',candidate.started_at,
                            'ended_at',candidate.ended_at,
                            'overlap_seconds',candidate.overlap_seconds,
                            'shorter_interval_overlap_ratio',candidate.overlap_ratio,
                            'review',candidate.review
                        ) ORDER BY candidate.overlap_seconds DESC,candidate.id)
                          FROM (
                                SELECT other.id,other.source,other.source_record_id,other.started_at,other.ended_at,
                                       floor(extract(epoch FROM least(e.ended_at,other.ended_at)-greatest(e.started_at,other.started_at)))::bigint AS overlap_seconds,
                                       round(
                                           extract(epoch FROM least(e.ended_at,other.ended_at)-greatest(e.started_at,other.started_at)) /
                                           nullif(least(extract(epoch FROM e.ended_at-e.started_at),extract(epoch FROM other.ended_at-other.started_at)),0),
                                           3
                                       ) AS overlap_ratio,
                                       (SELECT jsonb_build_object(
                                           'decision',review.decision,
                                           'actor_identity',review.actor_identity,
                                           'reviewed_at',review.reviewed_at
                                        )
                                          FROM watch_tower.record_overlap_review review
                                         WHERE review.subject_id=e.subject_id
                                           AND ((review.canonical_record_id=e.id AND review.canonical_revision=e.revision
                                                 AND review.candidate_record_id=other.id AND review.candidate_revision=other.revision)
                                             OR (review.canonical_record_id=other.id AND review.canonical_revision=other.revision
                                                 AND review.candidate_record_id=e.id AND review.candidate_revision=e.revision))
                                         ORDER BY review.review_id DESC LIMIT 1) AS review
                                  FROM watch_tower.personal_health_record other
                                 WHERE other.subject_id=e.subject_id AND other.deleted_at IS NULL
                                   AND other.erasure_requested_at IS NULL
                                   AND other.record_type=e.record_type AND e.record_type IN ('exercise','sleep')
                                   AND e.source_record_id IS NOT NULL AND other.source_record_id IS NOT NULL
                                   AND other.id<>e.id
                                   AND other.started_at IS NOT NULL AND other.ended_at IS NOT NULL
                                   AND (other.started_at,other.ended_at) IS DISTINCT FROM (e.started_at,e.ended_at)
                                   AND other.started_at<e.ended_at AND e.started_at<other.ended_at
                                 ORDER BY overlap_seconds DESC,other.id
                                 LIMIT 5
                          ) candidate
                    ),'[]'::jsonb) AS possible_overlap_candidates
               FROM eligible e
         )
         SELECT id,record_type,occurred_at,recorded_at,scheduled_at,started_at,ended_at,timezone,
                source,revision,payload,source_record_id,p.reported_sources,p.reported_source_ids,r.possible_overlap_candidates
                ,coalesce((SELECT jsonb_agg(jsonb_build_object(
                    'record_id',duplicate.id,'source',duplicate.source,
                    'source_record_id',duplicate.source_record_id,'revision',duplicate.revision,
                    'reviewed_at',review.reviewed_at,'reviewer',review.actor_identity)
                  ORDER BY duplicate.id)
                  FROM watch_tower.record_overlap_review review
                  JOIN watch_tower.personal_health_record duplicate
                    ON duplicate.subject_id=review.subject_id AND duplicate.id=review.candidate_record_id
                   AND duplicate.revision=review.candidate_revision
                 WHERE review.subject_id=r.subject_id AND review.canonical_record_id=r.id
                   AND review.canonical_revision=r.revision AND review.decision='duplicate'
                   AND duplicate.deleted_at IS NULL AND duplicate.erasure_requested_at IS NULL
                   AND review.review_id=(SELECT max(latest.review_id)
                       FROM watch_tower.record_overlap_review latest
                      WHERE latest.subject_id=review.subject_id
                        AND ((latest.canonical_record_id=review.canonical_record_id
                              AND latest.canonical_revision=review.canonical_revision
                              AND latest.candidate_record_id=review.candidate_record_id
                              AND latest.candidate_revision=review.candidate_revision)
                          OR (latest.canonical_record_id=review.candidate_record_id
                              AND latest.canonical_revision=review.candidate_revision
                              AND latest.candidate_record_id=review.canonical_record_id
                              AND latest.candidate_revision=review.canonical_revision)))),'[]'::jsonb) AS reviewed_duplicates
           FROM ranked r JOIN source_groups p USING(identity_key)
          WHERE canonical_rank=1
            AND NOT EXISTS (
                SELECT 1 FROM watch_tower.record_overlap_review review
                 WHERE review.subject_id=r.subject_id AND review.candidate_record_id=r.id
                   AND review.candidate_revision=r.revision AND review.decision='duplicate'
                   AND review.review_id=(SELECT max(latest.review_id)
                       FROM watch_tower.record_overlap_review latest
                      WHERE latest.subject_id=review.subject_id
                        AND ((latest.canonical_record_id=review.canonical_record_id
                              AND latest.canonical_revision=review.canonical_revision
                              AND latest.candidate_record_id=review.candidate_record_id
                              AND latest.candidate_revision=review.candidate_revision)
                          OR (latest.canonical_record_id=review.candidate_record_id
                              AND latest.canonical_revision=review.candidate_revision
                              AND latest.candidate_record_id=review.canonical_record_id
                              AND latest.candidate_revision=review.canonical_revision)))
                   AND EXISTS (SELECT 1 FROM watch_tower.personal_health_record canonical
                                WHERE canonical.subject_id=review.subject_id
                                  AND canonical.id=review.canonical_record_id
                                  AND canonical.revision=review.canonical_revision
                                  AND canonical.occurred_at >= $2 AND canonical.occurred_at < $3
                                  AND canonical.deleted_at IS NULL AND canonical.erasure_requested_at IS NULL)
            )
          ORDER BY occurred_at,id LIMIT 201",
        &[&subject_id,&start,&end],
    ).await?;
    let mut items = Vec::new();
    let clinical =
        crate::clinical::list_records_in_range(policy_pool, subject_id, start, end, 100).await?;
    for record in clinical["records"]
        .as_array()
        .context("Watch Tower returned an invalid FHIR timeline")?
    {
        items.push(json!({
            "type":"clinical",
            "occurred_at":record["occurred_at"],
            "recorded_at":record["imported_at"],
            "status":"current",
            "source":{"adapter_id":"watch_tower","record_id":record["record_id"],"source_system":record["source_system"],"source_record_id":record["source_record_id"],"source_version":record["source_version"]},
            "details":{"resource_type":record["resource_type"],"fact":record["fact"]}
        }));
    }
    for record in common_records.iter().take(200) {
        let record_type: String = record.get(1);
        let overlap_candidates: Value = record.get(14);
        let needs_duplicate_review = overlap_candidates.as_array().is_some_and(|candidates| {
            candidates
                .iter()
                .any(|candidate| candidate["review"].is_null())
        });
        let reviewed_duplicates: Value = record.get(15);
        items.push(json!({
            "type":record_type,
            "occurred_at":record.get::<_,chrono::DateTime<chrono::Utc>>(2),
            "recorded_at":record.get::<_,chrono::DateTime<chrono::Utc>>(3),
            "scheduled_at":record.get::<_,Option<chrono::DateTime<chrono::Utc>>>(4),
            "started_at":record.get::<_,Option<chrono::DateTime<chrono::Utc>>>(5),
            "ended_at":record.get::<_,Option<chrono::DateTime<chrono::Utc>>>(6),
            "status":"confirmed",
            "data_quality":{"possible_duplicate_review":needs_duplicate_review},
            "possible_overlap_candidates":overlap_candidates,
            "reviewed_duplicates":reviewed_duplicates,
            "source":{"adapter_id":"watch_tower","record_id":record.get::<_,String>(0),
                "source":record.get::<_,String>(8),"revision":record.get::<_,i64>(9),
                "source_record_id":record.get::<_,Option<String>>(11),
                "also_reported_by":record.get::<_,Vec<String>>(12),
                "also_reported_source_record_ids":record.get::<_,Vec<Option<String>>>(13)},
            "details":record.get::<_,Value>(10)
        }));
    }

    let mut series_truncated = false;
    for kind in ["heart_rate", "hrv", "gps"] {
        let summaries = avatar_hsm::wearable_series::query(
            &hsm.db,
            subject_id,
            avatar_hsm::wearable_series::SeriesQuery {
                kind: kind.to_owned(),
                start,
                end,
                provider: None,
                source: None,
                source_id: None,
                details: false,
                offset: 0,
                limit: Some(1000),
            },
        )
        .await?;
        let records = summaries["records"]
            .as_array()
            .context("HSM returned invalid wearable series summaries")?;
        series_truncated |= summaries["truncated"].as_bool().unwrap_or(false);
        for record in records {
            items.push(json!({
                "type":"wearable_series_summary",
                "occurred_at":record["bucket_start"],
                "started_at":record["first_sample_at"],
                "ended_at":record["last_sample_at"],
                "status":"aggregated",
                "source":{"adapter_id":"hsm","provider":record["provider"],"source":record["source"],"record_id":record["source_id"],"revision":record["revision"]},
                "details":record
            }));
        }
    }

    let fitness_workouts = fitness
        .store
        .timeline_for(&fitness.owner_id, start, end)
        .await?;
    let workouts = fitness_workouts["workouts"]
        .as_array()
        .context("Fitness returned an invalid workout timeline")?;
    for workout in workouts {
        if let Some(item) = items
            .iter_mut()
            .find(|item| item["source"]["record_id"] == workout["id"])
        {
            item["details"] = json!({
                "timezone":workout["timezone"],
                "sets":workout["sets"],
                "request_key":workout["request_key"]
            });
        }
    }

    let mut wearable_truncated = false;
    for kind in ["sleep", "workout"] {
        let records = avatar_hsm::mcp::scoped_call(
            &hsm.db,
            HsmSurface::Read,
            subject_id,
            "wearable_sessions",
            &json!({"kind":kind,"start":start,"end":end,"offset":0}),
        )
        .await?;
        let sessions = records["records"]
            .as_array()
            .context("HSM returned an invalid wearable timeline")?;
        wearable_truncated |= records["next_offset"].as_i64().is_some();
        for session in sessions {
            let Some(started_at) = session["started_at"].as_str() else {
                continue;
            };
            if let Some(item) = items.iter_mut().find(|item| {
                item["source"]["source_record_id"] == session["source_id"]
                    && item["details"]["provider"] == session["provider"]
                    && item["details"]["provider_kind"] == kind
            }) {
                item["details"]["wearable_detail"] = session.clone();
                continue;
            }
            items.push(json!({
                "type":if kind == "sleep" { "sleep" } else { "workout" },
                "occurred_at":started_at,
                "ended_at":session["ended_at"],
                "status":"completed",
                "source":{
                    "adapter_id":"hsm",
                    "provider":session["provider"],
                    "source":session["source"],
                    "record_id":session["source_id"]
                }
            }));
        }
    }

    let plan_actual =
        get_plan_actual_timeline(hsm, fitness, subject_id, &json!({"start":start,"end":end}))
            .await?;
    let links = plan_actual["items"]
        .as_array()
        .context("plan/actual projection is invalid")?;
    for link in links {
        let planned = &link["planned"];
        let adapter_id = planned["adapter_id"].as_str().unwrap_or_default();
        let actual = &link["actual"];
        if attach_plan_link(&mut items, link, adapter_id) {
            continue;
        }
        let event_type = if adapter_id == "hsm" {
            "medication"
        } else {
            "planned_workout"
        };
        let occurred_at = actual["occurred_at_unix"]
            .as_i64()
            .or_else(|| planned["planned_at_unix"].as_i64());
        let Some(occurred_at) = occurred_at else {
            continue;
        };
        let instant = chrono::DateTime::<chrono::Utc>::from_timestamp(occurred_at, 0)
            .context("plan/actual reference has an invalid timestamp")?;
        if instant < start || instant >= end {
            continue;
        }
        items.push(json!({
            "type":event_type,
            "occurred_at":instant,
            "scheduled_at":planned["planned_at_unix"].as_i64().and_then(|value|
                chrono::DateTime::<chrono::Utc>::from_timestamp(value,0)).map(|value| value.to_rfc3339()),
            "status":link["state"],
            "source":{
                "adapter_id":actual["adapter_id"].as_str().unwrap_or(adapter_id),
                "record_id":actual["record_id"].as_str().unwrap_or_else(|| planned["plan_id"].as_str().unwrap_or_default()),
                "revision":actual["revision"].as_i64().unwrap_or(planned["revision"].as_i64().unwrap_or_default())
            },
                "details":{"target_key":link["target_key"]}
        }));
    }

    items.sort_by(|left, right| {
        let timestamp = |item: &Value| {
            item["occurred_at"]
                .as_str()
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.timestamp_millis())
                .or_else(|| item["occurred_at"].as_i64().map(|value| value * 1_000))
                .unwrap_or_default()
        };
        timestamp(left).cmp(&timestamp(right))
    });
    Ok(json!({
        "items":items,
        "start":start,
        "end":end,
        "time_basis":"occurred_at",
        "truncated":common_records.len() > 200
            || clinical["truncated"].as_bool().unwrap_or(false)
            || fitness_workouts["truncated"].as_bool().unwrap_or(false)
            || wearable_truncated || series_truncated,
        "sources":["watch_tower.personal_health_record","avatar_hsm.heart_rate_sample","avatar_hsm.hrv_sample","avatar_hsm.gps_point","avatar_hsm.wearable_series_summary","fitness.workout_sets","watch_tower.clinical_record"],
        "note":"The common personal health record is the source for exercise, meal, medication, and sleep; Fitness contributes only linked set detail."
    }))
}

fn attach_plan_link(items: &mut [Value], link: &Value, adapter_id: &str) -> bool {
    let actual = &link["actual"];
    let Some(actual_id) = actual["record_id"].as_str() else {
        return false;
    };
    let Some(item) = items.iter_mut().find(|item| {
        item["source"]["record_id"] == actual_id
            || item["details"]["sets"]
                .as_array()
                .is_some_and(|sets| sets.iter().any(|set| set["id"] == actual_id))
    }) else {
        return false;
    };
    let Some(details) = item["details"].as_object_mut() else {
        return false;
    };
    let plan_links = details.entry("plan_links").or_insert_with(|| json!([]));
    let Some(plan_links) = plan_links.as_array_mut() else {
        return false;
    };
    plan_links.push(json!({
        "adapter_id":adapter_id,
        "plan_id":link["planned"]["plan_id"],
        "revision":link["planned"]["revision"],
        "target_key":link["target_key"],
        "state":link["state"]
    }));
    true
}

fn append_plan_links(
    output: &mut Vec<Value>,
    source: &Value,
    expected_subject: &str,
    exposed_subject: &str,
) -> anyhow::Result<()> {
    let items = source["links"]
        .as_array()
        .context("adapter returned an invalid plan/actual projection")?;
    for item in items {
        let planned_value = &item["planned"];
        let adapter_id = planned_value["adapter_id"]
            .as_str()
            .context("plan reference is missing its adapter")?;
        let plan_id = planned_value["plan_id"]
            .as_str()
            .context("plan reference is missing its ID")?;
        let planned = watch_tower_core::plans::PlannedReference {
            subject_id: planned_value["subject_id"]
                .as_str()
                .context("plan reference is missing its subject")?
                .to_owned(),
            adapter_id: adapter_id.to_owned(),
            plan_id: plan_id.to_owned(),
            revision: planned_value["revision"].as_i64().unwrap_or_default(),
            planned_at_unix: planned_value["planned_at_unix"].as_i64(),
        };
        anyhow::ensure!(
            planned.subject_id == expected_subject,
            "adapter returned a cross-subject plan reference"
        );
        let actual = if item["actual"].is_null() {
            None
        } else {
            let value = &item["actual"];
            let actual_subject = value["subject_id"]
                .as_str()
                .context("actual reference is missing its subject")?;
            anyhow::ensure!(
                actual_subject == expected_subject,
                "adapter returned a cross-subject actual reference"
            );
            Some(watch_tower_core::plans::ActualReference {
                subject_id: exposed_subject.to_owned(),
                adapter_id: value["adapter_id"]
                    .as_str()
                    .context("actual reference is missing its adapter")?
                    .to_owned(),
                record_id: value["record_id"]
                    .as_str()
                    .context("actual reference is missing its ID")?
                    .to_owned(),
                revision: value["revision"].as_i64().unwrap_or_default(),
                occurred_at_unix: value["occurred_at_unix"].as_i64().unwrap_or_default(),
            })
        };
        let observation = watch_tower_core::plans::PlanActualObservation {
            planned: watch_tower_core::plans::PlannedReference {
                subject_id: exposed_subject.to_owned(),
                ..planned
            },
            actual,
            target_key: item["target_key"].as_str().map(str::to_owned),
            state: item["state"]
                .as_str()
                .context("plan/actual state is missing")?
                .to_owned(),
        };
        anyhow::ensure!(
            observation.is_valid(),
            "adapter returned an invalid common plan/actual reference"
        );
        output.push(json!({
            "planned":{
                "subject_id":observation.planned.subject_id,
                "adapter_id":observation.planned.adapter_id,
                "plan_id":observation.planned.plan_id,
                "revision":observation.planned.revision,
                "planned_at_unix":observation.planned.planned_at_unix
            },
            "actual":observation.actual.map(|actual| json!({
                "subject_id":actual.subject_id,
                "adapter_id":actual.adapter_id,
                "record_id":actual.record_id,
                "revision":actual.revision,
                "occurred_at_unix":actual.occurred_at_unix
            })),
            "target_key":observation.target_key,
            "state":observation.state
        }));
    }
    Ok(())
}

async fn followup_record_exists(
    hsm: &HsmApp,
    fitness: &FitnessApp,
    request: &watch_tower_core::followups::FollowupRequest,
) -> anyhow::Result<bool> {
    match request.adapter_id.as_str() {
        "fitness" => Ok(fitness
            .store
            .record_exists(&fitness.owner_id, &request.record_id)
            .await?),
        "hsm" => {
            let client = hsm.db.get().await?;
            Ok(
                avatar_hsm::store::record_exists(&client, &request.subject_id, &request.record_id)
                    .await?,
            )
        }
        adapter => anyhow::bail!("follow-up adapter is not registered: {adapter}"),
    }
}

async fn dispatch_followup_request(
    policy_pool: &Pool,
    authenticator: &Authenticator,
    hsm: &HsmApp,
    fitness: &FitnessApp,
    request: watch_tower_core::followups::FollowupRequest,
) -> anyhow::Result<Value> {
    anyhow::ensure!(request.is_valid(), "invalid generic follow-up request");
    anyhow::ensure!(
        followup_record_exists(hsm, fitness, &request).await?,
        "follow-up record reference does not exist in its owning adapter"
    );
    let identities = store::openhuman_assignees(policy_pool, &request.subject_id).await?;
    let assignees = authenticator
        .users_for_role(&request.role, &request.subject_id, &identities)
        .await?;
    store::create_followup(policy_pool, &request, &assignees).await
}

fn attached_followup_record_id(
    tool: &str,
    arguments: &Value,
    result: &Value,
    intent: &Value,
) -> Option<String> {
    intent["record_id"]
        .as_str()
        .filter(|id| !id.trim().is_empty())
        .map(str::to_owned)
        .or_else(|| match tool {
            "record_confirmed_workout" | "record_manual_workout" => {
                result["workout_id"].as_str().map(str::to_owned)
            }
            "change_workout_session" => arguments["id"].as_str().map(str::to_owned),
            "replace_workout_set" | "delete_workout_set" => {
                arguments["set_id"].as_str().map(str::to_owned)
            }
            "create_training_plan" => result["id"]
                .as_str()
                .or_else(|| result["plan_id"].as_str())
                .or_else(|| arguments["request_key"].as_str())
                .map(str::to_owned),
            "revise_training_plan" => arguments["plan_id"].as_str().map(str::to_owned),
            "confirm_diary_entry"
            | "change_diary_entry"
            | "change_personal_health_record"
            | "store_sleep_session" => arguments["id"].as_str().map(str::to_owned),
            "record_medication_response_v1" => arguments["dose_id"].as_str().map(str::to_owned),
            // Batch imports and wearable snapshots may contain many records;
            // the caller must choose the specific record for human review.
            "import_workout_csv" | "commit_health_connect_snapshot" => None,
            _ => None,
        })
}

fn attached_followup_idempotency_key(
    subject_id: &str,
    adapter_id: &str,
    record_id: &str,
    record_revision: i64,
    reason_code: &str,
    role: &str,
    urgency: &str,
) -> String {
    let material = json!({
        "subject_id": subject_id,
        "adapter_id": adapter_id,
        "record_id": record_id,
        "record_revision": record_revision,
        "reason_code": reason_code,
        "role": role,
        "urgency": urgency
    });
    let canonical = serde_json::to_vec(&material).expect("JSON values always serialize");
    format!("record-followup:{}", sha256_hex(&canonical))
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
        let identities = store::openhuman_assignees(pool, subject).await?;
        let assignees = authenticator
            .users_for_role(role, subject, &identities)
            .await?;
        let key = item["idempotency_key"].as_str().unwrap_or_default();
        anyhow::ensure!(
            store::refresh_claimed_followup_assignees(pool, key, worker_id, &assignees).await?,
            "follow-up dispatch lease expired during authorization refresh"
        );
        if !assignees.is_empty() {
            item["assignees"] = json!(assignees);
            refreshed.push(item);
        }
    }
    Ok(json!({ "items": refreshed }))
}

fn hsm_tool_is_subject_scoped(surface: HsmSurface, name: &str) -> bool {
    match surface {
        HsmSurface::Read => matches!(
            name,
            "medication_candidates"
                | "check_dur"
                | "health_status_v1"
                | "hsm_state_v1"
                | "sleep_sessions"
                | "diary_entries"
                | "nutrition_daily"
                | "diary_water_today"
                | "cloud_device_status"
                | "food_catalog"
                | "medication_catalog"
                | "wearable_samples"
                | "wearable_series"
                | "wearable_daily"
                | "wearable_sessions"
                | "wearable_fit_details"
                | "wearable_goals"
                | "polar_physical_info"
                | "device_status"
        ),
        HsmSurface::Control => matches!(
            name,
            "schedule_cloud_sync"
                | "connect_cloud_oauth"
                | "request_oura_due_sync"
                | "sync_cloud_device"
                | "revoke_cloud_device"
                | "issue_health_connect_lease"
                | "commit_health_connect_snapshot"
                | "revoke_health_connect"
                | "confirm_diary_entry"
                | "change_diary_entry"
                | "change_personal_health_record"
                | "record_medication_response_v1"
                | "store_sleep_session"
        ),
    }
}

fn supports_followup_attachment(name: &str) -> bool {
    matches!(
        name,
        "timetable_write"
            | "record_confirmed_workout"
            | "record_manual_workout"
            | "import_workout_csv"
            | "replace_workout_set"
            | "delete_workout_set"
            | "change_workout_session"
            | "create_training_plan"
            | "revise_training_plan"
            | "commit_health_connect_snapshot"
            | "confirm_diary_entry"
            | "change_diary_entry"
            | "change_personal_health_record"
            | "record_medication_response_v1"
            | "store_sleep_session"
    )
}

fn attach_followup_attachment(tool: &mut Value) {
    if !tool["name"]
        .as_str()
        .is_some_and(supports_followup_attachment)
    {
        return;
    }
    tool["inputSchema"]["properties"]["follow_up"] = followup_attachment_schema();
}

fn followup_attachment_schema() -> Value {
    json!({
        "type":"object",
        "description":"Attach an owner-requested cross-domain review to this validated write. Watch Tower verifies the saved record and assigns an authorized reviewer; response and deadline remain in OpenHuman Workflow.",
        "properties":{
            "record_id":{"type":"string","minLength":1,"maxLength":160},
            "reason_code":{"type":"string","pattern":"^[a-z0-9_]{1,64}$"},
            "role":{"type":"string","enum":["caregiver","clinician","trainer","nutritionist"]},
            "urgency":{"type":"string","enum":["routine","soon","urgent"]}
        },
        "required":["reason_code","role","urgency"],
        "additionalProperties":false
    })
}

fn followup_write_tools() -> Vec<Value> {
    vec![
        json!({
            "name": "submit_followup",
            "description": "Create an idempotent, domain-neutral review request linked to a record verified by its owning adapter. Response and deadline state remain in OpenHuman Workflow.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "idempotency_key": {"type":"string", "minLength":1, "maxLength":160},
                    "adapter_id": {"type":"string", "minLength":1, "maxLength":64},
                    "record_id": {"type":"string", "minLength":1, "maxLength":160},
                    "record_revision": {"type":"integer", "minimum":1},
                    "reason_code": {"type":"string", "pattern":"^[a-z0-9_]{1,64}$"},
                    "role": {"type":"string", "enum":["caregiver","clinician","trainer","nutritionist"]},
                    "urgency": {"type":"string", "enum":["routine","soon","urgent"]}
                },
                "required":["idempotency_key","adapter_id","record_id","record_revision","reason_code","role","urgency"],
                "additionalProperties":false
            }
        }),
        json!({
            "name":"review_record_overlap",
            "description":"Persist an audited human decision for two current, approximately overlapping workout or sleep records. The first record remains canonical when decision is duplicate. Decisions are bound to both revisions; correcting either record makes the old decision inapplicable. A new idempotency key can append a superseding review decision. This does not alter either source record.",
            "inputSchema":{
                "type":"object",
                "properties":{
                    "idempotency_key":{"type":"string","minLength":1,"maxLength":160},
                    "canonical_record_id":{"type":"string","minLength":1,"maxLength":160},
                    "canonical_revision":{"type":"integer","minimum":1},
                    "candidate_record_id":{"type":"string","minLength":1,"maxLength":160},
                    "candidate_revision":{"type":"integer","minimum":1},
                    "decision":{"type":"string","enum":["duplicate","distinct"]}
                },
                "required":["idempotency_key","canonical_record_id","canonical_revision","candidate_record_id","candidate_revision","decision"],
                "additionalProperties":false
            }
        }),
    ]
}

fn common_read_tools() -> Vec<Value> {
    vec![
        json!({
            "name":"get_personal_health_timeline",
            "description":"Return one person's current FHIR clinical records, confirmed meal/water/strength entries, sleep and wearable sessions, medication outcomes, workout plans and Fitness sessions in occurrence-time order. Exact matches use source priority. Approximate workout/sleep overlaps include revision-bound review status; confirmed duplicates are folded into the chosen canonical record, while distinct records remain separate. Reads each owning module in the shared Watch Tower PostgreSQL database; range is limited to 7 days and the response reports truncation.",
            "inputSchema":{
                "type":"object",
                "properties":{
                    "start":{"type":"string","format":"date-time"},
                    "end":{"type":"string","format":"date-time"}
                },
                "required":["start","end"],
                "additionalProperties":false
            },
            "annotations":{"readOnlyHint":true}
        }),
        crate::clinical::read_tool(),
    ]
}

fn timetable_write_tools(hsm_write: &[Value], fitness_write: &[Value]) -> Vec<Value> {
    let operations = hsm_write
        .iter()
        .chain(fitness_write.iter())
        .filter(|tool| is_timetable_managed_write(tool["name"].as_str().unwrap_or_default()))
        .filter_map(|tool| {
            let operation = tool["name"].as_str()?;
            let mut arguments = tool["inputSchema"].clone();
            if let Some(properties) = arguments["properties"].as_object_mut() {
                properties.remove("follow_up");
            }
            Some(json!({
                "type":"object",
                "properties":{
                    "operation":{"const":operation},
                    "arguments":arguments,
                    "follow_up":followup_attachment_schema()
                },
                "required":["operation","arguments"],
                "additionalProperties":false
            }))
        })
        .collect::<Vec<_>>();
    vec![json!({
        "name":"timetable_write",
        "description":"Use the Timetable as the common write entry point for health plans and personal records. It validates the command and delegates domain-specific validation and persistence to the owning module.",
        "inputSchema":{
            "oneOf":operations
        }
    })]
}

fn is_timetable_managed_write(name: &str) -> bool {
    matches!(
        name,
        "create_training_plan"
            | "revise_training_plan"
            | "delete_training_plan"
            | "save_training_profile"
            | "delete_training_profile"
            | "link_training_execution"
            | "import_workout_csv"
            | "record_confirmed_workout"
            | "record_manual_workout"
            | "replace_workout_set"
            | "delete_workout_set"
            | "change_workout_session"
            | "confirm_diary_entry"
            | "change_diary_entry"
            | "record_medication_response_v1"
            | "store_sleep_session"
            | "change_personal_health_record"
    )
}

fn direct_tool_call_allowed(name: &str, known_tool: bool) -> bool {
    known_tool && !is_timetable_managed_write(name)
}

struct TimetableCommand {
    operation: String,
    arguments: Value,
}

fn timetable_command(value: &Value) -> Result<TimetableCommand, String> {
    const OPERATIONS: &[&str] = &[
        "create_training_plan",
        "revise_training_plan",
        "delete_training_plan",
        "save_training_profile",
        "delete_training_profile",
        "link_training_execution",
        "import_workout_csv",
        "record_confirmed_workout",
        "record_manual_workout",
        "replace_workout_set",
        "delete_workout_set",
        "change_workout_session",
        "confirm_diary_entry",
        "change_diary_entry",
        "record_medication_response_v1",
        "store_sleep_session",
        "change_personal_health_record",
    ];
    let operation = value["operation"]
        .as_str()
        .filter(|operation| OPERATIONS.contains(operation))
        .ok_or_else(|| "unsupported Timetable operation".to_owned())?;
    let arguments = value["arguments"]
        .as_object()
        .map(|_| value["arguments"].clone())
        .ok_or_else(|| "Timetable operation arguments must be an object".to_owned())?;
    Ok(TimetableCommand {
        operation: operation.to_owned(),
        arguments,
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
            "description":"Signal that the linked AI Agent Workflow run is alive. Call at least once before the Watch Tower heartbeat timeout; this changes only liveness metadata and never extends a user-response deadline or stores a response.",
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
            "name":"get_followup_delivery_alerts",
            "description":"List pending, overdue, stalled, or superseded follow-up Workflows and rule evaluations that failed, remained pending too long, or lost their worker lease. Record corrections, erasure requests, and changed rule versions may require stopping stale work and reporting cancellation or compensation.",
            "inputSchema":{"type":"object","properties":{},"additionalProperties":false}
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
mod tests {
    use super::*;

    #[test]
    fn every_advertised_hsm_tool_is_request_scoped_or_internal() {
        for surface in [HsmSurface::Read, HsmSurface::Control] {
            for tool in mcp::list(surface) {
                let name = tool["name"].as_str().expect("HSM tool has a name");
                if surface == HsmSurface::Read && name == "get_plan_actual_links" {
                    continue;
                }
                assert!(
                    hsm_tool_is_subject_scoped(surface, name),
                    "HSM tool {name} is missing request-scoped authorization"
                );
            }
        }
    }

    #[test]
    fn plan_and_personal_record_writes_have_one_timetable_entry_point() {
        let writes = mcp::list(HsmSurface::Control)
            .into_iter()
            .chain(fitness_mcp::tools(FitnessSurface::Write))
            .filter(|tool| is_timetable_managed_write(tool["name"].as_str().unwrap_or_default()))
            .collect::<Vec<_>>();
        let timetable = timetable_write_tools(
            &mcp::list(HsmSurface::Control),
            &fitness_mcp::tools(FitnessSurface::Write),
        );
        let operations = timetable[0]["inputSchema"]["oneOf"]
            .as_array()
            .expect("Timetable exposes operation schemas")
            .iter()
            .filter_map(|schema| {
                schema
                    .pointer("/properties/operation/const")
                    .and_then(Value::as_str)
            })
            .collect::<std::collections::HashSet<_>>();

        for tool in &writes {
            let name = tool["name"].as_str().expect("adapter tool has a name");
            assert!(
                operations.contains(name),
                "Timetable does not accept {name}"
            );
        }
        for name in [
            "import_workout_csv",
            "create_training_plan",
            "save_training_profile",
            "change_diary_entry",
            "record_medication_response_v1",
            "store_sleep_session",
            "change_personal_health_record",
        ] {
            assert!(
                is_timetable_managed_write(name),
                "{name} bypasses Timetable"
            );
            assert!(
                !direct_tool_call_allowed(name, true),
                "{name} remains directly callable"
            );
        }
        assert!(direct_tool_call_allowed("timetable_write", true));
        assert!(timetable_command(&json!({
            "operation":"change_diary_entry",
            "arguments":{"id":"entry","revision":1}
        }))
        .is_ok());
        assert!(timetable_command(&json!({
            "operation":"change_workout_session",
            "arguments":{"id":"0123456789abcdef0123456789abcdef","expected_revision":1,"deleted":true}
        }))
        .is_ok());
    }

    #[test]
    fn followup_attachment_is_only_advertised_on_supported_record_writes() {
        let mut workout = json!({"name":"record_manual_workout", "inputSchema":{"properties":{}}});
        let mut read = json!({"name":"health_status_v1", "inputSchema":{"properties":{}}});
        attach_followup_attachment(&mut workout);
        attach_followup_attachment(&mut read);

        assert!(workout["inputSchema"]["properties"]["follow_up"].is_object());
        assert!(read["inputSchema"]["properties"]["follow_up"].is_null());
        assert!(supports_followup_attachment(
            "record_medication_response_v1"
        ));
        assert!(!supports_followup_attachment("health_status_v1"));
    }

    #[test]
    fn attached_followup_requires_an_explicit_target_for_batch_records() {
        let intent = json!({"record_id":"session-42"});
        let result = json!({"imported":12});
        assert_eq!(
            attached_followup_record_id("import_workout_csv", &json!({}), &result, &intent),
            Some("session-42".to_owned())
        );
        assert_eq!(
            attached_followup_record_id(
                "commit_health_connect_snapshot",
                &json!({}),
                &result,
                &json!({})
            ),
            None
        );
    }

    #[test]
    fn attached_followup_resolves_record_ids_from_owner_write_results() {
        assert_eq!(
            attached_followup_record_id(
                "record_manual_workout",
                &json!({}),
                &json!({"workout_id":"workout-1"}),
                &json!({})
            ),
            Some("workout-1".to_owned())
        );
        assert_eq!(
            attached_followup_record_id(
                "revise_training_plan",
                &json!({"plan_id":"plan-1"}),
                &json!({}),
                &json!({})
            ),
            Some("plan-1".to_owned())
        );
    }

    #[test]
    fn timeline_attaches_plan_revision_to_the_common_workout_record() {
        let mut items = vec![json!({
            "type":"exercise",
            "source":{"adapter_id":"watch_tower","record_id":"workout-1"},
            "details":{"sets":[{"id":"set-1","reps":8}]}
        })];
        let link = json!({
            "planned":{"adapter_id":"fitness","plan_id":"plan-1","revision":3},
            "actual":{"adapter_id":"fitness","record_id":"set-1","revision":1},
            "target_key":"1",
            "state":"completed"
        });

        assert!(attach_plan_link(&mut items, &link, "fitness"));
        assert_eq!(items[0]["details"]["plan_links"][0]["plan_id"], "plan-1");
        assert_eq!(items[0]["details"]["plan_links"][0]["revision"], 3);
        assert!(!attach_plan_link(
            &mut items,
            &json!({"actual":null}),
            "fitness"
        ));
    }

    #[test]
    fn followup_keys_are_stable_per_record_revision_and_review_intent() {
        let first = attached_followup_idempotency_key(
            "person-1",
            "fitness",
            "set-1",
            4,
            "pain_reported",
            "trainer",
            "soon",
        );
        let retry = attached_followup_idempotency_key(
            "person-1",
            "fitness",
            "set-1",
            4,
            "pain_reported",
            "trainer",
            "soon",
        );
        let next_revision = attached_followup_idempotency_key(
            "person-1",
            "fitness",
            "set-1",
            5,
            "pain_reported",
            "trainer",
            "soon",
        );
        assert_eq!(first, retry);
        assert_ne!(first, next_revision);
    }
}
