use super::*;

use ring::hmac;

type HttpError = (StatusCode, String);

pub(super) fn publisher_unavailable() -> HttpError {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        "MQTT publisher provisioning unavailable".into(),
    )
}

pub(super) async fn provision_publisher(
    pool: &Pool,
    tx: &tokio_postgres::Transaction<'_>,
    request: &SourceRequest,
    token: &str,
    broker: &mqtt_broker::Broker,
    secret: &str,
) -> Result<Value, HttpError> {
    let hash = digest::digest(&digest::SHA256, token.as_bytes());
    let mut bytes = [0u8; 32];
    SystemRandom::new().fill(&mut bytes).map_err(internal)?;
    let route = URL_SAFE_NO_PAD.encode(bytes);

    // Persist cleanup intent independently of source issuance. If broker
    // provisioning or the source transaction fails, reconciliation removes
    // the inactive publisher, including after a process restart.
    let reservation = tokio::time::timeout(std::time::Duration::from_secs(2), pool.get())
        .await
        .map_err(|_| publisher_unavailable())?
        .map_err(internal)?;
    reservation
        .execute(
            "INSERT INTO watch_tower.mqtt_source_binding(route_id,source_hash,broker_requested)
             VALUES ($1,$2,true)",
            &[&route, &hash.as_ref()],
        )
        .await
        .map_err(internal)?;
    drop(reservation);

    // Holding this row lock fences reconciliation until source commit/rollback.
    if tx
        .query_opt(
            "SELECT route_id FROM watch_tower.mqtt_source_binding
             WHERE route_id=$1 AND NOT broker_removed FOR UPDATE",
            &[&route],
        )
        .await
        .map_err(internal)?
        .is_none()
    {
        return Err(publisher_unavailable());
    }
    let event_topic =
        (!request.allowed_kinds.is_empty()).then(|| format!("watchtower-source/{route}/event"));
    let series_topic = (!request.allowed_series_kinds.is_empty())
        .then(|| format!("watchtower-source/{route}/series"));
    let credentials = broker
        .provision(
            &route,
            event_topic.as_deref(),
            series_topic.as_deref(),
            secret,
        )
        .await
        .map_err(|_| publisher_unavailable())?;
    Ok(json!({
        "event_topic":event_topic,
        "series_topic":series_topic,
        "broker":credentials
    }))
}

#[cfg(test)]
pub(super) async fn fixture_topic(
    pool: &Pool,
    token: &str,
    channel: &str,
) -> anyhow::Result<String> {
    let mut bytes = [0u8; 32];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| anyhow::anyhow!("generating fixture route"))?;
    let proposed = URL_SAFE_NO_PAD.encode(bytes);
    let hash = digest::digest(&digest::SHA256, token.as_bytes());
    let route: String = pool
        .get()
        .await?
        .query_one(
            "INSERT INTO watch_tower.mqtt_source_binding(route_id,source_hash)
         VALUES ($1,$2) ON CONFLICT(source_hash) DO UPDATE
         SET source_hash=excluded.source_hash RETURNING route_id",
            &[&proposed, &hash.as_ref()],
        )
        .await?
        .get(0);
    Ok(format!("watchtower-source/{route}/{channel}"))
}

pub(super) async fn ingest_source_hash(
    state: &StateData,
    headers: &HeaderMap,
    channel: &str,
) -> Result<Vec<u8>, HttpError> {
    let bearer = source_bearer(headers)?;
    let Some(credential) = bearer.strip_prefix("mqtt-v1.") else {
        return source_token_hash(headers);
    };
    let route = verify_route(
        state.mqtt_bridge_token.as_deref().map(String::as_str),
        credential,
        channel,
    )?;
    state
        .pool
        .get()
        .await
        .map_err(internal)?
        .query_opt(
            "SELECT b.source_hash FROM watch_tower.mqtt_source_binding b
         JOIN watch_tower.ingest_source s ON s.token_hash=b.source_hash
         WHERE b.route_id=$1 AND watch_tower.ingest_source_active(s)",
            &[&route],
        )
        .await
        .map_err(internal)?
        .map(|row| row.get(0))
        .ok_or((StatusCode::FORBIDDEN, "MQTT source is not active".into()))
}

fn verify_route<'a>(
    bridge_secret: Option<&str>,
    credential: &'a str,
    channel: &str,
) -> Result<&'a str, HttpError> {
    let denied = || {
        (
            StatusCode::UNAUTHORIZED,
            "invalid MQTT ingest credential".into(),
        )
    };
    let secret = bridge_secret.ok_or_else(denied)?;
    let (route, signature) = credential.split_once('.').ok_or_else(denied)?;
    if route.len() != 43
        || signature.len() != 43
        || !route
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(denied());
    }
    let signature = URL_SAFE_NO_PAD.decode(signature).map_err(|_| denied())?;
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
    let message = format!("mqtt-v1/watchtower-source/{route}/{channel}");
    hmac::verify(&key, message.as_bytes(), &signature).map_err(|_| denied())?;
    Ok(route)
}

// Test producer matching the Bento mapping. The MQTT smoke test also exercises
// the actual Bento configuration across the broker and both HTTP routes.
#[cfg(test)]
pub(super) fn test_bearer(secret: &str, topic: &str) -> String {
    let route = topic.split('/').nth(1).unwrap();
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
    let signature = hmac::sign(&key, format!("mqtt-v1/{topic}").as_bytes());
    format!(
        "mqtt-v1.{route}.{}",
        URL_SAFE_NO_PAD.encode(signature.as_ref())
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_mqtt_credential_is_bound_to_one_route_and_channel() {
        let route = "a".repeat(43);
        let secret = "test-bridge-credential-not-a-real-secret".to_owned();
        let token = test_bearer(&secret, &format!("watchtower-source/{route}/series"));
        let credential = token.strip_prefix("mqtt-v1.").unwrap();
        assert_eq!(
            verify_route(Some(&secret), credential, "series").unwrap(),
            route
        );
        assert!(verify_route(Some(&secret), credential, "event").is_err());
        assert!(verify_route(None, credential, "series").is_err());
        let forged = credential.replacen(&route, &"b".repeat(43), 1);
        assert!(verify_route(Some(&secret), &forged, "series").is_err());
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
    async fn mqtt_bridge_isolates_and_revokes_two_source_bindings() -> Result<()> {
        let fixture =
            crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let pool = crate::store::connect(fixture.url()).await?;
        let domain = "mqtt-test-domain";
        let kind = "mqtt.samples";
        crate::series::register(&pool, &json!({
            "domain_id":domain,"kind":kind,"unit":"count","retention_seconds":86400,
            "schema":{"type":"object","properties":{"nested":{"type":"array"}},"required":["nested"]}
        })).await?;
        let bridge_token = "mqtt-test-bridge-token-with-32-bytes";
        let state = StateData {
            pool: pool.clone(),
            admin_token: Arc::new("fixture-admin".into()),
            mqtt_bridge_token: Some(Arc::new(bridge_token.into())),
            mqtt_broker: None,
        };
        let header = |credential: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(
                "Authorization",
                format!("Bearer {credential}").parse().unwrap(),
            );
            headers
        };
        let mut topics = Vec::new();
        for user in ["mqtt-test-a", "mqtt-test-b"] {
            let db = pool.get().await?;
            db.execute(
                "INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')",
                &[&user],
            )
            .await?;
            let grant = issue_source(
                &**db,
                &SourceRequest {
                    subject_id: user.into(),
                    domain_id: domain.into(),
                    source_id: "gateway".into(),
                    mqtt: false,
                    allowed_kinds: vec![],
                    allowed_series_kinds: vec![kind.into()],
                    allowed_record_types: vec![],
                },
                None,
                false,
            )
            .await
            .map_err(|(_, message)| anyhow::anyhow!(message))?;
            let token = grant["token"]
                .as_str()
                .context("source credential missing")?;
            let topic = fixture_topic(&pool, token, "series").await?;
            assert_eq!(topic, fixture_topic(&pool, token, "series").await?);
            topics.push(topic);
        }
        assert_ne!(topics[0], topics[1]);
        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
        let body = json!({"kind":kind,"request_key":"same-request",
            "samples":[{"sample_key":"same-sample","occurred_at":now,"value":{"nested":[1,"two"]}}]});
        let submit = |credential: String| {
            let state = state.clone();
            let headers = header(&credential);
            let body = body.clone();
            async move {
                series_http::write(
                    State(state),
                    headers,
                    Json(serde_json::from_value(body).expect("valid sample fixture")),
                )
                .await
            }
        };
        assert_eq!(
            submit(bridge_token.to_owned()).await.unwrap_err().0,
            StatusCode::UNAUTHORIZED
        );
        for topic in &topics {
            let Json(receipt) = submit(test_bearer(bridge_token, topic))
                .await
                .map_err(|(_, message)| anyhow::anyhow!(message))?;
            assert_eq!(receipt["status"], "accepted");
        }
        let db = pool.get().await?;
        let users: Vec<String> = db.query(
            "SELECT subject_id FROM watch_tower.series_sample WHERE domain_id=$1 AND kind=$2 ORDER BY subject_id",
            &[&domain,&kind],
        ).await?.into_iter().map(|row| row.get(0)).collect();
        assert_eq!(users, ["mqtt-test-a", "mqtt-test-b"]);
        db.execute(
            "UPDATE watch_tower.ingest_source SET enabled=false WHERE subject_id='mqtt-test-a'",
            &[],
        )
        .await?;
        assert_eq!(
            submit(test_bearer(bridge_token, &topics[0]))
                .await
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
        let Json(receipt) = submit(test_bearer(bridge_token, &topics[1]))
            .await
            .map_err(|(_, message)| anyhow::anyhow!(message))?;
        assert_eq!(receipt["status"], "replayed");
        let replacement = issue_source(
            &**db,
            &SourceRequest {
                subject_id: "mqtt-test-a".into(),
                domain_id: domain.into(),
                source_id: "gateway".into(),
                mqtt: false,
                allowed_kinds: vec![],
                allowed_series_kinds: vec![kind.into()],
                allowed_record_types: vec![],
            },
            None,
            false,
        )
        .await
        .map_err(|(_, message)| anyhow::anyhow!(message))?;
        let token = replacement["token"]
            .as_str()
            .context("replacement source credential missing")?;
        let replacement_topic = fixture_topic(&pool, token, "series").await?;
        assert!(!topics.iter().any(|topic| topic == &replacement_topic));
        assert_eq!(
            submit(test_bearer(bridge_token, &topics[0]))
                .await
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
        let Json(receipt) = submit(test_bearer(bridge_token, &replacement_topic))
            .await
            .map_err(|(_, message)| anyhow::anyhow!(message))?;
        assert_eq!(receipt["status"], "replayed");
        Ok(())
    }
}
