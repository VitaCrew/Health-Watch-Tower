use super::*;
use ring::hmac;
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use std::time::Duration;

const CONTROL: &str = "$CONTROL/dynamic-security/v1";
const RESPONSE: &str = "$CONTROL/dynamic-security/v1/response";

#[derive(Clone)]
pub(super) struct Broker {
    host: String,
    port: u16,
    admin_password: String,
    bridge_user: String,
    bridge_password: String,
    endpoint: String,
}

impl Broker {
    pub(super) fn configured() -> Option<Self> {
        let host = std::env::var("WATCH_TOWER_SCOPED_MQTT_HOST")
            .ok()
            .filter(|s| !s.is_empty())?;
        let admin_password = std::env::var("WATCH_TOWER_SCOPED_MQTT_ADMIN_PASSWORD")
            .ok()
            .filter(|s| !s.is_empty())?;
        let bridge_password = std::env::var("WATCH_TOWER_SCOPED_MQTT_BRIDGE_PASSWORD")
            .ok()
            .filter(|s| !s.is_empty())?;
        let bridge_user = std::env::var("WATCH_TOWER_SCOPED_MQTT_BRIDGE_USERNAME")
            .unwrap_or_else(|_| "watchtower-bridge".into());
        if bridge_user.is_empty()
            || bridge_user == "watchtower-admin"
            || bridge_user.starts_with("wt-source-")
        {
            return None;
        }
        let endpoint = std::env::var("WATCH_TOWER_SCOPED_MQTT_ENDPOINT")
            .ok()
            .filter(|s| !s.is_empty())?;
        Some(Self {
            host,
            admin_password,
            bridge_password,
            bridge_user,
            port: std::env::var("WATCH_TOWER_SCOPED_MQTT_PORT")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(1883),
            endpoint,
        })
    }

    async fn command(&self, mut command: Value) -> Result<Option<String>> {
        let mut bytes = [0; 16];
        SystemRandom::new()
            .fill(&mut bytes)
            .map_err(|_| anyhow::anyhow!("could not create broker command ID"))?;
        let id = URL_SAFE_NO_PAD.encode(bytes);
        command["correlationData"] = json!(id);
        let mut options = MqttOptions::new(format!("wt-control-{id}"), &self.host, self.port);
        options.set_credentials("watchtower-admin", &self.admin_password);
        let (client, mut driver) = AsyncClient::new(options, 4);
        let result = tokio::time::timeout(Duration::from_secs(4), async {
            client.subscribe(RESPONSE, QoS::AtLeastOnce).await?;
            loop {
                match driver.poll().await? {
                    Event::Incoming(Packet::SubAck(_)) => {
                        client
                            .publish(
                                CONTROL,
                                QoS::AtLeastOnce,
                                false,
                                json!({"commands":[command]}).to_string(),
                            )
                            .await?;
                    }
                    Event::Incoming(Packet::Publish(message)) if message.topic == RESPONSE => {
                        let response: Value = serde_json::from_slice(&message.payload)?;
                        if let Some(response) = response["responses"].as_array().and_then(|items| {
                            items.iter().find(|item| {
                                item["correlationData"] == id
                                    && item["command"] == command["command"]
                            })
                        }) {
                            return Ok(response["error"].as_str().map(str::to_owned));
                        }
                    }
                    _ => {}
                }
            }
        })
        .await
        .context("broker control timed out")?;
        result
    }

    async fn run_command(&self, command: Value, expected: Option<&str>) -> Result<()> {
        let action = command["command"].as_str().unwrap_or("unknown").to_owned();
        let error = self.command(command).await?;
        ensure!(
            error.is_none() || error.as_deref() == expected,
            "broker rejected {action}"
        );
        Ok(())
    }

    async fn ensure_client(&self, name: &str, password: &str, acls: Vec<Value>) -> Result<()> {
        self.run_command(
            json!({"command":"createRole","rolename":name,"acls":acls}),
            Some("Role already exists"),
        )
        .await?;
        self.run_command(
            json!({"command":"modifyRole","rolename":name,"acls":acls}),
            None,
        )
        .await?;
        let roles = json!([{"rolename":name}]);
        self.run_command(
            json!({"command":"createClient","username":name,"password":password,"roles":roles}),
            Some("Client already exists"),
        )
        .await?;
        self.run_command(json!({"command":"modifyClient","username":name,"password":password,"roles":roles,"groups":[]}),
            None).await
    }

    pub(super) async fn provision(
        &self,
        route: &str,
        event: Option<&str>,
        series: Option<&str>,
        secret: &str,
    ) -> Result<Value> {
        let name = username(route);
        let key = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
        let password = URL_SAFE_NO_PAD.encode(hmac::sign(&key, name.as_bytes()).as_ref());
        let acls = [event, series].into_iter().flatten().map(|topic|
            json!({"acltype":"publishClientSend","topic":topic,"allow":true,"priority":1})).collect();
        self.ensure_client(&name, &password, acls).await?;
        Ok(json!({"endpoint":self.endpoint,"username":name,"password":password}))
    }

    async fn bootstrap(&self) -> Result<()> {
        let mut acls = Vec::new();
        for topic in ["watchtower-source/+/event", "watchtower-source/+/series"] {
            for kind in ["subscribeLiteral", "publishClientReceive"] {
                acls.push(json!({"acltype":kind,"topic":topic,"allow":true,"priority":1}));
            }
        }
        self.ensure_client(&self.bridge_user, &self.bridge_password, acls)
            .await
    }

    async fn remove(&self, route: &str) -> Result<()> {
        let name = username(route);
        self.run_command(
            json!({"command":"deleteClient","username":name}),
            Some("Client not found"),
        )
        .await?;
        self.run_command(
            json!({"command":"deleteRole","rolename":name}),
            Some("Role not found"),
        )
        .await
    }

    pub(super) fn start(self, pool: Pool) {
        tokio::spawn(async move {
            loop {
                if self.bootstrap().await.is_ok() {
                    break;
                }
                eprintln!("scoped MQTT bridge account could not be initialized");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
            crate::runtime::periodic(Duration::from_secs(5), move || {
                let pool = pool.clone();
                let broker = self.clone();
                async move {
                    if broker.remove_inactive(&pool).await.is_err() {
                        eprintln!("could not reconcile inactive scoped MQTT publishers");
                    }
                }
            });
        });
    }

    async fn remove_inactive(&self, pool: &Pool) -> Result<()> {
        let mut db = pool.get().await?;
        let tx = db.transaction().await?;
        let row = tx.query_opt(
            "SELECT b.route_id FROM watch_tower.mqtt_source_binding b
             WHERE b.broker_requested AND NOT b.broker_removed
               AND NOT EXISTS (SELECT FROM watch_tower.ingest_source s
                               WHERE s.token_hash=b.source_hash AND watch_tower.ingest_source_active(s))
             ORDER BY b.route_id LIMIT 1 FOR UPDATE OF b SKIP LOCKED", &[],
        ).await?;
        if let Some(row) = row {
            let route: String = row.get(0);
            self.remove(&route).await?;
            tx.execute(
                "UPDATE watch_tower.mqtt_source_binding SET broker_removed=true WHERE route_id=$1",
                &[&route],
            )
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

fn username(route: &str) -> String {
    format!("wt-source-{route}")
}
