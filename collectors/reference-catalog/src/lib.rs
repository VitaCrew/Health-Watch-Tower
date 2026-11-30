mod drug;
mod food;

use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{str::FromStr, time::Duration};

pub const MAX_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone, Copy)]
pub enum Provider {
    OpenFoodFacts,
    Usda,
    MfdsFood,
    MfdsMedication,
}

impl FromStr for Provider {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "open-food-facts" => Ok(Self::OpenFoodFacts),
            "usda" => Ok(Self::Usda),
            "mfds-food" => Ok(Self::MfdsFood),
            "mfds-medication" => Ok(Self::MfdsMedication),
            _ => bail!("expected open-food-facts, usda, mfds-food, or mfds-medication"),
        }
    }
}

fn barcode(query: &str) -> Result<()> {
    ensure!(
        matches!(query.len(), 8 | 12 | 13 | 14) && query.bytes().all(|b| b.is_ascii_digit()),
        "invalid barcode"
    );
    Ok(())
}

fn api_key(name: &str) -> Result<String> {
    std::env::var(name)
        .ok()
        .filter(|key| !key.trim().is_empty())
        .with_context(|| format!("set {name} in the external collector environment"))
}

pub async fn fetch(provider: Provider, query: &str) -> Result<Value> {
    ensure!(
        (2..=100).contains(&query.chars().count()),
        "invalid catalog query"
    );
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(
            "Watch-Tower-Reference-Collector/0.1 (https://github.com/VitaCrew/Health-Watch-Tower)",
        )
        .build()?;
    let request = match provider {
        Provider::OpenFoodFacts => {
            barcode(query)?;
            http.get(format!(
                "https://world.openfoodfacts.org/api/v3/product/{query}"
            ))
            .query(&[("fields", "code,product_name,product_name_ko,nutriments")])
        }
        Provider::Usda => http
            .get("https://api.nal.usda.gov/fdc/v1/foods/search")
            .header("X-Api-Key", api_key("WATCH_TOWER_CATALOG_USDA_API_KEY")?)
            .query(&[("query", query), ("pageSize", "10")]),
        Provider::MfdsFood | Provider::MfdsMedication => {
            let (path, field) = match provider {
                Provider::MfdsFood => ("FoodNtrCpntDbInfo03/getFoodNtrCpntDbInq03", "FOOD_NM_KR"),
                _ => ("DrbEasyDrugInfoService/getDrbEasyDrugList", "itemName"),
            };
            let key = api_key("WATCH_TOWER_CATALOG_MFDS_API_KEY")?;
            http.get(format!("https://apis.data.go.kr/1471000/{path}"))
                .query(&[
                    ("serviceKey", key.as_str()),
                    ("type", "json"),
                    ("pageNo", "1"),
                    ("numOfRows", "10"),
                    (field, query),
                ])
        }
    };
    let mut response = request.send().await.map_err(reqwest::Error::without_url)?;
    if matches!(provider, Provider::OpenFoodFacts)
        && response.status() == reqwest::StatusCode::NOT_FOUND
    {
        return Ok(json!({"status":0}));
    }
    ensure!(
        response.status().is_success(),
        "catalog returned HTTP {}",
        response.status()
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(reqwest::Error::without_url)?
    {
        ensure!(
            bytes.len() + chunk.len() <= MAX_BYTES,
            "catalog response is too large"
        );
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).context("invalid catalog JSON response")
}

pub fn normalize(
    provider: Provider,
    query: &str,
    response: &Value,
    observed: DateTime<Utc>,
) -> Result<Vec<Value>> {
    match provider {
        Provider::OpenFoodFacts => {
            barcode(query)?;
            if response["status"].as_i64() == Some(0) {
                return Ok(Vec::new());
            }
            let product = &response["product"];
            ensure!(product.is_object(), "invalid Open Food Facts response");
            let name = ["product_name_ko", "product_name"].iter().find_map(|key| {
                product[*key]
                    .as_str()
                    .map(str::trim)
                    .filter(|name| !name.is_empty())
            });
            Ok(name
                .into_iter()
                .map(|name| food::map_open_food_facts_product(product, query, name, observed))
                .collect())
        }
        Provider::Usda => Ok(response["foods"]
            .as_array()
            .context("invalid USDA response")?
            .iter()
            .take(10)
            .filter_map(|row| food::map_usda_food(row, observed))
            .collect()),
        Provider::MfdsFood | Provider::MfdsMedication => {
            let code = &response["header"]["resultCode"];
            if !code.is_null() {
                ensure!(
                    matches!(code.as_str(), Some("00" | "0")) || code.as_i64() == Some(0),
                    "MFDS returned a non-success result"
                );
            }
            let items = &response["body"]["items"];
            let rows = match items {
                Value::Array(rows) => rows.as_slice(),
                Value::Object(_) => std::slice::from_ref(items),
                Value::Null if response["body"]["totalCount"].as_u64() == Some(0) => &[],
                _ => bail!("invalid MFDS response"),
            };
            let observed_string = observed.to_rfc3339();
            Ok(rows
                .iter()
                .take(10)
                .filter_map(|row| match provider {
                    Provider::MfdsFood => food::map_mfds_food(row, observed),
                    _ => drug::map_medication(row, &observed_string),
                })
                .collect())
        }
    }
}

pub fn record_writes(domain: &str, kind: &str, entries: Vec<Value>) -> Result<Value> {
    let mut writes = Vec::with_capacity(entries.len());
    for mut item in entries {
        let fields = item.as_object_mut().context("invalid normalized item")?;
        let retrieved_at = fields
            .remove("retrieved_at")
            .context("missing retrieval timestamp")?;
        let source = fields.remove("source").context("missing catalog source")?;
        let id = fields
            .remove("source_id")
            .context("missing catalog item ID")?;
        ensure!(
            id.as_str().is_some_and(|id| !id.trim().is_empty()
                && id.len() <= 160
                && !id.chars().any(char::is_control)),
            "invalid catalog item ID"
        );
        let identity = json!({"source_id":source,"source_record_id":id});
        let request_key = format!(
            "catalog:{:x}",
            Sha256::digest(serde_json::to_vec(&identity)?)
        );
        let version = format!("{:x}", Sha256::digest(serde_json::to_vec(&item)?));
        writes.push(json!({
            "domain_id":domain,"record_type":kind,"operation":"create_record",
            "request_key":request_key,"occurred_at":retrieved_at,"source_identity":identity,
            "payload":{"entry":item,"provenance":{
                "source_id":source,"source_record_id":id,"source_version":version,
                "retrieved_at":retrieved_at
            }}
        }));
    }
    Ok(json!({"writes":writes}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn medication_source_identity_and_version_are_stable_across_fetches() -> Result<()> {
        let mut raw = json!({"header":{"resultCode":"00"},"body":{"items":[{
            "itemSeq":"fixture-17","itemName":"Fixture Label","entpName":"Fixture Maker","atpnQesitm":"Source label text"
        }]}});
        let at = "2026-11-26T00:00:00Z".parse::<DateTime<Utc>>()?;
        let writes = |raw: &Value, observed| {
            let entries = normalize(Provider::MfdsMedication, "fixture", raw, observed)?;
            record_writes("references", "product.label", entries)
        };
        let stored = writes(&raw, at)?;
        let fetched = writes(&raw, at + chrono::Duration::seconds(10))?;
        let first = &stored["writes"][0];
        let second = &fetched["writes"][0];
        assert_eq!(first["request_key"], second["request_key"]);
        assert_eq!(first["source_identity"]["source_record_id"], "fixture-17");
        assert_eq!(
            first["payload"]["provenance"]["source_version"],
            second["payload"]["provenance"]["source_version"]
        );
        assert_eq!(first["payload"]["entry"]["cautions"], "Source label text");
        raw["body"]["items"][0]["entpName"] = json!("Updated Maker");
        let revised = writes(&raw, at)?;
        assert_ne!(
            first["payload"]["provenance"]["source_version"],
            revised["writes"][0]["payload"]["provenance"]["source_version"]
        );
        raw["header"]["resultCode"] = json!("99");
        assert!(writes(&raw, at).is_err());
        Ok(())
    }
}
