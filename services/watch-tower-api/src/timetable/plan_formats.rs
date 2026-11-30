use anyhow::{ensure, Context, Result};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DefinitionPolicy {
    schema: Value,
    #[serde(default)]
    text_byte_limits: BTreeMap<String, [usize; 2]>,
}

pub(super) fn normalize_definition(policy: Value, mut payload: Value) -> Result<Value> {
    let policy: DefinitionPolicy =
        serde_json::from_value(policy).context("invalid plan definition policy")?;
    let validator = jsonschema::options()
        .with_format("iana-time-zone", |name| {
            name.parse::<chrono_tz::Tz>().is_ok()
        })
        .should_validate_formats(true)
        .build(&policy.schema)
        .context("invalid plan definition schema")?;
    apply_defaults(&policy.schema, &mut payload)?;
    ensure!(
        validator.is_valid(&payload),
        "plan definition does not match its registered JSON Schema",
    );
    for (field, [min, max]) in policy.text_byte_limits {
        let value = payload[&field]
            .as_str()
            .context("plan definition needs a text field")?;
        ensure!(
            (min..=max).contains(&value.trim().len()),
            "{field} must contain {min} to {max} bytes after trimming",
        );
    }
    Ok(payload)
}

fn apply_defaults(schema: &Value, value: &mut Value) -> Result<()> {
    if let (Some(properties), Some(fields)) =
        (schema["properties"].as_object(), value.as_object_mut())
    {
        for (name, property) in properties {
            if let Some(default) = property.get("default") {
                fields.entry(name).or_insert_with(|| default.clone());
            }
            if property["x-omit-null"] == true && fields.get(name).is_some_and(Value::is_null) {
                fields.remove(name);
            }
            if let Some(field) = fields.get_mut(name) {
                apply_defaults(property, field)?;
            }
        }
    }
    if let (Some(items), Some(values)) = (schema.get("items"), value.as_array_mut()) {
        for item in values {
            apply_defaults(items, item)?;
        }
    }
    if schema["x-strict-integer"] == true && value.is_number() {
        ensure!(
            value.is_i64() || value.is_u64(),
            "plan definition requires an integer"
        );
    }
    Ok(())
}

pub(crate) fn payload_validator(schema: Option<&Value>) -> Result<Option<jsonschema::Validator>> {
    Ok(schema.map(jsonschema::validator_for).transpose()?)
}

pub(crate) fn validate_payload(
    validator: Option<&jsonschema::Validator>,
    payload: &Value,
) -> Result<()> {
    super::writes::check_payload(payload)?;
    if let Some(validator) = validator {
        ensure!(validator.is_valid(payload), "plan payload does not match its registered JSON Schema");
    }
    Ok(())
}
