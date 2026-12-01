//! CEL evaluation and declarative state transitions shared by runtime and built-in rules.

use anyhow::{ensure, Context, Result};
use cel::{
    common::ast::operators, parser::PrattParser, Env, ExecutionError, IdedExpr, RuntimeOptions,
};
pub use cel::{Context as EvaluationContext, Value as CelValue};
use serde::Deserialize;
use serde_json::Value;

pub fn is_evaluation_limit(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<ExecutionError>(),
        Some(ExecutionError::Interrupted | ExecutionError::IterationBudgetExceeded { .. })
    )
}
use std::{
    collections::HashMap,
    sync::{Arc, LazyLock},
};

static ENV: LazyLock<Arc<Env>> = LazyLock::new(|| {
    let mut env = Env::stdlib();
    env.set_options(RuntimeOptions::default().with_max_iterations(1_000));
    Arc::new(env)
});

const STATE_VARIABLES: &[&str] = &["data", "state", "input"];

pub struct Expression(IdedExpr);

impl Expression {
    pub fn compile(expression: &str) -> Result<Self> {
        Self::compile_for(expression, STATE_VARIABLES)
    }

    fn compile_for(expression: &str, variables: &[&str]) -> Result<Self> {
        ensure!(
            !expression.trim().is_empty() && expression.len() <= 2048,
            "CEL expression must be 1 to 2048 bytes"
        );
        let program = PrattParser::new()
            .max_recursion_depth(32)
            .max_expression_node_count(128)
            .parse(expression)
            .context("invalid CEL syntax")?;
        let references = program.references();
        for name in references.variables() {
            ensure!(
                variables.contains(&name) || ENV.types().find_type(name).is_some(),
                "unknown CEL variable: {name}"
            );
        }
        for name in references.functions() {
            ensure!(
                ENV.function(name).is_some()
                    || matches!(
                        name,
                        operators::CONDITIONAL
                            | operators::LOGICAL_AND
                            | operators::LOGICAL_OR
                            | operators::LOGICAL_NOT
                            | operators::SUBSTRACT
                            | operators::ADD
                            | operators::MULTIPLY
                            | operators::DIVIDE
                            | operators::MODULO
                            | operators::EQUALS
                            | operators::NOT_EQUALS
                            | operators::GREATER_EQUALS
                            | operators::LESS_EQUALS
                            | operators::GREATER
                            | operators::LESS
                            | operators::NEGATE
                            | operators::INDEX
                            | operators::OPT_INDEX
                            | operators::OPT_SELECT
                            | operators::NOT_STRICTLY_FALSE
                            | operators::IN
                    ),
                "unknown CEL function: {name}"
            );
        }
        Ok(Self(program))
    }

    pub fn guard(expression: &str) -> Result<Self> {
        Self::guard_for(expression, STATE_VARIABLES)
    }

    pub fn data_filter(expression: &str) -> Result<Self> {
        Self::guard_for(expression, &["data"])
    }

    pub fn data_value(expression: &str) -> Result<Self> {
        Self::compile_for(expression, &["data"])
    }

    fn guard_for(expression: &str, variables: &[&str]) -> Result<Self> {
        let guard = Self::compile_for(expression, variables)?;
        let references = guard.0.references();
        if !variables.iter().any(|name| references.has_variable(name)) {
            ensure!(
                matches!(
                    CelValue::resolve(&guard.0, &cel::Context::with_env(ENV.clone())),
                    Ok(CelValue::Bool(_))
                ),
                "CEL guard must return boolean"
            );
        }
        Ok(guard)
    }

    pub fn references_state(&self) -> bool {
        self.0.references().has_variable("state")
    }

    pub fn evaluate(&self, context: &cel::Context) -> Result<Option<CelValue>> {
        match CelValue::resolve(&self.0, context) {
            Ok(value) => Ok(Some(value)),
            Err(
                error @ (ExecutionError::Interrupted
                | ExecutionError::IterationBudgetExceeded { .. }),
            ) => Err(error).context("CEL expression exceeded its resource limit"),
            Err(_) => Ok(None),
        }
    }
}

pub fn expression_context(
    data: &Value,
    state: &Value,
    input: &Value,
) -> Option<cel::Context<'static, 'static>> {
    let mut context = cel::Context::with_env(ENV.clone());
    context.add_variable_from_value("data", to_cel(data)?);
    context.add_variable_from_value("state", to_cel(state)?);
    context.add_variable_from_value("input", to_cel(input)?);
    Some(context)
}

pub fn state_json(value: &CelValue, depth: usize, budget: &mut usize) -> Option<Value> {
    json_value(value, 32_usize.checked_sub(depth)?, budget)
}

fn json_value(value: &CelValue, remaining_depth: usize, budget: &mut usize) -> Option<Value> {
    use cel::objects::Key;
    *budget = budget.checked_sub(16)?;
    Some(match value {
        CelValue::Null => Value::Null,
        CelValue::Bool(value) => Value::Bool(*value),
        CelValue::Int(value) => Value::from(*value),
        CelValue::UInt(value) => Value::from(*value),
        CelValue::Float(value) => Value::Number(serde_json::Number::from_f64(*value)?),
        CelValue::String(value) => {
            *budget = budget.checked_sub(value.len())?;
            Value::String(value.to_string())
        }
        CelValue::List(values) => Value::Array(
            values
                .iter()
                .map(|item| json_value(item, remaining_depth.checked_sub(1)?, budget))
                .collect::<Option<_>>()?,
        ),
        CelValue::Map(map) => Value::Object(
            map.map
                .iter()
                .map(|(key, value)| {
                    let Key::String(key) = key else { return None };
                    *budget = budget.checked_sub(key.len())?;
                    Some((
                        key.to_string(),
                        json_value(value, remaining_depth.checked_sub(1)?, budget)?,
                    ))
                })
                .collect::<Option<_>>()?,
        ),
        _ => return None,
    })
}

pub fn to_cel(value: &Value) -> Option<CelValue> {
    Some(match value {
        Value::Null => CelValue::Null,
        Value::Bool(value) => CelValue::Bool(*value),
        Value::Number(value) => {
            if let Some(v) = value.as_i64() {
                CelValue::Int(v)
            } else if let Some(v) = value.as_u64() {
                CelValue::UInt(v)
            } else {
                CelValue::Float(value.as_f64()?)
            }
        }
        Value::String(value) => value.clone().into(),
        Value::Array(values) => values
            .iter()
            .map(to_cel)
            .collect::<Option<Vec<_>>>()?
            .into(),
        Value::Object(values) => values
            .iter()
            .map(|(key, value)| Some((key.clone(), to_cel(value)?)))
            .collect::<Option<HashMap<_, _>>>()?
            .into(),
    })
}

/// System registrations are loaded at startup or first use. Each step changes
/// one entry or evaluates the same rule independently over a collection.
pub struct ProjectionRules(HashMap<String, Vec<ProjectionStep>>);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StepDefinition {
    at: Vec<String>,
    #[serde(default)]
    reads: HashMap<String, Vec<String>>,
    #[serde(default)]
    each: bool,
    #[serde(default)]
    merge: bool,
    when_cel: String,
    to_state_cel: String,
}

struct ProjectionStep {
    definition: StepDefinition,
    guard: Expression,
    destination: Expression,
}

impl ProjectionRules {
    pub fn register(json: &str) -> Result<Self> {
        let definitions: HashMap<String, Vec<StepDefinition>> = serde_json::from_str(json)?;
        let rules = definitions
            .into_iter()
            .map(|(kind, definitions)| {
                let steps = definitions
                    .into_iter()
                    .map(|definition| {
                        ensure!(
                            !definition.at.is_empty(),
                            "projection target must contain a key"
                        );
                        let guard = Expression::guard(&definition.when_cel)?;
                        let destination = Expression::compile(&definition.to_state_cel)?;
                        Ok(ProjectionStep {
                            definition,
                            guard,
                            destination,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok((kind, steps))
            })
            .collect::<Result<_>>()?;
        Ok(Self(rules))
    }

    pub fn apply(&self, kind: &str, state: &mut Value, data: &Value) -> Result<()> {
        for step in self
            .0
            .get(kind)
            .with_context(|| format!("unregistered projection input: {kind}"))?
        {
            step.apply(state, data).with_context(|| {
                format!("applying {kind} projection to {:?}", step.definition.at)
            })?;
        }
        Ok(())
    }
}

impl ProjectionStep {
    fn apply(&self, state: &mut Value, data: &Value) -> Result<()> {
        let read = |path: &[String]| -> Result<Value> {
            let mut value = &*state;
            for key in path {
                value = &value[projection_key(key, data)?];
            }
            Ok(value.clone())
        };
        let reads = self
            .definition
            .reads
            .iter()
            .map(|(name, path)| Ok((name.clone(), read(path)?)))
            .collect::<Result<serde_json::Map<_, _>>>()?;
        let input = Value::Object(reads);
        let mut context =
            expression_context(data, &Value::Null, &input).context("invalid projection context")?;
        let keys = self
            .definition
            .at
            .iter()
            .map(|key| projection_key(key, data))
            .collect::<Result<Vec<_>>>()?;
        let (last, parents) = keys.split_last().context("missing projection key")?;
        let next = if self.definition.each {
            None
        } else {
            let current = keys.iter().fold(&*state, |object, key| &object[*key]);
            let Some(next) = self.calculate(current, &mut context)? else {
                return Ok(());
            };
            Some(next)
        };
        let mut section = state;
        for key in parents {
            section = section
                .as_object_mut()
                .context("projection parent must be an object")?
                .entry(*key)
                .or_insert_with(|| Value::Object(Default::default()));
        }
        let object = section
            .as_object_mut()
            .context("projection target parent must be an object")?;
        if self.definition.each {
            let entries = object
                .entry(*last)
                .or_insert_with(|| Value::Object(Default::default()));
            for entry in entries
                .as_object_mut()
                .context("projection collection must be an object")?
                .values_mut()
            {
                if let Some(next) = self.calculate(entry, &mut context)? {
                    *entry = next;
                }
            }
        } else if let Some(next) = next {
            object.insert((*last).to_owned(), next);
        }
        Ok(())
    }

    fn calculate(
        &self,
        state: &Value,
        context: &mut EvaluationContext<'static, 'static>,
    ) -> Result<Option<Value>> {
        context
            .add_variable_from_value("state", to_cel(state).context("invalid projection entry")?);
        let matched = self.guard.evaluate(context)?;
        ensure!(
            matches!(matched, Some(CelValue::Bool(_))),
            "projection guard did not return a boolean"
        );
        if matched == Some(CelValue::Bool(false)) {
            return Ok(None);
        }
        let result = self
            .destination
            .evaluate(context)?
            .context("projection expression failed")?;
        // Server-owned rules preserve existing journal facts. The smaller MCP
        // expression output limit applies only to externally registered rules.
        let mut budget = usize::MAX;
        let next = json_value(&result, 128, &mut budget).context("invalid projection state")?;
        if self.definition.merge {
            let mut merged = state
                .as_object()
                .cloned()
                .context("merge target must be an object")?;
            merged.extend(
                next.as_object()
                    .context("merge result must be an object")?
                    .clone(),
            );
            return Ok(Some(Value::Object(merged)));
        }
        Ok(Some(next))
    }
}

fn projection_key<'a>(key: &'a str, data: &'a Value) -> Result<&'a str> {
    if let Some(field) = key.strip_prefix('$') {
        return data[field]
            .as_str()
            .with_context(|| format!("missing projection key {field}"));
    }
    Ok(key)
}
