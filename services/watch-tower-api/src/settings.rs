use std::{env, fs};

use anyhow::{ensure, Context, Result};

pub(crate) fn optional_secret(name: &str) -> Result<Option<String>> {
    let file_var = format!("{name}_FILE");
    let value = match env::var(name) {
        Ok(value) => Some(value),
        Err(env::VarError::NotPresent) => None,
        Err(error) => return Err(error).with_context(|| format!("reading {name}")),
    };
    if let Some(file) = env::var_os(&file_var) {
        ensure!(value.is_none(), "set only one of {name} and {file_var}");
        let value = fs::read_to_string(file).with_context(|| format!("reading {file_var}"))?;
        let value = value.trim_end_matches(['\r', '\n']);
        ensure!(!value.trim().is_empty(), "{file_var} contains no secret");
        return Ok(Some(value.to_owned()));
    }
    Ok(value.filter(|value| !value.trim().is_empty()))
}

pub(crate) fn secret(name: &str) -> Result<String> {
    optional_secret(name)?.with_context(|| format!("set {name} or {name}_FILE"))
}
