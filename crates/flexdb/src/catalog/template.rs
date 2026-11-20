//! SQL template loading and variable substitution for FlexDB views.
//!
//! Supports {{variable}} syntax with nested config access via {{config.key}}.

use std::borrow::Cow;
use std::collections::HashMap;
use anyhow::{Result, Context};
use regex::Regex;

/// Load a SQL template from a file path.
pub async fn load_template(path: &str) -> Result<String> {
    let content = tokio::fs::read_to_string(path)
        .await
        .with_context(|| format!("Failed to read template file: {}", path))?;
    Ok(content)
}

/// Substitute {{variable}} placeholders with values from the variables map.
///
/// Supports simple variables like {{table_name}} and nested like {{config.gcs_base_path}}.
pub fn substitute_variables(template: &str, variables: &HashMap<String, String>) -> String {
    let re = Regex::new(r"\{\{([^}]+)\}\}").unwrap();

    re.replace_all(template, |caps: &regex::Captures| {
        let var_name = caps[1].trim();
        match variables.get(var_name) {
            Some(value) => Cow::Borrowed(value.as_str()),
            None => {
                tracing::warn!("Template variable '{}' not found, leaving unchanged", var_name);
                Cow::Owned(caps.get(0).unwrap().as_str().to_string())
            }
        }
    }).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_substitute_simple_variables() {
        let template = "SELECT * FROM {{table_name}}";
        let mut vars = HashMap::new();
        vars.insert("table_name".to_string(), "users".to_string());

        let result = substitute_variables(template, &vars);
        assert_eq!(result, "SELECT * FROM users");
    }

    #[test]
    fn test_substitute_multiple_variables() {
        let template = "SELECT {{column}} FROM {{table}} WHERE id = {{id}}";
        let mut vars = HashMap::new();
        vars.insert("column".to_string(), "name".to_string());
        vars.insert("table".to_string(), "users".to_string());
        vars.insert("id".to_string(), "42".to_string());

        let result = substitute_variables(template, &vars);
        assert_eq!(result, "SELECT name FROM users WHERE id = 42");
    }

    #[test]
    fn test_missing_variable_leaves_unchanged() {
        let template = "SELECT * FROM {{table_name}}";
        let vars = HashMap::new();

        let result = substitute_variables(template, &vars);
        assert_eq!(result, "SELECT * FROM {{table_name}}");
    }
}
