//! High-speed regex masking engine to structuralize parsed log messages
//! before dictionary encoding, drastically improving compression ratios.

use crate::config::MaskingRule;
use regex::Regex;
use std::borrow::Cow;

/// A pre-compiled masking rule using regular expressions.
struct CompiledRule {
    pattern: Regex,
    replace_with: String,
}

/// The masking engine that processes raw logs according to config.
pub struct MaskingEngine {
    rules: Vec<CompiledRule>,
}

impl std::fmt::Debug for MaskingEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaskingEngine").field("rules_count", &self.rules.len()).finish()
    }
}

impl MaskingEngine {
    /// Initialize the MaskingEngine, compiling regexes at startup.
    pub fn new(config: &crate::config::MaskingConfig) -> Self {
        let mut rules = Vec::new();
        
        if config.enable_core_dates {
            rules.push(MaskingRule {
                description: "ISO8601 / RFC3339 Dates and Timestamps".into(),
                pattern: r"\b\d{4}[-/]\d{2}[-/]\d{2}(?:[T\s]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?)?\b".into(),
                replace_with: "<DATE>".into(),
            });
            rules.push(MaskingRule {
                description: "Legacy Syslog Date Prefix".into(),
                pattern: r"\b(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)\s+(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+\d+\b".into(),
                replace_with: "<DATE>".into(),
            });
            rules.push(MaskingRule {
                description: "Standalone Time".into(),
                pattern: r"\b\d{2}:\d{2}:\d{2}(?:\.\d+)?\b".into(),
                replace_with: "<TIME>".into(),
            });
        }
        
        if config.enable_core_hosts {
            rules.push(MaskingRule {
                description: "Core Hostnames".into(),
                pattern: r"(?i)\b[a-z0-9.-]+\.example\.com\b".into(),
                replace_with: "<HOST>".into(),
            });
        }
        
        if config.enable_core_uuid {
            rules.push(MaskingRule {
                description: "UUID".into(),
                pattern: r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b".into(),
                replace_with: "<UUID>".into(),
            });
        }
        
        if config.enable_core_ip {
            rules.push(MaskingRule {
                description: "IPv4 Address".into(),
                pattern: r"\b(?:\d{1,3}\.){3}\d{1,3}\b".into(),
                replace_with: "<IP>".into(),
            });
        }
        
        if config.enable_core_mac {
            rules.push(MaskingRule {
                description: "MAC Address (colon)".into(),
                pattern: r"(?i)\b(?:[0-9a-f]{2}:){5}[0-9a-f]{2}\b".into(),
                replace_with: "<MAC>".into(),
            });
            rules.push(MaskingRule {
                description: "MAC Address (flat hex)".into(),
                pattern: r"(?i)\b[0-9a-f]{12}\b".into(),
                replace_with: "<MAC>".into(),
            });
        }

        if config.enable_core_pod_id {
            rules.push(MaskingRule {
                description: "K8s Pod Suffix".into(),
                pattern: r"\b[a-f0-9]{8,10}-[a-z0-9]{5}\b".into(),
                replace_with: "<POD_ID>".into(),
            });
        }

        if config.enable_core_interface {
            rules.push(MaskingRule {
                description: "Network Interface".into(),
                pattern: r"\b(?:GigabitEthernet|HundredGigE|TenGigE|FastEthernet|Eth|mgmt|port)\d+(?:/\d+)*\b".into(),
                replace_with: "<INTERFACE>".into(),
            });
        }

        if config.enable_core_id {
            rules.push(MaskingRule {
                description: "Alphanumeric Identifier".into(),
                pattern: r"\b[A-Za-z]+[-_]*\d+[-_A-Za-z0-9]*\b".into(),
                replace_with: "<ID>".into(),
            });
        }
        
        if config.enable_core_numbers {
            rules.push(MaskingRule {
                description: "Numbers".into(),
                pattern: r"\b\d+\b".into(),
                replace_with: "<NUM>".into(),
            });
        }
        
        rules.extend(config.custom_rules.clone());
        
        let compiled_rules: Vec<CompiledRule> = rules
            .iter()
            .filter_map(|r| {
                match Regex::new(&r.pattern) {
                    Ok(re) => Some(CompiledRule {
                        pattern: re,
                        replace_with: r.replace_with.clone(),
                    }),
                    Err(e) => {
                        tracing::error!("Failed to compile masking rule '{}': {}", r.description, e);
                        None
                    }
                }
            })
            .collect();
        let rules_len = compiled_rules.len();
        tracing::info!("MaskingEngine initialized with {} compiled rules", rules_len);
        
        Self { rules: compiled_rules }
    }

    /// Mask an incoming message string using the configured rules.
    /// Uses `Cow` to completely avoid allocations if the log line doesn't match any targets.
    #[inline]
    pub fn mask<'a>(&self, message: &'a str) -> (Cow<'a, str>, Vec<String>) {
        if self.rules.is_empty() {
            return (Cow::Borrowed(message), Vec::new());
        }

        let mut current = Cow::Borrowed(message);
        let mut args = Vec::new();
        
        for rule in &self.rules {
            if rule.pattern.is_match(current.as_ref()) {
                let mut local_args = Vec::new();
                let replaced = rule.pattern.replace_all(current.as_ref(), |caps: &regex::Captures| {
                    local_args.push(format!("{}:{}", rule.replace_with, &caps[0]));
                    rule.replace_with.clone()
                }).into_owned();
                
                args.extend(local_args);
                current = Cow::Owned(replaced);
            }
        }
        
        (current, args)
    }
}

/// Reconstruct a masked string using its extracted arguments.
///
/// Example: `reconstruct_masked_string("Request <NUM>", r#"["<NUM>:42"]"#)` -> `"Request 42"`
pub fn reconstruct_masked_string(masked: &str, mask_args_json: &str) -> String {
    if mask_args_json.is_empty() || mask_args_json == "[]" {
        return masked.to_string();
    }
    
    let args: Vec<String> = match serde_json::from_str(mask_args_json) {
        Ok(v) => v,
        Err(_) => return masked.to_string(), // fallback internally
    };
    
    let mut reconstructed = masked.to_string();
    for arg in args {
        if let Some((tag, val)) = arg.split_once(':') {
            reconstructed = reconstructed.replacen(tag, val, 1);
        }
    }
    reconstructed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MaskingRule;

    #[test]
    fn test_debug_masking() {
        let rules = vec![
            MaskingRule {
                description: "TS".into(),
                pattern: r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?".into(),
                replace_with: "<TIMESTAMP>".into(),
            },
            MaskingRule {
                description: "ID".into(),
                pattern: r"\b[A-Za-z]+[-_]*\d+[-_A-Za-z0-9]*\b".into(),
                replace_with: "<ID>".into(),
            },
            MaskingRule {
                description: "NUM".into(),
                pattern: r"\b\d+\b".into(),
                replace_with: "<NUM>".into(),
            }
        ];
        let config = crate::config::MaskingConfig {
            enable_core_numbers: false,
            enable_core_mac: false,
            enable_core_ip: false,
            enable_core_dates: false,
            enable_core_hosts: false,
            enable_core_uuid: false,
            enable_core_pod_id: false,
            enable_core_interface: false,
            enable_core_id: false,
            custom_rules: rules,
        };
        let engine = MaskingEngine::new(&config);
        let out = engine.mask("<130>1 2026-04-27T17:00:19+00:00 natgw01-site.zone01.prod a10logd - - -  [ACOS]<2> partition-id<11> <RES_SUB> LSN: UDP user-quota exceeded on pool POOL_A (35 times).");
        println!("MASKED: {}", out.0);
        assert_ne!(out.0, "<130>1 2026-04-27T17:00:19+00:00 natgw01-site.zone01.prod a10logd - - -  [ACOS]<2> partition-id<11> <RES_SUB> LSN: UDP user-quota exceeded on pool POOL_A (35 times).");
    }
    fn test_masking_engine() {
        let rules = vec![
            MaskingRule {
                description: "UUID".to_string(),
                pattern: r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b".to_string(),
                replace_with: "<UUID>".to_string(),
            },
            MaskingRule {
                description: "Numbers".to_string(),
                pattern: r"\b\d+\b".to_string(),
                replace_with: "<NUM>".to_string(),
            }
        ];

        let config = crate::config::MaskingConfig {
            enable_core_numbers: false,
            enable_core_mac: false,
            enable_core_ip: false,
            enable_core_dates: false,
            enable_core_hosts: false,
            enable_core_uuid: false,
            enable_core_pod_id: false,
            enable_core_interface: false,
            enable_core_id: false,
            custom_rules: rules,
        };
        let engine = MaskingEngine::new(&config);
        let (masked, args) = engine.mask("Request 1234 on pod c4e0c8b0-a3ff-4bd3-8b7c-0a6e60b73c4d took 42ms");
        
        assert_eq!(masked, "Request <NUM> on pod <UUID> took 42ms");
        assert_eq!(args.len(), 2);
        assert_eq!(args, vec!["<UUID>:c4e0c8b0-a3ff-4bd3-8b7c-0a6e60b73c4d", "<NUM>:1234"]);
        
        let unmasked = "Connecting to internal systems";
        let (masked_cow, no_args) = engine.mask(unmasked);
        assert!(matches!(masked_cow, Cow::Borrowed(_)));
        assert!(no_args.is_empty());

        let reconstructed = reconstruct_masked_string(&masked, &serde_json::to_string(&args).unwrap());
        assert_eq!(reconstructed, "Request 1234 on pod c4e0c8b0-a3ff-4bd3-8b7c-0a6e60b73c4d took 42ms");
    }
}
