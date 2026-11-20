//! Container log reader for Kubernetes environments.
//!
//! Reads log files from `/var/log/containers/` which follow the K8s
//! CRI log format. Each file is named:
//!   `{pod_name}_{namespace}_{container_name}-{container_id}.log`
//!
//! Each line is either:
//! - Docker JSON: `{"log":"...\n","stream":"stdout","time":"2026-04-03T10:15:22.483Z"}`
//! - CRI format: `2026-04-03T10:15:22.483Z stdout F <log message>`

pub mod k8s;

pub use k8s::{ContainerLogLine, ContainerMeta, parse_container_log_line, parse_container_filename};
