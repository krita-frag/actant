//! Unit tests extracted from `src/common/config.rs`.
//! Compiled via `#[path]` attribute — retains `super::` access to private items.

use super::*;

#[test]
fn validate_accepts_empty_signing_key() {
    let config = ActantConfig {
        payload_signing_key: Vec::new(),
        ..Default::default()
    };
    assert!(
        config.validate().is_ok(),
        "empty signing key should disable signing"
    );
}

#[test]
fn validate_accepts_non_empty_signing_key() {
    let config = ActantConfig {
        payload_signing_key: b"shared-secret".to_vec(),
        ..Default::default()
    };
    assert!(config.validate().is_ok());
}

#[test]
fn failover_validate_accepts_default() {
    assert!(FailoverConfig::default().validate().is_ok());
}

#[test]
fn failover_validate_rejects_zero_heartbeat() {
    let cfg = FailoverConfig {
        heartbeat_interval_ms: 0,
        ..FailoverConfig::default()
    };
    let err = cfg.validate().unwrap_err();
    assert!(format!("{err}").contains("heartbeat_interval_ms"));
}

#[test]
fn failover_validate_rejects_failure_le_heartbeat() {
    let default = FailoverConfig::default();
    let cfg = FailoverConfig {
        failure_timeout_ms: default.heartbeat_interval_ms,
        ..default
    };
    let err = cfg.validate().unwrap_err();
    assert!(format!("{err}").contains("failure_timeout_ms"));
}

#[test]
fn failover_validate_rejects_lease_le_failure() {
    let default = FailoverConfig::default();
    let cfg = FailoverConfig {
        lease_duration_ms: default.failure_timeout_ms,
        ..default
    };
    let err = cfg.validate().unwrap_err();
    assert!(format!("{err}").contains("split-brain"));
}

#[test]
fn failover_validate_rejects_zero_check_interval() {
    let cfg = FailoverConfig {
        lease_expiry_check_interval_secs: 0,
        ..FailoverConfig::default()
    };
    let err = cfg.validate().unwrap_err();
    assert!(format!("{err}").contains("lease_expiry_check_interval_secs"));
}

#[test]
fn failover_validate_rejects_check_interval_over_half_lease() {
    // 默认 lease_duration_ms=16000，上限为 8000ms；9s 超出半租期约束。
    let cfg = FailoverConfig {
        lease_expiry_check_interval_secs: 9,
        ..FailoverConfig::default()
    };
    assert!(cfg.validate().is_err());
}

#[test]
fn failover_validate_accepts_check_interval_at_half_lease_boundary() {
    // 整除边界：lease=16000ms 时 8s * 1000 == 8000ms == lease / 2，恰好合法。
    let cfg = FailoverConfig {
        lease_expiry_check_interval_secs: 8,
        ..FailoverConfig::default()
    };
    assert!(cfg.validate().is_ok());
}

/// 回归测试：校验曾以 `secs * 1000 > lease_ms / 2` 实现，u64 溢出在 debug
/// 构建下 panic、release 构建下回绕后静默绕过校验。极大 sec 值必须被拒绝
/// 而非 panic 或放行。
#[test]
fn failover_validate_rejects_overflowing_check_interval() {
    let cfg = FailoverConfig {
        lease_expiry_check_interval_secs: u64::MAX,
        ..FailoverConfig::default()
    };
    assert!(cfg.validate().is_err());
}

fn assert_zero_rejected(mutate: impl FnOnce(&mut ActantConfig), field: &str) {
    let mut cfg = ActantConfig::default();
    mutate(&mut cfg);
    let err = cfg.validate().unwrap_err();
    assert!(
        format!("{err}").contains(field),
        "expected error mentioning {field}, got: {err}"
    );
}

/// 零值容量/间隔会在运行期触发 tokio channel/interval 的 panic，必须在
/// 启动期被 validate 拒绝。
///
/// `worker.max_concurrent_tasks = 0` 不在此列：它是 submit-only 节点的
/// 合法配置（见 Worker 派发闸）。
#[test]
fn validate_rejects_zero_capacities_and_intervals() {
    assert_zero_rejected(|c| c.actor.mailbox_capacity = 0, "actor.mailbox_capacity");
    assert_zero_rejected(
        |c| c.network.event_channel_capacity = 0,
        "network.event_channel_capacity",
    );
    assert_zero_rejected(
        |c| c.worker.pending_result_channel_capacity = 0,
        "worker.pending_result_channel_capacity",
    );
    assert_zero_rejected(
        |c| c.network.max_message_size = 0,
        "network.max_message_size",
    );
    assert_zero_rejected(
        |c| c.workflow.state_poll_interval_ms = 0,
        "workflow.state_poll_interval_ms",
    );
    assert_zero_rejected(
        |c| c.workflow.persist_flush_interval_ms = 0,
        "workflow.persist_flush_interval_ms",
    );
    assert_zero_rejected(
        |c| c.gossip.heads_broadcast_interval_ms = 0,
        "gossip.heads_broadcast_interval_ms",
    );
}

/// 执行池布局校验由 `WorkerConfig::validate_pools` 承担，
/// `ActantConfig::validate` 在启动前统一调用，不再只藏在 builder 里。
#[test]
fn validate_accepts_empty_pools_and_rejects_invalid_layout() {
    let with_pools = |pools: Vec<WorkerPoolSpec>| ActantConfig {
        worker: WorkerConfig {
            worker_pools: pools,
            ..WorkerConfig::default()
        },
        ..ActantConfig::default()
    };
    let spec = |name: &str, workers: usize| WorkerPoolSpec {
        name: name.to_string(),
        workers,
        worker_program: "python3".to_string(),
        worker_args: Vec::new(),
        worker_env: Default::default(),
    };

    // 空池合法：submit-only 或由 builder 合成 default 池。
    assert!(with_pools(Vec::new()).validate().is_ok());

    let long_name = "k".repeat(crate::common::placement::PLACEMENT_MAX_STR + 1);
    let invalid = [
        vec![spec("gpu0", 1)],                         // 缺 default
        vec![spec("default", 0)],                      // 零 worker
        vec![spec("default", 1), spec("default", 1)],  // 重复名
        vec![spec("default", 1), spec(" gpu0", 1)],    // 首尾空白
        vec![spec("default", 1), spec(&long_name, 1)], // 超长
    ];
    for pools in invalid {
        assert!(
            with_pools(pools).validate().is_err(),
            "invalid worker pool layout must be rejected by config.validate"
        );
    }
}

/// `default_task_timeout_ms = 0` 是合法配置：0 = 无硬超时，dispatcher 对
/// `timeout.is_zero()` 显式走 pending 永不到期分支。validate 曾错误地拒绝 0，
/// 把「无超时」变成无法表达的配置。
#[test]
fn validate_accepts_zero_default_task_timeout() {
    let cfg = ActantConfig {
        worker: WorkerConfig {
            default_task_timeout_ms: 0,
            ..WorkerConfig::default()
        },
        ..ActantConfig::default()
    };
    assert!(
        cfg.validate().is_ok(),
        "default_task_timeout_ms = 0 must mean 'no hard timeout', not a config error"
    );
}

/// 事件历史留存的默认值必须是非零上限：0 = 永不裁剪会让 journal（含终态
/// 结果字节）随每个工作流无限增长，长期运行的节点默认就该有界。
#[test]
fn event_log_retention_defaults_to_a_finite_cap() {
    let cfg = WorkflowConfig::default();
    assert_eq!(cfg.event_log_max_events_per_workflow, 10000);
    // 部分反序列化路径（serde default 函数）必须与 Default 同值：
    // 只有显式给出 0 才表示不裁剪。
    let partial: WorkflowConfig = serde_json::from_str("{}").unwrap();
    assert_eq!(partial.event_log_max_events_per_workflow, 10000);
}

// ─────────────────────────────────────────────────────────────────────────────
// 配置字段读取点门禁
//
// 判据：`ActantConfig` 序列化后出现的每个字段名，必须在生产代码里以
// `.字段名` 的形式被读取至少一次。只声明、`validate()` 通过、核心从不读取的
// 字段会让本用例变红——这类字段等于给用户一个永远不生效的开关。
// ─────────────────────────────────────────────────────────────────────────────

/// 豁免表：每条都必须写明「为什么它没有核心读取点却是有效的」。
///
/// 这张表不是挡箭牌。新增条目等于承认该字段当前无效或需要特殊论证；
/// 新出现的无效字段不在表内，照样让门禁变红。
const READER_EXEMPT: &[(&str, &str)] = &[(
    "require_payload_signing",
    // RuntimeBuilder::build 在装配前调用 validate，这里是唯一且真实的消费点。
    "只在 ActantConfig::validate 中读取；validate 由 builder 在 build 前强制调用",
)];

/// 递归收集配置的字段路径（如 `failover.lease_duration_ms`）。
fn collect_config_paths(value: &serde_json::Value, prefix: &str, out: &mut Vec<String>) {
    if let serde_json::Value::Object(map) = value {
        for (key, child) in map {
            let path = if prefix.is_empty() {
                key.clone()
            } else {
                format!("{prefix}.{key}")
            };
            collect_config_paths(child, &path, out);
            out.push(path);
        }
    }
}

fn collect_rs_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

/// 截断到测试模块声明之前：测试里读字段不算生产读取点。
///
/// 只认「`#[cfg(test)]` 紧跟 `mod` 或 `#[path]`」的形态。文件中间的
/// `#[cfg(test)] pub fn helper()` 属于生产代码，截断它会漏掉真实的读取点
/// （`network.rs:64` 的 `test_stub` 就曾让第 539 行的读取被误判为不存在）。
fn production_prefix(src: &str) -> &str {
    const MARKER: &str = "#[cfg(test)]";
    let mut from = 0;
    while let Some(offset) = src[from..].find(MARKER) {
        let hit = from + offset;
        let rest = src[hit + MARKER.len()..].trim_start();
        if rest.starts_with("mod ") || rest.starts_with("#[path") {
            return &src[..hit];
        }
        from = hit + MARKER.len();
    }
    src
}

/// 判断源码是否出现 `.字段名` 形式的读取。
///
/// 要求点号后紧跟字段名且其后不是标识符字符，避免 `.mode` 命中 `.model`。
fn reads_field(src: &str, field: &str) -> bool {
    let needle = format!(".{field}");
    let mut from = 0;
    while let Some(offset) = src[from..].find(&needle) {
        let hit = from + offset;
        let tail = &src[hit + needle.len()..];
        match tail.chars().next() {
            Some(c) if c.is_alphanumeric() || c == '_' => from = hit + needle.len(),
            _ => return true,
        }
    }
    false
}

#[test]
fn reads_field_requires_identifier_boundary() {
    assert!(reads_field("config.mode", "mode"));
    assert!(
        !reads_field("config.model", "mode"),
        "`.model` 不是 `.mode` 的读取"
    );
    assert!(
        !reads_field("let mode: u8 = 1;", "mode"),
        "结构体字面量赋值不是读取"
    );
    assert!(
        !reads_field("self.sync_mode", "mode"),
        "`.sync_mode` 不应算作 `.mode`"
    );
    assert!(reads_field("self.sync_mode", "sync_mode"));
}

#[test]
fn production_prefix_only_cuts_real_test_modules() {
    let src = "#[cfg(test)]\n\
               pub fn helper() {}\n\
               fn real() { c.listen_ip; }\n\
               #[cfg(test)]\n\
               mod tests;\n";
    let cut = production_prefix(src);
    assert!(
        cut.contains("real()"),
        "文件中间的 cfg(test) 辅助函数不得截断生产代码"
    );
    assert!(!cut.contains("mod tests"), "测试模块必须被截掉");

    let only_tests = "#[cfg(test)]\n#[path = \"x.rs\"]\nmod tests;\n";
    assert_eq!(production_prefix(only_tests).trim(), "");
}

#[test]
fn every_config_field_has_a_production_reader() {
    let value = serde_json::to_value(ActantConfig::default()).expect("配置应可序列化");
    let mut paths = Vec::new();
    collect_config_paths(&value, "", &mut paths);
    assert!(paths.len() > 30, "字段采集异常，仅 {} 条", paths.len());

    let mut fields: Vec<&str> = paths.iter().filter_map(|p| p.rsplit('.').next()).collect();
    fields.sort_unstable();
    fields.dedup();

    let workspace = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("定位 workspace 根");
    let mut files = Vec::new();
    for krate in ["actant-core", "actant-common"] {
        collect_rs_files(
            &workspace.join("crates").join(krate).join("src"),
            &mut files,
        );
    }
    assert!(
        files.len() > 20,
        "源码扫描范围异常，仅 {} 个文件（路径推导错了？）",
        files.len()
    );

    // 排除定义处：`config.rs` 里的结构体声明与 `Default` 实现都是赋值而非读取。
    let sources: Vec<String> = files
        .iter()
        .filter(|p| p.file_name().and_then(|n| n.to_str()) != Some("config.rs"))
        .map(|p| {
            let src = std::fs::read_to_string(p)
                .unwrap_or_else(|e| panic!("读取 {} 失败: {e}", p.display()));
            production_prefix(&src).to_owned()
        })
        .collect();

    let unread: Vec<&str> = fields
        .iter()
        .copied()
        .filter(|f| !READER_EXEMPT.iter().any(|(name, _)| name == f))
        .filter(|f| !sources.iter().any(|src| reads_field(src, f)))
        .collect();

    assert!(
        unread.is_empty(),
        "以下配置字段没有任何生产读取点（接线或删除，勿留空声明）：\n  {}",
        unread.join("\n  ")
    );
}
