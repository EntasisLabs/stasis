use std::fs;

fn medousa_cli_source() -> Option<String> {
    let repo_root = env!("CARGO_MANIFEST_DIR");
    let cli_path = format!("{repo_root}/medousa/src/bin/medousa_cli.rs");
    fs::read_to_string(cli_path).ok()
}

fn collect_rs_files(root: &str) -> Vec<String> {
    fn walk(path: &std::path::Path, out: &mut Vec<String>) {
        let Ok(entries) = fs::read_dir(path) else {
            return;
        };

        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
                continue;
            }
            if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
                out.push(path.to_string_lossy().to_string());
            }
        }
    }

    let mut files = Vec::new();
    walk(std::path::Path::new(root), &mut files);
    files
}

#[test]
fn domain_source_avoids_surreal_dependencies() {
    let repo_root = env!("CARGO_MANIFEST_DIR");
    let domain_src = format!("{repo_root}/src/domain");
    let files = collect_rs_files(&domain_src);

    let mut violations = Vec::new();
    for file in files {
        let Ok(source) = fs::read_to_string(&file) else {
            continue;
        };

        for (idx, line) in source.lines().enumerate() {
            let line_no = idx + 1;
            let is_violation = line.contains("use surrealdb::")
                || line.contains("use surrealdb_types::")
                || line.contains("surrealdb::")
                || line.contains("surrealdb_types::");

            if is_violation {
                violations.push(format!("{file}:{line_no}: {line}"));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "Domain must remain persistence-agnostic and avoid Surreal dependencies. Violations:\n{}",
        violations.join("\n")
    );
}

#[test]
fn application_runtime_source_avoids_infrastructure_imports_except_allowed_files() {
    let repo_root = env!("CARGO_MANIFEST_DIR");
    let files = [
        format!("{repo_root}/src/application/runtime/stasis_runtime_builder.rs"),
        format!("{repo_root}/src/application/runtime/runtime_factory.rs"),
    ];
    let mut violations = Vec::new();

    for file in files {
        let Ok(source) = fs::read_to_string(&file) else {
            continue;
        };

        let mut in_cfg_test_tail = false;
        for (idx, line) in source.lines().enumerate() {
            let line_no = idx + 1;
            if line.contains("#[cfg(test)]") {
                in_cfg_test_tail = true;
            }
            if in_cfg_test_tail {
                continue;
            }
            // Only the exact target-neutral monotonic timer is an intrinsic.
            if line.contains("use crate::infrastructure::")
                && line.trim() != "use crate::infrastructure::runtime::portable_time::Instant;"
            {
                violations.push(format!("{file}:{line_no}: {line}"));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "Application runtime layer must avoid direct infrastructure imports outside allowed files. Violations:\n{}",
        violations.join("\n")
    );
}

#[test]
fn application_source_avoids_infrastructure_imports_outside_composition_and_runtime_cores() {
    let repo_root = env!("CARGO_MANIFEST_DIR");
    let application_src = format!("{repo_root}/src/application");
    let files = collect_rs_files(&application_src);

    let allowed_suffixes = [
        "src/application/composition/runtime_composition.rs",
        "src/application/runtime/in_memory_runtime.rs",
        "src/application/runtime/surreal_runtime.rs",
        "src/application/runtime/sqlite_runtime.rs",
        "src/application/runtime/store_runtime.rs",
        "src/application/runtime/runtime_factory.rs",
    ];
    let mut violations = Vec::new();

    for file in files {
        if allowed_suffixes.iter().any(|suffix| file.ends_with(suffix)) {
            continue;
        }

        let Ok(source) = fs::read_to_string(&file) else {
            continue;
        };

        let mut in_cfg_test_tail = false;
        for (idx, line) in source.lines().enumerate() {
            let line_no = idx + 1;
            if line.contains("#[cfg(test)]") {
                in_cfg_test_tail = true;
            }
            if in_cfg_test_tail {
                continue;
            }

            // Only the exact target-neutral monotonic timer is an intrinsic.
            if line.contains("use crate::infrastructure::")
                && line.trim() != "use crate::infrastructure::runtime::portable_time::Instant;"
            {
                violations.push(format!("{file}:{line_no}: {line}"));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "Application source must avoid direct infrastructure imports outside composition/runtime core allowlist. Violations:\n{}",
        violations.join("\n")
    );
}

#[test]
fn medousa_cli_uses_stasis_runtime_workflow_paths() {
    let Some(cli_source) = medousa_cli_source() else {
        return;
    };

    assert!(
        cli_source.contains("RuntimeWorkflowJobBuilder::for_agent_session"),
        "ask flow must use RuntimeWorkflowJobBuilder::for_agent_session"
    );
    assert!(
        cli_source.contains("RuntimeWorkflowJobBuilder::for_prompt"),
        "llm flow must use RuntimeWorkflowJobBuilder::for_prompt"
    );
}

#[test]
fn medousa_cli_does_not_use_direct_llm_adapter_construction() {
    let Some(cli_source) = medousa_cli_source() else {
        return;
    };

    assert!(
        !cli_source.contains("GenaiChatClient"),
        "medousa cli should not construct GenaiChatClient directly"
    );
    assert!(
        !cli_source.contains("PromptExecutionPipeline::new"),
        "medousa cli should not instantiate prompt pipeline directly"
    );
}

#[test]
fn medousa_source_avoids_internal_stasis_layer_imports() {
    let repo_root = env!("CARGO_MANIFEST_DIR");
    let medousa_src = format!("{repo_root}/medousa/src");
    let files = collect_rs_files(&medousa_src);

    let mut violations = Vec::new();
    for file in files {
        let Ok(source) = fs::read_to_string(&file) else {
            continue;
        };
        for (idx, line) in source.lines().enumerate() {
            let line_no = idx + 1;
            let is_violation = line.contains("use stasis::application::")
                || line.contains("use stasis::infrastructure::")
                || line.contains("use stasis::ports::")
                || line.contains("use stasis::domain::")
                || line.contains("stasis::application::")
                || line.contains("stasis::infrastructure::")
                || line.contains("stasis::ports::")
                || line.contains("stasis::domain::");
            if is_violation {
                violations.push(format!("{file}:{line_no}: {line}"));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "Medousa must use prelude/sdk surfaces only. Violations:\n{}",
        violations.join("\n")
    );
}

#[test]
fn pr_template_references_the_rfc_and_the_published_package() {
    let repo_root = env!("CARGO_MANIFEST_DIR");
    let template_path = format!("{repo_root}/.github/pull_request_template.md");
    let content = fs::read_to_string(template_path).expect("pull request template should exist");

    assert!(
        content.contains("stasis-framework-rfc.md"),
        "PR template must reference the architecture RFC"
    );
    assert!(
        !content.contains("stasis-framework-implementation-plan.md"),
        "that implementation plan is not in the repository"
    );
    assert!(
        content.contains("cargo test -p stasis-rs"),
        "the library package name is stasis-rs"
    );
}

#[test]
fn runtime_builder_registers_orchestration_pattern_handlers_by_default() {
    let builder_source = include_str!("../src/application/runtime/stasis_runtime_builder.rs");

    assert!(
        builder_source.contains("include_orchestration_pattern_handlers: cfg!(feature = \"ai\")"),
        "orchestration handlers register by default only with the ai feature"
    );
    assert!(
        builder_source.contains("self.include_orchestration_pattern_handlers = true"),
        "with_ai must turn orchestration handlers on"
    );
    assert!(
        builder_source.contains("without_orchestration_pattern_handlers"),
        "runtime builder must expose explicit orchestration handler disable toggle"
    );
    assert!(
        builder_source.contains("ConcurrentPatternJobHandler::new_with_thread_store_and_memory"),
        "runtime builder must register concurrent orchestration handler with memory wiring"
    );
    assert!(
        builder_source.contains("SequentialPatternJobHandler::new_with_thread_store"),
        "runtime builder must register sequential orchestration handler"
    );
    assert!(
        builder_source.contains("HandoffPatternJobHandler::new_with_thread_store"),
        "runtime builder must register handoff orchestration handler"
    );
    assert!(
        builder_source.contains("OrchestratorPatternJobHandler::new_with_thread_store"),
        "runtime builder must register orchestrator orchestration handler"
    );
}

#[test]
fn orchestration_handlers_use_thread_store_port_not_infrastructure_impls() {
    let sequential = include_str!("../src/application/runtime/sequential_pattern_job_handler.rs");
    let concurrent = include_str!("../src/application/runtime/concurrent_pattern_job_handler.rs");
    let handoff = include_str!("../src/application/runtime/handoff_pattern_job_handler.rs");
    let orchestrator =
        include_str!("../src/application/runtime/orchestrator_pattern_job_handler.rs");

    for (name, source) in [
        ("sequential", sequential),
        ("concurrent", concurrent),
        ("handoff", handoff),
        ("orchestrator", orchestrator),
    ] {
        assert!(
            source.contains("ports::outbound::runtime::thread_store::ThreadStore"),
            "{name} handler must depend on ThreadStore port"
        );
        assert!(
            !source.contains("infrastructure::runtime::in_memory_thread_store"),
            "{name} handler must not depend on in-memory thread store implementation directly"
        );
        assert!(
            !source.contains("infrastructure::runtime::surreal_thread_store"),
            "{name} handler must not depend on Surreal thread store implementation directly"
        );
    }
}

#[test]
fn orchestration_handlers_include_standard_diagnostics_contract_fields() {
    let sequential = include_str!("../src/application/runtime/sequential_pattern_job_handler.rs");
    let concurrent = include_str!("../src/application/runtime/concurrent_pattern_job_handler.rs");
    let handoff = include_str!("../src/application/runtime/handoff_pattern_job_handler.rs");
    let orchestrator =
        include_str!("../src/application/runtime/orchestrator_pattern_job_handler.rs");

    for (name, source) in [
        ("sequential", sequential),
        ("concurrent", concurrent),
        ("handoff", handoff),
        ("orchestrator", orchestrator),
    ] {
        assert!(
            source.contains("\"status\": \"success\""),
            "{name} handler must emit success diagnostics status"
        );
        assert!(
            source.contains("\"status\": \"failure\""),
            "{name} handler must emit failure diagnostics status"
        );
        assert!(
            source.contains("\"pattern\":"),
            "{name} handler must emit diagnostics pattern"
        );
        assert!(
            source.contains("\"thread_id\":"),
            "{name} handler must emit diagnostics thread_id on success"
        );
        assert!(
            source.contains("\"termination_reason\":"),
            "{name} handler must emit diagnostics termination_reason on success"
        );
        assert!(
            source.contains("\"guardrail_code\": \"POLICY_VIOLATION\""),
            "{name} handler must emit policy violation guardrail code"
        );
        assert!(
            source.contains("\"policy_reason\":"),
            "{name} handler must emit policy violation reason"
        );
    }
}

#[test]
fn default_chat_middlewares_depend_on_ports_not_runtime_infrastructure() {
    let middleware_source = include_str!("../src/application/runtime/default_chat_middlewares.rs");

    assert!(
        middleware_source.contains("ports::outbound::ai_chat_client::AiChatClient"),
        "chat middleware must depend on AiChatClient port"
    );
    assert!(
        middleware_source.contains("ports::outbound::runtime::runtime_metrics::RuntimeMetrics"),
        "chat middleware must depend on RuntimeMetrics port"
    );
    assert!(
        !middleware_source.contains("infrastructure::runtime::"),
        "chat middleware must not import runtime infrastructure implementations directly"
    );
}

#[test]
fn agent_platform_modules_avoid_vendor_product_names() {
    let repo_root = env!("CARGO_MANIFEST_DIR");
    let roots = [
        format!("{repo_root}/src/domain/agent"),
        format!("{repo_root}/src/ports/outbound/agent"),
        format!("{repo_root}/stasisd/src"),
    ];
    let banned = [
        "Cursor",
        "Codex",
        "Claude Code",
        "OpenClaw",
        "Hermes",
        "claude code",
        "openclaw",
    ];

    let mut violations = Vec::new();
    for root in roots {
        for file in collect_rs_files(&root) {
            let Ok(source) = fs::read_to_string(&file) else {
                continue;
            };
            for (idx, line) in source.lines().enumerate() {
                let line_no = idx + 1;
                for needle in banned {
                    if line.contains(needle) {
                        violations.push(format!("{file}:{line_no}: contains `{needle}`: {line}"));
                    }
                }
            }
        }
    }

    assert!(
        violations.is_empty(),
        "Agent platform modules must stay vendor-neutral. Violations:\n{}",
        violations.join("\n")
    );
}

#[test]
fn thread_record_symbol_is_fully_removed() {
    let repo_root = env!("CARGO_MANIFEST_DIR");
    let files = collect_rs_files(&format!("{repo_root}/src"));

    let contains_thread_record_symbol = |line: &str| {
        line.match_indices("ThreadRecord").any(|(start, _)| {
            let end = start + "ThreadRecord".len();
            let before_ok = start == 0
                || !line
                    .chars()
                    .nth(start.saturating_sub(1))
                    .map(|c| c.is_ascii_alphanumeric() || c == '_')
                    .unwrap_or(false);
            let after_ok = end >= line.len()
                || !line
                    .chars()
                    .nth(end)
                    .map(|c| c.is_ascii_alphanumeric() || c == '_')
                    .unwrap_or(false);
            before_ok && after_ok
        })
    };

    let mut violations = Vec::new();
    for file in files {
        let Ok(source) = fs::read_to_string(&file) else {
            continue;
        };

        for (idx, line) in source.lines().enumerate() {
            let line_no = idx + 1;
            if !contains_thread_record_symbol(line) {
                continue;
            }

            violations.push(format!("{file}:{line_no}: {line}"));
        }
    }

    assert!(
        violations.is_empty(),
        "ThreadRecord symbol must be fully removed. Violations:\n{}",
        violations.join("\n")
    );
}

#[test]
fn provider_stream_contract_must_not_use_unbounded_sender() {
    let repo_root = env!("CARGO_MANIFEST_DIR");
    let files = collect_rs_files(&format!("{repo_root}/src"));
    let mut violations = Vec::new();

    for file in files {
        let Ok(source) = fs::read_to_string(&file) else {
            continue;
        };
        for (idx, line) in source.lines().enumerate() {
            if line.contains("UnboundedSender<StreamDelta>")
                || (line.contains("UnboundedSender") && line.contains("StreamDelta"))
            {
                violations.push(format!("{}:{}: {line}", file, idx + 1));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "Provider streaming must use bounded mpsc::Sender<StreamDelta>, not UnboundedSender. Violations:\n{}",
        violations.join("\n")
    );
}
