//! Binding results cannot grant or revoke formal protocol qualification.
use std::time::Duration;

use serde::Serialize;
use serde_json::json;

use crate::binding_conformance::{binding_conformance_cases, compare_conformance};
use crate::budget::Budget;
use crate::campaign::CampaignPlan;
use crate::evidence::{Journal, Store};
use crate::harness::{
    ClusterHarness, ClusterHarnessConfig, HarnessExecution, HarnessProvider, WorkloadBackend,
};

#[derive(Debug, Serialize)]
pub struct BindingConformanceSummary {
    pub gate: &'static str,
    pub campaign_id: String,
    pub native_cases: usize,
    pub python_cases: usize,
    pub formal_protocol_qualification: bool,
}

pub fn execute_python_conformance(
    plan: &CampaignPlan,
    mut config: ClusterHarnessConfig,
    deadline: &Budget,
    execution: HarnessExecution,
) -> Result<BindingConformanceSummary, String> {
    plan.validate()?;
    if config.seed != plan.seed
        || usize::from(config.node_count) != plan.expected_initial_nodes.len()
    {
        return Err("binding fixture differs from planned seed or node count".to_owned());
    }
    let store = Store::new(&config.artifacts.join("binding-evidence"))?;
    let mut journal = Journal::open(&config.artifacts.join("binding-progress.jsonl"), &store)?;
    if !journal.records.is_empty() {
        return Err("binding progress already exists; use a fresh artifact directory".to_owned());
    }
    let remaining = deadline.remaining("reserve binding fixture cleanup")?;
    let reserve = Duration::from_secs(plan.resources.fixture_cleanup_budget_secs);
    if remaining <= reserve {
        return Err("binding deadline does not leave fixture cleanup reserve".to_owned());
    }
    let workload = deadline.child(remaining - reserve);
    let cleanup = deadline.child(remaining);
    if config.build_image {
        if !matches!(config.provider, HarnessProvider::LocalMock) {
            return Err("binding images must be prepared before remote execution".to_owned());
        }
        crate::resources::build_python_conformance_image(
            &config.workspace,
            config
                .image
                .as_deref()
                .ok_or("binding conformance requires an explicit image")?,
            &workload,
        )?;
        config.build_image = false;
    }
    let cases = binding_conformance_cases(config.node_count, config.seed);
    journal.append(json!({"kind":"binding_started", "campaign_id":plan.campaign_id, "formal_protocol_qualification":false}))?;
    let mut harness =
        ClusterHarness::start_with_budgets(config, workload, cleanup.clone(), execution)?;
    let result = (|| {
        harness.verify_workload_convergence()?;
        let mut native = Vec::with_capacity(cases.len());
        // Finish and persist every native reference before executing any binding.
        for case in &cases {
            let (scoped, observed) = harness.run_case_with_identity(case)?;
            harness.assert_healthy()?;
            journal.append(json!({
                "kind":"native_reference_passed", "case_id":case.id,
                "case":store.put(&scoped)?, "observation":store.put(&observed)?,
            }))?;
            native.push((scoped, observed));
        }
        journal.append(json!({"kind":"native_reference_completed", "cases":native.len(), "formal_protocol_qualification":false}))?;
        harness.set_workload_backend(WorkloadBackend::PythonConformance)?;
        for (case, (native_case, native_observed)) in cases.iter().zip(&native) {
            let (python_case, python_observed) = harness.run_case_with_identity(case)?;
            harness.assert_healthy()?;
            // Persist both sides even when comparison fails.
            journal.append(json!({
                "kind":"python_observed", "case_id":case.id,
                "case":store.put(&python_case)?, "observation":store.put(&python_observed)?,
            }))?;
            compare_conformance(native_case, native_observed, &python_case, &python_observed)?;
            journal.append(json!({"kind":"binding_case_passed", "case_id":case.id}))?;
        }
        Ok(BindingConformanceSummary {
            gate: "python_binding_conformance",
            campaign_id: plan.campaign_id.clone(),
            native_cases: native.len(),
            python_cases: cases.len(),
            formal_protocol_qualification: false,
        })
    })();
    let teardown = harness.teardown_with_budget(cleanup);
    let combined = match (result, teardown) {
        (Ok(summary), Ok(())) => Ok(summary),
        (Err(error), Ok(())) => Err(error),
        (Ok(_), Err(error)) => Err(format!("binding fixture cleanup failed: {error}")),
        (Err(error), Err(cleanup)) => Err(format!(
            "{error}; binding fixture cleanup failed: {cleanup}"
        )),
    };
    match &combined {
        Ok(summary) => journal.append(json!({"kind":"binding_completed", "summary":summary}))?,
        Err(error) => journal.append(
            json!({"kind":"binding_failed", "error":error, "formal_protocol_qualification":false}),
        )?,
    }
    combined
}
