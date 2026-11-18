//! Native ownership of the fixed formal campaign lifecycle.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::budget::Budget;
use crate::campaign::{CampaignPlan, ProviderMode, RecoveryCase};
use crate::evidence::{Journal, Store};
use crate::executor::CaseExecutor;
use crate::harness::{
    ClusterHarness, ClusterHarnessConfig, FixturePathSnapshot, HarnessExecution, HarnessProvider,
};
use crate::ir::BehaviorCase;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CampaignRunSummary {
    pub campaign_id: String,
    pub workload_backend: crate::harness::WorkloadBackend,
    pub completed_cases: usize,
    pub completed_recoveries: usize,
    pub destructive_transitions: usize,
    pub final_nodes: BTreeSet<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CampaignProviderConfig {
    LocalMock,
    StaticSsh {
        manifest: PathBuf,
        identity: PathBuf,
        bundle: PathBuf,
    },
    VastAiReal {
        ssh_identity: PathBuf,
        api_key_env: String,
        admission: PathBuf,
        bundle: Option<PathBuf>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CampaignLaunch {
    pub plan: PathBuf,
    pub provider: CampaignProviderConfig,
    pub image: Option<String>,
    #[serde(default = "default_true")]
    pub build_image: bool,
    #[serde(default = "default_case_deadline_secs")]
    pub case_deadline_secs: u64,
    #[serde(default)]
    pub selected_offer_ids: Vec<u64>,
    pub state_dir: Option<PathBuf>,
    #[serde(default)]
    pub reset_state: bool,
    #[serde(default)]
    pub adopt_only: bool,
    pub offer_search_id: Option<u64>,
    #[serde(default)]
    pub provision: bool,
    pub relay_url: Option<String>,
    pub run_id: Option<u64>,
}

impl CampaignLaunch {
    pub fn read(path: &Path) -> Result<Self, String> {
        let launch = serde_json::from_slice::<Self>(
            &fs::read(path)
                .map_err(|error| format!("read campaign launch {}: {error}", path.display()))?,
        )
        .map_err(|error| format!("decode campaign launch {}: {error}", path.display()))?;
        if launch.case_deadline_secs == 0 {
            return Err("campaign case deadline must be nonzero".to_owned());
        }
        Ok(launch)
    }

    pub fn plan_path(&self, launch_path: &Path) -> PathBuf {
        resolve_launch_path(launch_path, &self.plan)
    }

    pub fn harness_config(
        &self,
        launch_path: &Path,
        plan: &CampaignPlan,
        workspace: PathBuf,
        artifacts: PathBuf,
    ) -> Result<ClusterHarnessConfig, String> {
        let (provider, provider_mode) = match &self.provider {
            CampaignProviderConfig::LocalMock => (HarnessProvider::LocalMock, ProviderMode::Mock),
            CampaignProviderConfig::StaticSsh {
                manifest,
                identity,
                bundle,
            } => (
                HarnessProvider::StaticSsh {
                    manifest: resolve_launch_path(launch_path, manifest),
                    identity: resolve_launch_path(launch_path, identity),
                    bundle: resolve_launch_path(launch_path, bundle),
                },
                ProviderMode::Mock,
            ),
            CampaignProviderConfig::VastAiReal {
                ssh_identity,
                api_key_env,
                admission,
                bundle,
            } => (
                HarnessProvider::VastAiReal {
                    ssh_identity: resolve_launch_path(launch_path, ssh_identity),
                    api_key_env: api_key_env.clone(),
                    admission: resolve_launch_path(launch_path, admission),
                    bundle: bundle
                        .as_ref()
                        .map(|path| resolve_launch_path(launch_path, path)),
                },
                ProviderMode::Real,
            ),
        };
        if provider_mode != plan.provider {
            return Err("campaign launch provider differs from the planned provider".to_owned());
        }
        if self
            .image
            .as_ref()
            .is_some_and(|image| image != &plan.runtime_image)
        {
            return Err("campaign launch image differs from the planned runtime image".to_owned());
        }
        Ok(ClusterHarnessConfig {
            workspace,
            artifacts,
            node_count: u8::try_from(plan.expected_initial_nodes.len())
                .map_err(|_| "campaign node count exceeds u8".to_owned())?,
            seed: plan.seed,
            image: Some(plan.runtime_image.clone()),
            build_image: self.build_image,
            deadline: Duration::from_secs(self.case_deadline_secs),
            provider,
            selected_offer_ids: self.selected_offer_ids.clone(),
            state_dir: self
                .state_dir
                .as_ref()
                .map(|path| resolve_launch_path(launch_path, path)),
            reset_state: self.reset_state,
            adopt_only: self.adopt_only,
            offer_search_id: self.offer_search_id,
            provision: self.provision,
            relay_url: self.relay_url.clone(),
            run_id: self.run_id.unwrap_or(plan.seed),
        })
    }
}

fn default_true() -> bool {
    true
}

fn default_case_deadline_secs() -> u64 {
    crate::campaign::WORKLOAD_DEADLINE_SECS
}

fn resolve_launch_path(launch: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_owned()
    } else {
        launch.parent().unwrap_or_else(|| Path::new(".")).join(path)
    }
}

/// Execute the complete fixed campaign with one absolute workload owner and a
/// reserved cleanup tail. The caller owns the engine for the full call.
pub fn execute_campaign_plan(
    plan: &CampaignPlan,
    mut config: ClusterHarnessConfig,
    deadline: &Budget,
    execution: HarnessExecution,
) -> Result<CampaignRunSummary, String> {
    plan.validate()?;
    if config.seed != plan.seed {
        return Err(format!(
            "harness seed {} differs from campaign seed {}",
            config.seed, plan.seed
        ));
    }
    let expected_nodes = u8::try_from(plan.expected_initial_nodes.len())
        .map_err(|_| "campaign node count exceeds u8".to_owned())?;
    if config.node_count != expected_nodes {
        return Err(format!(
            "harness node count {} differs from campaign node count {expected_nodes}",
            config.node_count
        ));
    }
    let verify_deployment_fault = matches!(config.provider, HarnessProvider::LocalMock);

    let remaining = deadline.remaining("reserve formal campaign cleanup")?;
    let cleanup_reserve = Duration::from_secs(plan.resources.fixture_cleanup_budget_secs);
    if remaining <= cleanup_reserve {
        return Err(format!(
            "campaign deadline {remaining:?} does not leave cleanup reserve {cleanup_reserve:?}"
        ));
    }
    let workload = deadline.child(remaining - cleanup_reserve);
    let cleanup = deadline.child(remaining);
    let store = Store::new(&config.artifacts.join("evidence"))?;
    let mut journal = Journal::open(&config.artifacts.join("campaign-progress.jsonl"), &store)?;
    if !journal.records.is_empty() {
        return Err("campaign progress already exists; use a fresh artifact directory".to_owned());
    }
    journal.append(json!({
        "kind": "campaign_started",
        "gate": "rust_protocol_qualification",
        "campaign_id": plan.campaign_id,
        "seed": plan.seed,
        "expected_nodes": plan.expected_initial_nodes,
    }))?;

    config.deadline = config.deadline.min(remaining - cleanup_reserve);
    let mut harness = match ClusterHarness::start_with_budgets(
        config,
        workload.clone(),
        cleanup.clone(),
        execution,
    ) {
        Ok(harness) => harness,
        Err(error) => {
            journal.append(json!({"kind":"startup_failed", "error":error}))?;
            return Err(error);
        }
    };
    harness.set_execution_budget(workload);
    harness.set_cleanup_budget(cleanup.clone());

    let result = execute_campaign(&mut harness, plan, &mut journal, verify_deployment_fault);
    let teardown = harness.teardown_with_budget(cleanup);
    let combined = match (result, teardown) {
        (Ok(summary), Ok(())) => Ok(summary),
        (Err(error), Ok(())) => Err(error),
        (Ok(_), Err(cleanup)) => Err(format!("campaign cleanup failed: {cleanup}")),
        (Err(error), Err(cleanup)) => Err(format!("{error}; campaign cleanup failed: {cleanup}")),
    };
    match &combined {
        Ok(summary) => journal.append(json!({"kind":"campaign_completed", "summary":summary}))?,
        Err(error) => journal.append(json!({"kind":"campaign_failed", "error":error}))?,
    }
    combined
}

fn execute_campaign(
    harness: &mut ClusterHarness,
    plan: &CampaignPlan,
    journal: &mut Journal,
    verify_deployment_fault: bool,
) -> Result<CampaignRunSummary, String> {
    harness.verify_workload_convergence()?;
    journal.append(json!({"kind":"readiness_verified", "nodes":harness.node_ids()}))?;

    let mut completed_cases = 0;
    completed_cases += run_phase(harness, "regression", &plan.regressions, journal)?;
    completed_cases += run_phase(harness, "normal", &plan.normal, journal)?;

    let mut completed_recoveries = 0;
    for recovery in &plan.recovery {
        run_recovery(harness, recovery, journal)?;
        completed_recoveries += 1;
        completed_cases += 1;
    }

    if verify_deployment_fault {
        harness.verify_missing_resource_recovery()?;
        journal.append(json!({"kind":"deployment_fault_verified"}))?;
    }

    let first_removed = exact_removed_node(
        &plan.expected_initial_nodes,
        &plan.first_survivors,
        "first destructive transition",
    )?;
    harness.remove_node(first_removed)?;
    journal.append(json!({
        "kind":"destructive_transition_completed",
        "removed_node":first_removed,
        "survivors":harness.node_ids(),
    }))?;
    completed_cases += run_phase(harness, "four_node", &plan.four_node, journal)?;

    let second_removed = exact_removed_node(
        &plan.first_survivors,
        &plan.second_survivors,
        "second destructive transition",
    )?;
    harness.remove_node(second_removed)?;
    journal.append(json!({
        "kind":"destructive_transition_completed",
        "removed_node":second_removed,
        "survivors":harness.node_ids(),
    }))?;
    completed_cases += run_phase(harness, "three_node", &plan.three_node, journal)?;

    harness.assert_healthy()?;
    let final_nodes = harness.node_ids().iter().copied().collect::<BTreeSet<_>>();
    if final_nodes != plan.second_survivors {
        return Err(format!(
            "final live set {final_nodes:?} differs from planned survivors {:?}",
            plan.second_survivors
        ));
    }
    Ok(CampaignRunSummary {
        campaign_id: plan.campaign_id.clone(),
        workload_backend: crate::harness::WorkloadBackend::Native,
        completed_cases,
        completed_recoveries,
        destructive_transitions: 2,
        final_nodes,
    })
}

fn run_phase(
    harness: &mut ClusterHarness,
    phase: &str,
    cases: &[BehaviorCase],
    journal: &mut Journal,
) -> Result<usize, String> {
    for case in cases {
        journal.append(json!({"kind":"case_started", "phase":phase, "case_id":case.id}))?;
        let budget = harness.execution_budget().clone();
        let result = harness.execute(case, &budget);
        match result {
            Ok(_) => journal
                .append(json!({"kind":"case_completed", "phase":phase, "case_id":case.id}))?,
            Err(error) => {
                journal.append(json!({
                    "kind":"case_failed",
                    "phase":phase,
                    "case_id":case.id,
                    "attempt_id":error.attempt_id,
                    "failure_signature":error.signature,
                    "error":error.detail,
                }))?;
                return Err(format!("{phase} case {} failed: {error}", case.id));
            }
        }
    }
    Ok(cases.len())
}

fn run_recovery(
    harness: &mut ClusterHarness,
    recovery: &RecoveryCase,
    journal: &mut Journal,
) -> Result<(), String> {
    journal.append(json!({"kind":"recovery_started", "recovery_id":recovery.id}))?;
    let scoped = harness.prepare_recovery_attempt(recovery)?;
    let result = (|| {
        harness.run_case_retained(&scoped.pre_restart)?;
        let before =
            harness.retained_fixture_snapshot(&scoped.pre_restart, &scoped.persisted_entries)?;
        harness.verify_running_recovery()?;
        let after_restart = harness.snapshot_fixture_paths(
            &scoped.post_restart,
            &scoped.persisted_entries,
            Some(&scoped.post_restart),
        )?;
        require_same_snapshot(&before, &after_restart, "orchestrator restart")?;
        harness.run_case_retained_deferred(&scoped.post_restart)?;
        let after_workload =
            harness.retained_fixture_snapshot(&scoped.post_restart, &scoped.persisted_entries)?;
        require_same_snapshot(&before, &after_workload, "post-restart workload")?;
        harness.seal_retained_attempts()?;
        harness.cleanup_recovery_cases(&[&scoped.pre_restart, &scoped.post_restart])
    })();
    if let Err(error) = result {
        let pre_cleanup = harness.cleanup_case(&scoped.pre_restart);
        let post_cleanup = harness.cleanup_case(&scoped.post_restart);
        journal.append(json!({
            "kind":"recovery_failed",
            "recovery_id":recovery.id,
            "error":error,
            "pre_cleanup":pre_cleanup,
            "post_cleanup":post_cleanup,
        }))?;
        return Err(format!("recovery {} failed: {error}", recovery.id));
    }
    journal.append(json!({"kind":"recovery_completed", "recovery_id":recovery.id}))?;
    Ok(())
}

fn require_same_snapshot(
    expected: &FixturePathSnapshot,
    actual: &FixturePathSnapshot,
    boundary: &str,
) -> Result<(), String> {
    if expected == actual {
        Ok(())
    } else {
        Err(format!(
            "persisted fixture changed across {boundary}: expected={expected:?} actual={actual:?}"
        ))
    }
}

fn exact_removed_node(
    before: &BTreeSet<u64>,
    after: &BTreeSet<u64>,
    boundary: &str,
) -> Result<u64, String> {
    let removed = before.difference(after).copied().collect::<Vec<_>>();
    if removed.len() == 1 && after.is_subset(before) {
        Ok(removed[0])
    } else {
        Err(format!(
            "{boundary} must remove exactly one node: before={before:?} after={after:?}"
        ))
    }
}
