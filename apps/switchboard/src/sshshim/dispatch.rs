//! Entry point when the executable is invoked as `ssh`, `scp`, or `sftp`.
//! Integration-owned once lanes start.
//!
//! Planning is pure; the composition root executes the returned plan so the
//! binary entrypoint remains the only task-capability minting site.

use std::ffi::OsString;

use anyhow::Result;

use super::bridge::Offer;
use super::features::FeatureSet;
use super::plan::{self, BridgeStatus, PreflightTargets, Probes, RealProbes};
use super::{Plan, PlanError, Role, Target};

pub enum Dispatch {
    Exit(i32),
    Execute(Box<Plan>),
}

/// Build the plan with both peer values the composition root prefetched.
/// `features` is `None` when the native tier needs no capability query; it is
/// also `None` for the sync path, which makes a v2-needing plan fall back
/// instead of silently dropping options.
pub fn prepare_with_features(
    role: Role,
    argv: Vec<OsString>,
    bridge: &Result<Offer, BridgeStatus>,
    features: Option<FeatureSet>,
) -> Result<Dispatch> {
    let probes = PrefetchedProbes { bridge, features };
    let plan = match plan::build_with(role, argv, &probes) {
        Ok(plan) => plan,
        Err(error) => {
            eprintln!("{}: {error}", role.program());
            return Ok(Dispatch::Exit(error.exit_code()));
        }
    };
    if plan.parsed.explain {
        if let Err(error) = super::explain::emit(&plan) {
            eprintln!("{}: {error}", role.program());
            return Ok(Dispatch::Exit(error.exit_code()));
        }
        return Ok(Dispatch::Exit(0));
    }
    Ok(Dispatch::Execute(Box::new(plan)))
}

/// Execution failure classification for the composition root. Delegated
/// OpenSSH statuses pass through as `Ok`; only our own failure becomes 255.
pub fn finish(role: Role, result: Result<i32>) -> i32 {
    match result {
        Ok(code) => code,
        Err(error) => {
            eprintln!("{}: {error}", role.program());
            super::HARD_FAILURE_EXIT
        }
    }
}

struct PrefetchedProbes<'a> {
    bridge: &'a Result<Offer, BridgeStatus>,
    features: Option<FeatureSet>,
}

impl Probes for PrefetchedProbes<'_> {
    fn daemon_running(&self) -> bool {
        RealProbes.daemon_running()
    }

    fn bridge_status(
        &self,
        _host: &super::EffectiveHost,
        _parsed: &super::ParsedInvocation,
        _target: &Target,
    ) -> BridgeStatus {
        match self.bridge {
            Ok(offer) => BridgeStatus::Usable {
                accounts: offer.accounts.clone(),
            },
            Err(status) => status.clone(),
        }
    }

    fn strict(&self) -> bool {
        RealProbes.strict()
    }

    fn no_direct(&self) -> bool {
        RealProbes.no_direct()
    }

    fn native_features(
        &self,
        _host: &super::EffectiveHost,
        _parsed: &super::ParsedInvocation,
        _target: &Target,
    ) -> Option<FeatureSet> {
        self.features
    }
}

/// Peer values the composition root must prefetch before [`prepare_with_features`].
pub fn preflight(role: Role, argv: &[OsString]) -> Result<PreflightTargets, PlanError> {
    plan::preflight_targets(role, argv)
}
