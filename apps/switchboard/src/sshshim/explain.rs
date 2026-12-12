//! `--explain` rendering. Lane B owns this file.
//!
//! Stable, one line per decisive input. `plan.explain` carries the ordered
//! values; this module only adds role and tier and never reconstructs policy.

use std::io::{self, Write};

use super::Plan;
#[cfg(not(test))]
use super::PlanError;

#[cfg(not(test))]
pub fn emit(plan: &Plan) -> Result<(), PlanError> {
    let stdout = io::stdout();
    let mut out = stdout.lock();
    emit_to(plan, &mut out).map_err(|error| PlanError::Other(error.to_string()))
}

pub fn emit_to(plan: &Plan, out: &mut impl Write) -> io::Result<()> {
    writeln!(out, "role: {}", plan.role.program())?;
    writeln!(out, "tier: {}", tier_name(plan.tier))?;
    for line in &plan.explain {
        writeln!(out, "{}: {}", line.key, line.value)?;
    }
    Ok(())
}

fn tier_name(tier: super::Tier) -> &'static str {
    match tier {
        super::Tier::Native => "native",
        super::Tier::Bridged => "bridged",
        super::Tier::Direct => "direct",
    }
}
