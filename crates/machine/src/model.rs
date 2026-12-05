//! Placement over one authoritative host/offer snapshot and its instance allocations.
//! No observational metrics, I/O, or state mutation enter this decision.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::num::{NonZeroI64, NonZeroU32};
use std::path::PathBuf;

const MIN_WORKSPACE: i64 = 64 * 1024 * 1024;
const WORKSPACE_BLOCK: i64 = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlacementError {
    InvalidByteCount,
    InvalidCoreCount,
    InvalidRam,
    InvalidWorkspace,
    InvalidSiblings,
    InvalidTopology,
    InvalidOffer,
    OverlappingHeldCpus,
    HeldBytesOverflow,
    InsufficientCores,
    InsufficientRam,
    InsufficientWorkspace,
    WorkspacePoolMismatch,
}

impl fmt::Display for PlacementError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidByteCount => "byte count is outside the signed 64-bit storage range",
            Self::InvalidCoreCount => "core count must fit a positive signed 64-bit integer",
            Self::InvalidRam => "instance RAM must be positive and host-page aligned",
            Self::InvalidWorkspace => "workspace must be at least 64 MiB and 4096-byte aligned",
            Self::InvalidSiblings => "a core must claim a nonempty set of distinct CPU siblings",
            Self::InvalidTopology => "CPU topology reports conflict",
            Self::InvalidOffer => "offered core identities conflict",
            Self::OverlappingHeldCpus => "unreleased allocations overlap on a logical CPU",
            Self::HeldBytesOverflow => {
                "unreleased byte total exceeds the signed 64-bit storage range"
            }
            Self::InsufficientCores => "insufficient eligible offered physical cores",
            Self::InsufficientRam => "insufficient RAM budget",
            Self::InsufficientWorkspace => "insufficient workspace budget",
            Self::WorkspacePoolMismatch => "workspace pool identity no longer matches",
        })
    }
}

impl std::error::Error for PlacementError {}

/// Nonnegative integer bytes, representable in SQLite without conversion loss.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Bytes(i64);

impl Bytes {
    pub const ZERO: Self = Self(0);

    pub fn new(value: i128) -> Result<Self, PlacementError> {
        match i64::try_from(value) {
            Ok(value) if value >= 0 => Ok(Self(value)),
            _ => Err(PlacementError::InvalidByteCount),
        }
    }

    pub fn get(self) -> i64 {
        self.0
    }

    fn checked_add(self, other: Self) -> Result<Self, PlacementError> {
        self.0
            .checked_add(other.0)
            .map(Self)
            .ok_or(PlacementError::HeldBytesOverflow)
    }

    fn available(self, ceiling: Self, held: Self) -> Self {
        // Both operands are nonnegative i64, so the difference fits i64.
        Self((self.min(ceiling).0 - held.0).max(0))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CreateToken(pub Box<str>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RootfsId(pub Box<str>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstanceId(pub [u8; 16]);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreId([u8; 16]);

impl StoreId {
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

/// Canonical submitted parameters. The token and resolved rootfs generation are separate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateRequest {
    rootfs: RootfsId,
    cores: NonZeroI64,
    ram: Bytes,
    workspace: Bytes,
}

impl CreateRequest {
    pub fn new(
        rootfs: RootfsId,
        cores: i128,
        ram_bytes: i128,
        workspace_bytes: i128,
    ) -> Result<Self, PlacementError> {
        let cores = i64::try_from(cores)
            .ok()
            .and_then(NonZeroI64::new)
            .filter(|cores| cores.get() > 0)
            .ok_or(PlacementError::InvalidCoreCount)?;
        let ram = Bytes::new(ram_bytes).map_err(|_| PlacementError::InvalidRam)?;
        if ram == Bytes::ZERO {
            return Err(PlacementError::InvalidRam);
        }
        let workspace = workspace_size(workspace_bytes)?;
        Ok(Self {
            rootfs,
            cores,
            ram,
            workspace,
        })
    }

    pub fn rootfs(&self) -> &RootfsId {
        &self.rootfs
    }

    pub fn cores(&self) -> i64 {
        self.cores.get()
    }

    pub fn ram(&self) -> Bytes {
        self.ram
    }

    pub fn workspace(&self) -> Bytes {
        self.workspace
    }
}

pub(crate) fn workspace_size(value: i128) -> Result<Bytes, PlacementError> {
    let bytes = Bytes::new(value).map_err(|_| PlacementError::InvalidWorkspace)?;
    if bytes.0 < MIN_WORKSPACE || bytes.0 % WORKSPACE_BLOCK != 0 {
        return Err(PlacementError::InvalidWorkspace);
    }
    Ok(bytes)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CpuId(pub u32);

/// A full identity, in placement sort order. Missing package/die levels are `None`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct CoreId {
    package: Option<u32>,
    die: Option<u32>,
    core: u32,
    siblings: Vec<CpuId>,
}

impl CoreId {
    pub fn new(
        package: Option<u32>,
        die: Option<u32>,
        core: u32,
        mut siblings: Vec<CpuId>,
    ) -> Result<Self, PlacementError> {
        siblings.sort_unstable();
        if siblings.is_empty() || siblings.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(PlacementError::InvalidSiblings);
        }
        Ok(Self {
            package,
            die,
            core,
            siblings,
        })
    }

    pub fn location(&self) -> (Option<u32>, Option<u32>, u32) {
        (self.package, self.die, self.core)
    }

    pub fn siblings(&self) -> &[CpuId] {
        &self.siblings
    }
}

fn disjoint_cores<'a>(cores: impl IntoIterator<Item = &'a CoreId>) -> bool {
    let mut cpus = BTreeSet::new();
    cores
        .into_iter()
        .flat_map(|core| &core.siblings)
        .all(|&cpu| cpus.insert(cpu))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreCapacity {
    pub identity: CoreId,
    pub eligible: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Topology(Vec<CoreCapacity>);

impl Topology {
    /// Each reporting logical CPU must claim its full group, including unavailable siblings.
    /// A missing report makes that group ineligible; contradictory reports invalidate the snapshot.
    pub fn new(
        reports: impl IntoIterator<Item = (CpuId, CoreId)>,
        online: &BTreeSet<CpuId>,
        delegated: &BTreeSet<CpuId>,
    ) -> Result<Self, PlacementError> {
        let mut reporters = BTreeSet::new();
        let mut groups = BTreeMap::new();
        for (cpu, group) in reports {
            if !reporters.insert(cpu) || group.siblings.binary_search(&cpu).is_err() {
                return Err(PlacementError::InvalidTopology);
            }
            *groups.entry(group).or_insert(0) += 1;
        }
        if !disjoint_cores(groups.keys()) {
            return Err(PlacementError::InvalidTopology);
        }
        Ok(Self(
            groups
                .into_iter()
                .map(|(identity, reports)| CoreCapacity {
                    eligible: reports == identity.siblings.len()
                        && identity
                            .siblings
                            .iter()
                            .all(|cpu| online.contains(cpu) && delegated.contains(cpu)),
                    identity,
                })
                .collect(),
        ))
    }

    pub fn cores(&self) -> &[CoreCapacity] {
        &self.0
    }
}

/// Registered directory and backing identity, supplied by the local workspace owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspacePoolId {
    pub directory: PathBuf,
    pub filesystem_uuid: [u8; 16],
    pub directory_inode: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceCapacity {
    pub pool: WorkspacePoolId,
    pub administrative_limit: Bytes,
    pub filesystem_ceiling: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostCapacity {
    pub topology: Topology,
    pub page_size: NonZeroU32,
    /// Physical RAM capped by every finite ancestor memory limit, not current free RAM.
    pub ram_ceiling: Bytes,
    pub workspace: WorkspaceCapacity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Offer {
    cores: Vec<CoreId>,
    ram: Bytes,
    workspace: Bytes,
    pool: Option<WorkspacePoolId>,
}

impl Offer {
    pub const fn empty() -> Self {
        Self {
            cores: Vec::new(),
            ram: Bytes::ZERO,
            workspace: Bytes::ZERO,
            pool: None,
        }
    }

    pub fn new(
        mut cores: Vec<CoreId>,
        ram: Bytes,
        workspace: Bytes,
        pool: WorkspacePoolId,
    ) -> Result<Self, PlacementError> {
        cores.sort_unstable();
        if !disjoint_cores(&cores) {
            return Err(PlacementError::InvalidOffer);
        }
        Ok(Self {
            cores,
            ram,
            workspace,
            pool: Some(pool),
        })
    }

    pub fn cores(&self) -> &[CoreId] {
        &self.cores
    }

    pub fn ram(&self) -> Bytes {
        self.ram
    }

    pub fn workspace(&self) -> Bytes {
        self.workspace
    }

    pub fn pool(&self) -> Option<&WorkspacePoolId> {
        self.pool.as_ref()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Allocation {
    cores: Vec<CoreId>,
    ram: Bytes,
    workspace: Bytes,
    pool: WorkspacePoolId,
}

impl Allocation {
    #[cfg(target_os = "linux")]
    pub(crate) fn from_ledger(
        cores: Vec<CoreId>,
        ram: Bytes,
        workspace: Bytes,
        pool: WorkspacePoolId,
    ) -> Result<Self, PlacementError> {
        if cores.is_empty() || !disjoint_cores(&cores) {
            return Err(PlacementError::OverlappingHeldCpus);
        }
        Ok(Self {
            cores,
            ram,
            workspace,
            pool,
        })
    }

    pub fn cores(&self) -> &[CoreId] {
        &self.cores
    }

    pub fn ram(&self) -> Bytes {
        self.ram
    }

    pub fn workspace(&self) -> Bytes {
        self.workspace
    }

    pub fn pool(&self) -> &WorkspacePoolId {
        &self.pool
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Pending,
    Running,
    ShuttingDown,
    Terminated,
}

pub mod lifecycle;

/// Decide an allocation without reserving it. Pass the complete set of unreleased
/// instances at the ordering point; terminal history, if included, is not charged.
pub fn place<'a>(
    host: &HostCapacity,
    offer: &Offer,
    request: &CreateRequest,
    instances: impl IntoIterator<Item = (Phase, &'a Allocation)>,
) -> Result<Allocation, PlacementError> {
    let mut placement = Placement::new(host, offer, request)?;
    for (phase, allocation) in instances {
        if phase == Phase::Terminated {
            continue;
        }
        if allocation.pool() != placement.pool() {
            return Err(PlacementError::WorkspacePoolMismatch);
        }
        placement.charge(allocation.ram, allocation.workspace)?;
        for &cpu in allocation.cores.iter().flat_map(|core| &core.siblings) {
            placement.hold(cpu)?;
        }
    }
    placement.finish()
}

pub(crate) struct Placement<'a> {
    host: &'a HostCapacity,
    offer: &'a Offer,
    request: &'a CreateRequest,
    count: usize,
    pool: &'a WorkspacePoolId,
    held_cpus: BTreeSet<CpuId>,
    held_ram: Bytes,
    held_workspace: Bytes,
}

impl<'a> Placement<'a> {
    pub(crate) fn new(
        host: &'a HostCapacity,
        offer: &'a Offer,
        request: &'a CreateRequest,
    ) -> Result<Self, PlacementError> {
        if request.ram.0 % i64::from(host.page_size.get()) != 0 {
            return Err(PlacementError::InvalidRam);
        }
        let count =
            usize::try_from(request.cores()).map_err(|_| PlacementError::InsufficientCores)?;
        if count > offer.cores.len().min(host.topology.cores().len()) {
            return Err(PlacementError::InsufficientCores);
        }
        let pool = offer
            .pool()
            .filter(|&pool| pool == &host.workspace.pool)
            .ok_or(PlacementError::WorkspacePoolMismatch)?;
        Ok(Self {
            host,
            offer,
            request,
            count,
            pool,
            held_cpus: BTreeSet::new(),
            held_ram: Bytes::ZERO,
            held_workspace: Bytes::ZERO,
        })
    }

    pub(crate) fn pool(&self) -> &WorkspacePoolId {
        self.pool
    }

    pub(crate) fn charge(&mut self, ram: Bytes, workspace: Bytes) -> Result<(), PlacementError> {
        self.held_ram = self.held_ram.checked_add(ram)?;
        self.held_workspace = self.held_workspace.checked_add(workspace)?;
        Ok(())
    }

    pub(crate) fn hold(&mut self, cpu: CpuId) -> Result<(), PlacementError> {
        if !self.held_cpus.insert(cpu) {
            return Err(PlacementError::OverlappingHeldCpus);
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<Allocation, PlacementError> {
        let eligible = self.host.topology.cores().iter().filter_map(|core| {
            (core.eligible
                && self.offer.cores.binary_search(&core.identity).is_ok()
                && core
                    .identity
                    .siblings
                    .iter()
                    .all(|cpu| !self.held_cpus.contains(cpu)))
            .then_some(&core.identity)
        });
        if eligible.clone().nth(self.count - 1).is_none() {
            return Err(PlacementError::InsufficientCores);
        }
        let workspace_ceiling = self
            .host
            .workspace
            .administrative_limit
            .min(self.host.workspace.filesystem_ceiling);
        if self.request.ram
            > self
                .offer
                .ram
                .available(self.host.ram_ceiling, self.held_ram)
        {
            return Err(PlacementError::InsufficientRam);
        }
        if self.request.workspace
            > self
                .offer
                .workspace
                .available(workspace_ceiling, self.held_workspace)
        {
            return Err(PlacementError::InsufficientWorkspace);
        }
        let mut cores = Vec::with_capacity(self.count);
        cores.extend(eligible.take(self.count).cloned());
        Ok(Allocation {
            cores,
            ram: self.request.ram,
            workspace: self.request.workspace,
            pool: self.pool.clone(),
        })
    }
}
