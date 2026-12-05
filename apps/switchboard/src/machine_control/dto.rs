//! Browser-facing machine control formats. Keep wire-only representations out of HTTP.

use std::fmt::{self, Display, Formatter};
use std::marker::PhantomData;

use iroh::PublicKey;
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::machine::wire;

pub(super) fn node(text: &str) -> Result<PublicKey, &'static str> {
    const INVALID: &str = "expected a full lowercase hexadecimal node ID";
    let bytes = decode_hex(text).ok_or(INVALID)?;
    PublicKey::from_bytes(&bytes).map_err(|_| INVALID)
}

pub(super) fn instance_id(text: &str) -> Result<wire::Id, &'static str> {
    decode_hex(text).ok_or("expected a 32-digit lowercase hexadecimal instance ID")
}

fn decode_hex<const N: usize>(text: &str) -> Option<[u8; N]> {
    fn digit(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            _ => None,
        }
    }

    if text.len() != N * 2 {
        return None;
    }
    let mut bytes = [0; N];
    for (byte, pair) in bytes.iter_mut().zip(text.as_bytes().chunks_exact(2)) {
        *byte = digit(pair[0])? << 4 | digit(pair[1])?;
    }
    Some(bytes)
}

fn decimal<T: std::str::FromStr>(text: &str) -> Option<T> {
    if text.is_empty()
        || (text.len() > 1 && text.starts_with('0'))
        || !text.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    text.parse().ok()
}

fn deserialize_text<'de, D, T>(
    deserializer: D,
    expected: &'static str,
    parse: fn(&str) -> Option<T>,
) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
{
    struct TextVisitor<T>(&'static str, fn(&str) -> Option<T>);

    impl<'de, T> Visitor<'de> for TextVisitor<T> {
        type Value = T;

        fn expecting(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
            formatter.write_str(self.0)
        }

        fn visit_str<E: de::Error>(self, text: &str) -> Result<T, E> {
            self.1(text).ok_or_else(|| E::custom(self.0))
        }
    }

    deserializer.deserialize_str(TextVisitor(expected, parse))
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(super) struct ResourcesQuery {
    section: SectionQuery,
    at: Option<SnapshotCursor>,
    offset: Option<u32>,
    after: Option<IdText>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "snake_case")]
enum SectionQuery {
    #[default]
    Summary,
    Topology,
    Offered,
    Held,
}

impl ResourcesQuery {
    pub(super) fn operation(self, node: PublicKey) -> Result<wire::Operation, &'static str> {
        let section = match (self.section, self.offset, self.after) {
            (SectionQuery::Summary, None, None) => wire::Section::Summary,
            (SectionQuery::Topology, offset, None) => wire::Section::Topology {
                offset: offset.unwrap_or_default(),
            },
            (SectionQuery::Offered, offset, None) => wire::Section::Offered {
                offset: offset.unwrap_or_default(),
            },
            (SectionQuery::Held, None, after) => wire::Section::Held {
                after: after.map(|id| id.0),
            },
            _ => return Err("cursor is not valid for this resource section"),
        };
        let at = match self.at {
            Some(cursor) if cursor.member == *node.as_bytes() => Some(cursor.revision),
            Some(_) => return Err("resource snapshot belongs to another node"),
            None if section == wire::Section::Summary => None,
            None => return Err("resource pages require a summary snapshot"),
        };
        Ok(wire::Operation::Resources { at, section })
    }
}

struct SnapshotCursor {
    member: [u8; 32],
    revision: wire::Revision,
}

impl SnapshotCursor {
    fn parse(text: &str) -> Option<Self> {
        let mut parts = text.split('.');
        if parts.next()? != "v2" {
            return None;
        }
        let member = decode_hex(parts.next()?)?;
        let revision = wire::Revision {
            store: decode_hex(parts.next()?)?,
            epoch: decimal(parts.next()?)?,
            state: decimal(parts.next()?)?,
            host: decimal(parts.next()?)?,
            snapshot_seq: decimal(parts.next()?)?,
        };
        parts.next().is_none().then_some(Self { member, revision })
    }
}

impl<'de> Deserialize<'de> for SnapshotCursor {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_text(deserializer, "expected a resource snapshot", Self::parse)
    }
}

// JSON serde structs ordinarily also accept positional arrays. HTTP bodies and
// nested records use objects only. Deserialize directly from the map, not Value.
#[repr(transparent)]
struct Object<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor<T>(PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for ObjectVisitor<T> {
            type Value = Object<T>;

            fn expecting(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
                formatter.write_str("an object")
            }

            fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
                T::deserialize(de::value::MapAccessDeserializer::new(map)).map(Object)
            }
        }

        deserializer.deserialize_map(ObjectVisitor(PhantomData))
    }
}

#[derive(Deserialize)]
#[serde(from = "Object<OfferFields>")]
pub(super) struct OfferRequest(OfferFields);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OfferFields {
    expected: Decimal<i64>,
    ram: Decimal<i64>,
    workspace: Decimal<i64>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pool: Option<Object<Pool>>,
    cores: Vec<Object<wire::Core>>,
}

impl From<Object<OfferFields>> for OfferRequest {
    fn from(fields: Object<OfferFields>) -> Self {
        Self(fields.0)
    }
}

impl OfferRequest {
    pub(super) fn operation(self) -> Result<wire::Operation, &'static str> {
        let offer = self.0;
        if offer.pool.is_none()
            && (offer.ram.0 != 0 || offer.workspace.0 != 0 || !offer.cores.is_empty())
        {
            return Err("a nonempty offer requires a workspace pool");
        }
        Ok(wire::Operation::Offer {
            expected: offer.expected.0,
            ram: offer.ram.0,
            workspace: offer.workspace.0,
            pool: offer.pool.map(|pool| pool.0.into()),
            cores: offer.cores.into_iter().map(|core| core.0).collect(),
        })
    }
}

#[derive(Deserialize)]
#[serde(from = "Object<CreateFields>")]
pub(super) struct CreateRequest(CreateFields);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateFields {
    token: String,
    rootfs: String,
    cores: i64,
    ram: Decimal<i64>,
    workspace: Decimal<i64>,
}

impl From<Object<CreateFields>> for CreateRequest {
    fn from(fields: Object<CreateFields>) -> Self {
        Self(fields.0)
    }
}

impl CreateRequest {
    pub(super) fn operation(self) -> Result<wire::Operation, &'static str> {
        let create = self.0;
        if create.cores <= 0 {
            return Err("expected a positive core count");
        }
        if create.token.is_empty() || create.token.len() > 256 || create.token.contains('\0') {
            return Err("invalid Create token");
        }
        if create.rootfs.is_empty() || create.rootfs.contains('\0') {
            return Err("invalid rootfs ID");
        }
        Ok(wire::Operation::Create {
            token: create.token,
            rootfs: create.rootfs,
            cores: create.cores,
            ram: create.ram.0,
            workspace: create.workspace.0,
        })
    }
}

#[derive(Deserialize)]
#[serde(from = "Object<ExecFields>")]
pub(super) struct ExecRequest(ExecFields);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecFields {
    argv: Vec<String>,
}

impl From<Object<ExecFields>> for ExecRequest {
    fn from(fields: Object<ExecFields>) -> Self {
        Self(fields.0)
    }
}

impl ExecRequest {
    pub(super) fn operation(self, id: wire::Id) -> Result<wire::Operation, &'static str> {
        let argv = self.0.argv;
        if !argv.first().is_some_and(|program| program.starts_with('/'))
            || argv.iter().any(|arg| arg.contains('\0'))
        {
            return Err("Exec requires NUL-free argv and an absolute executable");
        }
        Ok(wire::Operation::Exec { id, argv })
    }
}

#[derive(Deserialize)]
#[serde(from = "Object<EmptyFields>")]
pub(super) struct Empty;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyFields {}

impl From<Object<EmptyFields>> for Empty {
    fn from(_: Object<EmptyFields>) -> Self {
        Self
    }
}

struct Decimal<T>(T);

impl<T: Display> Serialize for Decimal<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&self.0)
    }
}

impl<'de, T: std::str::FromStr> Deserialize<'de> for Decimal<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_text(
            deserializer,
            "expected an in-range canonical decimal string",
            |text| decimal(text).map(Self),
        )
    }
}

struct IdText(wire::Id);

impl<'de> Deserialize<'de> for IdText {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_text(
            deserializer,
            "expected a 32-digit lowercase hexadecimal ID",
            |text| decode_hex(text).map(Self),
        )
    }
}

impl Display for IdText {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", u128::from_be_bytes(self.0))
    }
}

impl Serialize for IdText {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

pub(super) fn id_text(id: wire::Id) -> impl Serialize {
    IdText(id)
}

pub(super) fn phase(phase: wire::Phase) -> &'static str {
    match phase {
        wire::Phase::Pending => "pending",
        wire::Phase::Running => "running",
        wire::Phase::ShuttingDown => "shutting_down",
        wire::Phase::Terminated => "terminated",
    }
}

pub(super) struct NodeText(pub(super) PublicKey);

impl Display for NodeText {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        for half in self.0.as_bytes().as_chunks::<16>().0 {
            IdText(*half).fmt(f)?;
        }
        Ok(())
    }
}

impl Serialize for NodeText {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

#[derive(Serialize)]
struct Revision {
    store: IdText,
    epoch: Decimal<i64>,
    state: Decimal<i64>,
    host: Decimal<u64>,
    snapshot_seq: Decimal<u64>,
}

impl From<wire::Revision> for Revision {
    fn from(revision: wire::Revision) -> Self {
        Self {
            store: IdText(revision.store),
            epoch: Decimal(revision.epoch),
            state: Decimal(revision.state),
            host: Decimal(revision.host),
            snapshot_seq: Decimal(revision.snapshot_seq),
        }
    }
}

struct Snapshot(NodeText, wire::Revision);

impl Display for Snapshot {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let Self(node, revision) = self;
        write!(
            f,
            "v2.{node}.{}.{}.{}.{}.{}",
            IdText(revision.store),
            revision.epoch,
            revision.state,
            revision.host,
            revision.snapshot_seq
        )
    }
}

impl Serialize for Snapshot {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Pool {
    uuid: IdText,
    inode: Decimal<u64>,
}

impl From<wire::Pool> for Pool {
    fn from(pool: wire::Pool) -> Self {
        Self {
            uuid: IdText(pool.uuid),
            inode: Decimal(pool.inode),
        }
    }
}

impl From<Pool> for wire::Pool {
    fn from(pool: Pool) -> Self {
        Self {
            uuid: pool.uuid.0,
            inode: pool.inode.0,
        }
    }
}

#[derive(Serialize)]
struct Capacity {
    page_size: Decimal<u32>,
    ram: Decimal<i64>,
    workspace_limit: Decimal<i64>,
    workspace_ceiling: Decimal<i64>,
    pool: Pool,
    rootfs: Vec<String>,
}

impl From<wire::Capacity> for Capacity {
    fn from(capacity: wire::Capacity) -> Self {
        Self {
            page_size: Decimal(capacity.page_size),
            ram: Decimal(capacity.ram),
            workspace_limit: Decimal(capacity.workspace_limit),
            workspace_ceiling: Decimal(capacity.workspace_ceiling),
            pool: capacity.pool.into(),
            rootfs: capacity.rootfs,
        }
    }
}

#[derive(Serialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
enum Readiness {
    Probing,
    Ready,
    Unready(&'static str),
}

impl From<wire::Readiness> for Readiness {
    fn from(readiness: wire::Readiness) -> Self {
        match readiness {
            wire::Readiness::Probing => Self::Probing,
            wire::Readiness::Ready => Self::Ready,
            wire::Readiness::Unready(detail) => {
                Self::Unready(diagnostic(&detail, "Host readiness could not be verified"))
            }
        }
    }
}

#[derive(Serialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
enum Recovery {
    AwaitingFence,
    Fenced,
    Failed(&'static str),
}

impl From<wire::Recovery> for Recovery {
    fn from(recovery: wire::Recovery) -> Self {
        match recovery {
            wire::Recovery::AwaitingFence => Self::AwaitingFence,
            wire::Recovery::Fenced => Self::Fenced,
            wire::Recovery::Failed(detail) => Self::Failed(diagnostic(
                &detail,
                "Recovery could not fence the previous owner",
            )),
        }
    }
}

// The member's diagnostics are host-local text and may name native paths.
// Publish only fixed messages, retaining the component and safety distinction.
fn diagnostic(detail: &str, fallback: &'static str) -> &'static str {
    match detail {
        "host readiness has not been checked" => return "Host readiness has not been checked",
        "host readiness probe deadline elapsed" | "readiness: probe deadline elapsed" => {
            return "Host readiness probe deadline elapsed";
        }
        "native creator is not settled" => return "Native creator has not settled",
        "native completion was not recorded" => return "Native completion could not be recorded",
        "cgroup absence not verified for owned identity" => {
            return "Cgroup absence is not verified for the owned identity";
        }
        "workspace absence not verified for owned identity" => {
            return "Workspace absence is not verified for the owned identity";
        }
        _ => {}
    }
    match detail.split_once(": ") {
        Some(("member", "readiness must run as the unprivileged member")) => {
            "Run the readiness probe as the unprivileged member"
        }
        Some((
            "cgroup",
            "instance leaf was replaced; refusing to remove it"
            | "instance cgroup exists without a recorded identity"
            | "instance cgroup identity does not match the recorded resource",
        )) => "Cgroup identity could not be verified; cleanup refused",
        Some((
            "cgroup",
            "instance cgroup has descendants; refusing to remove it"
            | "cgroup teardown deadline elapsed",
        )) => "The owned cgroup has not drained; cleanup is incomplete",
        Some(("cgroup", reason)) if reason.starts_with("remove leaf ") => {
            "Cgroup removal failed; check for remaining processes or children"
        }
        Some(("cgroup", _)) => {
            "Check cgroup v2 delegation, controller access and manager membership"
        }
        Some(("topology", _)) => "Host CPU topology or effective CPU set could not be verified",
        Some(("sandbox", reason)) if reason.starts_with("bubblewrap at ") => {
            "The configured bubblewrap executable could not be verified"
        }
        Some(("sandbox", reason)) if reason.starts_with("static probe helper at ") => {
            "The configured static machine init could not be verified"
        }
        Some(("sandbox", reason))
            if reason.starts_with("rootfs ") && reason.contains(": invalid /proc mount point:") =>
        {
            "A registered root filesystem is missing its usable /proc mount point"
        }
        Some(("sandbox", reason)) if reason.starts_with("rootfs ") => {
            "A registered root filesystem or its sandbox setup could not be verified"
        }
        Some(("sandbox", _)) => "Check the registered root filesystem and sandbox prerequisites",
        Some(("launch", reason)) if reason.starts_with("launcher at ") => {
            "The configured machine launcher is missing or could not be verified"
        }
        Some(("launch" | "launch handoff", _)) => {
            "Check the machine launcher and init prerequisites"
        }
        Some((
            "workspace",
            "Remove did not complete: Busy"
            | "workspace pool is busy; refresh again when current allocations settle",
        )) => "Workspace is busy; check for mounts or open references",
        Some((
            "workspace",
            "Remove did not complete: OwnershipMismatch"
            | "Remove did not complete: StoreMismatch"
            | "configured pool differs from the committed allocation"
            | "registered pool or workspace mount namespace changed"
            | "workspace service is bound to a different store",
        )) => "Workspace ownership or pool identity could not be verified",
        Some((
            "workspace",
            "workspace pool has insufficient backing above its configured floor",
        )) => "Workspace pool has insufficient backing above its configured floor",
        Some(("workspace", "workspace epoch has not been fenced")) => {
            "Workspace epoch has not been fenced"
        }
        Some(("workspace", _)) => {
            "Workspace capability or native allocation state could not be verified"
        }
        _ => fallback,
    }
}

#[derive(Serialize)]
struct Resources {
    node: NodeText,
    revision: Revision,
    snapshot: Snapshot,
    offer_revision: Decimal<i64>,
    page: Page,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Page {
    Summary {
        readiness: Readiness,
        recovery: Recovery,
        capacity: Option<Capacity>,
        offered_ram: Decimal<i64>,
        offered_workspace: Decimal<i64>,
        offered_pool: Option<Pool>,
    },
    Topology {
        cores: Vec<wire::PhysicalCore>,
        next: Option<u32>,
    },
    Offered {
        cores: Vec<wire::Core>,
        next: Option<u32>,
    },
    Held {
        instance: Option<Instance>,
        next: Option<IdText>,
    },
}

pub(super) fn resources(node: PublicKey, resources: wire::Resources) -> impl Serialize {
    let page = match resources.page {
        wire::Page::Summary(summary) => Page::Summary {
            readiness: summary.readiness.into(),
            recovery: summary.recovery.into(),
            capacity: summary.capacity.map(Capacity::from),
            offered_ram: Decimal(summary.offered_ram),
            offered_workspace: Decimal(summary.offered_workspace),
            offered_pool: summary.offered_pool.map(Pool::from),
        },
        wire::Page::Topology { cores, next } => Page::Topology { cores, next },
        wire::Page::Offered { cores, next } => Page::Offered { cores, next },
        wire::Page::Held { instance, next } => Page::Held {
            instance: instance.map(|row| Instance::new(node, row)),
            next: next.map(IdText),
        },
    };
    Resources {
        node: NodeText(node),
        revision: resources.revision.into(),
        snapshot: Snapshot(NodeText(node), resources.revision),
        offer_revision: Decimal(resources.offer_revision),
        page,
    }
}

#[derive(Serialize)]
struct Instance {
    node: NodeText,
    id: IdText,
    rootfs: String,
    rootfs_generation: IdText,
    phase: &'static str,
    pid_limit: u32,
    cores: Vec<wire::Core>,
    ram: Decimal<i64>,
    workspace: Decimal<i64>,
    pool: Pool,
    startup_error: Option<&'static str>,
    cleanup_error: Option<&'static str>,
    exec_busy: Option<bool>,
    worker_lost: Option<bool>,
    revision: Option<Revision>,
    snapshot_seq: Option<Decimal<u64>>,
}

impl Instance {
    fn new(node: PublicKey, row: wire::Instance) -> Self {
        Self {
            node: NodeText(node),
            id: IdText(row.id),
            rootfs: row.rootfs,
            rootfs_generation: IdText(row.rootfs_generation),
            phase: phase(row.phase),
            pid_limit: row.pid_limit,
            cores: row.cores,
            ram: Decimal(row.ram),
            workspace: Decimal(row.workspace),
            pool: row.pool.into(),
            startup_error: row
                .startup_error
                .as_deref()
                .map(|detail| diagnostic(detail, "Machine startup failed")),
            cleanup_error: row
                .cleanup_error
                .as_deref()
                .map(|detail| diagnostic(detail, "Machine cleanup is incomplete")),
            exec_busy: row.exec_busy,
            worker_lost: row.worker_lost,
            revision: row.revision.map(Revision::from),
            snapshot_seq: row.snapshot_seq.map(Decimal),
        }
    }
}

pub(super) fn instance(node: PublicKey, row: wire::Instance) -> impl Serialize {
    Instance::new(node, row)
}
