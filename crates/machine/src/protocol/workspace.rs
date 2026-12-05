//! Portable workspace messages. The transport authenticates the daemon and member;
//! decoding does not authorize a request or verify any reported native state.

use crate::model::{Bytes, InstanceId, StoreId, workspace_size};

use super::{Error, Reader, Writer, decode, encode};

pub const VERSION: u16 = 1;
pub const MAX_FRAME: usize = 256;

const FENCE: u8 = 0x40;
const PREPARE: u8 = 0x41;
const INSPECT: u8 = 0x42;
const REMOVE: u8 = 0x43;
const PROBE: u8 = 0x44;
const REMOVE_CHECKED: u8 = 0x46;
const AUDIT: u8 = 0x47;
const FENCE_REPLY: u8 = 0x48;
const PREPARE_REPLY: u8 = 0x49;
const INSPECT_REPLY: u8 = 0x4a;
const REMOVE_REPLY: u8 = 0x4b;
const PROBE_REPLY: u8 = 0x4c;
const AUDIT_REPLY: u8 = 0x4f;

// Worst case: 37-byte header/key + 32-byte scope + 17-byte cursor +
// 2-byte status/count + 5 entries of 33 bytes = 253 bytes.
pub const AUDIT_PAGE_SIZE: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Key {
    pub store: StoreId,
    pub owner_epoch: i64,
    pub sequence: i64,
}

impl Key {
    fn read(reader: &mut Reader<'_>) -> Result<Self, Error> {
        Ok(Self {
            store: StoreId::from_bytes(reader.id()?),
            owner_epoch: reader.positive()?,
            sequence: reader.positive()?,
        })
    }

    fn write(self, writer: &mut Writer<'_>) -> Result<(), Error> {
        writer.id(*self.store.as_bytes())?;
        writer.positive(self.owner_epoch)?;
        writer.positive(self.sequence)
    }
}

/// Durable identity of the registered pool directory, never a path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolId {
    pub filesystem_uuid: [u8; 16],
    pub directory_inode: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolProbe {
    pub pool: PoolId,
    pub mount_namespace: u64,
    pub administrative_limit: Bytes,
    pub filesystem_ceiling: Bytes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Request {
    pub key: Key,
    pub operation: RequestOp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestOp {
    Fence,
    Prepare {
        instance: InstanceId,
        size: Bytes,
        expected_pool: PoolId,
    },
    Inspect(InstanceId),
    Remove(InstanceId),
    Probe {
        expected_pool: PoolId,
        mount_namespace: u64,
    },
    /// Require the pool and, when known, the journaled workspace filesystem.
    RemoveChecked {
        instance: InstanceId,
        expected_pool: PoolId,
        expected_uuid: Option<[u8; 16]>,
    },
    /// Read the next page of recovery inventory under the matching Fence key.
    Audit {
        expected_pool: PoolId,
        mount_namespace: u64,
        after: Option<InstanceId>,
    },
}

impl RequestOp {
    fn tag(self) -> u8 {
        match self {
            Self::Fence => FENCE,
            Self::Prepare { .. } => PREPARE,
            Self::Inspect(_) => INSPECT,
            Self::Remove(_) => REMOVE,
            Self::Probe { .. } => PROBE,
            Self::RemoveChecked { .. } => REMOVE_CHECKED,
            Self::Audit { .. } => AUDIT,
        }
    }
}

/// An observation made by the peer. Even `Absent` is only a report, not native
/// proof of absence or a release of held allocation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Observation<T> {
    #[default]
    Unknown,
    Absent,
    Present(T),
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum JournalState {
    Preparing = 1,
    Prepared = 2,
    Tombstoned = 3,
    Removed = 4,
}

/// An accepted mutation of the store and instance named by the reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mutation {
    pub owner_epoch: i64,
    pub sequence: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileId {
    pub filesystem_uuid: [u8; 16],
    pub inode: u64,
}

/// Live identity, scoped to the mount namespace. Not durable across restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MountId {
    pub namespace_inode: u64,
    pub mount_id: u64,
}

/// Live device number, not sufficient on its own to identify owned backing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoopId {
    pub major: u32,
    pub minor: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Inventory {
    pub journal: Observation<JournalState>,
    pub outstanding_prepare: Observation<Mutation>,
    pub outstanding_remove: Observation<Mutation>,
    pub file: Observation<FileId>,
    pub filesystem_uuid: Observation<[u8; 16]>,
    pub mount: Observation<MountId>,
    pub loop_device: Observation<LoopId>,
    pub loop_backing: Observation<FileId>,
    pub open_image_references: Observation<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FailureCode {
    StoreMismatch = 1,
    StaleEpoch = 2,
    Conflict = 3,
    Tombstoned = 4,
    RecoveryPending = 5,
    OwnershipMismatch = 6,
    Unavailable = 7,
    Busy = 8,
    InsufficientSpace = 9,
}

impl FailureCode {
    fn read(reader: &mut Reader<'_>) -> Result<Self, Error> {
        Self::from_code(reader.u8()?).ok_or(Error::Value)
    }

    pub(crate) fn from_code(code: u8) -> Option<Self> {
        Some(match code {
            1 => Self::StoreMismatch,
            2 => Self::StaleEpoch,
            3 => Self::Conflict,
            4 => Self::Tombstoned,
            5 => Self::RecoveryPending,
            6 => Self::OwnershipMismatch,
            7 => Self::Unavailable,
            8 => Self::Busy,
            9 => Self::InsufficientSpace,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Failure {
    pub code: FailureCode,
    pub inventory: Inventory,
}

/// Scope and outcome of the peer's report; a successful result is still a
/// claim by the peer, not proof of authentication, settlement, or absence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reply {
    pub key: Key,
    pub operation: ReplyOp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuditEntry {
    pub instance: InstanceId,
    pub filesystem_uuid: Option<[u8; 16]>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuditPage {
    pub pool: PoolId,
    pub mount_namespace: u64,
    pub entries: [Option<AuditEntry>; AUDIT_PAGE_SIZE],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyOp {
    Fence(Result<(), FailureCode>),
    Prepare(InstanceId, Result<Inventory, Failure>),
    Inspect(InstanceId, Result<Inventory, Failure>),
    Remove(InstanceId, Result<Inventory, Failure>),
    Probe(Result<PoolProbe, FailureCode>),
    Audit {
        after: Option<InstanceId>,
        result: Result<AuditPage, FailureCode>,
    },
}

fn read_nonzero_u64(reader: &mut Reader<'_>) -> Result<u64, Error> {
    match reader.u64()? {
        0 => Err(Error::Identity),
        n => Ok(n),
    }
}

fn write_nonzero_u64(writer: &mut Writer<'_>, value: u64) -> Result<(), Error> {
    if value == 0 {
        return Err(Error::Identity);
    }
    writer.u64(value)
}

fn read_optional_id(reader: &mut Reader<'_>) -> Result<Option<[u8; 16]>, Error> {
    match reader.u8()? {
        0 => Ok(None),
        1 => reader.id().map(Some),
        _ => Err(Error::Value),
    }
}

fn write_optional_id(writer: &mut Writer<'_>, id: Option<[u8; 16]>) -> Result<(), Error> {
    match id {
        None => writer.u8(0),
        Some(id) => {
            writer.u8(1)?;
            writer.id(id)
        }
    }
}

impl Mutation {
    fn read(reader: &mut Reader<'_>) -> Result<Self, Error> {
        Ok(Self {
            owner_epoch: reader.positive()?,
            sequence: reader.positive()?,
        })
    }

    fn write(self, writer: &mut Writer<'_>) -> Result<(), Error> {
        writer.positive(self.owner_epoch)?;
        writer.positive(self.sequence)
    }
}

impl FileId {
    fn read(reader: &mut Reader<'_>) -> Result<Self, Error> {
        Ok(Self {
            filesystem_uuid: reader.id()?,
            inode: read_nonzero_u64(reader)?,
        })
    }

    fn write(self, writer: &mut Writer<'_>) -> Result<(), Error> {
        writer.id(self.filesystem_uuid)?;
        write_nonzero_u64(writer, self.inode)
    }
}

impl MountId {
    fn read(reader: &mut Reader<'_>) -> Result<Self, Error> {
        Ok(Self {
            namespace_inode: read_nonzero_u64(reader)?,
            mount_id: read_nonzero_u64(reader)?,
        })
    }

    fn write(self, writer: &mut Writer<'_>) -> Result<(), Error> {
        write_nonzero_u64(writer, self.namespace_inode)?;
        write_nonzero_u64(writer, self.mount_id)
    }
}

impl LoopId {
    fn read(reader: &mut Reader<'_>) -> Result<Self, Error> {
        let major = reader.u32()?;
        if major == 0 {
            return Err(Error::Identity);
        }
        Ok(Self {
            major,
            minor: reader.u32()?,
        })
    }

    fn write(self, writer: &mut Writer<'_>) -> Result<(), Error> {
        if self.major == 0 {
            return Err(Error::Identity);
        }
        writer.u32(self.major)?;
        writer.u32(self.minor)
    }
}

impl<T> Observation<T> {
    fn read(
        reader: &mut Reader<'_>,
        present: impl FnOnce(&mut Reader<'_>) -> Result<T, Error>,
    ) -> Result<Self, Error> {
        match reader.u8()? {
            0 => Ok(Self::Unknown),
            1 => Ok(Self::Absent),
            2 => Ok(Self::Present(present(reader)?)),
            3 => Ok(Self::Error),
            _ => Err(Error::Value),
        }
    }
}

impl<T: Copy> Observation<T> {
    fn write(
        self,
        writer: &mut Writer<'_>,
        present: impl FnOnce(&mut Writer<'_>, T) -> Result<(), Error>,
    ) -> Result<(), Error> {
        match self {
            Self::Unknown => writer.u8(0),
            Self::Absent => writer.u8(1),
            Self::Present(value) => {
                writer.u8(2)?;
                present(writer, value)
            }
            Self::Error => writer.u8(3),
        }
    }
}

impl Inventory {
    /// Whether the reported inventory is complete enough for a Remove receipt.
    pub(crate) fn removal_verified(&self) -> bool {
        self.journal == Observation::Present(JournalState::Removed)
            && self.file == Observation::Absent
            && self.mount == Observation::Absent
            && self.filesystem_uuid == Observation::Absent
            && self.loop_device == Observation::Absent
            && self.loop_backing == Observation::Absent
            && self.open_image_references == Observation::Absent
            && self.outstanding_prepare == Observation::Absent
            && self.outstanding_remove == Observation::Absent
    }

    fn read(reader: &mut Reader<'_>) -> Result<Self, Error> {
        Ok(Self {
            journal: Observation::read(reader, |reader| match reader.u8()? {
                1 => Ok(JournalState::Preparing),
                2 => Ok(JournalState::Prepared),
                3 => Ok(JournalState::Tombstoned),
                4 => Ok(JournalState::Removed),
                _ => Err(Error::Value),
            })?,
            outstanding_prepare: Observation::read(reader, Mutation::read)?,
            outstanding_remove: Observation::read(reader, Mutation::read)?,
            file: Observation::read(reader, FileId::read)?,
            filesystem_uuid: Observation::read(reader, |reader| reader.id())?,
            mount: Observation::read(reader, MountId::read)?,
            loop_device: Observation::read(reader, LoopId::read)?,
            loop_backing: Observation::read(reader, FileId::read)?,
            open_image_references: Observation::read(reader, |reader| match reader.u32()? {
                0 => Err(Error::Value),
                n => Ok(n),
            })?,
        })
    }

    fn write(&self, writer: &mut Writer<'_>) -> Result<(), Error> {
        self.journal
            .write(writer, |writer, state| writer.u8(state as u8))?;
        self.outstanding_prepare
            .write(writer, |writer, mutation| mutation.write(writer))?;
        self.outstanding_remove
            .write(writer, |writer, mutation| mutation.write(writer))?;
        self.file.write(writer, |writer, file| file.write(writer))?;
        self.filesystem_uuid
            .write(writer, |writer, uuid| writer.id(uuid))?;
        self.mount
            .write(writer, |writer, mount| mount.write(writer))?;
        self.loop_device
            .write(writer, |writer, device| device.write(writer))?;
        self.loop_backing
            .write(writer, |writer, file| file.write(writer))?;
        self.open_image_references
            .write(writer, |writer, refs| match refs {
                0 => Err(Error::Value),
                n => writer.u32(n),
            })
    }
}

pub fn encode_request<'a>(out: &'a mut [u8], request: &Request) -> Result<&'a [u8], Error> {
    encode(out, VERSION, request.operation.tag(), MAX_FRAME, |writer| {
        request.key.write(writer)?;
        match request.operation {
            RequestOp::Fence => Ok(()),
            RequestOp::Prepare {
                instance,
                size,
                expected_pool,
            } => {
                workspace_size(i128::from(size.get())).map_err(|_| Error::Value)?;
                writer.id(instance.0)?;
                writer.positive(size.get())?;
                writer.id(expected_pool.filesystem_uuid)?;
                write_nonzero_u64(writer, expected_pool.directory_inode)
            }
            RequestOp::Inspect(instance) | RequestOp::Remove(instance) => writer.id(instance.0),
            RequestOp::Probe {
                expected_pool,
                mount_namespace,
            } => {
                writer.id(expected_pool.filesystem_uuid)?;
                write_nonzero_u64(writer, expected_pool.directory_inode)?;
                write_nonzero_u64(writer, mount_namespace)
            }
            RequestOp::Audit {
                expected_pool,
                mount_namespace,
                after,
            } => {
                writer.id(expected_pool.filesystem_uuid)?;
                write_nonzero_u64(writer, expected_pool.directory_inode)?;
                write_nonzero_u64(writer, mount_namespace)?;
                write_optional_id(writer, after.map(|id| id.0))
            }
            RequestOp::RemoveChecked {
                instance,
                expected_pool,
                expected_uuid,
            } => {
                writer.id(instance.0)?;
                writer.id(expected_pool.filesystem_uuid)?;
                write_nonzero_u64(writer, expected_pool.directory_inode)?;
                write_optional_id(writer, expected_uuid)
            }
        }
    })
}

pub fn decode_request(frame: &[u8]) -> Result<Request, Error> {
    let (tag, mut reader) = decode(frame, VERSION, MAX_FRAME)?;
    if !matches!(
        tag,
        FENCE | PREPARE | INSPECT | REMOVE | PROBE | REMOVE_CHECKED | AUDIT
    ) {
        return Err(Error::Tag);
    }
    let key = Key::read(&mut reader)?;
    let operation = match tag {
        FENCE => RequestOp::Fence,
        PREPARE => RequestOp::Prepare {
            instance: InstanceId(reader.id()?),
            size: workspace_size(i128::from(reader.positive()?)).map_err(|_| Error::Value)?,
            expected_pool: PoolId {
                filesystem_uuid: reader.id()?,
                directory_inode: read_nonzero_u64(&mut reader)?,
            },
        },
        INSPECT => RequestOp::Inspect(InstanceId(reader.id()?)),
        REMOVE => RequestOp::Remove(InstanceId(reader.id()?)),
        PROBE => RequestOp::Probe {
            expected_pool: PoolId {
                filesystem_uuid: reader.id()?,
                directory_inode: read_nonzero_u64(&mut reader)?,
            },
            mount_namespace: read_nonzero_u64(&mut reader)?,
        },
        AUDIT => RequestOp::Audit {
            expected_pool: PoolId {
                filesystem_uuid: reader.id()?,
                directory_inode: read_nonzero_u64(&mut reader)?,
            },
            mount_namespace: read_nonzero_u64(&mut reader)?,
            after: read_optional_id(&mut reader)?.map(InstanceId),
        },
        REMOVE_CHECKED => RequestOp::RemoveChecked {
            instance: InstanceId(reader.id()?),
            expected_pool: PoolId {
                filesystem_uuid: reader.id()?,
                directory_inode: read_nonzero_u64(&mut reader)?,
            },
            expected_uuid: read_optional_id(&mut reader)?,
        },
        _ => unreachable!(),
    };
    reader.end()?;
    Ok(Request { key, operation })
}

pub fn encode_reply<'a>(out: &'a mut [u8], reply: &Reply) -> Result<&'a [u8], Error> {
    let tag = match &reply.operation {
        ReplyOp::Fence(_) => FENCE_REPLY,
        ReplyOp::Prepare(..) => PREPARE_REPLY,
        ReplyOp::Inspect(..) => INSPECT_REPLY,
        ReplyOp::Remove(..) => REMOVE_REPLY,
        ReplyOp::Probe(_) => PROBE_REPLY,
        ReplyOp::Audit { .. } => AUDIT_REPLY,
    };
    encode(out, VERSION, tag, MAX_FRAME, |writer| {
        reply.key.write(writer)?;
        match &reply.operation {
            ReplyOp::Fence(result) => write_status(writer, result.as_ref().err().copied()),
            ReplyOp::Probe(Err(code)) => write_status(writer, Some(*code)),
            ReplyOp::Probe(Ok(probe)) => {
                write_status(writer, None)?;
                writer.id(probe.pool.filesystem_uuid)?;
                write_nonzero_u64(writer, probe.pool.directory_inode)?;
                write_nonzero_u64(writer, probe.mount_namespace)?;
                writer.u64(probe.administrative_limit.get() as u64)?;
                writer.u64(probe.filesystem_ceiling.get() as u64)
            }
            ReplyOp::Audit { after, result } => {
                write_optional_id(writer, after.map(|id| id.0))?;
                match result {
                    Err(code) => write_status(writer, Some(*code)),
                    Ok(page) => {
                        write_status(writer, None)?;
                        writer.id(page.pool.filesystem_uuid)?;
                        write_nonzero_u64(writer, page.pool.directory_inode)?;
                        write_nonzero_u64(writer, page.mount_namespace)?;
                        let count = page
                            .entries
                            .iter()
                            .take_while(|entry| entry.is_some())
                            .count();
                        if page.entries[count..].iter().any(Option::is_some) {
                            return Err(Error::Value);
                        }
                        writer.u8(count as u8)?;
                        let mut previous = after.map(|id| id.0);
                        for entry in page.entries.iter().flatten() {
                            if previous.is_some_and(|previous| previous >= entry.instance.0) {
                                return Err(Error::Identity);
                            }
                            writer.id(entry.instance.0)?;
                            write_optional_id(writer, entry.filesystem_uuid)?;
                            previous = Some(entry.instance.0);
                        }
                        Ok(())
                    }
                }
            }
            ReplyOp::Prepare(instance, result)
            | ReplyOp::Inspect(instance, result)
            | ReplyOp::Remove(instance, result) => {
                writer.id(instance.0)?;
                let (failure, inventory) = match result {
                    Ok(inventory) => (None, inventory),
                    Err(failure) => (Some(failure.code), &failure.inventory),
                };
                write_status(writer, failure)?;
                inventory.write(writer)
            }
        }
    })
}

fn write_status(writer: &mut Writer<'_>, failure: Option<FailureCode>) -> Result<(), Error> {
    match failure {
        None => writer.u8(0),
        Some(code) => {
            writer.u8(1)?;
            writer.u8(code as u8)
        }
    }
}

fn read_status(reader: &mut Reader<'_>) -> Result<Option<FailureCode>, Error> {
    match reader.u8()? {
        0 => Ok(None),
        1 => Ok(Some(FailureCode::read(reader)?)),
        _ => Err(Error::Value),
    }
}

fn read_bound_inventory(
    reader: &mut Reader<'_>,
    instance: InstanceId,
) -> Result<Result<Inventory, Failure>, Error> {
    if InstanceId(reader.id()?) != instance {
        return Err(Error::Identity);
    }
    let code = read_status(reader)?;
    let inventory = Inventory::read(reader)?;
    Ok(match code {
        None => Ok(inventory),
        Some(code) => Err(Failure { code, inventory }),
    })
}

/// Decode only a reply matching the supplied request's operation and identity.
/// This does not verify the peer or the inventory it claims to have observed.
/// Both removal requests share the Remove reply tag. Their request-only
/// expectations are not echoed; callers must not reuse a correlation key.
pub fn decode_reply(frame: &[u8], request: &Request) -> Result<Reply, Error> {
    let (tag, mut reader) = decode(frame, VERSION, MAX_FRAME)?;
    let request_tag = match tag {
        FENCE_REPLY => FENCE,
        PREPARE_REPLY => PREPARE,
        INSPECT_REPLY => INSPECT,
        REMOVE_REPLY if matches!(request.operation, RequestOp::RemoveChecked { .. }) => {
            REMOVE_CHECKED
        }
        REMOVE_REPLY => REMOVE,
        PROBE_REPLY => PROBE,
        AUDIT_REPLY => AUDIT,
        _ => return Err(Error::Tag),
    };
    if request_tag != request.operation.tag() {
        return Err(Error::Identity);
    }
    let key = Key::read(&mut reader)?;
    if key != request.key {
        return Err(Error::Identity);
    }
    let operation = match request.operation {
        RequestOp::Fence => ReplyOp::Fence(read_status(&mut reader)?.map_or(Ok(()), Err)),
        RequestOp::Prepare { instance, .. } => {
            ReplyOp::Prepare(instance, read_bound_inventory(&mut reader, instance)?)
        }
        RequestOp::Inspect(instance) => {
            ReplyOp::Inspect(instance, read_bound_inventory(&mut reader, instance)?)
        }
        RequestOp::Remove(instance) | RequestOp::RemoveChecked { instance, .. } => {
            ReplyOp::Remove(instance, read_bound_inventory(&mut reader, instance)?)
        }
        RequestOp::Probe {
            expected_pool,
            mount_namespace,
        } => ReplyOp::Probe(match read_status(&mut reader)? {
            Some(code) => Err(code),
            None => {
                let pool = PoolId {
                    filesystem_uuid: reader.id()?,
                    directory_inode: read_nonzero_u64(&mut reader)?,
                };
                let observed_namespace = read_nonzero_u64(&mut reader)?;
                if pool != expected_pool || observed_namespace != mount_namespace {
                    return Err(Error::Identity);
                }
                let bytes = |value| Bytes::new(i128::from(value)).map_err(|_| Error::Value);
                Ok(PoolProbe {
                    pool,
                    mount_namespace,
                    administrative_limit: bytes(reader.u64()?)?,
                    filesystem_ceiling: bytes(reader.u64()?)?,
                })
            }
        }),
        RequestOp::Audit {
            expected_pool,
            mount_namespace,
            after,
        } => {
            let cursor = read_optional_id(&mut reader)?.map(InstanceId);
            if cursor != after {
                return Err(Error::Identity);
            }
            let result = match read_status(&mut reader)? {
                Some(code) => Err(code),
                None => {
                    let pool = PoolId {
                        filesystem_uuid: reader.id()?,
                        directory_inode: read_nonzero_u64(&mut reader)?,
                    };
                    let observed_namespace = read_nonzero_u64(&mut reader)?;
                    if pool != expected_pool || observed_namespace != mount_namespace {
                        return Err(Error::Identity);
                    }
                    let mut entries = [None; AUDIT_PAGE_SIZE];
                    let count = usize::from(reader.u8()?);
                    let mut previous = after.map(|id| id.0);
                    for slot in entries.get_mut(..count).ok_or(Error::Value)? {
                        let instance = reader.id()?;
                        if previous.is_some_and(|previous| previous >= instance) {
                            return Err(Error::Identity);
                        }
                        *slot = Some(AuditEntry {
                            instance: InstanceId(instance),
                            filesystem_uuid: read_optional_id(&mut reader)?,
                        });
                        previous = Some(instance);
                    }
                    Ok(AuditPage {
                        pool,
                        mount_namespace,
                        entries,
                    })
                }
            };
            ReplyOp::Audit { after, result }
        }
    };
    reader.end()?;
    Ok(Reply { key, operation })
}
