//! Private machine wire contracts. Framing and correlation are not peer authentication
//! or proof that any native effect has settled.

use std::fmt;

pub mod init;
pub mod workspace;

pub const MAX_CONTROL_FRAME: usize = 16 * 1024;
pub const MAX_DATA_PAYLOAD: usize = 4096;
pub const MAX_OUTPUT_CREDIT: u8 = 64;

const PREFIX_BYTES: usize = 2;
pub const HEADER_BYTES: usize = PREFIX_BYTES + 2 + 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Length,
    Version,
    Tag,
    Truncated,
    Trailing,
    Identity,
    Value,
    Utf8,
    Argv,
    Sequence,
    Buffer,
    Closed,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Length => "invalid machine frame length",
            Self::Version => "unsupported machine protocol version",
            Self::Tag => "unexpected machine frame variant",
            Self::Truncated => "truncated machine frame",
            Self::Trailing => "trailing bytes in machine frame",
            Self::Identity => "invalid or mismatched machine identity",
            Self::Value => "invalid machine frame field",
            Self::Utf8 => "invalid UTF-8 in machine frame",
            Self::Argv => "invalid machine command arguments",
            Self::Sequence => "illegal machine control sequence",
            Self::Buffer => "machine frame does not fit in output buffer",
            Self::Closed => "machine protocol stream is closed",
        })
    }
}

impl std::error::Error for Error {}

fn frame_len(prefix: [u8; PREFIX_BYTES], max: usize) -> Result<usize, Error> {
    let len = usize::from(u16::from_le_bytes(prefix)) + PREFIX_BYTES;
    if !(HEADER_BYTES..=max).contains(&len) {
        return Err(Error::Length);
    }
    Ok(len)
}

/// One bounded partial frame per stream. Complete frames in the input are borrowed
/// directly; only a frame spanning inputs uses the scratch buffer. A bad length is
/// fatal and leaves the unconsumed suffix uninterpreted.
#[derive(Debug)]
pub struct Decoder<const MAX: usize> {
    scratch: [u8; MAX],
    filled: usize,
    failed: bool,
}

impl<const MAX: usize> Decoder<MAX> {
    pub const fn new() -> Self {
        assert!(MAX >= HEADER_BYTES && MAX <= MAX_CONTROL_FRAME);
        Self {
            scratch: [0; MAX],
            filled: 0,
            failed: false,
        }
    }

    /// Consume at most one frame; call again with the remaining slice to drain a batch.
    /// Pass each returned frame to the direction-specific decoder before dispatch.
    pub fn push<'a, 'b: 'a>(&'a mut self, input: &mut &'b [u8]) -> Result<Option<&'a [u8]>, Error> {
        if self.failed {
            return Err(Error::Closed);
        }
        if self.filled == 0 && input.len() >= PREFIX_BYTES {
            let len = self.checked_len([input[0], input[1]])?;
            if input.len() >= len {
                return Ok(Some(input.split_off(..len).unwrap()));
            }
            self.fill(input, len);
            return Ok(None);
        }
        self.fill(input, PREFIX_BYTES);
        if self.filled < PREFIX_BYTES {
            return Ok(None);
        }
        let len = self.checked_len([self.scratch[0], self.scratch[1]])?;
        self.fill(input, len);
        if self.filled < len {
            return Ok(None);
        }
        self.filled = 0;
        Ok(Some(&self.scratch[..len]))
    }

    /// True when `push` consumed input into `scratch` for a frame that is not
    /// complete yet. An empty input slice does not imply a frame boundary.
    pub fn pending(&self) -> bool {
        self.filled != 0
    }

    /// Call at EOF. A clean frame boundary is not an Exec terminal or workspace receipt.
    pub fn finish(&self) -> Result<(), Error> {
        if self.failed {
            Err(Error::Closed)
        } else if self.filled != 0 {
            Err(Error::Truncated)
        } else {
            Ok(())
        }
    }

    fn checked_len(&mut self, prefix: [u8; PREFIX_BYTES]) -> Result<usize, Error> {
        frame_len(prefix, MAX).inspect_err(|_| self.failed = true)
    }

    fn fill(&mut self, input: &mut &[u8], target: usize) {
        if self.filled < target {
            let count = (target - self.filled).min(input.len());
            let end = self.filled + count;
            self.scratch[self.filled..end].copy_from_slice(input.split_off(..count).unwrap());
            self.filled = end;
        }
    }
}

impl<const MAX: usize> Default for Decoder<MAX> {
    fn default() -> Self {
        Self::new()
    }
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], Error> {
        self.0.split_off(..n).ok_or(Error::Truncated)
    }

    fn rest(&mut self) -> &'a [u8] {
        std::mem::take(&mut self.0)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], Error> {
        Ok(*self.take(N)?.first_chunk().unwrap())
    }

    fn u8(&mut self) -> Result<u8, Error> {
        Ok(self.array::<1>()?[0])
    }

    fn u16(&mut self) -> Result<u16, Error> {
        Ok(u16::from_le_bytes(self.array()?))
    }

    fn u32(&mut self) -> Result<u32, Error> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64, Error> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    fn positive(&mut self) -> Result<i64, Error> {
        let n = i64::try_from(self.u64()?).map_err(|_| Error::Value)?;
        (n > 0).then_some(n).ok_or(Error::Value)
    }

    fn id(&mut self) -> Result<[u8; 16], Error> {
        check_id(self.array()?)
    }

    fn end(self) -> Result<(), Error> {
        self.0.is_empty().then_some(()).ok_or(Error::Trailing)
    }
}

struct Writer<'a> {
    out: &'a mut [u8],
    pos: usize,
    max: usize,
}

impl Writer<'_> {
    fn put(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let end = self.pos.checked_add(bytes.len()).ok_or(Error::Length)?;
        if end > self.max {
            return Err(Error::Length);
        }
        self.out
            .get_mut(self.pos..end)
            .ok_or(Error::Buffer)?
            .copy_from_slice(bytes);
        self.pos = end;
        Ok(())
    }

    fn u8(&mut self, n: u8) -> Result<(), Error> {
        self.put(&[n])
    }

    fn u16(&mut self, n: u16) -> Result<(), Error> {
        self.put(&n.to_le_bytes())
    }

    fn u32(&mut self, n: u32) -> Result<(), Error> {
        self.put(&n.to_le_bytes())
    }

    fn u64(&mut self, n: u64) -> Result<(), Error> {
        self.put(&n.to_le_bytes())
    }

    fn positive(&mut self, n: i64) -> Result<(), Error> {
        if n <= 0 {
            return Err(Error::Value);
        }
        self.put(&n.to_le_bytes())
    }

    fn id(&mut self, id: [u8; 16]) -> Result<(), Error> {
        self.put(&check_id(id)?)
    }

    fn position(&self) -> usize {
        self.pos
    }

    fn patch_u16(&mut self, at: usize, n: u16) {
        self.out[at..at + 2].copy_from_slice(&n.to_le_bytes());
    }
}

fn check_id(id: [u8; 16]) -> Result<[u8; 16], Error> {
    (id != [0; 16]).then_some(id).ok_or(Error::Identity)
}

fn encode(
    out: &mut [u8],
    version: u16,
    tag: u8,
    max: usize,
    body: impl FnOnce(&mut Writer<'_>) -> Result<(), Error>,
) -> Result<&[u8], Error> {
    if out.len() < HEADER_BYTES {
        return Err(Error::Buffer);
    }
    let mut writer = Writer {
        out,
        pos: HEADER_BYTES,
        max,
    };
    body(&mut writer)?;
    let len = writer.position();
    writer.patch_u16(0, u16::try_from(len - PREFIX_BYTES).unwrap());
    writer.patch_u16(PREFIX_BYTES, version);
    writer.out[HEADER_BYTES - 1] = tag;
    Ok(&out[..len])
}

fn decode(frame: &[u8], version: u16, max: usize) -> Result<(u8, Reader<'_>), Error> {
    let prefix = frame.first_chunk().ok_or(Error::Truncated)?;
    let len = frame_len(*prefix, max)?;
    match frame.len().cmp(&len) {
        std::cmp::Ordering::Less => return Err(Error::Truncated),
        std::cmp::Ordering::Greater => return Err(Error::Trailing),
        std::cmp::Ordering::Equal => (),
    }
    let mut reader = Reader(&frame[PREFIX_BYTES..]);
    if reader.u16()? != version {
        return Err(Error::Version);
    }
    let tag = reader.u8()?;
    Ok((tag, reader))
}
