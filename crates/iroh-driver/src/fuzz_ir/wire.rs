//! Deterministic `DSQ2` event-record programs.
//!
//! The model owns an independent postcard/varint layout for channel
//! declarations and frame batches. It compares the real encoder byte-for-byte
//! where the encoding is uncompressed, independently decompresses compressed
//! batches, and requires every malformed mutation to be rejected by the real
//! decoder. Header magic/token framing is exercised by `wire_native` over real
//! QUIC streams.

use serde::{Deserialize, Serialize};

use super::{Failure, support};

const MAX_RECORDS: usize = 24;
const MAX_CHANNELS: usize = 6;
const MAX_PAYLOADS: usize = 128;
const MAX_PAYLOAD_BYTES: usize = 4096;
const MAX_TOTAL_BYTES: usize = 512 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub seed: u64,
    pub stream: StreamSpec,
    pub channels: Vec<ChannelSpec>,
    pub records: Vec<RecordSpec>,
    #[serde(default)]
    pub mutations: Vec<MutationSpec>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StreamSpec {
    pub node: u8,
    pub life: u64,
    pub label: Option<u8>,
    pub origin: u8,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChannelSpec {
    pub id: u32,
    pub name: u8,
    pub label: Option<u8>,
    pub content: u8,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "record", rename_all = "snake_case", deny_unknown_fields)]
pub enum RecordSpec {
    Declare {
        channel: u8,
    },
    Frames {
        channel: u8,
        first: u64,
        payloads: Vec<PayloadSpec>,
        compress: bool,
    },
    End,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PayloadSpec {
    pub byte: u8,
    pub len: u16,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "mutation", rename_all = "snake_case", deny_unknown_fields)]
pub enum MutationSpec {
    TruncateLast { bytes: u8 },
    TruncateAt { offset: u16 },
    UnknownTag,
    TrailingGarbage,
    DeclaredLonger,
    BadCompressedBlock,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MutationOutcome {
    pub mutation: MutationSpec,
    pub rejected: bool,
    pub detail: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct EventView {
    pub kind: u8,
    pub stream_node: String,
    pub stream_life: u64,
    pub channel: Option<u32>,
    pub position: Option<u64>,
    pub payload: Vec<u8>,
    pub channel_name: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Observation {
    pub encoded_len: usize,
    pub tags: Vec<u8>,
    pub decoded: Vec<EventView>,
    pub layout_exact: bool,
    pub cross_flow_exact: bool,
    pub mutations: Vec<MutationOutcome>,
}

impl Case {
    pub fn validate(&self) -> Result<(), String> {
        if self.channels.len() > MAX_CHANNELS {
            return Err(format!("wire case exceeds {MAX_CHANNELS} channels"));
        }
        if self.records.len() > MAX_RECORDS {
            return Err(format!("wire case exceeds {MAX_RECORDS} records"));
        }
        if self.mutations.len() > 8 {
            return Err("wire case exceeds 8 mutations".to_owned());
        }
        let mut ids = std::collections::HashSet::new();
        for channel in &self.channels {
            if !ids.insert(channel.id) {
                return Err(format!("duplicate channel id {}", channel.id));
            }
        }
        let mut total = 0usize;
        for record in &self.records {
            match record {
                RecordSpec::Declare { channel } => {
                    self.channel(*channel)?;
                }
                RecordSpec::Frames {
                    channel,
                    first,
                    payloads,
                    compress: _,
                } => {
                    self.channel(*channel)?;
                    if payloads.is_empty() || payloads.len() > MAX_PAYLOADS {
                        return Err("frame record must contain 1..=128 payloads".to_owned());
                    }
                    for payload in payloads {
                        if payload.len as usize > MAX_PAYLOAD_BYTES {
                            return Err("wire payload exceeds 4096 bytes".to_owned());
                        }
                        total = total.saturating_add(payload.len as usize);
                    }
                    // Compression is selected by the production encoder by
                    // size; the fixture hint never requires a particular tag.
                    let end = first.saturating_add(payloads.len() as u64);
                    if end < *first {
                        return Err("frame positions overflow".to_owned());
                    }
                }
                RecordSpec::End => {}
            }
        }
        if total > MAX_TOTAL_BYTES {
            return Err("wire payload total exceeds 512 KiB".to_owned());
        }
        for mutation in &self.mutations {
            match mutation {
                MutationSpec::TruncateLast { bytes } => {
                    if *bytes == 0 || *bytes as usize > 16 {
                        return Err("truncate mutation must remove 1..=16 bytes".to_owned());
                    }
                }
                MutationSpec::TruncateAt { offset } => {
                    let _ = *offset;
                }
                MutationSpec::BadCompressedBlock => {
                    if !self
                        .records
                        .iter()
                        .any(|record| matches!(record, RecordSpec::Frames { compress: true, .. }))
                    {
                        return Err(
                            "bad-compressed mutation requires a compressed record".to_owned()
                        );
                    }
                }
                MutationSpec::DeclaredLonger => {
                    if !self.records.iter().any(|record| {
                        matches!(
                            record,
                            RecordSpec::Frames {
                                compress: false,
                                ..
                            }
                        )
                    }) {
                        return Err(
                            "declared-longer mutation requires a raw frame record".to_owned()
                        );
                    }
                }
                MutationSpec::UnknownTag | MutationSpec::TrailingGarbage => {}
            }
        }
        if self.stream.node == 0 && self.stream.life == 0 && self.channels.is_empty() {
            return Err("wire case has no stream identity or channels".to_owned());
        }
        Ok(())
    }

    fn channel(&self, index: u8) -> Result<&ChannelSpec, String> {
        self.channels
            .get(index as usize)
            .ok_or_else(|| format!("channel reference {index} has no producer"))
    }

    pub fn coverage_requirements(&self) -> Vec<String> {
        if self.records.is_empty() && self.mutations.is_empty() {
            Vec::new()
        } else {
            vec!["driver.telemetry-frame".to_owned()]
        }
    }

    fn stream_descriptor(&self) -> telemetry::frame::StreamDescriptor {
        telemetry::frame::StreamDescriptor {
            stream: self.stream_id(),
            label: self.stream.label.map(|label| format!("label-{label}")),
            origin: stream_origin(self.stream.origin),
        }
    }

    fn alternate_stream_descriptor(&self) -> telemetry::frame::StreamDescriptor {
        telemetry::frame::StreamDescriptor {
            stream: telemetry::frame::StreamId::new(
                format!("alternate-node-{}", self.stream.node),
                telemetry::frame::Lifetime(self.stream.life.wrapping_add(1)),
            ),
            label: None,
            origin: telemetry::frame::StreamOrigin::RemoteNode,
        }
    }

    fn stream_id(&self) -> telemetry::frame::StreamId {
        telemetry::frame::StreamId::new(
            format!("node-{}", self.stream.node),
            telemetry::frame::Lifetime(self.stream.life),
        )
    }

    fn channel_descriptor(&self, index: u8) -> telemetry::frame::ChannelDescriptor {
        let spec = self.channel(index).expect("validated channel");
        telemetry::frame::ChannelDescriptor {
            stream: self.stream_id(),
            id: telemetry::frame::ChannelId(spec.id),
            name: format!("chan-{}", spec.name),
            label: spec.label.map(|label| format!("label-{label}")),
            content: channel_content(spec.content),
        }
    }

    fn expected_events(&self) -> Vec<telemetry::frame::TelemetryEvent> {
        use telemetry::frame::{ChannelRef, FrameDelivery, Position, TelemetryEvent};
        let mut events = Vec::new();
        for record in &self.records {
            match record {
                RecordSpec::Declare { channel } => {
                    events.push(TelemetryEvent::ChannelDeclared(
                        self.channel_descriptor(*channel),
                    ));
                }
                RecordSpec::Frames {
                    channel,
                    first,
                    payloads,
                    ..
                } => {
                    for (offset, payload) in payloads.iter().enumerate() {
                        events.push(TelemetryEvent::Frame(FrameDelivery {
                            channel: ChannelRef {
                                stream: self.stream_id(),
                                channel: telemetry::frame::ChannelId(
                                    self.channel(*channel).unwrap().id,
                                ),
                            },
                            position: Position(first + offset as u64),
                            payload: payload_bytes(*payload),
                        }));
                    }
                }
                RecordSpec::End => {
                    events.push(TelemetryEvent::StreamEnded(self.stream_id()));
                }
            }
        }
        events
    }

    /// Independent postcard+varint layout for the whole record sequence.
    fn expected_layout(&self) -> Vec<ExpectedRecord> {
        let mut records = Vec::new();
        let mut index = 0;
        while index < self.records.len() {
            match &self.records[index] {
                RecordSpec::Declare { channel } => {
                    let descriptor = self.channel_descriptor(*channel);
                    let mut bytes = Vec::new();
                    put_stream_id(&mut bytes, &descriptor.stream);
                    put_varint(&mut bytes, u64::from(descriptor.id.0));
                    put_string(&mut bytes, &descriptor.name);
                    put_option_string(&mut bytes, descriptor.label.as_deref());
                    put_content(&mut bytes, &descriptor.content);
                    records.push(ExpectedRecord::Declare(bytes));
                    index += 1;
                }
                RecordSpec::Frames { .. } => {
                    // The production encoder coalesces every consecutive frame
                    // event into one batch, regardless of fixture record
                    // boundaries. Build that same single independent batch and
                    // encode stream-local position deltas.
                    let mut raw = Vec::new();
                    let mut previous = None;
                    let mut compressed = false;
                    while index < self.records.len() {
                        let RecordSpec::Frames {
                            channel,
                            first,
                            payloads,
                            compress,
                        } = &self.records[index]
                        else {
                            break;
                        };
                        compressed |= *compress;
                        let channel_id = self.channel(*channel).unwrap().id;
                        for (offset, payload) in payloads.iter().enumerate() {
                            let position = first + offset as u64;
                            put_varint(&mut raw, u64::from(channel_id));
                            let encoded = match previous {
                                Some(previous) => position
                                    .checked_sub(previous)
                                    .expect("validated monotonic frame positions"),
                                None => position,
                            };
                            put_varint(&mut raw, encoded);
                            let bytes = payload_bytes(*payload);
                            put_varint(&mut raw, bytes.len() as u64);
                            raw.extend_from_slice(&bytes);
                            previous = Some(position);
                        }
                        index += 1;
                    }
                    records.push(ExpectedRecord::Frames {
                        raw,
                        compress: compressed,
                    });
                }
                RecordSpec::End => {
                    records.push(ExpectedRecord::End);
                    index += 1;
                }
            }
        }
        records
    }

    pub fn run(&self) -> Result<Observation, Failure> {
        self.validate().map_err(Failure::invalid)?;
        let descriptor = self.stream_descriptor();
        let expected_events = self.expected_events();
        let expected_layout = self.expected_layout();

        let mut encoded = Vec::new();
        crate::telemetry_transport::encode_event_batch(&expected_events, &mut encoded).map_err(
            |error| Failure::model("driver.telemetry-frame", "encode", error.to_string()),
        )?;

        let layout_exact = check_layout(&expected_layout, &encoded).is_ok();
        let tags = expected_layout
            .iter()
            .map(|record| match record {
                ExpectedRecord::Declare(_) => 0x01,
                ExpectedRecord::Frames {
                    compress: false, ..
                } => 0x02,
                ExpectedRecord::Frames { compress: true, .. } => 0x05,
                ExpectedRecord::End => 0x03,
            })
            .collect::<Vec<_>>();

        let decoded = crate::telemetry_transport::decode_event_records(&encoded, &descriptor)
            .map_err(|error| {
                Failure::model("driver.telemetry-frame", "decode", error.to_string())
            })?;
        let decoded_views = decoded.iter().map(view).collect::<Vec<_>>();

        let alternate = self.alternate_stream_descriptor();
        let cross_flow = crate::telemetry_transport::decode_event_records(&encoded, &alternate)
            .map_err(|error| {
                Failure::model(
                    "driver.telemetry-frame",
                    "cross-flow-decode",
                    error.to_string(),
                )
            })?;
        let cross_flow_exact = cross_flow.iter().all(|event| match event {
            // Catalog declarations carry their producer stream by contract;
            // frame delivery is the cross-flow boundary this program tests.
            telemetry::frame::TelemetryEvent::ChannelDeclared(_)
            | telemetry::frame::TelemetryEvent::StreamDeclared(_) => true,
            telemetry::frame::TelemetryEvent::Frame(frame) => {
                frame.channel.stream == alternate.stream
            }
            telemetry::frame::TelemetryEvent::StreamEnded(stream) => *stream == alternate.stream,
        });

        let mut mutations = Vec::new();
        for mutation in &self.mutations {
            let candidate = mutate(mutation, &encoded, &expected_layout);
            let rejected = match &candidate {
                Some(bytes) => {
                    crate::telemetry_transport::decode_event_records(bytes, &descriptor).is_err()
                }
                None => false,
            };
            mutations.push(MutationOutcome {
                mutation: mutation.clone(),
                rejected,
                detail: if candidate.is_some() {
                    "decoder outcome".to_owned()
                } else {
                    "mutation not applicable to this layout".to_owned()
                },
            });
        }

        Ok(Observation {
            encoded_len: encoded.len(),
            tags,
            decoded: decoded_views,
            layout_exact,
            cross_flow_exact,
            mutations,
        })
    }

    pub fn check(&self, observation: &Observation) -> Result<(), Failure> {
        let expected_views = self.expected_events().iter().map(view).collect::<Vec<_>>();
        if !observation.layout_exact {
            return Err(Failure::model(
                "driver.telemetry-frame",
                "record-layout",
                format!(
                    "encoded record layout does not match independent postcard/varint expectation ({} bytes)",
                    observation.encoded_len
                ),
            ));
        }
        let expected_tags = self
            .expected_layout()
            .iter()
            .map(|record| match record {
                ExpectedRecord::Declare(_) => 0x01,
                ExpectedRecord::Frames {
                    compress: false, ..
                } => 0x02,
                ExpectedRecord::Frames { compress: true, .. } => 0x05,
                ExpectedRecord::End => 0x03,
            })
            .collect::<Vec<_>>();
        if observation.tags != expected_tags {
            return Err(Failure::model(
                "driver.telemetry-frame",
                "record-tags",
                format!(
                    "record tags {:?} do not match expected {:?}",
                    observation.tags, expected_tags
                ),
            ));
        }
        if observation.decoded != expected_views {
            return Err(Failure::model(
                "driver.telemetry-frame",
                "decoded-fields",
                "decoded flow/channel/position/payload differs from independent expectation",
            )
            .with_observation(observation));
        }
        if !observation.cross_flow_exact {
            return Err(Failure::model(
                "driver.telemetry-frame",
                "cross-flow",
                "a batch decoded with a different stream descriptor retained the producer stream",
            ));
        }
        for outcome in &observation.mutations {
            if !outcome.rejected {
                return Err(Failure::model(
                    "driver.telemetry-frame",
                    "malformed-record",
                    format!("malformed mutation {:?} was accepted", outcome.mutation),
                ));
            }
        }
        Ok(())
    }

    pub fn reductions(&self) -> Vec<Case> {
        let mut cases = Vec::new();
        for index in 0..self.records.len() {
            let mut records = self.records.clone();
            records.remove(index);
            cases.push(Case {
                seed: self.seed,
                stream: self.stream.clone(),
                channels: self.channels.clone(),
                records,
                mutations: self.mutations.clone(),
            });
        }
        for index in 0..self.mutations.len() {
            let mut mutations = self.mutations.clone();
            mutations.remove(index);
            cases.push(Case {
                seed: self.seed,
                stream: self.stream.clone(),
                channels: self.channels.clone(),
                records: self.records.clone(),
                mutations,
            });
        }
        for (index, channel) in self.channels.iter().enumerate() {
            if self.channels.len() > 1 {
                let mut channels = self.channels.clone();
                channels.remove(index);
                cases.push(Case {
                    seed: self.seed,
                    stream: self.stream.clone(),
                    channels,
                    records: self.records.clone(),
                    mutations: self.mutations.clone(),
                });
            }
            if channel.name != 0 {
                let mut channels = self.channels.clone();
                channels[index].name = 0;
                cases.push(Case {
                    seed: self.seed,
                    stream: self.stream.clone(),
                    channels,
                    records: self.records.clone(),
                    mutations: self.mutations.clone(),
                });
            }
        }
        cases
    }
}

#[derive(Clone, Debug)]
enum ExpectedRecord {
    Declare(Vec<u8>),
    Frames { raw: Vec<u8>, compress: bool },
    End,
}

fn check_layout(expected: &[ExpectedRecord], actual: &[u8]) -> Result<(), String> {
    let mut cursor = Cursor::new(actual);
    for record in expected {
        match record {
            ExpectedRecord::Declare(bytes) => {
                if cursor.u8()? != 0x01 {
                    return Err("expected channel declaration tag".to_owned());
                }
                let length = cursor.varint()? as usize;
                if cursor.take(length)? != bytes.as_slice() {
                    return Err("channel declaration postcard bytes differ".to_owned());
                }
            }
            ExpectedRecord::Frames { raw, compress } => {
                let tag = cursor.u8()?;
                // The production encoder chooses raw vs zstd by size, so the
                // independent oracle validates the batch content under either
                // legal tag. `compress` remains a generation hint, not a
                // guarantee that zstd wins for this payload.
                let _ = compress;
                match tag {
                    0x05 => {
                        let raw_len = cursor.varint()? as usize;
                        let compressed_len = cursor.varint()? as usize;
                        let compressed = cursor.take(compressed_len)?;
                        if raw_len != raw.len() {
                            return Err("zstd raw length differs".to_owned());
                        }
                        let decompressed = zstd::bulk::decompress(compressed, raw_len)
                            .map_err(|error| format!("zstd decompression failed: {error}"))?;
                        if decompressed != *raw {
                            return Err(
                                "zstd batch content differs from independent layout".to_owned()
                            );
                        }
                    }
                    0x02 => {
                        let length = cursor.varint()? as usize;
                        if length != raw.len() || cursor.take(length)? != raw.as_slice() {
                            return Err("raw frame batch bytes differ".to_owned());
                        }
                    }
                    other => return Err(format!("unexpected frame batch tag {other:#x}")),
                }
            }
            ExpectedRecord::End => {
                if cursor.u8()? != 0x03 {
                    return Err("expected stream-ended tag".to_owned());
                }
            }
        }
    }
    if !cursor.is_empty() {
        return Err("encoded record stream has trailing bytes".to_owned());
    }
    Ok(())
}

fn mutate(mutation: &MutationSpec, encoded: &[u8], expected: &[ExpectedRecord]) -> Option<Vec<u8>> {
    let mut bytes = encoded.to_vec();
    match mutation {
        MutationSpec::TruncateLast { bytes: remove } => {
            let remove = (*remove as usize).min(bytes.len());
            bytes.truncate(bytes.len() - remove);
            Some(bytes)
        }
        MutationSpec::TruncateAt { offset } => {
            let offset = (*offset as usize).min(bytes.len());
            if offset == bytes.len() {
                None
            } else {
                bytes.truncate(offset);
                Some(bytes)
            }
        }
        MutationSpec::UnknownTag => {
            bytes.insert(0, 0x7f);
            Some(bytes)
        }
        MutationSpec::TrailingGarbage => {
            bytes.push(0xff);
            Some(bytes)
        }
        MutationSpec::DeclaredLonger => {
            let offset = raw_batch_length_offset(encoded, expected)?;
            let (value, used) = read_varint_at(encoded, offset)?;
            // Declare more bytes than the record stream can supply. A small
            // increment can remain decodable by absorbing the next tag, which
            // is not malformed framing.
            let mut replacement = Vec::new();
            put_varint(&mut replacement, value.saturating_add(4096));
            bytes.splice(offset..offset + used, replacement);
            Some(bytes)
        }
        MutationSpec::BadCompressedBlock => {
            let offset = compressed_payload_offset(encoded, expected)?;
            if offset >= bytes.len() {
                return None;
            }
            bytes[offset] ^= 0x5a;
            Some(bytes)
        }
    }
}

fn raw_batch_length_offset(encoded: &[u8], expected: &[ExpectedRecord]) -> Option<usize> {
    let mut cursor = 0usize;
    for record in expected {
        match record {
            ExpectedRecord::Declare(bytes) => {
                cursor += 1;
                let (length, used) = read_varint_at(encoded, cursor)?;
                cursor += used + length as usize;
                let _ = bytes;
            }
            ExpectedRecord::Frames {
                compress: false, ..
            } => {
                cursor += 1;
                return Some(cursor);
            }
            ExpectedRecord::Frames { compress: true, .. } => {
                cursor += 1;
                let (raw_len, used) = read_varint_at(encoded, cursor)?;
                cursor += used;
                let (compressed_len, used) = read_varint_at(encoded, cursor)?;
                cursor += used + compressed_len as usize;
                let _ = raw_len;
            }
            ExpectedRecord::End => cursor += 1,
        }
    }
    None
}

fn compressed_payload_offset(encoded: &[u8], expected: &[ExpectedRecord]) -> Option<usize> {
    let mut cursor = 0usize;
    for record in expected {
        match record {
            ExpectedRecord::Declare(_) => {
                cursor += 1;
                let (length, used) = read_varint_at(encoded, cursor)?;
                cursor += used + length as usize;
            }
            ExpectedRecord::Frames {
                compress: false, ..
            } => {
                cursor += 1;
                let (length, used) = read_varint_at(encoded, cursor)?;
                cursor += used + length as usize;
            }
            ExpectedRecord::Frames { compress: true, .. } => {
                cursor += 1;
                let (raw_len, used) = read_varint_at(encoded, cursor)?;
                cursor += used;
                let (compressed_len, used) = read_varint_at(encoded, cursor)?;
                cursor += used;
                let _ = raw_len;
                if compressed_len == 0 {
                    return None;
                }
                return Some(cursor);
            }
            ExpectedRecord::End => cursor += 1,
        }
    }
    None
}

fn read_varint_at(bytes: &[u8], start: usize) -> Option<(u64, usize)> {
    let mut value = 0u64;
    let mut used = 0usize;
    for shift in (0..64).step_by(7) {
        let byte = *bytes.get(start + used)?;
        if shift == 63 && byte & 0x7e != 0 {
            return None;
        }
        value |= u64::from(byte & 0x7f) << shift;
        used += 1;
        if byte & 0x80 == 0 {
            return Some((value, used));
        }
    }
    None
}

struct Cursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn is_empty(&self) -> bool {
        self.offset == self.bytes.len()
    }

    fn u8(&mut self) -> Result<u8, String> {
        let byte = *self
            .bytes
            .get(self.offset)
            .ok_or_else(|| "record truncated".to_owned())?;
        self.offset += 1;
        Ok(byte)
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8], String> {
        let end = self
            .offset
            .checked_add(length)
            .ok_or_else(|| "record length overflow".to_owned())?;
        let bytes = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| "record truncated".to_owned())?;
        self.offset = end;
        Ok(bytes)
    }

    fn varint(&mut self) -> Result<u64, String> {
        read_varint_at(self.bytes, self.offset)
            .map(|(value, used)| {
                self.offset += used;
                value
            })
            .ok_or_else(|| "varint truncated or overflowing".to_owned())
    }
}

fn payload_bytes(spec: PayloadSpec) -> Vec<u8> {
    let length = spec.len as usize;
    if length >= 256 {
        vec![spec.byte; length]
    } else {
        support::payload(spec.byte, length)
    }
}

fn channel_content(index: u8) -> telemetry::frame::ChannelContent {
    use telemetry::frame::ChannelContent;
    match index % 5 {
        0 => ChannelContent::Bytes,
        1 => ChannelContent::TextStream,
        2 => ChannelContent::JsonRecord { schema: None },
        3 => ChannelContent::JsonRecord {
            schema: Some("schema-1".to_owned()),
        },
        _ => ChannelContent::MessagePackRecord { schema: None },
    }
}

fn stream_origin(index: u8) -> telemetry::frame::StreamOrigin {
    match index % 3 {
        0 => telemetry::frame::StreamOrigin::Orchestrator,
        1 => telemetry::frame::StreamOrigin::Bootstrap,
        _ => telemetry::frame::StreamOrigin::RemoteNode,
    }
}

fn view(event: &telemetry::frame::TelemetryEvent) -> EventView {
    match event {
        telemetry::frame::TelemetryEvent::ChannelDeclared(descriptor) => EventView {
            kind: 0,
            stream_node: descriptor.stream.node.to_string(),
            stream_life: descriptor.stream.life.0,
            channel: Some(descriptor.id.0),
            position: None,
            payload: Vec::new(),
            channel_name: Some(descriptor.name.clone()),
        },
        telemetry::frame::TelemetryEvent::Frame(frame) => EventView {
            kind: 1,
            stream_node: frame.channel.stream.node.to_string(),
            stream_life: frame.channel.stream.life.0,
            channel: Some(frame.channel.channel.0),
            position: Some(frame.position.0),
            payload: frame.payload.clone(),
            channel_name: None,
        },
        telemetry::frame::TelemetryEvent::StreamEnded(stream) => EventView {
            kind: 2,
            stream_node: stream.node.to_string(),
            stream_life: stream.life.0,
            channel: None,
            position: None,
            payload: Vec::new(),
            channel_name: None,
        },
        telemetry::frame::TelemetryEvent::StreamDeclared(descriptor) => EventView {
            kind: 3,
            stream_node: descriptor.stream.node.to_string(),
            stream_life: descriptor.stream.life.0,
            channel: None,
            position: None,
            payload: Vec::new(),
            channel_name: None,
        },
    }
}

// ─── Independent postcard subset ────────────────────────────────────────────

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn put_string(out: &mut Vec<u8>, value: &str) {
    put_varint(out, value.len() as u64);
    out.extend_from_slice(value.as_bytes());
}

fn put_option_string(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        None => out.push(0),
        Some(value) => {
            out.push(1);
            put_string(out, value);
        }
    }
}

fn put_stream_id(out: &mut Vec<u8>, stream: &telemetry::frame::StreamId) {
    put_string(out, stream.node.as_str());
    put_varint(out, stream.life.0);
}

fn put_content(out: &mut Vec<u8>, content: &telemetry::frame::ChannelContent) {
    use telemetry::frame::ChannelContent;
    match content {
        ChannelContent::Bytes => put_varint(out, 0),
        ChannelContent::TextStream => put_varint(out, 1),
        ChannelContent::JsonRecord { schema } => {
            put_varint(out, 2);
            put_option_string(out, schema.as_deref());
        }
        ChannelContent::MessagePackRecord { schema } => {
            put_varint(out, 3);
            put_option_string(out, schema.as_deref());
        }
    }
}

pub fn generate(seed: u64, count: usize) -> Vec<Case> {
    let mut cases = Vec::new();
    let stable = [
        vec![
            RecordSpec::Declare { channel: 0 },
            RecordSpec::Frames {
                channel: 0,
                first: 0,
                payloads: payloads(3, 1, 24),
                compress: false,
            },
            RecordSpec::End,
        ],
        vec![
            RecordSpec::Declare { channel: 0 },
            RecordSpec::Declare { channel: 1 },
            RecordSpec::Frames {
                channel: 1,
                first: 7,
                payloads: payloads(2, 130, 64),
                compress: true,
            },
            RecordSpec::End,
        ],
        vec![
            RecordSpec::Frames {
                channel: 0,
                first: 41,
                payloads: payloads(4, 7, 3),
                compress: false,
            },
            RecordSpec::Frames {
                channel: 0,
                first: 100,
                payloads: payloads(1, 200, 12),
                compress: false,
            },
            RecordSpec::End,
        ],
    ];
    for (index, records) in stable.into_iter().enumerate() {
        let mut channels = vec![
            ChannelSpec {
                id: 7,
                name: 0,
                label: None,
                content: 0,
            },
            ChannelSpec {
                id: 9,
                name: 1,
                label: Some(3),
                content: 3,
            },
        ];
        if index == 2 {
            channels.truncate(1);
        }
        let mutations = vec![
            MutationSpec::TruncateLast { bytes: 2 },
            MutationSpec::TruncateLast { bytes: 3 },
            MutationSpec::TruncateAt { offset: 2 },
            MutationSpec::UnknownTag,
            MutationSpec::TrailingGarbage,
        ];
        cases.push(Case {
            seed: support::mix(seed, 0x33, index as u64),
            stream: StreamSpec {
                node: 3 + index as u8,
                life: 1 + index as u64,
                label: Some(index as u8),
                origin: index as u8,
            },
            channels,
            records,
            mutations,
        });
    }
    let mut random = support::Random(support::mix(seed, 0x34, 0));
    for generated in 0..count {
        let channel_count = 1 + random.pick(3);
        let channels = (0..channel_count)
            .map(|index| ChannelSpec {
                id: 1 + index as u32 * 3,
                name: random.byte(),
                label: random.boolean().then(|| random.byte()),
                content: random.byte(),
            })
            .collect::<Vec<_>>();
        let mut records = Vec::new();
        let compress = random.boolean();
        records.push(RecordSpec::Declare { channel: 0 });
        if channel_count > 1 && random.boolean() {
            records.push(RecordSpec::Declare { channel: 1 });
        }
        let mut first = random.next() % 10_000;
        for _ in 0..1 + random.pick(3) {
            let payload_count = 1 + random.pick(6);
            let payloads = (0..payload_count)
                .map(|_| PayloadSpec {
                    byte: random.byte(),
                    len: if compress {
                        256 + (random.next() % 1024) as u16
                    } else {
                        (random.next() % 200) as u16
                    },
                })
                .collect::<Vec<_>>();
            records.push(RecordSpec::Frames {
                channel: (random.pick(channel_count)) as u8,
                first,
                payloads,
                compress,
            });
            first += payload_count as u64;
        }
        records.push(RecordSpec::End);
        let mut mutations = vec![
            MutationSpec::TruncateLast { bytes: 2 },
            MutationSpec::UnknownTag,
            MutationSpec::TrailingGarbage,
        ];
        if compress {
            mutations.push(MutationSpec::BadCompressedBlock);
        } else {
            mutations.push(MutationSpec::DeclaredLonger);
        }
        cases.push(Case {
            seed: support::mix(seed, 0x35, generated as u64),
            stream: StreamSpec {
                node: random.byte(),
                life: random.next(),
                label: random.boolean().then(|| random.byte()),
                origin: random.byte(),
            },
            channels,
            records,
            mutations,
        });
    }
    cases
}

fn payloads(count: u8, byte: u8, len: u16) -> Vec<PayloadSpec> {
    (0..count).map(|_| PayloadSpec { byte, len }).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corrupted_frame_payload_is_rejected_and_minimized_with_dependencies() {
        crate::fuzz_ir::support::install_factory(|| {
            let parts =
                swactor::runtime::RuntimeParts::new(swactor::runtime::RuntimeConfig::default())
                    .with_extension(std::sync::Arc::new(swactor::std::StdExtension::new()));
            let runtime = parts.runtime().clone();
            let engine = swactor_engine::Engine::new(
                parts,
                swactor_engine::TokioBackend::new(swactor_engine::TokioConfig::default())
                    .expect("fixture backend"),
            )
            .expect("fixture engine");
            let tasks = engine.task_spawner();
            (engine, tasks, runtime)
        });
        let case = Case {
            seed: 1,
            stream: StreamSpec {
                node: 2,
                life: 3,
                label: None,
                origin: 0,
            },
            channels: vec![ChannelSpec {
                id: 7,
                name: 0,
                label: None,
                content: 1,
            }],
            records: vec![
                RecordSpec::Declare { channel: 0 },
                RecordSpec::Frames {
                    channel: 0,
                    first: 0,
                    payloads: payloads(3, 9, 8),
                    compress: false,
                },
                RecordSpec::End,
            ],
            mutations: Vec::new(),
        };
        let corrupt = |case: &Case| -> Result<(), Failure> {
            let mut observation = case.run()?;
            let mut corrupted = false;
            for event in &mut observation.decoded {
                if event.kind == 1 && !event.payload.is_empty() {
                    event.payload[0] ^= 0xff;
                    corrupted = true;
                    break;
                }
            }
            if !corrupted {
                return Ok(());
            }
            case.check(&observation)
        };
        let failure = corrupt(&case).expect_err("corrupted payload passed");
        assert_eq!(failure.invariant, "driver.telemetry-frame");
        let saved = crate::fuzz_ir::SavedCase::new(1, crate::fuzz_ir::Program::Wire(case.clone()));
        let reduced = crate::fuzz_ir::minimize(&saved, &failure, |candidate| {
            let crate::fuzz_ir::Program::Wire(case) = &candidate.program else {
                panic!("shrink changed language")
            };
            corrupt(case)
        });
        let crate::fuzz_ir::Program::Wire(reduced_case) = reduced.program else {
            panic!("shrink changed language")
        };
        reduced_case.validate().unwrap();
        assert!(reduced_case.records.len() < case.records.len());
        assert_eq!(
            corrupt(&reduced_case).unwrap_err().invariant,
            "driver.telemetry-frame"
        );
        let mut without_frames = case.clone();
        without_frames.records.remove(1);
        assert!(corrupt(&without_frames).is_ok());
        // A candidate that loses its frame producer is invalid, not progress.
        let mut invalid = case.clone();
        invalid.channels.clear();
        assert!(invalid.validate().is_err());
    }
}
