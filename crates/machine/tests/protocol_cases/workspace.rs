use swactor_machine::model::{Bytes, InstanceId, StoreId};
use swactor_machine::protocol::workspace::{
    AUDIT_PAGE_SIZE, AuditEntry, AuditPage, Failure, FailureCode, FileId, Inventory, JournalState,
    Key, LoopId, MAX_FRAME, MountId, Mutation, Observation as O, PoolId, PoolProbe, Reply, ReplyOp,
    Request, RequestOp, decode_reply, decode_request, encode_reply, encode_request,
};
use swactor_machine::protocol::{Decoder, Error};

const KEY: Key = Key {
    store: StoreId::from_bytes([0x11; 16]),
    owner_epoch: 0x302,
    sequence: 0x504,
};
const INSTANCE: InstanceId = InstanceId([0x22; 16]);
const IMAGE: u64 = 64 * 1024 * 1024;
const POOL: PoolId = PoolId {
    filesystem_uuid: [0x33; 16],
    directory_inode: 0x706,
};
const FILE: FileId = FileId {
    filesystem_uuid: [0x33; 16],
    inode: 0x908,
};

struct Exchange {
    request: Request,
    request_bytes: Vec<u8>,
    reply: Reply,
    reply_bytes: Vec<u8>,
}

// Independent wire fixtures: the first two bytes are literal body lengths,
// and all values, byte ordering, and discriminants are specified here.
fn golden(header: [u8; 5], per_instance: bool, tail: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::from(header);
    bytes.extend_from_slice(&[0x11; 16]);
    bytes.extend_from_slice(&[2, 3, 0, 0, 0, 0, 0, 0]);
    bytes.extend_from_slice(&[4, 5, 0, 0, 0, 0, 0, 0]);
    if per_instance {
        bytes.extend_from_slice(&[0x22; 16]);
    }
    bytes.extend_from_slice(tail);
    bytes
}

fn fence() -> Exchange {
    Exchange {
        request: Request {
            key: KEY,
            operation: RequestOp::Fence,
        },
        request_bytes: golden([0x23, 0, 1, 0, 0x40], false, &[]),
        reply: Reply {
            key: KEY,
            operation: ReplyOp::Fence(Ok(())),
        },
        reply_bytes: golden([0x24, 0, 1, 0, 0x48], false, &[0]),
    }
}

fn prepare() -> Exchange {
    let mut tail = vec![0, 0, 0, 4, 0, 0, 0, 0];
    tail.extend_from_slice(&[0x33; 16]);
    tail.extend_from_slice(&[6, 7, 0, 0, 0, 0, 0, 0]);
    Exchange {
        request: Request {
            key: KEY,
            operation: RequestOp::Prepare {
                instance: INSTANCE,
                size: Bytes::new(i128::from(IMAGE)).unwrap(),
                expected_pool: POOL,
            },
        },
        request_bytes: golden([0x53, 0, 1, 0, 0x41], true, &tail),
        reply: Reply {
            key: KEY,
            operation: ReplyOp::Prepare(
                INSTANCE,
                Ok(Inventory {
                    journal: O::Present(JournalState::Prepared),
                    outstanding_prepare: O::Absent,
                    outstanding_remove: O::Absent,
                    file: O::Present(FILE),
                    ..Inventory::default()
                }),
            ),
        },
        reply_bytes: {
            let mut tail = vec![0, 2, 2, 1, 1, 2];
            tail.extend_from_slice(&[0x33; 16]);
            tail.extend_from_slice(&[8, 9, 0, 0, 0, 0, 0, 0]);
            tail.extend_from_slice(&[0; 5]);
            golden([0x56, 0, 1, 0, 0x49], true, &tail)
        },
    }
}

fn inspect() -> Exchange {
    let mut tail = vec![1, 7, 2, 1, 2];
    tail.extend_from_slice(&[1, 3, 0, 0, 0, 0, 0, 0]);
    tail.extend_from_slice(&[3, 5, 0, 0, 0, 0, 0, 0]);
    tail.extend_from_slice(&[0, 2]);
    tail.extend_from_slice(&[0x33; 16]);
    tail.extend_from_slice(&[8, 9, 0, 0, 0, 0, 0, 0]);
    tail.extend_from_slice(&[3, 2, 10, 11, 0, 0, 0, 0, 0, 0, 12, 13, 0, 0, 0, 0, 0, 0]);
    tail.extend_from_slice(&[2, 7, 0, 0, 0, 0, 0, 0, 0, 2]);
    tail.extend_from_slice(&[0x33; 16]);
    tail.extend_from_slice(&[8, 9, 0, 0, 0, 0, 0, 0]);
    tail.extend_from_slice(&[2, 1, 0, 0, 0]);
    Exchange {
        request: Request {
            key: KEY,
            operation: RequestOp::Inspect(INSTANCE),
        },
        request_bytes: golden([0x33, 0, 1, 0, 0x42], true, &[]),
        reply: Reply {
            key: KEY,
            operation: ReplyOp::Inspect(
                INSTANCE,
                Err(Failure {
                    code: FailureCode::Unavailable,
                    inventory: Inventory {
                        journal: O::Present(JournalState::Preparing),
                        outstanding_prepare: O::Present(Mutation {
                            owner_epoch: 0x301,
                            sequence: 0x503,
                        }),
                        outstanding_remove: O::Unknown,
                        file: O::Present(FILE),
                        filesystem_uuid: O::Error,
                        mount: O::Present(MountId {
                            namespace_inode: 0xb0a,
                            mount_id: 0xd0c,
                        }),
                        loop_device: O::Present(LoopId { major: 7, minor: 0 }),
                        loop_backing: O::Present(FILE),
                        open_image_references: O::Present(1),
                    },
                }),
            ),
        },
        reply_bytes: golden([0x9b, 0, 1, 0, 0x4a], true, &tail),
    }
}

fn remove() -> Exchange {
    Exchange {
        request: Request {
            key: KEY,
            operation: RequestOp::Remove(INSTANCE),
        },
        request_bytes: golden([0x33, 0, 1, 0, 0x43], true, &[]),
        reply: Reply {
            key: KEY,
            operation: ReplyOp::Remove(
                INSTANCE,
                Ok(Inventory {
                    journal: O::Present(JournalState::Removed),
                    outstanding_prepare: O::Absent,
                    outstanding_remove: O::Absent,
                    file: O::Absent,
                    filesystem_uuid: O::Absent,
                    mount: O::Absent,
                    loop_device: O::Absent,
                    loop_backing: O::Absent,
                    open_image_references: O::Absent,
                }),
            ),
        },
        reply_bytes: golden(
            [0x3e, 0, 1, 0, 0x4b],
            true,
            &[0, 2, 4, 1, 1, 1, 1, 1, 1, 1, 1],
        ),
    }
}

fn remove_checked(expected_uuid: Option<[u8; 16]>) -> Exchange {
    let mut exchange = remove();
    exchange.request.operation = RequestOp::RemoveChecked {
        instance: INSTANCE,
        expected_pool: POOL,
        expected_uuid,
    };
    let mut tail = Vec::from([0x33; 16]);
    tail.extend_from_slice(&[6, 7, 0, 0, 0, 0, 0, 0]);
    let body_len = if let Some(uuid) = expected_uuid {
        tail.push(1);
        tail.extend_from_slice(&uuid);
        0x5c
    } else {
        tail.push(0);
        0x4c
    };
    exchange.request_bytes = golden([body_len, 0, 1, 0, 0x46], true, &tail);
    exchange
}

#[test]
fn workspace_checked_remove_rejects_invalid_identities_and_option_encodings() {
    let exchange = remove_checked(Some([0x44; 16]));
    for range in [37..53, 53..69, 69..77, 78..94] {
        let mut bytes = exchange.request_bytes.clone();
        bytes[range].fill(0);
        assert_eq!(decode_request(&bytes), Err(Error::Identity));
    }
    let mut bytes = exchange.request_bytes;
    bytes[77] = 2;
    assert_eq!(decode_request(&bytes), Err(Error::Value));
    bytes[77] = 0;
    assert_eq!(decode_request(&bytes), Err(Error::Trailing));
    assert_eq!(
        encode_request(&mut [0; 93], &exchange.request),
        Err(Error::Buffer)
    );
    let bad_uuid = remove_checked(Some([0; 16])).request;
    assert_eq!(
        encode_request(&mut [0; MAX_FRAME], &bad_uuid),
        Err(Error::Identity)
    );
}

#[test]
fn workspace_checked_remove_reply_binds_correlation_and_decodes_failure() {
    let exchange = remove_checked(Some([0x44; 16]));
    let failure = Reply {
        key: KEY,
        operation: ReplyOp::Remove(
            INSTANCE,
            Err(Failure {
                code: FailureCode::OwnershipMismatch,
                inventory: Inventory::default(),
            }),
        ),
    };
    let bytes = golden(
        [0x3e, 0, 1, 0, 0x4b],
        true,
        &[1, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0],
    );
    assert_eq!(
        encode_reply(&mut [0; MAX_FRAME], &failure),
        Ok(bytes.as_slice())
    );
    assert_eq!(decode_reply(&bytes, &exchange.request), Ok(failure));
    // Includes a Remove reply for the same instance but another sequence.
    for (offset, value) in [(4, 0x4a), (5, 0x12), (21, 3), (29, 5), (37, 0x23)] {
        let mut wrong = bytes.clone();
        wrong[offset] = value;
        assert_eq!(
            decode_reply(&wrong, &exchange.request),
            Err(Error::Identity)
        );
    }
    for offset in [53, 54] {
        let mut wrong = bytes.clone();
        wrong[offset] = 0xff;
        assert_eq!(decode_reply(&wrong, &exchange.request), Err(Error::Value));
    }
}

fn probe() -> Exchange {
    let mut tail = Vec::from([0x33; 16]);
    tail.extend_from_slice(&[6, 7, 0, 0, 0, 0, 0, 0]);
    tail.extend_from_slice(&[9, 3, 0, 0, 0, 0, 0, 0]);
    let request_bytes = golden([0x43, 0, 1, 0, 0x44], false, &tail);
    tail.insert(0, 0);
    tail.extend_from_slice(&[1, 0, 0, 0, 0, 0, 32, 0]);
    tail.extend_from_slice(&[0xff; 7]);
    tail.push(0x7f);
    Exchange {
        request: Request {
            key: KEY,
            operation: RequestOp::Probe {
                expected_pool: POOL,
                mount_namespace: 0x309,
            },
        },
        request_bytes,
        reply: Reply {
            key: KEY,
            operation: ReplyOp::Probe(Ok(PoolProbe {
                pool: POOL,
                mount_namespace: 0x309,
                administrative_limit: Bytes::new((1_i128 << 53) + 1).unwrap(),
                filesystem_ceiling: Bytes::new(i128::from(i64::MAX)).unwrap(),
            })),
        },
        reply_bytes: golden([0x54, 0, 1, 0, 0x4c], false, &tail),
    }
}

#[test]
fn m07_workspace_probe_binds_pool_namespace_and_checked_limits() {
    let exchange = probe();
    for offset in [38, 54, 62] {
        let mut wrong = exchange.reply_bytes.clone();
        wrong[offset] ^= 1;
        assert_eq!(
            decode_reply(&wrong, &exchange.request),
            Err(Error::Identity)
        );
    }
    for offset in [77, 85] {
        let mut overflow = exchange.reply_bytes.clone();
        overflow[offset] |= 0x80;
        assert_eq!(
            decode_reply(&overflow, &exchange.request),
            Err(Error::Value)
        );
    }
}

fn audit() -> Exchange {
    let mut scope = Vec::from([0x33; 16]);
    scope.extend_from_slice(&[6, 7, 0, 0, 0, 0, 0, 0]);
    scope.extend_from_slice(&[9, 3, 0, 0, 0, 0, 0, 0]);
    let mut cursor = Vec::from([1]);
    cursor.extend_from_slice(&[0x22; 16]);
    let mut request = scope.clone();
    request.extend_from_slice(&cursor);
    let mut reply = cursor;
    reply.push(0);
    reply.extend_from_slice(&scope);
    reply.push(1);
    reply.extend_from_slice(&[0x23; 16]);
    reply.push(1);
    reply.extend_from_slice(&[0x44; 16]);
    let mut entries = [None; AUDIT_PAGE_SIZE];
    entries[0] = Some(AuditEntry {
        instance: InstanceId([0x23; 16]),
        filesystem_uuid: Some([0x44; 16]),
    });
    Exchange {
        request: Request {
            key: KEY,
            operation: RequestOp::Audit {
                expected_pool: POOL,
                mount_namespace: 0x309,
                after: Some(INSTANCE),
            },
        },
        request_bytes: golden([0x54, 0, 1, 0, 0x47], false, &request),
        reply: Reply {
            key: KEY,
            operation: ReplyOp::Audit {
                after: Some(INSTANCE),
                result: Ok(AuditPage {
                    pool: POOL,
                    mount_namespace: 0x309,
                    entries,
                }),
            },
        },
        reply_bytes: golden([0x77, 0, 1, 0, 0x4f], false, &reply),
    }
}

#[test]
fn recovery_audit_correlates_cursor_and_scope_and_rejects_nonprogress() {
    let Exchange {
        request,
        reply_bytes,
        ..
    } = audit();
    for offset in [5, 21, 29, 38, 55, 71, 79] {
        let mut wrong = reply_bytes.clone();
        wrong[offset] ^= 1;
        assert_eq!(decode_reply(&wrong, &request), Err(Error::Identity));
    }
    let mut stalled = reply_bytes.clone();
    stalled[88..104].fill(0x22);
    assert_eq!(decode_reply(&stalled, &request), Err(Error::Identity));

    let mut duplicate = reply_bytes.clone();
    duplicate[87] = 2;
    duplicate.extend_from_slice(&reply_bytes[88..]);
    resize_prefix(&mut duplicate);
    assert_eq!(decode_reply(&duplicate, &request), Err(Error::Identity));

    let mut excess = reply_bytes;
    excess[87] = (AUDIT_PAGE_SIZE + 1) as u8;
    assert_eq!(decode_reply(&excess, &request), Err(Error::Value));
}

fn resize_prefix(frame: &mut [u8]) {
    let size = u16::try_from(frame.len() - 2).unwrap();
    frame[..2].copy_from_slice(&size.to_le_bytes());
}

#[test]
fn p02_workspace_golden_frames_and_all_strict_prefixes() {
    let mut out = [0; MAX_FRAME];
    for exchange in [
        fence(),
        prepare(),
        inspect(),
        remove(),
        probe(),
        audit(),
        remove_checked(None),
        remove_checked(Some([0x44; 16])),
    ] {
        assert_eq!(
            encode_request(&mut out, &exchange.request),
            Ok(exchange.request_bytes.as_slice())
        );
        assert_eq!(
            encode_reply(&mut out, &exchange.reply),
            Ok(exchange.reply_bytes.as_slice())
        );
        assert_eq!(
            decode_request(&exchange.request_bytes),
            Ok(exchange.request)
        );
        assert_eq!(
            decode_reply(&exchange.reply_bytes, &exchange.request),
            Ok(exchange.reply)
        );

        for (frame, is_reply) in [
            (&exchange.request_bytes, false),
            (&exchange.reply_bytes, true),
        ] {
            let check_truncated = |bytes: &[u8]| {
                if is_reply {
                    assert_eq!(
                        decode_reply(bytes, &exchange.request),
                        Err(Error::Truncated)
                    );
                } else {
                    assert_eq!(decode_request(bytes), Err(Error::Truncated));
                }
            };
            for len in 0..frame.len() {
                let mut prefix = &frame[..len];
                check_truncated(prefix);
                let mut decoder = Decoder::<MAX_FRAME>::new();
                assert_eq!(decoder.push(&mut prefix), Ok(None));
                assert!(prefix.is_empty());
                assert_eq!(
                    decoder.finish(),
                    if len == 0 {
                        Ok(())
                    } else {
                        Err(Error::Truncated)
                    }
                );
                if len >= 5 {
                    // Also make truncation invisible to the length prefix so
                    // that the direction-specific reader has to catch it.
                    let mut shortened = frame[..len].to_vec();
                    resize_prefix(&mut shortened);
                    check_truncated(&shortened);
                }
            }
        }
    }
}

#[test]
fn p02_workspace_seeded_mutations_exercise_both_production_decoders() {
    let mut seed = 0x921e_79df_804a_2f65_u64;
    let mut out = [0; MAX_FRAME];
    for exchange in [fence(), prepare(), inspect(), remove(), probe()] {
        for (fixture, reply) in [
            (exchange.request_bytes, false),
            (exchange.reply_bytes, true),
        ] {
            let mut accepted = 0;
            for _ in 0..128 {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                let mut sample = fixture.clone();
                let bit = (seed >> 32) as usize % (8 * sample.len());
                sample[bit / 8] ^= 1 << (bit % 8);
                let encoded = if reply {
                    decode_reply(&sample, &exchange.request)
                        .map(|message| encode_reply(&mut out, &message).unwrap())
                } else {
                    decode_request(&sample)
                        .map(|message| encode_request(&mut out, &message).unwrap())
                };
                if let Ok(encoded) = encoded {
                    assert_eq!(encoded, sample);
                    accepted += 1;
                }
            }
            // A Fence reply has only correlation fields and a result status;
            // it need not accept a mutated sample.
            assert!(accepted < 128);
        }
    }
}

#[test]
fn p02_workspace_arbitrary_splits_and_coalescing() {
    let exchanges = [fence(), prepare(), inspect(), remove(), probe()];
    for replies in [false, true] {
        let frames = exchanges.each_ref().map(|exchange| {
            if replies {
                exchange.reply_bytes.as_slice()
            } else {
                exchange.request_bytes.as_slice()
            }
        });
        let stream = frames.concat();
        let check = |chunks: &mut dyn Iterator<Item = &[u8]>| {
            let mut decoder = Decoder::<MAX_FRAME>::new();
            let mut i = 0;
            for mut chunk in chunks {
                while !chunk.is_empty() {
                    if let Some(frame) = decoder.push(&mut chunk).unwrap() {
                        assert_eq!(frame, frames[i]);
                        let exchange = &exchanges[i];
                        if replies {
                            assert_eq!(decode_reply(frame, &exchange.request), Ok(exchange.reply));
                        } else {
                            assert_eq!(decode_request(frame), Ok(exchange.request));
                        }
                        i += 1;
                    }
                }
            }
            assert_eq!(i, frames.len());
            assert_eq!(decoder.finish(), Ok(()));
        };
        for middle in 0..=stream.len() {
            let (first, second) = stream.split_at(middle);
            check(&mut [first, second].into_iter());
        }
        check(&mut stream.chunks(1));
    }
}

#[test]
fn p02_workspace_rejects_invalid_request_fields_and_bounds() {
    let Exchange {
        request,
        request_bytes,
        ..
    } = prepare();
    for (start, end) in [(5, 21), (37, 53), (61, 77), (77, 85)] {
        let mut bytes = request_bytes.clone();
        bytes[start..end].fill(0);
        assert_eq!(decode_request(&bytes), Err(Error::Identity));
    }
    for start in [21, 29] {
        for invalid in [0u64, 1 << 63, u64::MAX] {
            let mut bytes = request_bytes.clone();
            bytes[start..start + 8].copy_from_slice(&invalid.to_le_bytes());
            assert_eq!(decode_request(&bytes), Err(Error::Value));
        }
    }
    for invalid in [
        0,
        IMAGE - 4096,
        IMAGE + 1,
        i64::MAX as u64,
        1 << 63,
        u64::MAX,
    ] {
        let mut bytes = request_bytes.clone();
        bytes[53..61].copy_from_slice(&invalid.to_le_bytes());
        assert_eq!(decode_request(&bytes), Err(Error::Value));
    }

    // The largest aligned signed size and the largest positive epoch and
    // sequence are encoded exactly, rather than clamped or rounded.
    let max = (i64::MAX as u64) & !4095;
    let mut bytes = request_bytes.clone();
    bytes[53..61].copy_from_slice(&max.to_le_bytes());
    bytes[21..29].copy_from_slice(&i64::MAX.to_le_bytes());
    bytes[29..37].copy_from_slice(&i64::MAX.to_le_bytes());
    let upper = Request {
        key: Key {
            owner_epoch: i64::MAX,
            sequence: i64::MAX,
            ..KEY
        },
        operation: RequestOp::Prepare {
            instance: INSTANCE,
            size: Bytes::new(i128::from(max)).unwrap(),
            expected_pool: POOL,
        },
    };
    assert_eq!(decode_request(&bytes), Ok(upper));
    assert_eq!(
        encode_request(&mut [0; MAX_FRAME], &upper),
        Ok(bytes.as_slice())
    );
    assert_eq!(encode_request(&mut [0; 84], &request), Err(Error::Buffer));
    let bad_size = Request {
        operation: RequestOp::Prepare {
            instance: INSTANCE,
            size: Bytes::new(i128::from(IMAGE + 1)).unwrap(),
            expected_pool: POOL,
        },
        ..request
    };
    assert_eq!(
        encode_request(&mut [0; MAX_FRAME], &bad_size),
        Err(Error::Value)
    );

    // No extra request fields such as a claimed UID are permitted, even if
    // they fit within the framing cap.
    let mut padded = request_bytes.clone();
    padded.extend_from_slice(&1000u32.to_le_bytes());
    resize_prefix(&mut padded);
    assert_eq!(decode_request(&padded), Err(Error::Trailing));
    padded.resize(MAX_FRAME, 0);
    resize_prefix(&mut padded);
    let mut decoder = Decoder::<MAX_FRAME>::new();
    let mut input = padded.as_slice();
    let frame = decoder.push(&mut input).unwrap().unwrap();
    assert!(input.is_empty());
    assert_eq!(decode_request(frame), Err(Error::Trailing));
    assert_eq!(decoder.finish(), Ok(()));

    padded.push(0);
    resize_prefix(&mut padded);
    assert_eq!(decoder.push(&mut padded.as_slice()), Err(Error::Length));
    assert_eq!(decode_request(&padded), Err(Error::Length));
    padded[..2].fill(0);
    assert_eq!(decode_request(&padded), Err(Error::Length));
}

#[test]
fn p02_workspace_every_request_rejects_appended_path_command_or_option_fields() {
    // The request schema is closed: it carries IDs, sizes, pool identity, a
    // mount namespace and an optional UUID. There is no path, command or
    // mount-option field, so any such payload can only be a trailing field.
    for exchange in [
        fence(),
        prepare(),
        inspect(),
        remove(),
        probe(),
        audit(),
        remove_checked(None),
        remove_checked(Some([0x44; 16])),
    ] {
        for payload in [
            b"/etc/shadow".as_slice(),
            b"sh -c id".as_slice(),
            b"nosuid,nodev,exec".as_slice(),
            b"fixture-option=1".as_slice(),
        ] {
            let mut extended = exchange.request_bytes.clone();
            extended.extend_from_slice(payload);
            resize_prefix(&mut extended);
            assert_eq!(
                decode_request(&extended),
                Err(Error::Trailing),
                "{:?} {payload:?}",
                exchange.request
            );
        }
        // An additional field of a wire-encodable type is also trailing.
        let mut typed = exchange.request_bytes.clone();
        typed.extend_from_slice(&[0x55; 16]);
        typed.extend_from_slice(&7_u64.to_le_bytes());
        resize_prefix(&mut typed);
        assert_eq!(
            decode_request(&typed),
            Err(Error::Trailing),
            "{:?}",
            exchange.request
        );
        // The unmodified golden frame decodes exactly, so only the appended
        // bytes differ.
        assert_eq!(
            decode_request(&exchange.request_bytes),
            Ok(exchange.request)
        );
    }
    println!(
        "W04 closed request schema: every variant rejects appended path/command/option/typed fields"
    );
}

#[test]
fn p02_workspace_rejects_invalid_reply_status_inventory_and_trailing() {
    let Exchange {
        request,
        reply,
        reply_bytes,
        ..
    } = inspect();
    for index in [53, 54, 55, 56, 57, 74, 75, 100, 101, 118, 127, 152] {
        let mut bytes = reply_bytes.clone();
        bytes[index] = 0xff;
        assert_eq!(decode_reply(&bytes, &request), Err(Error::Value), "{index}");
    }
    for (range, error) in [
        (58..66, Error::Value),
        (66..74, Error::Value),
        (76..92, Error::Identity),
        (92..100, Error::Identity),
        (102..110, Error::Identity),
        (110..118, Error::Identity),
        (119..123, Error::Identity),
        (128..144, Error::Identity),
        (144..152, Error::Identity),
        (153..157, Error::Value),
    ] {
        let mut bytes = reply_bytes.clone();
        bytes[range.clone()].fill(0);
        assert_eq!(decode_reply(&bytes, &request), Err(error), "{range:?}");
    }

    let mut bytes = reply_bytes;
    bytes.push(0);
    assert_eq!(decode_reply(&bytes, &request), Err(Error::Trailing));
    resize_prefix(&mut bytes);
    assert_eq!(decode_reply(&bytes, &request), Err(Error::Trailing));
    assert_eq!(encode_reply(&mut [0; 156], &reply), Err(Error::Buffer));
}

#[test]
fn p05_workspace_reply_binds_every_request_identity_field() {
    let Exchange {
        request,
        reply,
        reply_bytes,
        ..
    } = inspect();
    assert_eq!(decode_reply(&reply_bytes, &request), Ok(reply));
    for (offset, different) in [(4, 0x4b), (5, 0x12), (21, 3), (29, 5), (37, 0x23)] {
        let mut wrong = reply_bytes.clone();
        wrong[offset] = different;
        assert_eq!(
            decode_reply(&wrong, &request),
            Err(Error::Identity),
            "{offset}"
        );
    }
    for (range, error) in [
        (5..21, Error::Identity),
        (21..29, Error::Value),
        (29..37, Error::Value),
        (37..53, Error::Identity),
    ] {
        let mut wrong = reply_bytes.clone();
        wrong[range].fill(0);
        assert_eq!(decode_reply(&wrong, &request), Err(error));
    }
    assert_eq!(
        decode_reply(&reply_bytes, &fence().request),
        Err(Error::Identity)
    );
    assert_eq!(
        decode_reply(&fence().reply_bytes, &request),
        Err(Error::Identity)
    );
}

#[test]
fn p05_workspace_absent_unknown_error_and_partial_inventory_are_distinct() {
    let exchange = inspect();
    let unknown = Inventory::default();
    let absent = Inventory {
        journal: O::Absent,
        outstanding_prepare: O::Absent,
        outstanding_remove: O::Absent,
        file: O::Absent,
        filesystem_uuid: O::Absent,
        mount: O::Absent,
        loop_device: O::Absent,
        loop_backing: O::Absent,
        open_image_references: O::Absent,
    };
    for (status, inventory) in [(0, unknown), (1, absent)] {
        let mut body = [status; 10];
        body[0] = 0;
        let bytes = golden([0x3d, 0, 1, 0, 0x4a], true, &body);
        let reply = Reply {
            key: KEY,
            operation: ReplyOp::Inspect(INSTANCE, Ok(inventory)),
        };
        assert_eq!(decode_reply(&bytes, &exchange.request), Ok(reply));
        assert_eq!(
            encode_reply(&mut [0; MAX_FRAME], &reply),
            Ok(bytes.as_slice())
        );
    }
    let reply = decode_reply(&exchange.reply_bytes, &exchange.request).unwrap();
    let ReplyOp::Inspect(_, Err(Failure { code, inventory })) = reply.operation else {
        panic!("inspection failure lost");
    };
    assert_eq!(code, FailureCode::Unavailable);
    assert_eq!(inventory.file, O::Present(FILE));
    assert_eq!(inventory.filesystem_uuid, O::Error);
    assert_eq!(inventory.outstanding_remove, O::Unknown);
    assert_ne!(inventory, unknown);
    assert_ne!(inventory, absent);

    let fence = fence();
    let bytes = golden([0x25, 0, 1, 0, 0x48], false, &[1, 5]);
    let failure = Reply {
        operation: ReplyOp::Fence(Err(FailureCode::RecoveryPending)),
        ..fence.reply
    };
    assert_eq!(decode_reply(&bytes, &fence.request), Ok(failure));
    assert_eq!(
        encode_reply(&mut [0; MAX_FRAME], &failure),
        Ok(bytes.as_slice())
    );
}

#[test]
fn p08_workspace_requires_exact_version_and_direction_tags() {
    for Exchange {
        request,
        request_bytes,
        reply_bytes,
        ..
    } in [
        fence(),
        prepare(),
        inspect(),
        remove(),
        probe(),
        remove_checked(None),
        audit(),
    ] {
        for version in [0u16, 2, 257, u16::MAX] {
            let mut wrong_request = request_bytes.clone();
            let mut wrong_reply = reply_bytes.clone();
            wrong_request[2..4].copy_from_slice(&version.to_le_bytes());
            wrong_reply[2..4].copy_from_slice(&version.to_le_bytes());
            // Version rejection precedes parsing an invalid request/reply body.
            wrong_request[5..21].fill(0);
            wrong_reply[5..21].fill(0);
            assert_eq!(decode_request(&wrong_request), Err(Error::Version));
            assert_eq!(decode_reply(&wrong_reply, &request), Err(Error::Version));
        }
        assert_eq!(decode_request(&reply_bytes), Err(Error::Tag));
        assert_eq!(decode_reply(&request_bytes, &request), Err(Error::Tag));
        for tag in [0, 1, 0x45, 0x4d, 0x4e, 0xff] {
            let mut wrong_request = request_bytes.clone();
            let mut wrong_reply = reply_bytes.clone();
            wrong_request[4] = tag;
            wrong_reply[4] = tag;
            assert_eq!(decode_request(&wrong_request), Err(Error::Tag));
            assert_eq!(decode_reply(&wrong_reply, &request), Err(Error::Tag));
        }
    }
}
