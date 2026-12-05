use swactor_machine::{
    model::InstanceId,
    protocol::{
        Error, MAX_CONTROL_FRAME, MAX_DATA_PAYLOAD, MAX_OUTPUT_CREDIT,
        init::{
            Argv, CommandId, Disposition, ExecFailure, Exit, Identity, InitFrame, MAX_DATA_FRAME,
            Session, StreamDecoder, SupervisorFrame, VERSION, decode_init, decode_supervisor,
            encode_init, encode_supervisor,
        },
    },
};

use Disposition::{Accepted, Ignored, RejectReplay};

const INSTANCE: [u8; 16] = *b"fixture-instance";
const IDENTITY: Identity = Identity {
    instance_id: InstanceId(INSTANCE),
    owner_epoch: 0x0807_0605_0403_0201,
    setup_sequence: 0x1817_1615_1413_1211,
};
const SEQUENCE: i64 = 0x2827_2625_2423_2221;
const BINARY: &[u8] = b"\x23\x00\x01\x00\x81\xff\x00\r\n";

fn command(sequence: i64) -> CommandId {
    CommandId {
        setup: IDENTITY,
        sequence,
    }
}

fn exec(command: CommandId) -> SupervisorFrame<'static> {
    SupervisorFrame::Exec {
        command,
        argv: Argv::new(&["/bin/program", "", "$HOME;*|&"]).unwrap(),
    }
}

fn credit(command: CommandId, through: u64) -> SupervisorFrame<'static> {
    SupervisorFrame::OutputCredit { command, through }
}

fn output(command: CommandId, chunk: u64) -> InitFrame<'static> {
    InitFrame::Stdout {
        command,
        chunk,
        bytes: BINARY,
    }
}

fn exited(command: CommandId) -> InitFrame<'static> {
    InitFrame::ExecFinished {
        command,
        exit: Exit::Code(127),
    }
}

fn failed(command: CommandId, failure: ExecFailure) -> InitFrame<'static> {
    InitFrame::ExecError { command, failure }
}

fn golden(tag: u8, has_command: bool, fields: &[u8]) -> Vec<u8> {
    let mut frame = vec![0, 0, 1, 0, tag];
    frame.extend_from_slice(&INSTANCE);
    frame.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8, 17, 18, 19, 20, 21, 22, 23, 24]);
    if has_command {
        frame.extend_from_slice(&[33, 34, 35, 36, 37, 38, 39, 40]);
    }
    frame.extend_from_slice(fields);
    let body = (frame.len() - 2) as u16;
    frame[..2].copy_from_slice(&body.to_le_bytes());
    frame
}

fn check_splits(wire: &[u8]) {
    let following = golden(0x81, false, &[]);
    let joined = [wire, following.as_slice()].concat();
    for split in 0..wire.len() {
        let mut decoder = StreamDecoder::new();
        let mut prefix = &joined[..split];
        assert_eq!(decoder.push(&mut prefix).unwrap(), None);
        assert!(prefix.is_empty());
        assert_eq!(
            decoder.finish(),
            if split == 0 {
                Ok(())
            } else {
                Err(Error::Truncated)
            }
        );
        assert_eq!(decoder.push(&mut &[][..]).unwrap(), None);
        let mut suffix = &joined[split..];
        assert_eq!(decoder.push(&mut suffix).unwrap(), Some(wire));
        assert_eq!(suffix, following.as_slice());
        assert_eq!(
            decoder.push(&mut suffix).unwrap(),
            Some(following.as_slice())
        );
        assert!(suffix.is_empty());
        assert_eq!(decoder.finish(), Ok(()));
    }

    let mut decoder = StreamDecoder::new();
    for (n, byte) in wire.iter().enumerate() {
        let mut input = std::slice::from_ref(byte);
        assert_eq!(
            decoder.push(&mut input).unwrap(),
            (n == wire.len() - 1).then_some(wire)
        );
        assert!(input.is_empty());
    }
    assert_eq!(decoder.finish(), Ok(()));
}

#[test]
fn p02_p08_golden_directional_frames_and_every_split() {
    assert_eq!(VERSION, 1);
    let command = command(SEQUENCE);
    let mut scratch = [0; 128];
    let supervisor = [
        (golden(1, false, &[]), SupervisorFrame::Hello(IDENTITY)),
        (
            golden(
                2,
                true,
                b"\x04\x00\x0c\x00/bin/program\x00\x00\x09\x00$HOME;*|&\x02\x00\xc3\xa9",
            ),
            SupervisorFrame::Exec {
                command,
                argv: Argv::new(&["/bin/program", "", "$HOME;*|&", "é"]).unwrap(),
            },
        ),
        (
            golden(3, true, &[64, 0, 0, 0, 0, 0, 0, 0]),
            credit(command, 64),
        ),
        (golden(4, true, &[]), SupervisorFrame::Cancel(command)),
    ];
    for (wire, expected) in supervisor {
        assert_eq!(decode_supervisor(&wire), Ok(expected));
        assert_eq!(decode_init(&wire), Err(Error::Tag));
        assert_eq!(encode_supervisor(&mut scratch, expected).unwrap(), wire);
        for n in 0..wire.len() {
            assert_eq!(decode_supervisor(&wire[..n]), Err(Error::Truncated));
        }
        check_splits(&wire);
        if let SupervisorFrame::Exec { argv, .. } = decode_supervisor(&wire).unwrap() {
            let args: [&[u8]; 4] = [b"/bin/program", b"", b"$HOME;*|&", b"\xc3\xa9"];
            assert!(argv.iter().eq(args));
            assert_eq!(argv.iter().next().unwrap().as_ptr(), wire[49..].as_ptr());
            let decoded = SupervisorFrame::Exec { command, argv };
            assert_eq!(encode_supervisor(&mut scratch, decoded).unwrap(), wire);
        }
    }

    let chunk_one = [&[1, 0, 0, 0, 0, 0, 0, 0][..], BINARY].concat();
    let chunk_two = [&[2, 0, 0, 0, 0, 0, 0, 0][..], BINARY].concat();
    let init = [
        (golden(0x81, false, &[]), InitFrame::Ready(IDENTITY)),
        (golden(0x82, true, &[]), InitFrame::ExecStarted(command)),
        (golden(0x83, true, &chunk_one), output(command, 1)),
        (
            golden(0x84, true, &chunk_two),
            InitFrame::Stderr {
                command,
                chunk: 2,
                bytes: BINARY,
            },
        ),
        (golden(0x85, true, &[1, 127]), exited(command)),
        (
            golden(0x85, true, &[2, 9, 1]),
            InitFrame::ExecFinished {
                command,
                exit: Exit::Signal {
                    number: 9,
                    core_dumped: true,
                },
            },
        ),
        (
            golden(0x86, true, &[1]),
            failed(command, ExecFailure::ExecutionFailed),
        ),
        (
            golden(0x86, true, &[2]),
            failed(command, ExecFailure::Cancelled),
        ),
        (
            golden(0x86, true, &[3]),
            failed(command, ExecFailure::IncompleteOutput),
        ),
        (golden(0x87, true, &[]), InitFrame::RequestRejected(command)),
    ];
    for (wire, expected) in init {
        assert_eq!(decode_init(&wire), Ok(expected));
        assert_eq!(decode_supervisor(&wire), Err(Error::Tag));
        assert_eq!(encode_init(&mut scratch, expected).unwrap(), wire);
        for n in 0..wire.len() {
            assert_eq!(decode_init(&wire[..n]), Err(Error::Truncated));
        }
        check_splits(&wire);
        if let InitFrame::Stdout { bytes, .. } | InitFrame::Stderr { bytes, .. } =
            decode_init(&wire).unwrap()
        {
            assert_eq!(bytes.as_ptr(), wire[53..].as_ptr());
        }
    }
}

#[test]
fn p02_p08_malformed_init_headers_and_fields() {
    let hello = golden(1, false, &[]);
    let ready = golden(0x81, false, &[]);
    for bad in [0_u16, 1, 2, 16_383, u16::MAX] {
        let mut malformed = hello.clone();
        malformed[..2].copy_from_slice(&bad.to_le_bytes());
        assert_eq!(decode_supervisor(&malformed), Err(Error::Length));
        let mut decoder = StreamDecoder::new();
        let mut input = malformed.as_slice();
        assert_eq!(decoder.push(&mut input), Err(Error::Length));
        assert_eq!(decoder.push(&mut hello.as_slice()), Err(Error::Closed));
    }
    for bad in [0_u16, 2, 256, u16::MAX] {
        let mut hello = hello.clone();
        let mut ready = ready.clone();
        hello[2..4].copy_from_slice(&bad.to_le_bytes());
        ready[2..4].copy_from_slice(&bad.to_le_bytes());
        assert_eq!(decode_supervisor(&hello), Err(Error::Version));
        assert_eq!(decode_init(&ready), Err(Error::Version));
    }
    assert_eq!(
        decode_supervisor(&golden(0xff, false, &[])),
        Err(Error::Tag)
    );
    assert_eq!(decode_init(&golden(0xff, false, &[])), Err(Error::Tag));
    assert_eq!(
        decode_supervisor(&golden(1, false, &[0])),
        Err(Error::Trailing)
    );
    assert_eq!(
        decode_init(&golden(0x81, false, &[0])),
        Err(Error::Trailing)
    );
    assert_eq!(
        decode_init(&golden(0x85, true, &[1, 127, 0])),
        Err(Error::Trailing)
    );
    assert_eq!(decode_init(&golden(0x85, true, &[0])), Err(Error::Tag));
    assert_eq!(
        decode_init(&golden(0x85, true, &[2, 0, 0])),
        Err(Error::Value)
    );
    assert_eq!(
        decode_init(&golden(0x85, true, &[2, 9, 2])),
        Err(Error::Value)
    );
    assert_eq!(decode_init(&golden(0x86, true, &[4])), Err(Error::Tag));
    assert_eq!(decode_init(&golden(0x83, true, &[0; 8])), Err(Error::Value));
    assert_eq!(
        decode_supervisor(&golden(3, true, &[0; 8])),
        Err(Error::Value)
    );

    let mut trail = ready.clone();
    trail.push(0);
    assert_eq!(decode_init(&trail), Err(Error::Trailing));
    let mut zero_id = ready.clone();
    zero_id[5..21].fill(0);
    assert_eq!(decode_init(&zero_id), Err(Error::Identity));
    for offset in [21, 29, 37] {
        for bad in [0_u64, 1 << 63, u64::MAX] {
            let mut cancel = golden(4, true, &[]);
            cancel[offset..offset + 8].copy_from_slice(&bad.to_le_bytes());
            assert_eq!(decode_supervisor(&cancel), Err(Error::Value));
        }
    }

    let invalid: &[(&[u8], Error)] = &[
        (b"\x00\x00", Error::Argv),
        (b"\x01\x00\x00\x00", Error::Argv),
        (b"\x01\x00\x01\x00x", Error::Argv),
        (b"\x01\x00\x02\x00/\x00", Error::Argv),
        (b"\x02\x00\x01\x00/\x01\x00\x00", Error::Argv),
        (b"\x01\x00\x02\x00/\xff", Error::Utf8),
        (b"\x02\x00\x01\x00/\x01\x00\xc3", Error::Utf8),
        (b"\x02\x00\x01\x00/", Error::Truncated),
        (b"\x01\x00\xff\xff/", Error::Truncated),
        (b"\xff\xff\x01\x00/", Error::Truncated),
        (b"\x01\x00\x01\x00/\x00\x00", Error::Trailing),
    ];
    for &(fields, error) in invalid {
        assert_eq!(decode_supervisor(&golden(2, true, fields)), Err(error));
    }
    for invalid in [&[][..], &[""][..], &["x"][..], &["/x", "a\0b"][..]] {
        assert_eq!(Argv::new(invalid), Err(Error::Argv));
    }
}

#[test]
fn p02_exact_exec_and_output_frame_limits() {
    let command = command(SEQUENCE);
    let mut scratch = [0; 16_385];
    let program = format!("/{}", "x".repeat(16_334));
    let args = [program.as_str()];
    let argv = Argv::new(&args).unwrap();
    let wire = encode_supervisor(&mut scratch, SupervisorFrame::Exec { command, argv }).unwrap();
    assert_eq!(wire.len(), 16_384);
    assert_eq!(&wire[..5], &[0xfe, 0x3f, 1, 0, 2]);
    assert_eq!(
        decode_supervisor(wire),
        Ok(SupervisorFrame::Exec { command, argv })
    );
    let mut streaming = StreamDecoder::new();
    assert_eq!(streaming.push(&mut &wire[..47]).unwrap(), None);
    assert_eq!(streaming.push(&mut &wire[47..]).unwrap(), Some(wire));
    assert_eq!(streaming.finish(), Ok(()));
    let too_long = format!("{program}x");
    assert_eq!(Argv::new(&[too_long.as_str()]), Err(Error::Length));
    let mut fields = vec![1, 0];
    fields.extend_from_slice(&(too_long.len() as u16).to_le_bytes());
    fields.extend_from_slice(too_long.as_bytes());
    assert_eq!(
        decode_supervisor(&golden(2, true, &fields)),
        Err(Error::Length)
    );

    let mut many = vec![""; 8168];
    many[0] = "/";
    let argv = Argv::new(&many).unwrap();
    let wire = encode_supervisor(&mut scratch, SupervisorFrame::Exec { command, argv }).unwrap();
    assert_eq!(wire.len(), MAX_CONTROL_FRAME);
    assert_eq!(
        decode_supervisor(wire),
        Ok(SupervisorFrame::Exec { command, argv })
    );
    many.push("");
    assert_eq!(Argv::new(&many), Err(Error::Length));

    let bytes = [0xff; 4097];
    let maximum = InitFrame::Stderr {
        command,
        chunk: 1,
        bytes: &bytes[..4096],
    };
    let wire = encode_init(&mut scratch, maximum).unwrap();
    assert_eq!(wire.len(), 4149);
    assert_eq!(wire.len(), MAX_DATA_FRAME);
    assert_eq!(decode_init(wire), Ok(maximum));
    assert_eq!(&wire[53..], &bytes[..MAX_DATA_PAYLOAD]);
    assert_eq!(
        encode_init(&mut scratch[..4148], maximum),
        Err(Error::Buffer)
    );
    let too_long = InitFrame::Stdout {
        command,
        chunk: 1,
        bytes: &bytes,
    };
    assert_eq!(encode_init(&mut scratch, too_long), Err(Error::Length));
    let fields = [&[1, 0, 0, 0, 0, 0, 0, 0][..], &bytes[..]].concat();
    assert_eq!(
        decode_init(&golden(0x83, true, &fields)),
        Err(Error::Length)
    );
}

struct Endpoints {
    supervisor: Session,
    init: Session,
}

impl Endpoints {
    fn new() -> Self {
        Self {
            supervisor: Session::new(IDENTITY).unwrap(),
            init: Session::new(IDENTITY).unwrap(),
        }
    }

    fn ready() -> Self {
        let mut pair = Self::new();
        pair.deliver_to_init(SupervisorFrame::Hello(IDENTITY), Accepted);
        pair.deliver_to_supervisor(InitFrame::Ready(IDENTITY), Accepted);
        pair
    }

    fn deliver_to_init(&mut self, frame: SupervisorFrame<'_>, d: Disposition) {
        let mut bytes = [0; MAX_CONTROL_FRAME];
        let (wire, sent) = self.supervisor.send_supervisor(&mut bytes, frame).unwrap();
        assert_eq!(sent, d);
        assert_eq!(self.init.receive_supervisor(wire), Ok((frame, d)));
    }

    fn deliver_to_supervisor(&mut self, frame: InitFrame<'_>, d: Disposition) {
        let mut bytes = [0; MAX_DATA_FRAME];
        let (wire, sent) = self.init.send_init(&mut bytes, frame).unwrap();
        assert_eq!(sent, d);
        assert_eq!(self.supervisor.receive_init(wire), Ok((frame, d)));
    }
}

#[test]
fn p05_p07_delayed_frames_and_binary_output_cannot_mutate_another_command() {
    let mut pair = Endpoints::ready();
    let old = command(1);
    let current = command(3);
    pair.deliver_to_init(exec(old), Accepted);
    pair.deliver_to_init(exec(old), RejectReplay);
    pair.deliver_to_supervisor(InitFrame::RequestRejected(old), Ignored);
    pair.deliver_to_supervisor(failed(old, ExecFailure::ExecutionFailed), Accepted);
    pair.deliver_to_init(exec(old), RejectReplay);
    pair.deliver_to_init(exec(current), Accepted);

    pair.deliver_to_init(SupervisorFrame::Hello(IDENTITY), Ignored);
    pair.deliver_to_supervisor(InitFrame::Ready(IDENTITY), Ignored);
    pair.deliver_to_init(exec(old), RejectReplay);
    pair.deliver_to_init(exec(command(2)), RejectReplay);
    pair.deliver_to_init(exec(current), RejectReplay);
    pair.deliver_to_init(credit(old, u64::MAX), Ignored);
    pair.deliver_to_init(SupervisorFrame::Cancel(old), Ignored);
    pair.deliver_to_supervisor(InitFrame::ExecStarted(old), Ignored);
    pair.deliver_to_supervisor(output(old, 1), Ignored);
    pair.deliver_to_supervisor(exited(old), Ignored);
    pair.deliver_to_supervisor(failed(old, ExecFailure::ExecutionFailed), Ignored);
    pair.deliver_to_supervisor(InitFrame::RequestRejected(old), Ignored);
    pair.deliver_to_supervisor(InitFrame::RequestRejected(current), Ignored);

    pair.deliver_to_init(credit(current, 2), Accepted);
    pair.deliver_to_init(credit(current, 2), Ignored);
    pair.deliver_to_init(credit(current, 1), Ignored);
    pair.deliver_to_supervisor(InitFrame::ExecStarted(current), Accepted);
    pair.deliver_to_supervisor(InitFrame::ExecStarted(current), Ignored);
    // A complete matching terminal inside guest bytes must not finish the command.
    let mut guest = golden(0x85, true, &[1, 127]);
    guest[37..45].copy_from_slice(&current.sequence.to_le_bytes());
    assert_eq!(decode_init(&guest), Ok(exited(current)));
    let guest_frame = InitFrame::Stdout {
        command: current,
        chunk: 1,
        bytes: &guest,
    };
    pair.deliver_to_supervisor(guest_frame, Accepted);
    pair.deliver_to_supervisor(guest_frame, Ignored);
    pair.deliver_to_supervisor(
        InitFrame::Stderr {
            command: current,
            chunk: 2,
            bytes: BINARY,
        },
        Accepted,
    );
    // Both chunks are admitted; control remains usable even with no output credit left.
    pair.deliver_to_init(SupervisorFrame::Cancel(current), Accepted);
    pair.deliver_to_init(SupervisorFrame::Cancel(current), Ignored);
    pair.deliver_to_supervisor(failed(current, ExecFailure::Cancelled), Accepted);
    pair.deliver_to_supervisor(exited(current), Ignored);
    pair.deliver_to_init(exec(current), RejectReplay);

    let next = command(4);
    pair.deliver_to_init(exec(next), Accepted);
    pair.deliver_to_init(SupervisorFrame::Cancel(next), Accepted);
    pair.deliver_to_supervisor(failed(next, ExecFailure::Cancelled), Accepted);
    assert_eq!(pair.supervisor.close(), None);
    assert_eq!(pair.init.close(), None);
}

#[test]
fn p02_init_terminal_obeys_local_cancel_order_not_supervisor_send_order() {
    let active = command(1);
    let cancel = SupervisorFrame::Cancel(active);
    let terminal = exited(active);
    let mut pair = Endpoints::ready();
    pair.deliver_to_init(exec(active), Accepted);
    pair.deliver_to_supervisor(InitFrame::ExecStarted(active), Accepted);
    pair.deliver_to_init(cancel, Accepted);
    let mut init_bytes = [0; 128];
    assert_eq!(
        pair.init.send_init(&mut init_bytes, terminal),
        Err(Error::Sequence)
    );
    assert_eq!(
        pair.init.close(),
        Some(active),
        "rejected terminal must not settle"
    );
    assert_eq!(pair.supervisor.close(), Some(active));

    let mut pair = Endpoints::ready();
    pair.deliver_to_init(exec(active), Accepted);
    pair.deliver_to_supervisor(InitFrame::ExecStarted(active), Accepted);
    let (terminal_bytes, sent) = pair.init.send_init(&mut init_bytes, terminal).unwrap();
    assert_eq!(sent, Accepted);
    let mut supervisor_bytes = [0; 128];
    let (cancel_bytes, sent) = pair
        .supervisor
        .send_supervisor(&mut supervisor_bytes, cancel)
        .unwrap();
    assert_eq!(sent, Accepted);
    assert_eq!(
        pair.supervisor.receive_init(terminal_bytes),
        Ok((terminal, Accepted))
    );
    assert_eq!(
        pair.init.receive_supervisor(cancel_bytes),
        Ok((cancel, Ignored))
    );
    assert_eq!(pair.supervisor.close(), None);
    assert_eq!(pair.init.close(), None);
}

fn receive_supervisor(
    session: &mut Session,
    frame: SupervisorFrame<'_>,
) -> Result<Disposition, Error> {
    let mut bytes = [0; 128];
    session
        .receive_supervisor(encode_supervisor(&mut bytes, frame).unwrap())
        .map(|(_, d)| d)
}

fn receive_init(session: &mut Session, frame: InitFrame<'_>) -> Result<Disposition, Error> {
    let mut bytes = [0; 128];
    session
        .receive_init(encode_init(&mut bytes, frame).unwrap())
        .map(|(_, d)| d)
}

#[test]
fn p02_illegal_init_transitions_fail_closed() {
    let current = command(1);
    let future = command(2);
    let mut no_hello = Session::new(IDENTITY).unwrap();
    assert_eq!(
        receive_supervisor(&mut no_hello, exec(current)),
        Err(Error::Sequence)
    );
    assert_eq!(no_hello.close(), None);
    let mut fresh = Session::new(IDENTITY).unwrap();
    assert_eq!(
        receive_init(&mut fresh, InitFrame::Ready(IDENTITY)),
        Err(Error::Sequence)
    );
    assert_eq!(
        receive_supervisor(&mut fresh, SupervisorFrame::Hello(IDENTITY)),
        Err(Error::Closed)
    );
    assert_eq!(fresh.close(), None);
    let mut hello = Session::new(IDENTITY).unwrap();
    assert_eq!(
        receive_supervisor(&mut hello, SupervisorFrame::Hello(IDENTITY)),
        Ok(Accepted)
    );
    assert_eq!(
        receive_supervisor(&mut hello, exec(current)),
        Err(Error::Sequence)
    );
    assert_eq!(
        receive_init(&mut hello, InitFrame::Ready(IDENTITY)),
        Err(Error::Closed)
    );
    assert_eq!(hello.close(), None);
    let mut unleased = Endpoints::ready().supervisor;
    assert_eq!(
        receive_init(&mut unleased, InitFrame::ExecStarted(current)),
        Err(Error::Sequence)
    );
    assert_eq!(unleased.close(), None);

    for illegal in [
        exec(future),
        credit(future, 1),
        credit(current, u64::from(MAX_OUTPUT_CREDIT) + 1),
        SupervisorFrame::Cancel(future),
    ] {
        let mut pair = Endpoints::ready();
        pair.deliver_to_init(exec(current), Accepted);
        assert_eq!(
            receive_supervisor(&mut pair.init, illegal),
            Err(Error::Sequence)
        );
        assert_eq!(
            receive_supervisor(&mut pair.init, exec(current)),
            Err(Error::Closed)
        );
        assert_eq!(pair.init.close(), Some(current));
    }
    for illegal in [
        InitFrame::ExecStarted(future),
        output(current, 1),
        exited(current),
        exited(future),
        failed(current, ExecFailure::IncompleteOutput),
        InitFrame::RequestRejected(future),
    ] {
        let mut pair = Endpoints::ready();
        pair.deliver_to_init(exec(current), Accepted);
        pair.deliver_to_init(credit(current, u64::from(MAX_OUTPUT_CREDIT)), Accepted);
        assert_eq!(
            receive_init(&mut pair.supervisor, illegal),
            Err(Error::Sequence)
        );
        assert_eq!(
            receive_init(&mut pair.supervisor, InitFrame::Ready(IDENTITY)),
            Err(Error::Closed)
        );
        assert_eq!(pair.supervisor.close(), Some(current));
    }
    for (grant, illegal) in [
        (0, output(current, 1)),
        (2, output(current, 2)),
        (1, failed(current, ExecFailure::ExecutionFailed)),
    ] {
        let mut pair = Endpoints::ready();
        pair.deliver_to_init(exec(current), Accepted);
        if grant != 0 {
            pair.deliver_to_init(credit(current, grant), Accepted);
        }
        pair.deliver_to_supervisor(InitFrame::ExecStarted(current), Accepted);
        assert_eq!(
            receive_init(&mut pair.supervisor, illegal),
            Err(Error::Sequence)
        );
        assert_eq!(pair.supervisor.close(), Some(current));
    }
}

#[test]
fn p02_credit_is_shared_bounded_and_replenishes_only_after_output() {
    let mut pair = Endpoints::ready();
    let command = command(1);
    pair.deliver_to_init(exec(command), Accepted);
    pair.deliver_to_supervisor(InitFrame::ExecStarted(command), Accepted);
    let max = u64::from(MAX_OUTPUT_CREDIT);
    pair.deliver_to_init(credit(command, max), Accepted);
    pair.deliver_to_supervisor(output(command, 1), Accepted);
    pair.deliver_to_init(credit(command, max + 1), Accepted);
    for chunk in 2..=max + 1 {
        pair.deliver_to_supervisor(
            InitFrame::Stderr {
                command,
                chunk,
                bytes: BINARY,
            },
            Accepted,
        );
    }
    pair.deliver_to_init(credit(command, max + 1), Ignored);
    pair.deliver_to_init(SupervisorFrame::Cancel(command), Accepted);
    assert_eq!(
        receive_init(&mut pair.supervisor, output(command, max + 2)),
        Err(Error::Sequence)
    );
    assert_eq!(pair.supervisor.close(), Some(command));
}

#[test]
fn p05_p08_identity_and_version_mismatch_leave_only_unknown_outcome() {
    let q = command(1);
    let wrong = [
        Identity {
            instance_id: InstanceId([0xad; 16]),
            ..IDENTITY
        },
        Identity {
            owner_epoch: IDENTITY.owner_epoch - 1,
            ..IDENTITY
        },
        Identity {
            setup_sequence: IDENTITY.setup_sequence - 1,
            ..IDENTITY
        },
    ];
    for setup in wrong {
        let mut expect = Endpoints::new();
        expect.deliver_to_init(SupervisorFrame::Hello(IDENTITY), Accepted);
        assert_eq!(
            receive_init(&mut expect.supervisor, InitFrame::Ready(setup)),
            Err(Error::Identity)
        );
        assert_eq!(expect.supervisor.close(), None);

        let mut pair = Endpoints::ready();
        pair.deliver_to_init(exec(q), Accepted);
        pair.deliver_to_supervisor(InitFrame::ExecStarted(q), Accepted);
        assert_eq!(
            receive_init(&mut pair.supervisor, exited(CommandId { setup, ..q })),
            Err(Error::Identity)
        );
        assert_eq!(
            receive_supervisor(
                &mut pair.init,
                SupervisorFrame::Cancel(CommandId { setup, ..q }),
            ),
            Err(Error::Identity)
        );
        assert_eq!(pair.supervisor.close(), Some(q));
        assert_eq!(pair.init.close(), Some(q));
    }

    let mut expect = Endpoints::new();
    expect.deliver_to_init(SupervisorFrame::Hello(IDENTITY), Accepted);
    let mut mismatched_ready = golden(0x81, false, &[]);
    mismatched_ready[2] = 2;
    assert_eq!(
        expect.supervisor.receive_init(&mismatched_ready),
        Err(Error::Version)
    );
    assert_eq!(
        receive_init(&mut expect.supervisor, InitFrame::Ready(IDENTITY)),
        Err(Error::Closed)
    );
    assert_eq!(expect.supervisor.close(), None);

    let mut pair = Endpoints::ready();
    let mut mismatched_exec = golden(2, true, b"\x01\x00\x01\x00/");
    mismatched_exec[2] = 2;
    assert_eq!(
        pair.init.receive_supervisor(&mismatched_exec),
        Err(Error::Version)
    );
    assert_eq!(
        receive_supervisor(&mut pair.init, exec(q)),
        Err(Error::Closed)
    );
    assert_eq!(pair.init.close(), None);
}

#[test]
fn p02_eof_never_synthesizes_a_terminal_result() {
    let command = command(SEQUENCE);
    let terminal = golden(0x85, true, &[1, 127]);
    for cutoff in 0..=terminal.len() {
        let mut pair = Endpoints::ready();
        pair.deliver_to_init(exec(command), Accepted);
        pair.deliver_to_supervisor(InitFrame::ExecStarted(command), Accepted);
        let mut decoder = StreamDecoder::new();
        if let Some(wire) = decoder.push(&mut &terminal[..cutoff]).unwrap() {
            assert_eq!(
                pair.supervisor.receive_init(wire),
                Ok((exited(command), Accepted))
            );
        }
        let egress = if cutoff == 0 || cutoff == terminal.len() {
            Ok(())
        } else {
            Err(Error::Truncated)
        };
        assert_eq!(decoder.finish(), egress);
        assert_eq!(
            pair.supervisor.close(),
            (cutoff < terminal.len()).then_some(command)
        );
        assert_eq!(
            receive_init(&mut pair.supervisor, InitFrame::Ready(IDENTITY)),
            Err(Error::Closed)
        );
        assert_eq!(pair.supervisor.close(), None);
    }
}

#[test]
fn p02_seeded_production_decoders_handle_bounded_malformed_frames() {
    fn advance(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    let fixtures = [
        golden(1, false, &[]),
        golden(2, true, b"\x02\x00\x02\x00/x\x00\x00"),
        golden(0x83, true, b"\x01\x00\x00\x00\x00\x00\x00\x00\xff"),
        golden(0x85, true, &[2, 9, 0]),
    ];
    let mut rng = 0xaa70_9d67_b51f_a399;
    let mut scratch = [0; 128];
    let (mut accepted, mut rejected) = (0, 0);
    for i in 0..512 {
        let fixture = &fixtures[(i / 4) % fixtures.len()];
        let sample = match i % 4 {
            0 => fixture.clone(),
            1 => {
                let mut bytes = fixture.clone();
                let offset = advance(&mut rng) as usize % bytes.len();
                bytes[offset] ^= (advance(&mut rng) as u8) | 1;
                bytes
            }
            2 => fixture[..advance(&mut rng) as usize % fixture.len()].to_vec(),
            _ => (0..advance(&mut rng) % 96)
                .map(|_| advance(&mut rng) as u8)
                .collect(),
        };
        if let Ok(frame) = decode_supervisor(&sample) {
            assert_eq!(encode_supervisor(&mut scratch, frame).unwrap(), sample);
            accepted += 1;
        } else if let Ok(frame) = decode_init(&sample) {
            assert_eq!(encode_init(&mut scratch, frame).unwrap(), sample);
            accepted += 1;
        } else {
            rejected += 1;
        }
        let mut stream = StreamDecoder::new();
        let mut input = sample.as_slice();
        if let Ok(Some(wire)) = stream.push(&mut input) {
            assert_eq!(wire, &sample[..sample.len() - input.len()]);
            let _ = decode_supervisor(wire);
            let _ = decode_init(wire);
        }
    }
    assert!(accepted >= 128);
    assert!(rejected >= 128);
}
