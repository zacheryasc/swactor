use swactor_machine::protocol::{Decoder, Error, MAX_CONTROL_FRAME};

#[path = "protocol_cases/init.rs"]
mod init;
#[path = "protocol_cases/workspace.rs"]
mod workspace;

#[test]
fn p02_bad_frame_length_is_fatal_even_with_a_coalesced_valid_suffix() {
    use swactor_machine::protocol::workspace::MAX_FRAME;

    fn check<const MAX: usize>() {
        for body in [0, 1, 2, u16::try_from(MAX - 1).unwrap(), u16::MAX] {
            let [low, high] = body.to_le_bytes();
            let bytes = [low, high, 3, 0, 1, 0, 0x40];
            for (split, mut input) in [(0, &bytes[..]), (1, &bytes[1..]), (0, &bytes[..2])] {
                let mut decoder = Decoder::<MAX>::new();
                if split != 0 {
                    assert_eq!(decoder.push(&mut &bytes[..split]), Ok(None));
                    assert_eq!(decoder.finish(), Err(Error::Truncated));
                }
                assert_eq!(decoder.push(&mut input), Err(Error::Length));
                assert_eq!(decoder.push(&mut &bytes[2..]), Err(Error::Closed));
                assert_eq!(decoder.finish(), Err(Error::Closed));
            }
        }
    }
    check::<MAX_CONTROL_FRAME>();
    check::<MAX_FRAME>();
}
