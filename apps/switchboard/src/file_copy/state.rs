//! Receiver-side publication gate. The caller supplies authenticated admission,
//! observed framing, and the outcome of the native publication operation.

#[derive(Clone, Copy)]
#[cfg_attr(test, derive(Debug, Eq, PartialEq))]
enum Phase {
    AwaitAdmission,
    Receiving,
    Marked,
    Ready,
    Publishing,
    Published,
    Success,
    Failed,
    Unknown,
}

pub(super) enum Event {
    Admit {
        authorized: bool,
        target_matches: bool,
    },
    Bytes(u64),
    Marker,
    Fin,
    BeginPublish,
    Published,
    Failed,
    Lost,
    Ack,
}

#[cfg_attr(test, derive(Clone, Copy, Debug, Eq, PartialEq))]
pub(super) struct State {
    phase: Phase,
    remaining: u64,
    require_fin: bool,
}

impl State {
    /// Start a single transfer with its declared size and transport framing.
    /// QUIC requires a clean FIN after the marker; local IPC uses only the marker.
    pub(super) fn new(bytes: u64, require_fin: bool) -> Self {
        Self {
            phase: Phase::AwaitAdmission,
            remaining: bytes,
            require_fin,
        }
    }

    /// Advance only on a legal event. Gate the backend call on `BeginPublish`,
    /// report `Published` after rename, and report `Ack` only after success is
    /// acknowledged. `Failed` requires a definitive no-publication outcome;
    /// use `Lost` when that outcome or the acknowledgment cannot be confirmed.
    pub(super) fn step(&mut self, event: Event) -> bool {
        use Phase::*;

        self.phase = match (self.phase, event) {
            (
                AwaitAdmission,
                Event::Admit {
                    authorized: true,
                    target_matches: true,
                },
            ) => Receiving,
            (Receiving, Event::Bytes(bytes)) if bytes <= self.remaining => {
                self.remaining -= bytes;
                Receiving
            }
            (Receiving, Event::Marker) if self.remaining == 0 => {
                if self.require_fin {
                    Marked
                } else {
                    Ready
                }
            }
            (Marked, Event::Fin) => Ready,
            (Ready, Event::BeginPublish) => Publishing,
            (Publishing, Event::Published) => Published,
            (Published, Event::Ack) => Success,
            (AwaitAdmission | Receiving | Marked | Ready | Publishing, Event::Failed)
            | (AwaitAdmission | Receiving | Marked | Ready, Event::Lost) => Failed,
            (Publishing | Published, Event::Lost) => Unknown,
            _ => return false,
        };
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(token: &str) -> Event {
        match token {
            "admit" => Event::Admit {
                authorized: true,
                target_matches: true,
            },
            "unauthorized" => Event::Admit {
                authorized: false,
                target_matches: true,
            },
            "wrong_target" => Event::Admit {
                authorized: true,
                target_matches: false,
            },
            "marker" => Event::Marker,
            "fin" => Event::Fin,
            "begin" => Event::BeginPublish,
            "published" => Event::Published,
            "fail" => Event::Failed,
            "lost" => Event::Lost,
            "ack" => Event::Ack,
            _ => Event::Bytes(token.strip_prefix("bytes:").unwrap().parse().unwrap()),
        }
    }

    fn phase(token: &str) -> Phase {
        match token {
            "await_admission" => Phase::AwaitAdmission,
            "receiving" => Phase::Receiving,
            "marked" => Phase::Marked,
            "ready" => Phase::Ready,
            "publishing" => Phase::Publishing,
            "published" => Phase::Published,
            "success" => Phase::Success,
            "failed" => Phase::Failed,
            "unknown" => Phase::Unknown,
            _ => panic!("invalid phase: {token}"),
        }
    }

    #[test]
    fn fixed_copy_histories() {
        for line in include_str!("../../verification/copy-cases.txt").lines() {
            let mut tokens = line.split_whitespace();
            let Some(name) = tokens.next() else {
                continue;
            };
            if name.starts_with('#') {
                continue;
            }
            let require_fin = match tokens.next().unwrap() {
                "quic" => true,
                "ipc" => false,
                mode => panic!("{name}: invalid mode: {mode}"),
            };
            let bytes = tokens.next().unwrap().parse().unwrap();
            let mut state = State::new(bytes, require_fin);
            let final_phase = tokens.next_back().unwrap();
            for token in tokens {
                let (action, expected) = token.split_once('=').unwrap();
                let expected = match expected {
                    "accept" => true,
                    "reject" => false,
                    _ => panic!("{name}: invalid expectation: {token}"),
                };
                let before = state;
                assert_eq!(state.step(event(action)), expected, "{name}: {token}");
                if !expected {
                    assert_eq!(
                        state, before,
                        "{name}: rejected event mutated state: {token}"
                    );
                }
            }
            assert_eq!(state.phase, phase(final_phase), "{name}: final phase");
        }
    }
}
