//! Bounded deterministic generator support shared by the sublanguages.

use std::time::{Duration, Instant};

use std::cell::RefCell;
use std::rc::Rc;

use swactor::runtime::Runtime;
use swactor_engine::{Engine, TaskSpawner};

type EngineFactory = dyn Fn() -> (Engine, TaskSpawner, Runtime);

thread_local! {
    /// Factory installed by a `#[test]` composition root. The closure body is
    /// lexically rooted at the test function, which is the only place the
    /// workspace capability lint permits minting task authority.
    static ENGINE_FACTORY: RefCell<Option<Rc<EngineFactory>>> =
        const { RefCell::new(None) };
}

pub fn install_factory(factory: impl Fn() -> (Engine, TaskSpawner, Runtime) + 'static) {
    ENGINE_FACTORY.with(|slot| {
        *slot.borrow_mut() = Some(Rc::new(factory));
    });
}

pub fn engine_and_tasks() -> Option<(Engine, TaskSpawner, Runtime)> {
    ENGINE_FACTORY.with(|slot| slot.borrow().as_ref().map(|factory| factory()))
}

/// Bounded fixture pause expressed through a channel timer rather than an
/// unregistered scheduling/timing primitive.
pub fn pause(duration: Duration) {
    let _ = crossbeam_channel::after(duration).recv();
}

/// SplitMix64. The generator is bounded by the case schema; no OS entropy is
/// read during replay or generation.
pub struct Random(pub u64);

impl Random {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn pick(&mut self, bound: usize) -> usize {
        debug_assert!(bound > 0);
        (self.next() % bound as u64) as usize
    }

    pub fn byte(&mut self) -> u8 {
        self.next() as u8
    }

    pub fn boolean(&mut self) -> bool {
        self.next() & 1 == 1
    }
}

/// Stable per-language/per-case seed derivation.
pub fn mix(seed: u64, language: u64, index: u64) -> u64 {
    let mut random = Random(
        seed ^ language.wrapping_mul(0xa24b_aed4_963e_e407)
            ^ index.wrapping_mul(0x9e37_79b9_7f4a_7c15),
    );
    random.next()
}

/// Poll a real observation boundary without inventing product progress.
pub fn wait_until(timeout: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if condition() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        pause(Duration::from_millis(5));
    }
}

/// Bounded deterministic payload expansion for wire programs.
pub fn payload(byte: u8, length: usize) -> Vec<u8> {
    (0..length)
        .map(|index| byte.wrapping_add((index as u8).wrapping_mul(31)))
        .collect()
}
