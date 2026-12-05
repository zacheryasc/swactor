//! D06 fixture wrapper for the frozen Stage 02 ledger, not a member binary.

#[cfg(target_os = "linux")]
mod model {
    // The archived module imports only the model's empty-offer value.
    pub use swactor_machine::model::Offer;
}

#[cfg(target_os = "linux")]
#[path = "ledger_v1/store.rs"]
mod store;

#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    use std::{env, fs, path::Path, process::ExitCode};
    use store::{Ledger, StoreId};

    assert_eq!(rustix::process::geteuid().as_raw(), 1000);
    assert_eq!(
        fs::read_to_string("/etc/swactor-systemd-contract").unwrap(),
        "d06\n"
    );
    assert_eq!(
        fs::read_to_string("/sys/block/vda/serial").unwrap().trim(),
        "systemd-state"
    );
    assert!(
        fs::read_to_string("/proc/cmdline")
            .unwrap()
            .split_ascii_whitespace()
            .any(|arg| arg == "swactor_systemd_fixture=stage19")
    );

    let mut args = env::args().skip(1);
    match args.next().as_deref() {
        Some("control") => {
            assert!(args.next().is_none());
            let directory = Path::new("/state/fixture/ledger-v1-control");
            let owner = Ledger::install(directory).unwrap();
            let before = owner.metadata().unwrap();
            assert_eq!(
                (
                    before.owner_epoch,
                    before.offer_revision,
                    before.state_revision
                ),
                (1, 0, 0)
            );
            drop(owner);
            let reopened = Ledger::open(directory, before.store_id).unwrap();
            let after = reopened.metadata().unwrap();
            assert_eq!(after.store_id, before.store_id);
            assert_eq!(
                (
                    after.owner_epoch,
                    after.offer_revision,
                    after.state_revision
                ),
                (2, 0, 0)
            );
            assert_eq!(reopened.offer().unwrap(), model::Offer::empty());
            println!(
                "D06 v1 control: uuid={:032x} epoch=1->2",
                u128::from_be_bytes(*before.store_id.as_bytes())
            );
        }
        Some("open-current") => {
            let uuid = fs::read_to_string("/state/fixture/store-id").unwrap();
            let uuid =
                StoreId::from_bytes(u128::from_str_radix(uuid.trim(), 16).unwrap().to_be_bytes());
            assert!(args.next().is_none());
            if let Err(error) = Ledger::open(Path::new("/state/fixture/ledger"), uuid) {
                eprintln!("{error}");
                return ExitCode::FAILURE;
            }
        }
        _ => panic!("expected control or open-current"),
    }
    ExitCode::SUCCESS
}

#[cfg(not(target_os = "linux"))]
fn main() {
    panic!("ledger-v1 fixture requires Linux");
}
