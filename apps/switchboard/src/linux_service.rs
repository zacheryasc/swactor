use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::Path;
use std::process::Command;

use anyhow::{Context, Result, ensure};
use swactor_process::command_status;

use crate::bootstrap::Bootstrap;

const HOME: &str = "/opt/switchboard-remote-access";
const STATE: &str = "/var/lib/switchboard-remote-access";
const NAME: &str = "switchboard-remote-access.service";
const UNIT: &str = "/etc/systemd/system/switchboard-remote-access.service";
const DEFINITION: &[u8] = include_bytes!("../linux/switchboard-remote-access.service");

pub(super) fn setup(install: bool) -> Result<()> {
    ensure!(
        rustix::process::geteuid().is_root(),
        "run this command as root"
    );
    systemctl(&["show", "--property=Version", "--value"])
        .context("a running systemd system manager is required")?;
    if install {
        install_member()
    } else {
        uninstall_member()
    }
}

fn install_member() -> Result<()> {
    let exe = std::env::current_exe().context("locate Switchboard executable")?;
    let source = exe.with_file_name("bootstrap.json");
    Bootstrap::load(&source)?;
    let home = Path::new(HOME);
    DirBuilder::new()
        .mode(0o755)
        .create(home)
        .context("create new Switchboard installation directory")?;
    let mut state_created = false;
    let mut unit_created = false;
    let result = (|| {
        for (source, name, mode) in [
            (exe, "switchboard", 0o755),
            (source, "bootstrap.json", 0o644),
        ] {
            io::copy(
                &mut File::open(source)?,
                &mut new_file(home.join(name), mode)?,
            )?;
        }
        let bootstrap = Bootstrap::load(&home.join("bootstrap.json"))?;
        ensure!(
            bootstrap.dashboard.bind.ip().is_loopback(),
            "root member dashboard must bind to loopback"
        );
        DirBuilder::new()
            .mode(0o700)
            .create(STATE)
            .context("create new Switchboard identity directory")?;
        state_created = true;
        let id = crate::load_identity(Path::new(STATE))?.public();
        ensure!(
            id != bootstrap.operator_public_key,
            "installed Switchboard must be a member"
        );
        let mut unit = new_file(UNIT, 0o644).context("create new Switchboard service unit")?;
        unit_created = true;
        unit.write_all(DEFINITION)
            .context("write Switchboard service unit")?;
        drop(unit);
        systemctl(&["enable", "--now", NAME])?;
        println!("Switchboard Remote Access starts at boot as root.\nDevice ID: {id}");
        Ok(())
    })();
    if let Err(error) = result {
        if unit_created {
            let rollback = systemctl(&["disable", "--now", NAME]).and_then(|()| remove_unit());
            if let Err(cleanup) = rollback {
                return Err(error.context(format!("service rollback failed: {cleanup:#}")));
            }
        }
        let cleanup = remove_files(state_created);
        return match cleanup {
            Ok(()) => Err(error),
            Err(cleanup) => Err(error.context(format!("installation cleanup failed: {cleanup:#}"))),
        };
    }
    Ok(())
}

fn uninstall_member() -> Result<()> {
    ensure!(
        fs::read(UNIT).context("read installed Switchboard service unit")? == DEFINITION,
        "refusing to remove an unrelated or modified service unit"
    );
    systemctl(&["disable", "--now", NAME])?;
    remove_unit()?;
    remove_files(true)?;
    println!("Switchboard Remote Access was removed.");
    Ok(())
}

fn remove_unit() -> Result<()> {
    fs::remove_file(UNIT).context("remove Switchboard service unit")?;
    systemctl(&["daemon-reload"])
}

fn remove_files(state_created: bool) -> Result<()> {
    fs::remove_dir_all(HOME).context("remove Switchboard installation directory")?;
    if state_created {
        fs::remove_dir_all(STATE).context("remove Switchboard identity directory")?;
    }
    Ok(())
}

fn new_file(path: impl AsRef<Path>, mode: u32) -> io::Result<File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(path)
}

fn systemctl(args: &[&str]) -> Result<()> {
    let status = command_status(Command::new("systemctl").arg("--system").args(args))
        .context("run systemctl")?;
    ensure!(
        status.success(),
        "systemctl {} failed: {status}",
        args.join(" ")
    );
    Ok(())
}
