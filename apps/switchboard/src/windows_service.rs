use std::ffi::{OsStr, OsString, c_void};
use std::io;
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
use std::ptr::{null, null_mut};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicPtr, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use tokio::sync::Notify;
use windows_sys::Win32::Foundation::{
    CloseHandle, ERROR_CALL_NOT_IMPLEMENTED, ERROR_CANCELLED, ERROR_INVALID_PARAMETER,
    ERROR_SERVICE_SPECIFIC_ERROR, LocalFree, NO_ERROR, WAIT_OBJECT_0,
};
use windows_sys::Win32::Security::Authorization::{
    ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1,
};
use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
use windows_sys::Win32::Storage::FileSystem::CreateDirectoryW;
use windows_sys::Win32::System::Com::CoTaskMemFree;
use windows_sys::Win32::System::Services::*;
use windows_sys::Win32::System::Threading::{
    OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject,
};
use windows_sys::Win32::UI::Shell::{
    FOLDERID_ProgramFiles, IsUserAnAdmin, SEE_MASK_NOASYNC, SHELLEXECUTEINFOW,
    SHGetKnownFolderPath, ShellExecuteExW,
};
use windows_sys::Win32::UI::WindowsAndMessaging::{
    IDYES, MB_DEFBUTTON2, MB_ICONERROR, MB_ICONINFORMATION, MB_OK, MB_YESNO, MessageBoxW, SW_HIDE,
};
use windows_sys::w;

const NAME: windows_sys::core::PCWSTR = w!("SwitchboardRemoteAccess");
const TITLE: windows_sys::core::PCWSTR = w!("Switchboard Remote Access");
const EXE: &str = "switchboard.exe";
const FAILURE: &str = "service-error.txt";
const WAIT_MS: u32 = 30_000;
static ENGINE_FACTORY: OnceLock<crate::NodeEngine> = OnceLock::new();
static STATUS: AtomicPtr<c_void> = AtomicPtr::new(null_mut());
static STOP: Notify = Notify::const_new();

pub(super) fn dispatch(make_engine: crate::NodeEngine) -> Result<()> {
    ENGINE_FACTORY.get_or_init(|| make_engine);
    let table = [
        SERVICE_TABLE_ENTRYW {
            lpServiceName: NAME.cast_mut(),
            lpServiceProc: Some(service_main),
        },
        SERVICE_TABLE_ENTRYW::default(),
    ];
    win(unsafe { StartServiceCtrlDispatcherW(table.as_ptr()) })
        .context("connect to Windows Service Control Manager")
}

unsafe extern "system" fn service_main(_: u32, _: *mut windows_sys::core::PWSTR) {
    let handle = unsafe { RegisterServiceCtrlHandlerExW(NAME, Some(control), null()) };
    if handle.is_null() {
        return;
    }
    STATUS.store(handle, Ordering::Release);
    let result = std::panic::catch_unwind(start_node)
        .unwrap_or_else(|_| Err(anyhow::anyhow!("Switchboard service panicked")));
    if let Err(error) = &result
        && let Ok(path) = crate::bootstrap::Bootstrap::default_path()
    {
        let _ = std::fs::write(path.with_file_name(FAILURE), format!("{error:#}\n"));
    }
    let _ = status(SERVICE_STOPPED, result.is_err());
}

fn start_node() -> Result<()> {
    status(SERVICE_START_PENDING, false)?;
    let bootstrap = crate::bootstrap::Bootstrap::default_path()?;
    let home = bootstrap.parent().context("locate service directory")?;
    std::env::set_current_dir(home).context("set service working directory")?;
    let _ = std::fs::remove_file(home.join(FAILURE));
    let name = std::env::var("COMPUTERNAME").context("read Windows computer name")?;
    let mut options = crate::Options::new(home.join("state"), name)?;
    options.dashboard_port = Some(0);
    let make_engine = *ENGINE_FACTORY
        .get()
        .context("initialize service dispatcher")?;
    crate::run_node(options, crate::NodeLifetime::Service, make_engine)
}

unsafe extern "system" fn control(code: u32, _: u32, _: *mut c_void, _: *mut c_void) -> u32 {
    match code {
        SERVICE_CONTROL_STOP | SERVICE_CONTROL_SHUTDOWN => {
            let _ = status(SERVICE_STOP_PENDING, false);
            STOP.notify_one();
            NO_ERROR
        }
        SERVICE_CONTROL_INTERROGATE => NO_ERROR,
        _ => ERROR_CALL_NOT_IMPLEMENTED,
    }
}

fn status(state: SERVICE_STATUS_CURRENT_STATE, failed: bool) -> Result<()> {
    let pending = matches!(state, SERVICE_START_PENDING | SERVICE_STOP_PENDING);
    let status = SERVICE_STATUS {
        dwServiceType: SERVICE_WIN32_OWN_PROCESS,
        dwCurrentState: state,
        dwControlsAccepted: if state == SERVICE_RUNNING {
            SERVICE_ACCEPT_STOP | SERVICE_ACCEPT_SHUTDOWN
        } else {
            0
        },
        dwWin32ExitCode: if failed {
            ERROR_SERVICE_SPECIFIC_ERROR
        } else {
            NO_ERROR
        },
        dwServiceSpecificExitCode: u32::from(failed),
        dwCheckPoint: u32::from(pending),
        dwWaitHint: if pending { WAIT_MS } else { 0 },
    };
    win(unsafe { SetServiceStatus(STATUS.load(Ordering::Acquire), &status) })
        .context("report Switchboard service state")
}

pub(super) fn ready() -> Result<()> {
    status(SERVICE_RUNNING, false)
}

pub(super) async fn stop_requested() {
    STOP.notified().await;
}

pub(super) fn setup(install: bool) -> Result<()> {
    let prompt = if install {
        w!(
            "Allow the configured Switchboard operator administrator access to this PC, including after restarts?"
        )
    } else {
        w!("Remove Switchboard Remote Access and its device identity?")
    };
    if unsafe { MessageBoxW(null_mut(), prompt, TITLE, MB_YESNO | MB_DEFBUTTON2) } != IDYES {
        return Ok(());
    }
    if unsafe { IsUserAnAdmin() } != 0 {
        return apply(install);
    }
    let exe = wide(std::env::current_exe()?);
    let mut request = SHELLEXECUTEINFOW {
        cbSize: std::mem::size_of::<SHELLEXECUTEINFOW>() as u32,
        fMask: SEE_MASK_NOASYNC,
        lpVerb: w!("runas"),
        lpFile: exe.as_ptr(),
        lpParameters: if install {
            w!("__install_service")
        } else {
            w!("__uninstall_service")
        },
        nShow: SW_HIDE,
        ..Default::default()
    };
    match win(unsafe { ShellExecuteExW(&mut request) }) {
        Err(error) if error.raw_os_error() == Some(ERROR_CANCELLED as i32) => Ok(()),
        result => result.context("request Windows administrator approval"),
    }
}

pub(super) fn apply(install: bool) -> Result<()> {
    let result = (|| {
        ensure!(
            unsafe { IsUserAnAdmin() } != 0,
            "Administrator privileges required"
        );
        let home = program_files()?.join("Switchboard Remote Access");
        if install {
            install_service(&home)
        } else {
            uninstall_service(&home)
        }
    })();
    let (text, icon) = match &result {
        Ok(message) => (wide(message), MB_ICONINFORMATION),
        Err(error) => (wide(format!("{error:#}")), MB_ICONERROR),
    };
    unsafe { MessageBoxW(null_mut(), text.as_ptr(), TITLE, MB_OK | icon) };
    result.map(|_| ())
}

fn install_service(home: &Path) -> Result<String> {
    let source = crate::bootstrap::Bootstrap::default_path()?;
    let config = crate::bootstrap::Bootstrap::load(&source)?;
    let manager = manager(SC_MANAGER_CREATE_SERVICE)?;
    protected_directory(home)?;
    let mut registered = false;
    let result = (|| {
        for (source, name) in [(std::env::current_exe()?, EXE), (source, "bootstrap.json")] {
            let mut input = std::fs::File::open(&source)
                .with_context(|| format!("read {}", source.display()))?;
            let mut output = std::fs::File::create_new(home.join(name))?;
            io::copy(&mut input, &mut output)?;
        }
        // Refuse a bootstrap swapped while setup was running.
        let copied = crate::bootstrap::Bootstrap::load(&home.join("bootstrap.json"))?;
        ensure!(
            copied.operator_public_key == config.operator_public_key
                && copied.relay_url == config.relay_url
                && copied.dashboard.bind == config.dashboard.bind,
            "bootstrap changed during installation"
        );
        let node = crate::load_identity(&home.join("state"))?.public();
        ensure!(
            node != config.operator_public_key,
            "service must be a member"
        );
        let command = service_command(home);
        let service = ScHandle::new(unsafe {
            CreateServiceW(
                manager.0,
                NAME,
                TITLE,
                SERVICE_ALL_ACCESS,
                SERVICE_WIN32_OWN_PROCESS,
                SERVICE_AUTO_START,
                SERVICE_ERROR_NORMAL,
                command.as_ptr(),
                null(),
                null_mut(),
                null(),
                null(),
                null(),
            )
        })
        .context("register Switchboard Remote Access")?;
        registered = true;
        let start = win(unsafe { StartServiceW(service.0, 0, null()) })
            .context("start Switchboard Remote Access")
            .and_then(|()| wait_for(&service, SERVICE_RUNNING, SERVICE_START_PENDING));
        if let Err(error) = start {
            let error = match std::fs::read_to_string(home.join(FAILURE)) {
                Ok(detail) => error.context(detail.trim().to_owned()),
                Err(_) => error,
            };
            if let Err(cleanup) = stop_and_delete(&service) {
                return Err(error.context(format!("service rollback failed: {cleanup:#}")));
            }
            registered = false;
            return Err(error);
        }
        Ok(format!(
            "Switchboard starts when this PC starts.\n\nDevice ID:\n{node}"
        ))
    })();
    match result {
        result if registered => result,
        Ok(message) => Ok(message),
        Err(error) => match std::fs::remove_dir_all(home) {
            Ok(()) => Err(error),
            Err(cleanup) => Err(error.context(format!("remove failed installation: {cleanup}"))),
        },
    }
}

fn uninstall_service(home: &Path) -> Result<String> {
    let manager = manager(SC_MANAGER_CONNECT)?;
    let service = ScHandle::new(unsafe { OpenServiceW(manager.0, NAME, SERVICE_ALL_ACCESS) })
        .context("open Switchboard Remote Access")?;
    // SCM caps QUERY_SERVICE_CONFIGW (including its pointed-to strings) at 8 KiB.
    let mut config = [0usize; 8192 / std::mem::size_of::<usize>()];
    let ptr = config.as_mut_ptr().cast::<QUERY_SERVICE_CONFIGW>();
    win(unsafe { QueryServiceConfigW(service.0, ptr, 8192, &mut 0) })
        .context("read Switchboard service configuration")?;
    let command = service_command(home);
    let registered = unsafe { (*ptr).lpBinaryPathName };
    ensure!(!registered.is_null(), "service has no executable path");
    for (i, expected) in command.into_iter().enumerate() {
        let actual = unsafe { *registered.add(i) };
        ensure!(
            actual == expected,
            "the registered service belongs to a different installation"
        );
    }
    stop_and_delete(&service)?;
    drop(service);
    std::fs::remove_dir_all(home).context("remove Switchboard program and identity")?;
    Ok("Switchboard Remote Access was removed.".into())
}

fn service_command(home: &Path) -> Vec<u16> {
    let mut command = OsString::from("\"");
    command.push(home.join(EXE));
    command.push("\" __windows_service");
    wide(command)
}

fn protected_directory(home: &Path) -> Result<()> {
    let mut descriptor = null_mut();
    // OWNER RIGHTS suppresses implicit WRITE_DAC for the owner of inherited files.
    win(unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            w!("O:BAD:P(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;RC;;;OW)"),
            SDDL_REVISION_1,
            &mut descriptor,
            null_mut(),
        )
    })
    .context("prepare admin-only installation permissions")?;
    let attributes = SECURITY_ATTRIBUTES {
        nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor,
        bInheritHandle: 0,
    };
    let path = wide(home);
    let result = win(unsafe { CreateDirectoryW(path.as_ptr(), &attributes) });
    unsafe { LocalFree(descriptor) };
    result.with_context(|| format!("create new installation directory at {}", home.display()))
}

fn program_files() -> Result<PathBuf> {
    let mut path = null_mut();
    let status = unsafe { SHGetKnownFolderPath(&FOLDERID_ProgramFiles, 0, null_mut(), &mut path) };
    ensure!(
        status >= 0 && !path.is_null(),
        "locate Program Files: 0x{status:08x}"
    );
    let length = (0..).take_while(|&i| unsafe { *path.add(i) != 0 }).count();
    let value = OsString::from_wide(unsafe { std::slice::from_raw_parts(path, length) });
    unsafe { CoTaskMemFree(path.cast()) };
    Ok(value.into())
}

struct ScHandle(SC_HANDLE);

impl ScHandle {
    fn new(handle: SC_HANDLE) -> io::Result<Self> {
        if handle.is_null() {
            Err(io::Error::last_os_error())
        } else {
            Ok(Self(handle))
        }
    }
}

impl Drop for ScHandle {
    fn drop(&mut self) {
        unsafe { CloseServiceHandle(self.0) };
    }
}

fn manager(access: u32) -> Result<ScHandle> {
    ScHandle::new(unsafe { OpenSCManagerW(null(), null(), access) })
        .context("open Windows Service Control Manager as Administrator")
}

fn service_status(service: &ScHandle) -> io::Result<SERVICE_STATUS_PROCESS> {
    let mut status = SERVICE_STATUS_PROCESS::default();
    win(unsafe {
        QueryServiceStatusEx(
            service.0,
            SC_STATUS_PROCESS_INFO,
            (&raw mut status).cast(),
            std::mem::size_of::<SERVICE_STATUS_PROCESS>() as u32,
            &mut 0,
        )
    })?;
    Ok(status)
}

fn wait_for(service: &ScHandle, target: u32, pending: u32) -> Result<()> {
    let deadline = Instant::now() + Duration::from_millis(u64::from(WAIT_MS));
    loop {
        let status = service_status(service)?;
        if status.dwCurrentState == target {
            return Ok(());
        }
        ensure!(
            status.dwCurrentState == pending,
            "Switchboard service did not reach state {target}: state {}, exit {} ({})",
            status.dwCurrentState,
            status.dwWin32ExitCode,
            status.dwServiceSpecificExitCode
        );
        ensure!(
            Instant::now() < deadline,
            "timed out waiting for Switchboard service state {target}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn stop_and_delete(service: &ScHandle) -> Result<()> {
    let status = service_status(service)?;
    if status.dwCurrentState != SERVICE_STOPPED {
        // Hold the process handle through STOPPED: the image is still in use
        // until the dispatcher returns after reporting that final state.
        let process = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, status.dwProcessId) };
        if process.is_null() && status.dwProcessId != 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() != Some(ERROR_INVALID_PARAMETER as i32) {
                return Err(error).context("open running Switchboard service process");
            }
        }
        let result = (|| {
            if status.dwCurrentState != SERVICE_STOP_PENDING {
                let stop = win(unsafe {
                    ControlService(
                        service.0,
                        SERVICE_CONTROL_STOP,
                        &mut SERVICE_STATUS::default(),
                    )
                });
                if let Err(error) = stop
                    && !matches!(
                        service_status(service)?.dwCurrentState,
                        SERVICE_STOPPED | SERVICE_STOP_PENDING
                    )
                {
                    return Err(error).context("stop Switchboard Remote Access");
                }
            }
            wait_for(service, SERVICE_STOPPED, SERVICE_STOP_PENDING)?;
            if !process.is_null() {
                ensure!(
                    unsafe { WaitForSingleObject(process, WAIT_MS) } == WAIT_OBJECT_0,
                    "Switchboard process did not exit after stopping"
                );
            }
            Ok(())
        })();
        if !process.is_null() {
            unsafe { CloseHandle(process) };
        }
        result?;
    }
    win(unsafe { DeleteService(service.0) }).context("unregister Switchboard Remote Access")
}

fn win(result: windows_sys::core::BOOL) -> io::Result<()> {
    if result == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn wide(value: impl AsRef<OsStr>) -> Vec<u16> {
    value.as_ref().encode_wide().chain([0]).collect()
}
