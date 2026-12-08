use std::{
    fmt,
    os::fd::{BorrowedFd, OwnedFd},
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    sync::{Mutex, OnceLock},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use jni::{
    JNIEnv, JavaVM,
    errors::Error as JniError,
    objects::{GlobalRef, JClass, JObject, JString, JThrowable, JValue},
    sys::{jint, jlong, jstring},
};
use swactor_engine::{Engine, EngineHandle, TaskSpawner};

use crate::{Client, Config, TransferFailure, file_engine, load_or_create_key, run_file_task};

static APP_CONTEXT: OnceLock<GlobalRef> = OnceLock::new();
static RUNTIME: OnceLock<Result<(Engine, TaskSpawner)>> = OnceLock::new();

pub(crate) fn has_context() -> bool {
    APP_CONTEXT.get().is_some()
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_swactor_files_NativeFiles_initialize(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    context: JObject<'_>,
) {
    java_result(&mut env, (), |env| {
        if !has_context() {
            let application = env.new_global_ref(context)?;
            let vm = env.get_java_vm()?;
            APP_CONTEXT.get_or_init(move || {
                // The JVM and this retained application context both live for the process lifetime.
                unsafe {
                    iroh::dns::install_android_jni_context(
                        vm.get_java_vm_pointer().cast(),
                        application.as_obj().as_raw().cast(),
                    );
                }
                application
            });
        }
        if RUNTIME.get().is_none() {
            let result = file_engine().map(|engine| {
                let tasks = engine.task_spawner();
                (engine, tasks)
            });
            let _ = RUNTIME.set(result);
        }
        runtime()?;
        Ok(())
    });
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_swactor_files_NativeFiles_list(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    config: JString<'_>,
    identity_path: JString<'_>,
) -> jstring {
    java_result(&mut env, std::ptr::null_mut(), |env| {
        let (config, key) = credentials(env, &config, &identity_path)?;
        let (engine, tasks) = runtime()?;
        let clock = engine.handle();
        let listing = run_file_task(tasks, async move {
            let client = Client::from_config(config, key, clock).await?;
            let result = client.list().await;
            client.close().await;
            result
        })?;
        Ok(env.new_string(serde_json::to_string(&listing)?)?.into_raw())
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_swactor_files_NativeFiles_upload(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    config: JString<'_>,
    identity_path: JString<'_>,
    name: JString<'_>,
    size: jlong,
    fd: jint,
    observer: JObject<'_>,
) {
    java_result(&mut env, (), |env| {
        let size = u64::try_from(size).context("file size is unknown")?;
        transfer(
            env,
            &config,
            &identity_path,
            &name,
            fd,
            &observer,
            Transfer::Upload { size },
        )
    });
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_swactor_files_NativeFiles_download(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    config: JString<'_>,
    identity_path: JString<'_>,
    name: JString<'_>,
    fd: jint,
    observer: JObject<'_>,
) {
    java_result(&mut env, (), |env| {
        transfer(
            env,
            &config,
            &identity_path,
            &name,
            fd,
            &observer,
            Transfer::Download,
        )
    });
}

#[derive(Clone, Copy)]
enum Transfer {
    Upload { size: u64 },
    Download,
}

fn transfer(
    env: &mut JNIEnv<'_>,
    config: &JString<'_>,
    identity_path: &JString<'_>,
    name: &JString<'_>,
    fd: jint,
    observer: &JObject<'_>,
    operation: Transfer,
) -> Result<()> {
    let (config, key) = credentials(env, config, identity_path)?;
    let name: String = env.get_string(name)?.into();
    // Java keeps the ParcelFileDescriptor open for this call; Rust only owns the duplicate.
    let fd = unsafe { BorrowedFd::borrow_raw(fd) }.try_clone_to_owned()?;
    let observer = Observer {
        object: env.new_global_ref(observer)?,
        vm: env.get_java_vm()?,
    };
    let (engine, tasks) = runtime()?;
    let clock = engine.handle();
    run_file_task(tasks, async move {
        let client = Client::from_config(config, key, clock.clone()).await?;
        let result = run_transfer(&clock, &client, &name, fd, operation, &observer).await;
        client.close().await;
        result
    })
}

struct Observer {
    object: GlobalRef,
    vm: JavaVM,
}

impl Observer {
    fn progress(&self, done: u64, total: u64) -> Result<bool> {
        let mut env = self.vm.attach_current_thread_as_daemon()?;
        let result = env.with_local_frame(2, |env| {
            let value = env.call_method(
                &self.object,
                "progress",
                "(JJ)Z",
                &[JValue::Long(done as jlong), JValue::Long(total as jlong)],
            );
            if matches!(value, Err(JniError::JavaException)) {
                // Re-throw on the Java worker, not on the engine thread.
                let exception = env.exception_occurred()?;
                env.exception_clear()?;
                return Err(ObserverException(env.new_global_ref(exception)?).into());
            }
            Ok(value?.z()?)
        });
        if result.is_err() {
            // JNI itself can throw while allocating the frame or global reference.
            env.exception_clear()?;
        }
        result
    }
}

#[derive(Debug)]
struct ObserverException(GlobalRef);

impl fmt::Display for ObserverException {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("transfer observer threw an exception")
    }
}

impl std::error::Error for ObserverException {}

async fn run_transfer(
    clock: &EngineHandle,
    client: &Client,
    name: &str,
    fd: OwnedFd,
    operation: Transfer,
    observer: &Observer,
) -> Result<()> {
    let mut file = tokio::fs::File::from_std(std::fs::File::from(fd));
    let stats = Mutex::new(None);
    let update = |done, total| *stats.lock().unwrap() = Some((done, total));
    let request = async {
        match operation {
            Transfer::Upload { size } => client.upload(name, size, &mut file, update).await,
            Transfer::Download => client.download(name, &mut file, update).await,
        }
    };
    tokio::pin!(request);
    loop {
        tokio::select! {
            biased;
            result = &mut request => return result,
            _ = clock.timer(Duration::from_millis(150)) => {
                let progress = *stats.lock().unwrap();
                let (done, total) = progress.unwrap_or((0, 0));
                if !observer.progress(done, total)? {
                    match operation {
                        Transfer::Upload { .. } if progress.is_some() && done == total => {
                            return Err(TransferFailure::UploadUnknown.into());
                        }
                        _ => bail!("transfer cancelled"),
                    }
                }
            }
        }
    }
}

fn credentials(
    env: &mut JNIEnv<'_>,
    config: &JString<'_>,
    identity_path: &JString<'_>,
) -> Result<(Config, iroh::SecretKey)> {
    let config: String = env.get_string(config)?.into();
    let config = serde_json::from_str(&config)
        .map_err(|_| anyhow::anyhow!("invalid baked file transfer configuration"))?;
    let identity_path: String = env.get_string(identity_path)?.into();
    let key = load_or_create_key(Path::new(&identity_path))
        .context("open Android file transfer identity")?;
    Ok((config, key))
}

fn runtime() -> Result<&'static (Engine, TaskSpawner)> {
    RUNTIME
        .get()
        .context("file transfer runtime has not been initialized")?
        .as_ref()
        .map_err(|error| anyhow::anyhow!("start file transfer runtime: {error}"))
}

fn java_result<T>(
    env: &mut JNIEnv<'_>,
    failure: T,
    body: impl FnOnce(&mut JNIEnv<'_>) -> Result<T>,
) -> T {
    let (exception, message) = match catch_unwind(AssertUnwindSafe(|| body(env))) {
        Ok(Ok(result)) => return result,
        Ok(Err(error)) => {
            if let Some(exception) = error.downcast_ref::<ObserverException>() {
                let throwable: &JThrowable<'_> = exception.0.as_obj().into();
                if env.throw(throwable).is_ok() {
                    return failure;
                }
            }
            match error.downcast_ref::<TransferFailure>() {
                Some(failure) => {
                    let exception = match failure {
                        TransferFailure::Denied => "java/nio/file/AccessDeniedException",
                        _ => "dev/swactor/files/NativeFiles$TransferFailure",
                    };
                    (exception, failure.to_string())
                }
                None => ("java/io/IOException", format!("{error:#}")),
            }
        }
        Err(_) => (
            "java/io/IOException",
            "native file transfer failed".to_owned(),
        ),
    };
    if matches!(env.exception_check(), Ok(false)) {
        let _ = env.throw_new(exception, message);
    }
    failure
}
