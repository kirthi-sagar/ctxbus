use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub fn private_dir(path: &Path) -> Result<()> {
    if !path.exists() {
        let options = std::fs::DirBuilder::new();
        #[cfg(unix)]
        let options = {
            use std::os::unix::fs::DirBuilderExt;
            let mut builder = options;
            builder.mode(0o700);
            builder
        };
        options.create(path)?
    }
    let meta = path.symlink_metadata()?;
    if !meta.is_dir() {
        return Err(Failure::Auth);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.uid() != rustix::process::geteuid().as_raw() || meta.mode() & 0o777 != 0o700 {
            return Err(Failure::Auth);
        }
    }
    Ok(())
}
async fn read(io: &mut (impl AsyncReadExt + Unpin)) -> Result<Vec<u8>> {
    let n = io.read_u32().await? as usize;
    if n > MAX {
        return Err(Failure::Protocol);
    }
    let mut buf = vec![0; n];
    io.read_exact(&mut buf).await?;
    Ok(buf)
}
async fn write(io: &mut (impl AsyncWriteExt + Unpin), bytes: &[u8]) -> Result<()> {
    if bytes.len() > MAX {
        return Err(Failure::Protocol);
    }
    io.write_u32(bytes.len() as u32).await?;
    io.write_all(bytes).await?;
    Ok(())
}
const IPC_LIMIT: usize = 64;
async fn serve_one(
    mut io: impl AsyncReadExt + AsyncWriteExt + Unpin,
    hub: Arc<Hub>,
    permit: tokio::sync::OwnedSemaphorePermit,
) -> Result<()> {
    use tokio::time::timeout;
    let io_limit = Duration::from_secs(5);
    let data = timeout(io_limit, read(&mut io))
        .await
        .map_err(|_| Failure::Offline)??;
    let permit = Arc::new(permit);
    let reply = timeout(
        Duration::from_secs(15),
        hub.dispatch_reserved(Remote::Local, data, Some(permit.clone())),
    )
    .await
    .map_err(|_| Failure::Offline)?;
    timeout(io_limit, write(&mut io, &encode(&reply)?))
        .await
        .map_err(|_| Failure::Offline)?
}
#[cfg(unix)]
fn check(socket: &tokio::net::UnixStream) -> Result<()> {
    if socket.peer_cred()?.uid() != rustix::process::geteuid().as_raw() {
        return Err(Failure::Auth);
    }
    Ok(())
}
#[cfg(unix)]
pub fn check_path(path: &Path) -> Result<()> {
    let limit = if cfg!(any(target_os = "linux", target_os = "android")) {
        107
    } else {
        103
    };
    let size = path.as_os_str().as_encoded_bytes().len();
    if size > limit {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput,format!("Unix socket path is {size} bytes, maximum {limit} bytes. Set a shorter CTXBUS_HOME before setup.")).into());
    }
    Ok(())
}
#[cfg(unix)]
pub async fn serve(path: &Path, hub: Arc<Hub>) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    check_path(path)?;
    private_dir(path.parent().ok_or(Failure::Auth)?)?;
    let listener = tokio::net::UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let _cleanup = Cleanup(path.to_owned());
    let mut delay = Duration::from_millis(10);
    let slots = Arc::new(tokio::sync::Semaphore::new(IPC_LIMIT));
    loop {
        let permit = slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Failure::Offline)?;
        let (socket, _) = match listener.accept().await {
            Ok(pair) => pair,
            Err(e) => {
                server::accept_retry("IPC", &mut delay, e).await?;
                continue;
            }
        };
        delay = Duration::from_millis(10);
        if check(&socket).is_ok() {
            tokio::spawn(serve_one(socket, hub.clone(), permit));
        }
    }
}
#[cfg(windows)]
fn validate_pipe(path: &Path) -> Result<()> {
    let name = path
        .to_str()
        .and_then(|v| v.strip_prefix(r"\\.\pipe\ctxbus-"))
        .ok_or(Failure::Auth)?;
    if name.is_empty() || !name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-') {
        return Err(Failure::Auth);
    }
    Ok(())
}
#[cfg(windows)]
#[allow(unsafe_code)]
fn pipe(path: &Path, first: bool) -> Result<tokio::net::windows::named_pipe::NamedPipeServer> {
    use windows_sys::Win32::{
        Foundation::LocalFree,
        Security::{
            Authorization::ConvertStringSecurityDescriptorToSecurityDescriptorW,
            SECURITY_ATTRIBUTES,
        },
    };
    validate_pipe(path)?;
    let acl: Vec<u16> = "D:P(A;;GA;;;SY)(A;;GA;;;OW)\0".encode_utf16().collect();
    let mut descriptor = std::ptr::null_mut();
    // SAFETY: NUL-terminated SDDL and valid out-pointer. Windows copies the
    // descriptor during synchronous CreateNamedPipeW. Free its allocation once.
    unsafe {
        if ConvertStringSecurityDescriptorToSecurityDescriptorW(
            acl.as_ptr(),
            1,
            &mut descriptor,
            std::ptr::null_mut(),
        ) == 0
        {
            return Err(std::io::Error::last_os_error().into());
        }
        let mut attrs = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor,
            bInheritHandle: 0,
        };
        let result = tokio::net::windows::named_pipe::ServerOptions::new()
            .first_pipe_instance(first)
            .reject_remote_clients(true)
            .create_with_security_attributes_raw(
                path,
                (&mut attrs as *mut SECURITY_ATTRIBUTES).cast(),
            );
        LocalFree(descriptor);
        Ok(result?)
    }
}
#[cfg(windows)]
pub async fn serve(path: &Path, hub: Arc<Hub>) -> Result<()> {
    let mut listener = pipe(path, true)?;
    let slots = Arc::new(tokio::sync::Semaphore::new(IPC_LIMIT));
    loop {
        let permit = slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Failure::Offline)?;
        listener.connect().await?;
        let next = pipe(path, false)?;
        tokio::spawn(serve_one(listener, hub.clone(), permit));
        listener = next;
    }
}
#[cfg(unix)]
async fn connect(path: &Path) -> Result<tokio::net::UnixStream> {
    check_path(path)?;
    private_dir(path.parent().ok_or(Failure::Auth)?)?;
    let socket = tokio::net::UnixStream::connect(path).await?;
    check(&socket)?;
    Ok(socket)
}
#[cfg(windows)]
async fn connect(path: &Path) -> Result<tokio::net::windows::named_pipe::NamedPipeClient> {
    validate_pipe(path)?;
    let path = path.to_owned();
    let handle = tokio::runtime::Handle::current();
    Ok(tokio::task::spawn_blocking(move || {
        let _guard = handle.enter();
        tokio::net::windows::named_pipe::ClientOptions::new().open(path)
    })
    .await
    .map_err(|_| Failure::Offline)??)
}
pub(crate) async fn request(path: &Path, data: &[u8]) -> Result<Reply> {
    let mut socket = tokio::time::timeout(Duration::from_secs(5), connect(path))
        .await
        .map_err(|_| Failure::Offline)?
        .map_err(|e| match e {
            Failure::Io(_) => Failure::Offline,
            other => other,
        })?;
    exchange(&mut socket, data, Duration::from_secs(20)).await
}
async fn exchange(
    socket: &mut (impl AsyncReadExt + AsyncWriteExt + Unpin),
    data: &[u8],
    read_limit: Duration,
) -> Result<Reply> {
    tokio::time::timeout(Duration::from_secs(5), write(socket, data))
        .await
        .map_err(|_| Failure::Uncertain("IPC write timed out".into()))?
        .map_err(|_| sent_failure("IPC write"))?;
    let bytes = tokio::time::timeout(read_limit, read(socket))
        .await
        .map_err(|_| Failure::Uncertain("IPC read timed out after send".into()))?
        .map_err(|_| sent_failure("IPC read"))?;
    decode(&bytes).map_err(|_| sent_failure("IPC decode"))
}

#[tokio::test]
async fn stalled_ipc_reply_has_uncertain_outcome() {
    let (mut client, mut server) = tokio::io::duplex(128);
    let result = exchange(&mut client, b"request", Duration::from_millis(20)).await;
    assert!(matches!(result,Err(Failure::Uncertain(reason)) if reason.contains("read timed out")));
    assert_eq!(read(&mut server).await.unwrap(), b"request");
}

/// Called only in the short-lived Windows launcher, before spawning the hub.
#[cfg(windows)]
#[allow(unsafe_code)]
pub fn exclude_launcher_stdio() -> std::io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::{
        HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE, SetHandleInformation,
    };

    for handle in [
        std::io::stdin().as_raw_handle(),
        std::io::stdout().as_raw_handle(),
        std::io::stderr().as_raw_handle(),
    ] {
        if handle.is_null() || handle == INVALID_HANDLE_VALUE {
            continue;
        }
        // SAFETY: the process owns these standard handles throughout launch.
        // Only clear the inheritance bit. Never close or transfer the handles.
        if unsafe { SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0) } == 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(unix)]
pub fn detach_session() -> std::io::Result<()> {
    rustix::process::setsid()?;
    Ok(())
}

/// Create a new file without ever exposing its contents through inherited ACLs.
#[cfg(unix)]
pub fn private_file(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}

#[cfg(windows)]
#[allow(unsafe_code)]
pub fn private_file(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::windows::{ffi::OsStrExt, io::FromRawHandle};
    use windows_sys::Win32::{
        Foundation::{GENERIC_WRITE, INVALID_HANDLE_VALUE, LocalFree},
        Security::{
            Authorization::ConvertStringSecurityDescriptorToSecurityDescriptorW,
            SECURITY_ATTRIBUTES,
        },
        Storage::FileSystem::{
            CREATE_NEW, CreateFileW, FILE_ATTRIBUTE_NORMAL, FILE_SHARE_DELETE, FILE_SHARE_READ,
        },
    };
    let mut name: Vec<_> = path.as_os_str().encode_wide().collect();
    if name.contains(&0) {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    name.push(0);
    let acl: Vec<_> = "D:P(A;;FA;;;OW)\0".encode_utf16().collect();
    let mut descriptor = std::ptr::null_mut();
    // SAFETY: both UTF-16 buffers are terminated and live through CreateFileW.
    // The protected owner-only descriptor is copied by Windows and freed once.
    // Only a valid, newly owned handle is transferred to File.
    unsafe {
        if ConvertStringSecurityDescriptorToSecurityDescriptorW(
            acl.as_ptr(),
            1,
            &mut descriptor,
            std::ptr::null_mut(),
        ) == 0
        {
            return Err(std::io::Error::last_os_error());
        }
        let attrs = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor,
            bInheritHandle: 0,
        };
        let handle = CreateFileW(
            name.as_ptr(),
            GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_DELETE,
            &attrs,
            CREATE_NEW,
            FILE_ATTRIBUTE_NORMAL,
            std::ptr::null_mut(),
        );
        let result = if handle == INVALID_HANDLE_VALUE {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(std::fs::File::from_raw_handle(handle))
        };
        LocalFree(descriptor);
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::{fixture, message, peer, reopen};

    // Test the production frame codec and dispatcher independently of OS binding.
    #[tokio::test]
    async fn framed_signed_delivery() {
        tokio::time::pause();
        let id = Identity::from_seed(PeerId::new("child").unwrap(), [22; 32]);
        let (dir, mut db, root) = fixture();
        let mut reg = peer("child", "A:a", AccessTier::Member);
        reg.public_key = id.public();
        db.register_peer(&root, &reg).unwrap();
        let hub = Hub::new(
            db,
            Authority::initialize(&dir.path().join("ca")).unwrap(),
            root.peer_id,
        );

        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let (stalled, _idle) = tokio::io::duplex(128);
        assert!(matches!(
            serve_one(
                stalled,
                hub.clone(),
                slots.clone().try_acquire_owned().unwrap()
            )
            .await,
            Err(Failure::Offline)
        ));
        tokio::time::resume();
        let (server, mut socket) = tokio::io::duplex(8192);
        let task = tokio::spawn(serve_one(server, hub, slots.try_acquire_owned().unwrap()));
        let mut e = message();
        e.origin_peer_id = id.peer.clone();
        e.access_tier = AccessTier::Member;
        id.sign_envelope(&mut e).unwrap();
        let expected = e.message_id;
        let body = Body {
            peer: id.peer.clone(),
            key: id.public(),
            nonce: MessageId::fresh(),
            at: now(),
            op: Op::Send(Box::new(e)),
        };
        let signature = id.sign(&encode(&body).unwrap());
        write(&mut socket, &encode(&Request { body, signature }).unwrap())
            .await
            .unwrap();
        let Reply::Ack(ack) = decode(&read(&mut socket).await.unwrap()).unwrap() else {
            panic!("expected signed message acknowledgement")
        };
        assert_eq!(ack.message_id, expected);
        assert_eq!(ack.seq, 1);

        task.await.unwrap().unwrap();
        assert_eq!(reopen(&dir).head().unwrap(), 1);
    }
}

#[tokio::test]
async fn admission_and_post_send_failures() {
    use TransportOutcome::*;
    assert_eq!(transport_outcome(&Ok(())), Committed);
    for failure in [Failure::Offline, Failure::Busy] {
        assert_eq!(transport_outcome::<()>(&Err(failure)), NotAdmitted);
    }
    assert_eq!(transport_outcome::<()>(&Err(Failure::Auth)), Rejected);
    for lane in ["HTTPS", "QUIC", "IPC"] {
        assert_eq!(transport_outcome::<()>(&Err(sent_failure(lane))), Uncertain);
    }
    for eof in [true, false] {
        let (mut client, mut server) = tokio::io::duplex(128);
        let reader = tokio::spawn(async move {
            if eof {
                read(&mut server).await.unwrap();
            }
        });
        tokio::task::yield_now().await;
        assert_eq!(
            transport_outcome(&exchange(&mut client, b"request", Duration::from_secs(1)).await),
            Uncertain
        );
        reader.await.unwrap();
    }
}
