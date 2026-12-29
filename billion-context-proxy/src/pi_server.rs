use std::{
    fs, io,
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::Path,
    sync::Arc,
    time::Duration,
};

use axum::{
    extract::{DefaultBodyLimit, connect_info::Connected},
    serve::{IncomingStream, Listener},
};
use redb::{DatabaseError, backends::FileBackend};
use tokio::{
    net::{UnixListener, UnixStream},
    sync::{Notify, watch},
    time::timeout,
};

const IDLE: Duration = Duration::from_secs(5 * 60);

pub async fn run() -> io::Result<()> {
    let dir = super::state_dir();
    let path = dir.join("pi.sock");
    let Some((_owner, socket)) = bind(&dir, &path).await? else {
        return Ok(());
    };
    let bound = path.symlink_metadata()?;
    let app = super::pi_router().await.layer(DefaultBodyLimit::disable());
    let (clients, _) = watch::channel(());
    let accepted = Arc::new(Notify::new());
    let listener = PiListener {
        socket,
        clients: clients.clone(),
        accepted: accepted.clone(),
    };
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<Client>(),
    )
    .with_graceful_shutdown(async move {
        loop {
            clients.closed().await;
            if timeout(IDLE, accepted.notified()).await.is_err() {
                break;
            }
        }
    })
    .await?;

    if path.symlink_metadata().is_ok_and(|m| {
        m.file_type().is_socket() && m.dev() == bound.dev() && m.ino() == bound.ino()
    }) {
        fs::remove_file(path)?;
    }
    Ok(())
}

async fn bind(dir: &Path, path: &Path) -> io::Result<Option<(FileBackend, UnixListener)>> {
    fs::create_dir_all(dir)?;
    let directory = fs::File::open(dir)?;
    directory.set_permissions(fs::Permissions::from_mode(0o700))?;
    // redb's Unix backend takes a nonblocking flock. Hold it through socket cleanup and store drop.
    let owner = match FileBackend::new(directory) {
        Ok(lock) => lock,
        Err(DatabaseError::DatabaseAlreadyOpen) => return Ok(None),
        Err(err) => return Err(io::Error::other(err)),
    };
    match UnixStream::connect(path).await {
        Ok(_) => return Ok(None),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) if err.kind() == io::ErrorKind::ConnectionRefused => {
            if !path.symlink_metadata()?.file_type().is_socket() {
                return Err(err);
            }
            fs::remove_file(path)?;
        }
        Err(err) => return Err(err),
    }
    let socket = UnixListener::bind(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(Some((owner, socket)))
}

struct PiListener {
    socket: UnixListener,
    clients: watch::Sender<()>,
    accepted: Arc<Notify>,
}

// Axum keeps the connect info alive for the whole connection, including idle keep-alive.
#[derive(Clone, Debug)]
struct Client {
    _connected: watch::Receiver<()>,
}

impl Connected<IncomingStream<'_, PiListener>> for Client {
    fn connect_info(stream: IncomingStream<'_, PiListener>) -> Self {
        stream.remote_addr().clone()
    }
}

impl Listener for PiListener {
    type Io = UnixStream;
    type Addr = Client;

    async fn accept(&mut self) -> (UnixStream, Client) {
        let (stream, _) = Listener::accept(&mut self.socket).await;
        let client = Client {
            _connected: self.clients.subscribe(),
        };
        self.accepted.notify_one();
        (stream, client)
    }

    fn local_addr(&self) -> io::Result<Client> {
        Ok(Client {
            _connected: self.clients.subscribe(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn single_owner_reclaims_only_stale_sockets() -> io::Result<()> {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let path = dir.join("pi.sock");
        let (owner, socket) = bind(&dir, &path).await?.unwrap();
        assert!(bind(&dir, &path).await?.is_none());
        drop(owner);
        assert!(bind(&dir, &path).await?.is_none());
        drop(socket);
        assert!(bind(&dir, &path).await?.is_some());
        fs::remove_file(&path)?;
        fs::write(&path, b"keep")?;
        assert!(bind(&dir, &path).await.is_err());
        assert_eq!(fs::read(&path)?, b"keep");
        fs::remove_dir_all(dir)
    }
}
