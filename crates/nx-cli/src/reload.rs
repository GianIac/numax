use super::start_http_application;
use anyhow::{Context, Result, bail, ensure};
use nx_core::runtime::{Runtime, wait_for_shutdown_signal};
use std::{io, net::SocketAddr, path::Path, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::{Semaphore, mpsc, oneshot, watch},
    task::JoinSet,
    time::timeout,
};

#[cfg(unix)]
mod unix;
#[cfg(unix)]
use unix as transport;
#[cfg(windows)]
mod windows;
#[cfg(windows)]
use windows as transport;

const MAX_ARTIFACT: usize = 16 * 1024 * 1024;
const MAX_REPLY: usize = 4096;
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const REPLY_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_CONNECTIONS: usize = 8;
const PROTOCOL: &[u8] = b"NXRL\x01";
const OK: u8 = 0;
const ERROR: u8 = 1;
const WARNING: u8 = 2;

struct Request {
    bytes: Vec<u8>,
    reply: oneshot::Sender<Result<Option<anyhow::Error>>>,
}

pub(crate) async fn run(
    runtime: &mut Runtime,
    bytes: &[u8],
    http: Option<SocketAddr>,
    path: &Path,
) -> Result<()> {
    let shutdown = wait_for_shutdown_signal();
    tokio::pin!(shutdown);
    let application = tokio::select! {
        biased;
        _ = &mut shutdown => return Ok(()),
        app = async {
            let Some(addr) = http else {
                runtime.start_reactive_guest(bytes).await?;
                return Ok::<_, anyhow::Error>(None);
            };
            Ok(Some(start_http_application(runtime, bytes, addr).await?))
        } => app?,
    };
    let listener = transport::Listener::bind(path)?;
    tracing::info!(socket = %path.display(), "reactive reload socket listening");
    let (requests, mut incoming) = mpsc::channel::<Request>(1);
    let (stop, mut stop_app) = watch::channel(());
    let app = async {
        if let Some((app, listener)) = application {
            app.serve_until(listener, stop_app.changed()).await?;
        } else {
            let _ = stop_app.changed().await;
        }
        Ok::<_, anyhow::Error>(())
    };
    let control = serve(listener, requests, stop.subscribe());
    tokio::pin!(app, control);
    let (result, app_done, control_done) = tokio::select! {
        biased;
        _ = &mut shutdown => (Ok(()), false, false),
        result = &mut control => (result, false, true),
        result = &mut app => (result.context("application HTTP server failed"), true, false),
        result = async {
            while let Some(Request { bytes, reply }) = incoming.recv().await {
                let result = runtime.reload_reactive_guest(&bytes).await;
                match &result {
                    Err(error) => tracing::warn!(%error, "reactive reload failed"),
                    Ok(Some(error)) => tracing::warn!(%error, "reactive reload completed with a warning"),
                    Ok(None) => tracing::info!("reactive reload completed"),
                }
                let _ = reply.send(result);
            }
            bail!("reload request channel closed")
        } => (result, false, false),
    };
    let _ = stop.send(());
    let (app_result, control_result) =
        tokio::join!(async { if app_done { Ok(()) } else { app.await } }, async {
            if control_done { Ok(()) } else { control.await }
        },);
    result.and(app_result).and(control_result)
}

async fn serve(
    mut listener: transport::Listener,
    requests: mpsc::Sender<Request>,
    mut stop: watch::Receiver<()>,
) -> Result<()> {
    let slot = Arc::new(Semaphore::new(1));
    let mut connections = JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = stop.changed() => break Ok(()),
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if let Err(error) = result {
                    break Err(error).context("reload connection task failed");
                }
            }
            accepted = listener.accept() => {
                let stream = match accepted {
                    Ok(stream) => stream,
                    Err(error) if error.kind() == io::ErrorKind::ConnectionAborted => continue,
                    Err(error) => break Err(error).context("accept reload connection"),
                };
                if connections.len() == MAX_CONNECTIONS {
                    tracing::debug!("reload connection limit reached");
                    continue;
                }
                let slot = Arc::clone(&slot);
                let requests = requests.clone();
                connections.spawn(async move {
                    if let Err(error) = handle(stream, slot, requests).await {
                        tracing::debug!(%error, "reload connection failed");
                    }
                });
            }
        }
    };
    drop(listener);
    connections.shutdown().await;
    result
}

async fn handle(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    slot: Arc<Semaphore>,
    requests: mpsc::Sender<Request>,
) -> Result<()> {
    let Ok(_permit) = slot.try_acquire_owned() else {
        return write_reply(&mut stream, ERROR, "another reload is in progress").await;
    };
    write_reply(&mut stream, OK, "").await?;
    let bytes = match timeout(IO_TIMEOUT, read_artifact(&mut stream)).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(error)) => return write_reply(&mut stream, ERROR, &format!("{error:#}")).await,
        Err(_) => return write_reply(&mut stream, ERROR, "artifact upload timed out").await,
    };
    let (reply, result) = oneshot::channel();
    requests
        .try_send(Request { bytes, reply })
        .map_err(|_| anyhow::anyhow!("reload worker unavailable"))?;
    match result.await.context("reload worker stopped")? {
        Ok(None) => write_reply(&mut stream, OK, "").await,
        Ok(Some(error)) => write_reply(&mut stream, WARNING, &format!("{error:#}")).await,
        Err(error) => write_reply(&mut stream, ERROR, &format!("{error:#}")).await,
    }
}

async fn read_artifact(stream: &mut (impl AsyncRead + Unpin)) -> Result<Vec<u8>> {
    let mut protocol = [0; PROTOCOL.len()];
    stream.read_exact(&mut protocol).await?;
    ensure!(protocol == PROTOCOL, "incompatible reload protocol");
    let len = stream.read_u32().await? as usize;
    ensure!(
        (1..=MAX_ARTIFACT).contains(&len),
        "replacement artifact must be 1 to 16 MiB in size"
    );
    let mut bytes = vec![0; len];
    stream
        .read_exact(&mut bytes)
        .await
        .context("incomplete replacement artifact")?;
    Ok(bytes)
}

async fn write_reply(
    stream: &mut (impl AsyncWrite + Unpin),
    status: u8,
    message: &str,
) -> Result<()> {
    let bytes = &message.as_bytes()[..message.floor_char_boundary(MAX_REPLY)];
    timeout(IO_TIMEOUT, async {
        stream.write_all(PROTOCOL).await?;
        stream.write_u8(status).await?;
        stream.write_u32(bytes.len() as u32).await?;
        stream.write_all(bytes).await
    })
    .await
    .context("reload reply write timed out")??;
    Ok(())
}

async fn read_reply(stream: &mut (impl AsyncRead + Unpin)) -> Result<(u8, String)> {
    let mut protocol = [0; PROTOCOL.len()];
    stream.read_exact(&mut protocol).await?;
    ensure!(protocol == PROTOCOL, "incompatible reload protocol");
    let status = stream.read_u8().await?;
    let len = stream.read_u32().await? as usize;
    ensure!(len <= MAX_REPLY, "oversized reload reply");
    let mut bytes = vec![0; len];
    stream.read_exact(&mut bytes).await?;
    Ok((
        status,
        String::from_utf8(bytes).context("invalid reload reply text")?,
    ))
}

pub(crate) async fn request(path: &Path, module: &Path) -> Result<()> {
    let file = transport::open_artifact(module)
        .with_context(|| format!("cannot open replacement artifact {}", module.display()))?;
    let metadata = file.metadata().context("inspect replacement artifact")?;
    ensure!(
        metadata.is_file() && (1..=MAX_ARTIFACT as u64).contains(&metadata.len()),
        "replacement artifact must be a regular file of 1 to 16 MiB"
    );
    let mut bytes = Vec::new();
    tokio::fs::File::from_std(file)
        .take(MAX_ARTIFACT as u64 + 1)
        .read_to_end(&mut bytes)
        .await
        .context("read replacement artifact")?;
    ensure!(
        (1..=MAX_ARTIFACT).contains(&bytes.len()),
        "replacement artifact must be 1 to 16 MiB in size"
    );

    let mut stream = timeout(IO_TIMEOUT, transport::connect(path))
        .await
        .context("reload socket connect timed out")?
        .with_context(|| format!("cannot connect to reload socket {}", path.display()))?;
    let (status, message) = timeout(IO_TIMEOUT, read_reply(&mut stream))
        .await
        .context("reload handshake timed out")??;
    ensure!(status == OK, "reload rejected: {message}");
    timeout(IO_TIMEOUT, async {
        stream.write_all(PROTOCOL).await?;
        stream.write_u32(bytes.len() as u32).await?;
        stream.write_all(&bytes).await
    })
    .await
    .context("reload upload timed out; outcome unknown")?
    .context("reload upload failed; outcome unknown")?;
    let (status, message) = timeout(REPLY_TIMEOUT, read_reply(&mut stream))
        .await
        .context("reload response timed out; outcome unknown")?
        .context("reload response lost; outcome unknown")?;
    match status {
        OK => println!("Reactive guest reloaded"),
        WARNING => {
            eprintln!("Reload completed with a warning: {message}");
            println!("Reactive guest reloaded");
        }
        ERROR => bail!("reload failed: {message}"),
        _ => bail!("invalid reload response status; outcome unknown"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reload_socket_rejects_overlapping_and_invalid_uploads() {
        let (tx, mut rx) = mpsc::channel(1);
        let slot = Arc::new(Semaphore::new(1));
        let (mut client, server) = tokio::io::duplex(1024);
        let running = tokio::spawn(handle(server, Arc::clone(&slot), tx.clone()));
        assert_eq!(read_reply(&mut client).await.unwrap().0, OK);
        let (mut other, server) = tokio::io::duplex(1024);
        let busy = tokio::spawn(handle(server, Arc::clone(&slot), tx.clone()));
        assert_eq!(
            read_reply(&mut other).await.unwrap(),
            (ERROR, "another reload is in progress".into())
        );
        busy.await.unwrap().unwrap();
        client.write_all(PROTOCOL).await.unwrap();
        client.write_u32(MAX_ARTIFACT as u32 + 1).await.unwrap();
        assert_eq!(read_reply(&mut client).await.unwrap().0, ERROR);
        running.await.unwrap().unwrap();

        let (mut client, server) = tokio::io::duplex(1024);
        let partial = tokio::spawn(handle(server, slot, tx));
        assert_eq!(read_reply(&mut client).await.unwrap().0, OK);
        client.write_all(PROTOCOL).await.unwrap();
        client.write_u32(2).await.unwrap();
        client.write_u8(0).await.unwrap();
        client.shutdown().await.unwrap();
        assert_eq!(read_reply(&mut client).await.unwrap().0, ERROR);
        partial.await.unwrap().unwrap();
        assert!(rx.try_recv().is_err());
    }
}
