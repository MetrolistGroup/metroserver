use metroserver::{config::Config, policy::UaPolicy, server::Server, store::Store};
use std::{error::Error, io, sync::Arc};
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
};

async fn listeners(port: u16) -> io::Result<Vec<TcpListener>> {
    let Ok(ipv6) = TcpListener::bind(("::", port)).await else {
        return Ok(vec![TcpListener::bind(("0.0.0.0", port)).await?]);
    };
    let port = ipv6.local_addr()?.port();
    // Bind IPv4 separately when the system's IPv6 listener is not dual stack.
    match TcpListener::bind(("0.0.0.0", port)).await {
        Ok(ipv4) => Ok(vec![ipv6, ipv4]),
        Err(failure) if failure.kind() == io::ErrorKind::AddrInUse => Ok(vec![ipv6]),
        Err(failure) => Err(failure),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let config = Config::from_env()?;
    let policy = UaPolicy::load(&config.ua_policy_file)?;
    let store = Arc::new(Store::open(&config.database_file)?);
    let server = Server::new(config, store, policy);
    server.load_state().await?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut reload = signal(SignalKind::hangup())?;
    for listener in listeners(server.config.port).await? {
        tracing::info!(address = %listener.local_addr()?, "Server listening");
        tokio::spawn(server.clone().serve(listener));
    }
    let workers = server.spawn_background();
    loop {
        tokio::select! {
            _ = interrupt.recv() => break,
            _ = terminate.recv() => break,
            _ = reload.recv() => match UaPolicy::load(&server.config.ua_policy_file) {
                Ok(policy) => {
                    *server.policy.write() = Arc::new(policy);
                    tracing::info!("User-Agent policy reloaded");
                }
                Err(failure) => tracing::error!(%failure, "Failed to reload User-Agent policy"),
            },
        }
    }
    server.begin_shutdown();
    server.drain_clients().await;
    for worker in workers {
        worker.await?;
    }
    server.save_state().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn listener_accepts_ipv4_and_ipv6_localhost() {
        let listeners = super::listeners(0).await.unwrap();
        let port = listeners[0].local_addr().unwrap().port();
        tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        if listeners[0].local_addr().unwrap().is_ipv6() {
            tokio::net::TcpStream::connect(("::1", port)).await.unwrap();
        }
    }
}
