use metroserver::{config::Config, policy::load_ua_policy, server::Server, store::Store};
use std::{error::Error, sync::Arc};
use tokio::net::TcpListener;

async fn listeners(port: u16) -> std::io::Result<Vec<TcpListener>> {
    let ipv6 = match TcpListener::bind(("::", port)).await {
        Ok(listener) => listener,
        Err(_) => return Ok(vec![TcpListener::bind(("0.0.0.0", port)).await?]),
    };
    let port = ipv6.local_addr()?.port();
    // Bind IPv4 separately when the system's IPv6 listener is not dual stack.
    match TcpListener::bind(("0.0.0.0", port)).await {
        Ok(ipv4) => Ok(vec![ipv6, ipv4]),
        Err(failure) if failure.kind() == std::io::ErrorKind::AddrInUse => Ok(vec![ipv6]),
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
    let policy = load_ua_policy(&config.ua_policy_file)?;
    let store = Arc::new(Store::open(&config.database_file)?);
    let server = Server::new(config, store.clone(), policy);
    server.load_state().await?;
    let listeners = listeners(server.config.port.parse()?).await?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut reload = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
    let workers = server.spawn_background();
    let mut serving = tokio::task::JoinSet::new();
    for listener in listeners {
        tracing::info!(address = %listener.local_addr()?, "Server listening");
        serving.spawn(server.clone().serve(listener));
    }
    let mut serving_error = None;
    loop {
        tokio::select! {
            _ = interrupt.recv() => break,
            _ = terminate.recv() => break,
            result = serving.join_next() => { if let Some(result) = result { match result { Err(failure) => serving_error = Some(failure.to_string()), Ok(Err(failure)) => serving_error = Some(failure.to_string()), Ok(Ok(())) => {} } } break; },
            _ = reload.recv() => match load_ua_policy(&server.config.ua_policy_file) {
                Ok(policy) => { *server.policy.write() = Arc::new(policy); tracing::info!("User-Agent policy reloaded"); },
                Err(failure) => tracing::error!(%failure, "Failed to reload User-Agent policy"),
            }
        }
    }
    server.announce_restart();
    server.stop_workers();
    let drain_http = async {
        while let Some(result) = serving.join_next().await {
            if let Err(failure) = result {
                tracing::error!(%failure, "HTTP worker failed");
            }
        }
    };
    tokio::join!(drain_http, server.drain_clients());
    for worker in workers {
        let _ = worker.await;
    }
    let result = server.save_state().await;
    if let Err(failure) = &result {
        tracing::error!(%failure, "Final state save failed");
    }
    let close_result = tokio::task::spawn_blocking(move || store.close()).await?;
    result?;
    close_result?;
    if let Some(failure) = serving_error {
        return Err(failure.into());
    }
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
