mod grpc;
mod lifecycle;
mod metrics;
mod persistence;
mod proto;
mod recovery;
mod runtime;

use grpc::HostAgentService;
use persistence::repository::VmRepository;
use proto::hostagent::v1::host_agent_server::HostAgentServer;
use recovery::RecoveryManager;
use runtime::mock::MockRuntime;
use std::net::SocketAddr;
use std::sync::Arc;
use tonic::transport::Server;

async fn shutdown_signal() {
    use tokio::signal;

    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {
            tracing::info!("Received Ctrl+C");
        }
        _ = terminate => {
            tracing::info!("Received SIGTERM");
        }
    }

    tracing::info!("Starting graceful shutdown");
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt().with_env_filter("info").init();

    tracing::info!("Starting MicroVM Host Agent");

    // 1. Initialize persistent storage.
    let pool = persistence::create_pool("host-agent.db").await?;
    persistence::run_migrations(&pool).await?;

    let repository = VmRepository::new(pool);
    let runtime = Arc::new(MockRuntime::default());

    // 2. Create one shared lifecycle lock registry.
    let lifecycle_locks = Arc::new(lifecycle::locks::LifecycleLocks::new());

    // 3. Recover existing VMs before accepting requests.
    let recovery = RecoveryManager::new(
        repository.clone(),
        Arc::clone(&runtime),
        Arc::clone(&lifecycle_locks),
    );

    recovery.recover().await?;
    tracing::info!("VM recovery completed successfully");

    // 4. Construct the gRPC service.
    let service = HostAgentService::new(repository, Arc::clone(&runtime), lifecycle_locks);

    // 5. Configure the listener.
    let address: SocketAddr = std::env::var("HOST_AGENT_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:50051".to_string())
        .parse()?;

    tracing::info!("Host Agent listening on {}", address);

    // 6. Start serving RPC requests.
    // 6. Start serving RPC requests with bounded graceful shutdown.
    let server = Server::builder()
        .add_service(HostAgentServer::new(service))
        .serve_with_shutdown(address, shutdown_signal());

    match tokio::time::timeout(std::time::Duration::from_secs(30), server).await {
        Ok(Ok(())) => {
            tracing::info!("Host Agent shut down gracefully");
        }
        Ok(Err(error)) => {
            return Err(error.into());
        }
        Err(_) => {
            tracing::error!("Graceful shutdown exceeded 30 seconds; server future timed out");

            return Err("Host Agent shutdown timed out".into());
        }
    }

    Ok(())
}
