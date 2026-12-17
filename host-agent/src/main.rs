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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt().with_env_filter("info").init();

    tracing::info!("Starting MicroVM Host Agent");

    // 1. Initialize persistent storage.
    let pool = persistence::create_pool("host-agent.db").await?;
    persistence::run_migrations(&pool).await?;

    let repository = VmRepository::new(pool);
    let runtime = Arc::new(MockRuntime::default());

    // 2. Recover existing VMs before accepting requests.
    let recovery = RecoveryManager::new(repository.clone(), Arc::clone(&runtime));

    recovery.recover().await?;

    tracing::info!("VM recovery completed successfully");

    // 3. Construct the gRPC service.
    let service = HostAgentService::new(repository, Arc::clone(&runtime));

    // 4. Configure the listener.
    let address: SocketAddr = std::env::var("HOST_AGENT_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:50051".to_string())
        .parse()?;

    tracing::info!("Host Agent listening on {}", address);

    // 5. Start serving RPC requests.
    Server::builder()
        .add_service(HostAgentServer::new(service))
        .serve(address)
        .await?;

    Ok(())
}
