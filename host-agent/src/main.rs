mod lifecycle;
mod metrics;
mod persistence;
mod recovery;
mod runtime;

use std::sync::Arc;

//use lifecycle::manager::LifecycleManager;
use persistence::repository::VmRepository;
use recovery::RecoveryManager;
use runtime::mock::MockRuntime;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt().with_env_filter("info").init();

    tracing::info!("Starting MicroVM Host Agent");

    // 1. Initialize database.
    let pool = persistence::create_pool("host-agent.db").await?;
    persistence::run_migrations(&pool).await?;

    let repository = VmRepository::new(pool);

    // 2. Initialize shared runtime.
    let runtime = Arc::new(MockRuntime::default());

    // 3. Recover existing VMs before accepting new work.
    let recovery = RecoveryManager::new(repository.clone(), Arc::clone(&runtime));

    recovery.recover().await?;

    tracing::info!("VM recovery completed successfully");

    tracing::info!("Host Agent initialization completed");

    // Temporary development provisioning.
    /*let vm_id = manager
        .provision(
            runtime::VmConfig {
                vm_id: String::new(),
                vcpu: 1,
                memory_mb: 128,
            },
            "request-demo-001",
        )
        .await?;

    tracing::info!(vm_id = %vm_id, "VM provisioning completed");
    */
    tracing::info!("Host Agent startup completed; ready for request server integration");

    Ok(())
}
