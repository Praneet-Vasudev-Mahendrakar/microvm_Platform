mod lifecycle;
mod metrics;
mod persistence;
mod recovery;
mod runtime;

use lifecycle::manager::LifecycleManager;
use persistence::repository::VmRepository;
use runtime::VmConfig;
use runtime::mock::MockRuntime;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt().with_env_filter("info").init();

    println!("Starting MicroVM Host Agent...");

    let pool = persistence::create_pool("host-agent.db").await?;
    persistence::run_migrations(&pool).await?;

    let repository = VmRepository::new(pool);
    let manager = LifecycleManager::new(repository, MockRuntime::default());

    let vm_id = manager
        .provision(
            VmConfig {
                vm_id: String::new(),
                vcpu: 1,
                memory_mb: 128,
            },
            "request-demo-001",
        )
        .await?;

    println!("VM provisioning completed successfully!");
    println!("Generated VM ID: {vm_id}");

    Ok(())
}
