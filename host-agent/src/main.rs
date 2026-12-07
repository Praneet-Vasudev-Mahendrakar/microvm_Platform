mod lifecycle;
mod metrics;
mod persistence;
mod recovery;
mod runtime;

use persistence::repository::VmRepository;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Starting MicroVM Host Agent...");

    // 1. Connect to SQLite
    let pool = persistence::create_pool("host-agent.db").await?;

    // 2. Apply database migrations
    persistence::run_migrations(&pool).await?;

    println!("Database connected successfully.");

    // 3. Initialize repository
    let repository = VmRepository::new(pool);

    // 4. Create a test VM record
    let vm = repository
        .create_vm(
            "vm-demo-001",
            "host-001",
            "startup-demo-001",
        )
        .await?;

    println!("VM created successfully!");
    println!("VM ID: {}", vm.id);
    println!("VM State: {:?}", vm.state);
    println!("Generation: {}", vm.generation);

    Ok(())
}