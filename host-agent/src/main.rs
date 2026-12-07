mod lifecycle;
mod metrics;
mod persistence;
mod recovery;
mod runtime;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = persistence::create_pool("host-agent.db").await?;

    persistence::run_migrations(&pool).await?;

    println!("Database connected and migrations applied!");

    Ok(())
}


