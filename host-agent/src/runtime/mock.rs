use anyhow::Result;
use async_trait::async_trait;
use tracing::info;

use super::{RuntimeVm, VmConfig, VmRuntime};

pub struct MockRuntime;

#[async_trait]
impl VmRuntime for MockRuntime {
    async fn create(&self, config: &VmConfig) -> Result<RuntimeVm> {
        info!(vm_id = %config.vm_id, "Mock VM creation started");

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        info!(vm_id = %config.vm_id, "Mock VM created");

        Ok(RuntimeVm { pid: None })
    }

    async fn boot(&self, config: &VmConfig) -> Result<()> {
        info!(vm_id = %config.vm_id, "Mock VM boot started");

        tokio::time::sleep(std::time::Duration::from_millis(150)).await;

        info!(vm_id = %config.vm_id, "Mock VM boot completed");

        Ok(())
    }

    async fn terminate(&self, vm_id: &str) -> Result<()> {
        info!(vm_id = %vm_id, "Mock VM terminated");

        Ok(())
    }
}
