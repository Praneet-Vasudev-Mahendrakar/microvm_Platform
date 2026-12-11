use anyhow::{Result, bail};
use async_trait::async_trait;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Mutex;
use tracing::info;

use super::{RuntimeStatus, RuntimeVm, VmConfig, VmRuntime};

#[derive(Default)]
pub struct MockRuntime {
    pub fail_create: bool,
    pub fail_boot: bool,
    pub fail_terminate: bool,
    pub fail_terminate_for: HashSet<String>,
    pub(crate) vm_states: Mutex<HashMap<String, RuntimeStatus>>,
}

#[async_trait]
impl VmRuntime for MockRuntime {
    async fn create(&self, config: &VmConfig) -> Result<RuntimeVm> {
        info!(vm_id = %config.vm_id, "Mock VM creation started");

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        if self.fail_create {
            bail!("Mock VM creation failed");
        }

        self.vm_states
            .lock()
            .map_err(|_| anyhow::anyhow!("Mock runtime state lock poisoned"))?
            .insert(config.vm_id.clone(), RuntimeStatus::Created);

        info!(vm_id = %config.vm_id, "Mock VM created");

        Ok(RuntimeVm { pid: None })
    }

    async fn boot(&self, config: &VmConfig) -> Result<()> {
        info!(vm_id = %config.vm_id, "Mock VM boot started");

        tokio::time::sleep(std::time::Duration::from_millis(150)).await;

        if self.fail_boot {
            bail!("Mock VM boot failed");
        }

        self.vm_states
            .lock()
            .map_err(|_| anyhow::anyhow!("Mock runtime state lock poisoned"))?
            .insert(config.vm_id.clone(), RuntimeStatus::Ready);

        info!(vm_id = %config.vm_id, "Mock VM boot completed");

        Ok(())
    }

    async fn inspect(&self, vm_id: &str) -> Result<RuntimeStatus> {
        let states = self
            .vm_states
            .lock()
            .map_err(|_| anyhow::anyhow!("Mock runtime state lock poisoned"))?;

        Ok(states.get(vm_id).copied().unwrap_or(RuntimeStatus::Absent))
    }

    async fn terminate(&self, vm_id: &str) -> Result<()> {
        info!(vm_id = %vm_id, "Mock VM termination started");

        if self.fail_terminate || self.fail_terminate_for.contains(vm_id) {
            bail!("Mock VM cleanup failed");
        }
        self.vm_states
            .lock()
            .map_err(|_| anyhow::anyhow!("Mock runtime state lock poisoned"))?
            .remove(vm_id);

        info!(vm_id = %vm_id, "Mock VM terminated");

        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_runtime_inspection_lifecycle() {
        let runtime = MockRuntime::default();

        let config = VmConfig {
            vm_id: "vm-inspect-001".to_string(),
            vcpu: 1,
            memory_mb: 128,
        };

        assert_eq!(
            runtime.inspect(&config.vm_id).await.unwrap(),
            RuntimeStatus::Absent
        );

        runtime.create(&config).await.unwrap();

        assert_eq!(
            runtime.inspect(&config.vm_id).await.unwrap(),
            RuntimeStatus::Created
        );

        runtime.boot(&config).await.unwrap();

        assert_eq!(
            runtime.inspect(&config.vm_id).await.unwrap(),
            RuntimeStatus::Ready
        );

        runtime.terminate(&config.vm_id).await.unwrap();

        assert_eq!(
            runtime.inspect(&config.vm_id).await.unwrap(),
            RuntimeStatus::Absent
        );
    }
}
