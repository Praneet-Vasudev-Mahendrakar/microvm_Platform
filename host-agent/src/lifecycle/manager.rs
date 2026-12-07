use anyhow::Result;
use uuid::Uuid;

use crate::lifecycle::state::VmState;
use crate::persistence::repository::VmRepository;
use crate::runtime::{VmConfig, VmRuntime};

pub struct LifecycleManager<R: VmRuntime> {
    repository: VmRepository,
    runtime: R,
}

impl<R: VmRuntime> LifecycleManager<R> {
    pub fn new(repository: VmRepository, runtime: R) -> Self {
        Self {
            repository,
            runtime,
        }
    }

    pub async fn provision(&self, mut config: VmConfig, idempotency_key: &str) -> Result<String> {
        // Generate a globally unique VM ID.
        let vm_id = Uuid::new_v4().to_string();
        config.vm_id = vm_id.clone();

        let mut vm = self
            .repository
            .create_vm(&vm_id, "host-001", idempotency_key)
            .await?;

        // Pending -> Creating
        vm = self
            .repository
            .transition_vm(&vm.id, VmState::Pending, VmState::Creating, vm.generation)
            .await?;

        // Create runtime resources
        self.runtime.create(&config).await?;

        // Creating -> Booting
        vm = self
            .repository
            .transition_vm(&vm.id, VmState::Creating, VmState::Booting, vm.generation)
            .await?;

        // Boot VM
        self.runtime.boot(&config).await?;

        // Booting -> Ready
        self.repository
            .transition_vm(&vm.id, VmState::Booting, VmState::Ready, vm.generation)
            .await?;

        Ok(vm_id)
    }
}
