use anyhow::{Result, bail};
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
        // Generate a candidate ID. The database decides whether
        // this request creates a new VM or reuses an existing one.
        let candidate_id = Uuid::new_v4().to_string();

        let result = self
            .repository
            .create_or_get_vm(
                &candidate_id,
                "host-001",
                idempotency_key,
                config.vcpu,
                config.memory_mb,
            )
            .await?;

        // An existing request must never create another runtime.
        if !result.created {
            match result.vm.state {
                VmState::Ready | VmState::Running => {
                    return Ok(result.vm.id);
                }
                state => {
                    bail!(
                        "VM {} already exists in state {:?}; recovery or reconciliation is required",
                        result.vm.id,
                        state
                    );
                }
            }
        }

        // Configure the runtime with the database-assigned VM ID.
        config.vm_id = result.vm.id.clone();

        let mut vm = result.vm;

        // Pending -> Creating
        vm = self
            .repository
            .transition_vm(&vm.id, VmState::Pending, VmState::Creating, vm.generation)
            .await?;

        // Create VM resources.
        self.runtime.create(&config).await?;

        // Creating -> Booting
        vm = self
            .repository
            .transition_vm(&vm.id, VmState::Creating, VmState::Booting, vm.generation)
            .await?;

        // Boot VM.
        self.runtime.boot(&config).await?;

        // Booting -> Ready
        self.repository
            .transition_vm(&vm.id, VmState::Booting, VmState::Ready, vm.generation)
            .await?;

        Ok(config.vm_id)
    }
}
