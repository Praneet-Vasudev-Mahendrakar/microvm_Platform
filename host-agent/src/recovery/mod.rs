use crate::lifecycle::locks::LifecycleLocks;
use crate::lifecycle::state::VmState;
use crate::persistence::repository::{VmRecord, VmRepository};
use crate::runtime::{RuntimeStatus, VmRuntime};
use anyhow::Result;
use std::sync::Arc;

pub struct RecoveryManager<R: VmRuntime> {
    repository: VmRepository,
    runtime: R,
    locks: Arc<LifecycleLocks>,
}

impl<R: VmRuntime> RecoveryManager<R> {
    pub fn new(repository: VmRepository, runtime: R, locks: Arc<LifecycleLocks>) -> Self {
        Self {
            repository,
            runtime,
            locks,
        }
    }

    pub async fn recover(&self) -> Result<()> {
        let states = [
            VmState::Creating,
            VmState::Booting,
            VmState::Ready,
            VmState::Running,
            VmState::Terminating,
        ];

        let mut failures = Vec::new();

        for state in states {
            let vms = self.repository.list_vms_by_state(state).await?;
            for vm in vms {
                let vm_id = vm.id.clone();

                let lock = self.locks.get(&vm_id);
                let _guard = lock.lock().await;

                // Reload after acquiring the lock because the listed record
                // may have become stale while waiting.
                let current_vm = match self.repository.get_vm(&vm_id).await {
                    Ok(vm) => vm,
                    Err(error) => {
                        failures.push(format!("VM {vm_id}: failed to reload: {error:#}"));
                        continue;
                    }
                };

                // Another operation may already have completed this VM.
                if !states.contains(&current_vm.state) {
                    continue;
                }

                if let Err(error) = self.reconcile_vm(current_vm).await {
                    failures.push(format!("VM {vm_id}: {error:#}"));
                }
            }
        }

        if !failures.is_empty() {
            anyhow::bail!(
                "Recovery completed with {} failure(s): {}",
                failures.len(),
                failures.join("; ")
            );
        }

        Ok(())
    }

    async fn reconcile_vm(&self, mut vm: VmRecord) -> Result<()> {
        // Terminating always retries cleanup. terminate() must be idempotent.
        if vm.state == VmState::Terminating {
            return self.cleanup_vm(vm).await;
        }

        let runtime_status = self.runtime.inspect(&vm.id).await?;

        match (vm.state, runtime_status) {
            // Runtime boot succeeded, but the database update was interrupted.
            (VmState::Creating, RuntimeStatus::Ready) => {
                vm = self
                    .repository
                    .transition_vm(&vm.id, VmState::Creating, VmState::Booting, vm.generation)
                    .await?;

                self.repository
                    .transition_vm(&vm.id, VmState::Booting, VmState::Ready, vm.generation)
                    .await?;

                Ok(())
            }

            // Runtime is ready; finish the interrupted database transition.
            (VmState::Booting, RuntimeStatus::Ready) => {
                self.repository
                    .transition_vm(&vm.id, VmState::Booting, VmState::Ready, vm.generation)
                    .await?;

                Ok(())
            }

            // Database and runtime agree.
            (VmState::Ready | VmState::Running, RuntimeStatus::Ready) => Ok(()),

            // Any other combination is inconsistent. Clean up conservatively.
            (VmState::Creating, _)
            | (VmState::Booting, _)
            | (VmState::Ready, _)
            | (VmState::Running, _) => self.cleanup_vm(vm).await,

            // These states should not be passed to this method.
            (state, _) => {
                anyhow::bail!("Unexpected VM state during recovery: {:?}", state);
            }
        }
    }

    async fn cleanup_vm(&self, mut vm: VmRecord) -> Result<()> {
        if vm.state != VmState::Terminating {
            vm = self
                .repository
                .transition_vm(&vm.id, vm.state, VmState::Terminating, vm.generation)
                .await?;
        }

        if let Err(cleanup_error) = self.runtime.terminate(&vm.id).await {
            let error_message = format!("Recovery cleanup failed: {cleanup_error:#}");

            self.repository
                .record_error(&vm.id, VmState::Terminating, vm.generation, &error_message)
                .await?;

            return Err(cleanup_error);
        }

        self.repository
            .transition_vm(
                &vm.id,
                VmState::Terminating,
                VmState::Terminated,
                vm.generation,
            )
            .await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::mock::MockRuntime;
    use crate::runtime::{VmConfig, VmRuntime};
    use sqlx::sqlite::SqlitePoolOptions;

    #[tokio::test]
    async fn test_recover_vm_that_booted_before_crash() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();

        sqlx::migrate!("./migrations").run(&pool).await.unwrap();

        let repository = VmRepository::new(pool.clone());
        let runtime = MockRuntime::default();

        let vm_id = "vm-recovery-001";

        let vm = repository
            .create_vm(vm_id, "host-001", "recovery-test")
            .await
            .unwrap();

        repository
            .transition_vm(vm_id, VmState::Pending, VmState::Creating, vm.generation)
            .await
            .unwrap();

        let config = VmConfig {
            vm_id: vm_id.to_string(),
            vcpu: 1,
            memory_mb: 128,
        };

        // Simulate runtime success before the database reaches Ready.
        runtime.create(&config).await.unwrap();
        runtime.boot(&config).await.unwrap();

        let recovery = RecoveryManager::new(repository, runtime, Arc::new(LifecycleLocks::new()));
        recovery.recover().await.unwrap();

        let state: String = sqlx::query_scalar("SELECT state FROM vms WHERE id = ?")
            .bind(vm_id)
            .fetch_one(&pool)
            .await
            .unwrap();

        assert_eq!(state, "ready");
    }

    #[tokio::test]
    async fn test_recover_removes_vm_missing_from_runtime() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();

        sqlx::migrate!("./migrations").run(&pool).await.unwrap();

        let repository = VmRepository::new(pool.clone());
        let runtime = MockRuntime::default();

        let vm_id = "vm-recovery-missing";

        let vm = repository
            .create_vm(vm_id, "host-001", "recovery-missing")
            .await
            .unwrap();

        repository
            .transition_vm(vm_id, VmState::Pending, VmState::Creating, vm.generation)
            .await
            .unwrap();

        // Simulate a crash before runtime creation:
        // database says Creating, but runtime reports Absent.

        let recovery = RecoveryManager::new(repository, runtime, Arc::new(LifecycleLocks::new()));
        recovery.recover().await.unwrap();

        let state: String = sqlx::query_scalar("SELECT state FROM vms WHERE id = ?")
            .bind(vm_id)
            .fetch_one(&pool)
            .await
            .unwrap();

        assert_eq!(state, "terminated");
    }

    #[tokio::test]
    async fn test_recovery_cleanup_failure_keeps_vm_terminating() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();

        sqlx::migrate!("./migrations").run(&pool).await.unwrap();

        let repository = VmRepository::new(pool.clone());
        let runtime = MockRuntime {
            fail_terminate: true,
            ..Default::default()
        };

        let vm_id = "vm-recovery-cleanup-failure";

        let vm = repository
            .create_vm(vm_id, "host-001", "recovery-cleanup-failure")
            .await
            .unwrap();

        repository
            .transition_vm(vm_id, VmState::Pending, VmState::Creating, vm.generation)
            .await
            .unwrap();

        let recovery = RecoveryManager::new(repository, runtime, Arc::new(LifecycleLocks::new()));

        assert!(recovery.recover().await.is_err());

        let state: String = sqlx::query_scalar("SELECT state FROM vms WHERE id = ?")
            .bind(vm_id)
            .fetch_one(&pool)
            .await
            .unwrap();

        assert_eq!(state, "terminating");

        let error: Option<String> = sqlx::query_scalar("SELECT error FROM vms WHERE id = ?")
            .bind(vm_id)
            .fetch_one(&pool)
            .await
            .unwrap();

        assert!(error.unwrap().contains("Recovery cleanup failed"));
    }

    #[tokio::test]
    async fn test_recovery_continues_after_one_vm_fails() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();

        sqlx::migrate!("./migrations").run(&pool).await.unwrap();

        let repository = VmRepository::new(pool.clone());

        let runtime = MockRuntime {
            fail_terminate_for: ["vm-failure".to_string()].into_iter().collect(),
            ..Default::default()
        };

        for vm_id in ["vm-failure", "vm-success"] {
            let vm = repository
                .create_vm(vm_id, "host-001", vm_id)
                .await
                .unwrap();

            repository
                .transition_vm(vm_id, VmState::Pending, VmState::Creating, vm.generation)
                .await
                .unwrap();
        }

        let recovery = RecoveryManager::new(repository, runtime, Arc::new(LifecycleLocks::new()));

        // Recovery reports an error, but must process both VMs.
        assert!(recovery.recover().await.is_err());

        let failed_state: String = sqlx::query_scalar("SELECT state FROM vms WHERE id = ?")
            .bind("vm-failure")
            .fetch_one(&pool)
            .await
            .unwrap();

        let successful_state: String = sqlx::query_scalar("SELECT state FROM vms WHERE id = ?")
            .bind("vm-success")
            .fetch_one(&pool)
            .await
            .unwrap();

        assert_eq!(failed_state, "terminating");
        assert_eq!(successful_state, "terminated");
    }

    #[tokio::test]
    async fn test_recovery_waits_for_lifecycle_lock() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();

        sqlx::migrate!("./migrations").run(&pool).await.unwrap();

        let repository = VmRepository::new(pool.clone());
        let runtime = Arc::new(MockRuntime::default());
        let locks = Arc::new(LifecycleLocks::new());

        let vm_id = "vm-recovery-lock-001";

        let vm = repository
            .create_vm(vm_id, "host-001", "recovery-lock-test")
            .await
            .unwrap();

        repository
            .transition_vm(vm_id, VmState::Pending, VmState::Creating, vm.generation)
            .await
            .unwrap();

        let config = VmConfig {
            vm_id: vm_id.to_string(),
            vcpu: 1,
            memory_mb: 128,
        };

        runtime.create(&config).await.unwrap();
        runtime.boot(&config).await.unwrap();

        // Hold the VM lock before recovery starts.
        let lock = locks.get(vm_id);
        let guard = lock.lock().await;

        let recovery =
            RecoveryManager::new(repository.clone(), Arc::clone(&runtime), Arc::clone(&locks));

        let mut recovery_task = tokio::spawn(async move { recovery.recover().await });

        // Recovery must remain blocked while we hold the lock.
        let result =
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut recovery_task).await;

        assert!(
            result.is_err(),
            "Recovery should wait for the lifecycle lock"
        );

        // Release the lock so recovery can proceed.
        drop(guard);

        recovery_task.await.unwrap().unwrap();

        let recovered_vm = repository.get_vm(vm_id).await.unwrap();
        assert_eq!(recovered_vm.state, VmState::Ready);
    }
}
