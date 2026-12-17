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

    async fn handle_provision_failure(&self, vm_id: &str, error: anyhow::Error) -> Result<()> {
        let mut vm = self.repository.get_vm(vm_id).await?;
        let error_message = format!("{error:#}");

        // Move the VM into Terminating.
        vm = match vm.state {
            VmState::Creating => {
                self.repository
                    .transition_vm(
                        vm_id,
                        VmState::Creating,
                        VmState::Terminating,
                        vm.generation,
                    )
                    .await?
            }
            VmState::Booting => {
                self.repository
                    .transition_vm(vm_id, VmState::Booting, VmState::Terminating, vm.generation)
                    .await?
            }
            VmState::Terminating => vm,
            state => {
                bail!(
                    "Cannot clean up VM {} from state {:?}; original error: {}",
                    vm_id,
                    state,
                    error_message
                );
            }
        };

        // Persist the original provisioning failure.
        vm = self
            .repository
            .record_error(vm_id, VmState::Terminating, vm.generation, &error_message)
            .await?;

        // Attempt runtime cleanup.
        if let Err(cleanup_error) = self.runtime.terminate(vm_id).await {
            let combined_error = format!("{}; cleanup failed: {cleanup_error:#}", error_message);

            // Preserve both the provisioning and cleanup failures.
            self.repository
                .record_error(vm_id, VmState::Terminating, vm.generation, &combined_error)
                .await?;

            return Err(anyhow::anyhow!("{combined_error}"));
        }

        // Only mark Terminated after cleanup succeeds.
        self.repository
            .transition_vm(
                vm_id,
                VmState::Terminating,
                VmState::Terminated,
                vm.generation,
            )
            .await?;

        Ok(())
    }

    pub async fn terminate(&self, vm_id: &str) -> Result<()> {
        let mut vm = self.repository.get_vm(vm_id).await?;

        // Termination requests are idempotent.
        if vm.state == VmState::Terminated {
            return Ok(());
        }

        // Resume cleanup if an earlier attempt already entered Terminating.
        if vm.state != VmState::Terminating {
            vm = self
                .repository
                .transition_vm(vm_id, vm.state, VmState::Terminating, vm.generation)
                .await?;
        }

        // Do not mark Terminated until runtime cleanup succeeds.
        if let Err(cleanup_error) = self.runtime.terminate(vm_id).await {
            let error_message = format!("VM termination cleanup failed: {cleanup_error:#}");

            self.repository
                .record_error(vm_id, VmState::Terminating, vm.generation, &error_message)
                .await?;

            return Err(anyhow::anyhow!("{error_message}"));
        }

        self.repository
            .transition_vm(
                vm_id,
                VmState::Terminating,
                VmState::Terminated,
                vm.generation,
            )
            .await?;

        Ok(())
    }

    pub async fn provision(&self, mut config: VmConfig, idempotency_key: &str) -> Result<String> {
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

        config.vm_id = result.vm.id.clone();
        let mut vm = result.vm;

        vm = self
            .repository
            .transition_vm(&vm.id, VmState::Pending, VmState::Creating, vm.generation)
            .await?;

        // Runtime creation failure.
        if let Err(error) = self.runtime.create(&config).await {
            let cleanup_result = self
                .handle_provision_failure(&vm.id, anyhow::anyhow!("{error:#}"))
                .await;

            return match cleanup_result {
                Ok(()) => Err(error),
                Err(cleanup_error) => Err(anyhow::anyhow!(
                    "VM creation failed: {error:#}; cleanup also failed: {cleanup_error:#}"
                )),
            };
        }

        vm = match self
            .repository
            .transition_vm(&vm.id, VmState::Creating, VmState::Booting, vm.generation)
            .await
        {
            Ok(updated_vm) => updated_vm,
            Err(transition_error) => {
                let cleanup_result = self
                    .handle_provision_failure(
                        &vm.id,
                        anyhow::anyhow!(
                            "Failed to persist Creating -> Booting transition: {transition_error:#}"
                        ),
                    )
                    .await;

                return match cleanup_result {
                    Ok(()) => Err(transition_error),
                    Err(cleanup_error) => Err(anyhow::anyhow!(
                        "State transition failed: {transition_error:#}; \
                    cleanup also failed: {cleanup_error:#}"
                    )),
                };
            }
        };

        // Runtime boot failure.
        if let Err(error) = self.runtime.boot(&config).await {
            let cleanup_result = self
                .handle_provision_failure(&vm.id, anyhow::anyhow!("{error:#}"))
                .await;

            return match cleanup_result {
                Ok(()) => Err(error),
                Err(cleanup_error) => Err(anyhow::anyhow!(
                    "VM boot failed: {error:#}; cleanup also failed: {cleanup_error:#}"
                )),
            };
        }

        match self
            .repository
            .transition_vm(&vm.id, VmState::Booting, VmState::Ready, vm.generation)
            .await
        {
            Ok(_) => {}
            Err(transition_error) => {
                let cleanup_result = self
                    .handle_provision_failure(
                        &vm.id,
                        anyhow::anyhow!(
                            "Failed to persist Booting -> Ready transition: {transition_error:#}"
                        ),
                    )
                    .await;

                return match cleanup_result {
                    Ok(()) => Err(transition_error),
                    Err(cleanup_error) => Err(anyhow::anyhow!(
                        "State transition failed: {transition_error:#}; \
                 cleanup also failed: {cleanup_error:#}"
                    )),
                };
            }
        }

        Ok(config.vm_id)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::mock::MockRuntime;
    use sqlx::sqlite::SqlitePoolOptions;

    async fn setup(runtime: MockRuntime) -> (LifecycleManager<MockRuntime>, sqlx::SqlitePool) {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();

        sqlx::migrate!("./migrations").run(&pool).await.unwrap();

        let repository = VmRepository::new(pool.clone());
        let manager = LifecycleManager::new(repository, runtime);

        (manager, pool)
    }

    async fn get_state(pool: &sqlx::SqlitePool, key: &str) -> String {
        sqlx::query_scalar("SELECT state FROM vms WHERE idempotency_key = ?")
            .bind(key)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    async fn get_error(pool: &sqlx::SqlitePool, key: &str) -> Option<String> {
        sqlx::query_scalar("SELECT error FROM vms WHERE idempotency_key = ?")
            .bind(key)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_create_transition_failure_cleans_up_runtime() {
        let runtime = MockRuntime::default();
        let (manager, pool) = setup(runtime).await;

        // Inject a failure only for Creating -> Booting.
        sqlx::query(
            r#"
        CREATE TRIGGER fail_creating_to_booting
        BEFORE UPDATE OF state ON vms
        WHEN OLD.state = 'creating' AND NEW.state = 'booting'
        BEGIN
            SELECT RAISE(ABORT, 'injected transition failure');
        END;
        "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        let result = manager
            .provision(
                VmConfig {
                    vm_id: String::new(),
                    vcpu: 2,
                    memory_mb: 512,
                },
                "transition-failure-test",
            )
            .await;

        // Provisioning must report failure.
        assert!(result.is_err());

        // Find the VM created for this request.
        let vm_id: String = sqlx::query_scalar("SELECT id FROM vms WHERE idempotency_key = ?")
            .bind("transition-failure-test")
            .fetch_one(&pool)
            .await
            .unwrap();

        // Database must record successful cleanup.
        assert_eq!(
            get_state(&pool, "transition-failure-test").await,
            "terminated"
        );

        // Runtime must no longer contain the VM.
        assert_eq!(
            manager.runtime.inspect(&vm_id).await.unwrap(),
            crate::runtime::RuntimeStatus::Absent
        );
    }

    #[tokio::test]
    async fn test_boot_transition_failure_cleans_up_runtime() {
        let runtime = MockRuntime::default();
        let (manager, pool) = setup(runtime).await;

        // Inject a failure only for Creating -> Booting.
        sqlx::query(
            r#"
        CREATE TRIGGER fail_booting_to_ready
        BEFORE UPDATE OF state ON vms
        WHEN OLD.state = 'booting' AND NEW.state = 'ready'
        BEGIN
          SELECT RAISE(ABORT, 'injected transition failure');
        END;
         "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        let result = manager
            .provision(
                VmConfig {
                    vm_id: String::new(),
                    vcpu: 2,
                    memory_mb: 512,
                },
                "boot-transition-failure-test",
            )
            .await;

        // Provisioning must report failure.
        assert!(result.is_err());

        // Find the VM created for this request.
        let vm_id: String = sqlx::query_scalar("SELECT id FROM vms WHERE idempotency_key = ?")
            .bind("boot-transition-failure-test")
            .fetch_one(&pool)
            .await
            .unwrap();

        // Database must record successful cleanup.
        assert_eq!(
            get_state(&pool, "boot-transition-failure-test").await,
            "terminated"
        );

        // Runtime must no longer contain the VM.
        assert_eq!(
            manager.runtime.inspect(&vm_id).await.unwrap(),
            crate::runtime::RuntimeStatus::Absent
        );
    }

    #[tokio::test]
    async fn test_create_failure_cleans_up_vm() {
        let (manager, pool) = setup(MockRuntime {
            fail_create: true,
            ..Default::default()
        })
        .await;

        let result = manager
            .provision(
                VmConfig {
                    vm_id: String::new(),
                    vcpu: 1,
                    memory_mb: 128,
                },
                "test-create-failure",
            )
            .await;

        assert!(result.is_err());

        let state = get_state(&pool, "test-create-failure").await;
        assert_eq!(state, "terminated");
    }

    #[tokio::test]
    async fn test_boot_failure_cleans_up_vm() {
        let (manager, pool) = setup(MockRuntime {
            fail_boot: true,
            ..Default::default()
        })
        .await;

        let result = manager
            .provision(
                VmConfig {
                    vm_id: String::new(),
                    vcpu: 1,
                    memory_mb: 128,
                },
                "test-boot-failure",
            )
            .await;

        assert!(result.is_err());

        let state = get_state(&pool, "test-boot-failure").await;
        assert_eq!(state, "terminated");
    }

    #[tokio::test]
    async fn test_cleanup_failure_leaves_vm_terminating() {
        let (manager, pool) = setup(MockRuntime {
            fail_create: true,
            fail_terminate: true,
            ..Default::default()
        })
        .await;

        let result = manager
            .provision(
                VmConfig {
                    vm_id: String::new(),
                    vcpu: 1,
                    memory_mb: 128,
                },
                "test-cleanup-failure",
            )
            .await;

        assert!(result.is_err());

        let state = get_state(&pool, "test-cleanup-failure").await;
        assert_eq!(state, "terminating");
        let error = get_error(&pool, "test-cleanup-failure")
            .await
            .expect("Failure reason should be persisted");

        assert!(error.contains("Mock VM creation failed"));
        assert!(error.contains("Mock VM cleanup failed"));
    }

    #[tokio::test]
    async fn test_termination_succeeds_and_is_idempotent() {
        let (manager, pool) = setup(MockRuntime::default()).await;

        let vm_id = manager
            .provision(
                VmConfig {
                    vm_id: String::new(),
                    vcpu: 1,
                    memory_mb: 128,
                },
                "test-terminate-success",
            )
            .await
            .unwrap();

        manager.terminate(&vm_id).await.unwrap();

        // A repeated request should also succeed.
        manager.terminate(&vm_id).await.unwrap();

        let state = get_state(&pool, "test-terminate-success").await;
        assert_eq!(state, "terminated");
    }

    #[tokio::test]
    async fn test_termination_cleanup_failure_keeps_vm_terminating() {
        let (manager, pool) = setup(MockRuntime {
            fail_terminate: true,
            ..Default::default()
        })
        .await;

        let vm_id = manager
            .provision(
                VmConfig {
                    vm_id: String::new(),
                    vcpu: 1,
                    memory_mb: 128,
                },
                "test-terminate-failure",
            )
            .await
            .unwrap();

        let result = manager.terminate(&vm_id).await;

        assert!(result.is_err());

        let state = get_state(&pool, "test-terminate-failure").await;
        assert_eq!(state, "terminating");
    }
}
