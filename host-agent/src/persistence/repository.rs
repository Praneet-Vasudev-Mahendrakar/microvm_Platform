use anyhow::{Result, anyhow};
use sqlx::{Row, SqlitePool};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::lifecycle::state::VmState;

#[derive(Debug, Clone)]
pub struct VmRecord {
    pub id: String,
    pub state: VmState,
    pub generation: i64,
    pub host_id: String,
    pub pid: Option<i64>,
    pub process_start_time: Option<i64>,
    pub idempotency_key: String,
    pub created_at: String,
    pub updated_at: String,
    pub error: Option<String>,
    pub vcpu: i64,
    pub memory_mb: i64,
}

#[derive(Debug)]
pub struct CreateVmResult {
    pub vm: VmRecord,
    pub created: bool,
}

#[derive(Clone)]
pub struct VmRepository {
    pool: SqlitePool,
}

impl VmRepository {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

    // Create a VM or return the existing VM for the same idempotency key.
    pub async fn create_or_get_vm(
        &self,
        id: &str,
        host_id: &str,
        idempotency_key: &str,
        vcpu: u8,
        memory_mb: u32,
    ) -> Result<CreateVmResult> {
        let now = current_timestamp();

        let mut tx = self.pool.begin().await?;

        // Insert only if this host + idempotency key does not exist.
        let insert_result = sqlx::query(
            r#"
            INSERT INTO vms (
                id,
                state,
                generation,
                host_id,
                idempotency_key,
                created_at,
                updated_at,
                vcpu,
                memory_mb
            )
            VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(host_id, idempotency_key) DO NOTHING
            "#,
        )
        .bind(id)
        .bind(encode_state(VmState::Pending)?)
        .bind(host_id)
        .bind(idempotency_key)
        .bind(&now)
        .bind(&now)
        .bind(i64::from(vcpu))
        .bind(i64::from(memory_mb))
        .execute(&mut *tx)
        .await?;

        // The database tells us whether this request created the row.
        let created = insert_result.rows_affected() == 1;

        // Retrieve the existing or newly created VM.
        let row = sqlx::query(
            r#"
            SELECT *
            FROM vms
            WHERE host_id = ? AND idempotency_key = ?
            "#,
        )
        .bind(host_id)
        .bind(idempotency_key)
        .fetch_one(&mut *tx)
        .await?;

        let existing_vcpu: i64 = row.try_get("vcpu")?;
        let existing_memory_mb: i64 = row.try_get("memory_mb")?;

        // An idempotency key cannot be reused with different configuration.
        if existing_vcpu != i64::from(vcpu) || existing_memory_mb != i64::from(memory_mb) {
            anyhow::bail!("Idempotency key reused with different VM configuration");
        }

        let vm = VmRecord {
            id: row.try_get("id")?,
            state: decode_state(&row.try_get::<String, _>("state")?)?,
            generation: row.try_get("generation")?,
            host_id: row.try_get("host_id")?,
            vcpu: existing_vcpu,
            memory_mb: existing_memory_mb,
            pid: row.try_get("pid")?,
            process_start_time: row.try_get("process_start_time")?,
            idempotency_key: row.try_get("idempotency_key")?,
            created_at: row.try_get("created_at")?,
            updated_at: row.try_get("updated_at")?,
            error: row.try_get("error")?,
        };

        tx.commit().await?;

        Ok(CreateVmResult { vm, created })
    }

    // Basic VM creation method retained for existing tests and internal use.
    pub async fn create_vm(
        &self,
        id: &str,
        host_id: &str,
        idempotency_key: &str,
    ) -> Result<VmRecord> {
        let now = current_timestamp();

        sqlx::query(
            r#"
            INSERT INTO vms (
                id,
                state,
                generation,
                host_id,
                idempotency_key,
                created_at,
                updated_at
            )
            VALUES (?, ?, 1, ?, ?, ?, ?)
            "#,
        )
        .bind(id)
        .bind(encode_state(VmState::Pending)?)
        .bind(host_id)
        .bind(idempotency_key)
        .bind(&now)
        .bind(&now)
        .execute(&self.pool)
        .await?;

        self.get_vm(id).await
    }

    // Retrieve a VM using its ID.
    pub async fn get_vm(&self, id: &str) -> Result<VmRecord> {
        let row = sqlx::query("SELECT * FROM vms WHERE id = ?")
            .bind(id)
            .fetch_one(&self.pool)
            .await?;

        let state_string: String = row.try_get("state")?;

        Ok(VmRecord {
            id: row.try_get("id")?,
            state: decode_state(&state_string)?,
            generation: row.try_get("generation")?,
            host_id: row.try_get("host_id")?,
            vcpu: row.try_get("vcpu")?,
            memory_mb: row.try_get("memory_mb")?,
            pid: row.try_get("pid")?,
            process_start_time: row.try_get("process_start_time")?,
            idempotency_key: row.try_get("idempotency_key")?,
            created_at: row.try_get("created_at")?,
            updated_at: row.try_get("updated_at")?,
            error: row.try_get("error")?,
        })
    }

    pub async fn list_vms_by_state(&self, state: VmState) -> Result<Vec<VmRecord>> {
        let rows = sqlx::query("SELECT * FROM vms WHERE state = ? ORDER BY created_at")
            .bind(encode_state(state)?)
            .fetch_all(&self.pool)
            .await?;

        let mut vms = Vec::with_capacity(rows.len());

        for row in rows {
            vms.push(VmRecord {
                id: row.try_get("id")?,
                state: decode_state(&row.try_get::<String, _>("state")?)?,
                generation: row.try_get("generation")?,
                host_id: row.try_get("host_id")?,
                pid: row.try_get("pid")?,
                process_start_time: row.try_get("process_start_time")?,
                idempotency_key: row.try_get("idempotency_key")?,
                created_at: row.try_get("created_at")?,
                updated_at: row.try_get("updated_at")?,
                error: row.try_get("error")?,
                vcpu: row.try_get("vcpu")?,
                memory_mb: row.try_get("memory_mb")?,
            });
        }

        Ok(vms)
    }

    // Perform a state transition using optimistic concurrency control.
    pub async fn transition_vm(
        &self,
        id: &str,
        expected_state: VmState,
        next_state: VmState,
        expected_generation: i64,
    ) -> Result<VmRecord> {
        expected_state.transition(next_state)?;

        let now = current_timestamp();

        let result = sqlx::query(
            r#"
            UPDATE vms
            SET state = ?,
                generation = generation + 1,
                updated_at = ?
            WHERE id = ?
              AND state = ?
              AND generation = ?
            "#,
        )
        .bind(encode_state(next_state)?)
        .bind(&now)
        .bind(id)
        .bind(encode_state(expected_state)?)
        .bind(expected_generation)
        .execute(&self.pool)
        .await?;

        if result.rows_affected() != 1 {
            return Err(anyhow!(
                "VM transition conflict: VM {id}, expected state {expected_state:?}, generation {expected_generation}"
            ));
        }

        self.get_vm(id).await
    }

    pub async fn record_error(
        &self,
        id: &str,
        expected_state: VmState,
        expected_generation: i64,
        error: &str,
    ) -> Result<VmRecord> {
        let now = current_timestamp();

        let result = sqlx::query(
            r#"
        UPDATE vms
        SET error = ?,
            updated_at = ?
        WHERE id = ?
          AND state = ?
          AND generation = ?
        "#,
        )
        .bind(error)
        .bind(&now)
        .bind(id)
        .bind(encode_state(expected_state)?)
        .bind(expected_generation)
        .execute(&self.pool)
        .await?;

        if result.rows_affected() != 1 {
            return Err(anyhow!(
                "VM error recording conflict: VM {id}, expected state {expected_state:?}, generation {expected_generation}"
            ));
        }

        self.get_vm(id).await
    }
}

// Generate a Unix timestamp in milliseconds.
fn current_timestamp() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("System clock is before Unix epoch")
        .as_millis();

    millis.to_string()
}

fn encode_state(state: VmState) -> Result<String> {
    let value = serde_json::to_value(state)?;

    value
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| anyhow!("Could not encode VM state"))
}

fn decode_state(value: &str) -> Result<VmState> {
    Ok(serde_json::from_value(serde_json::Value::String(
        value.to_owned(),
    ))?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use std::sync::Arc;
    use std::time::Duration;

    async fn setup_test_repository() -> VmRepository {
        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect("sqlite::memory:")
            .await
            .unwrap();

        sqlx::migrate!("./migrations").run(&pool).await.unwrap();

        VmRepository::new(pool)
    }

    #[tokio::test]
    async fn test_create_and_get_vm() {
        let repo = setup_test_repository().await;

        let created = repo
            .create_vm("vm-001", "host-001", "request-001")
            .await
            .unwrap();

        assert_eq!(created.id, "vm-001");
        assert_eq!(created.state, VmState::Pending);

        let fetched = repo.get_vm("vm-001").await.unwrap();

        assert_eq!(fetched.id, created.id);
        assert_eq!(fetched.state, VmState::Pending);
    }

    #[tokio::test]
    async fn test_valid_state_transition() {
        let repo = setup_test_repository().await;

        let vm = repo
            .create_vm("vm-002", "host-001", "request-002")
            .await
            .unwrap();

        let updated = repo
            .transition_vm("vm-002", VmState::Pending, VmState::Creating, vm.generation)
            .await
            .unwrap();

        assert_eq!(updated.state, VmState::Creating);
        assert_eq!(updated.generation, vm.generation + 1);
    }

    #[tokio::test]
    async fn test_stale_generation_is_rejected() {
        let repo = setup_test_repository().await;

        let vm = repo
            .create_vm("vm-003", "host-001", "request-003")
            .await
            .unwrap();

        repo.transition_vm("vm-003", VmState::Pending, VmState::Creating, vm.generation)
            .await
            .unwrap();

        let result = repo
            .transition_vm("vm-003", VmState::Creating, VmState::Booting, vm.generation)
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_invalid_transition_is_rejected() {
        let repo = setup_test_repository().await;

        let vm = repo
            .create_vm("vm-004", "host-001", "request-004")
            .await
            .unwrap();

        let result = repo
            .transition_vm("vm-004", VmState::Pending, VmState::Running, vm.generation)
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_duplicate_idempotency_key_is_rejected() {
        let repo = setup_test_repository().await;

        repo.create_vm("vm-005", "host-001", "duplicate-key")
            .await
            .unwrap();

        let result = repo.create_vm("vm-006", "host-001", "duplicate-key").await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_same_idempotency_key_returns_existing_vm() {
        let repo = setup_test_repository().await;

        let first = repo
            .create_or_get_vm("vm-007", "host-001", "same-key", 2, 512)
            .await
            .unwrap();

        let second = repo
            .create_or_get_vm("vm-008", "host-001", "same-key", 2, 512)
            .await
            .unwrap();

        assert!(first.created);
        assert!(!second.created);
        assert_eq!(first.vm.id, second.vm.id);
    }

    #[tokio::test]
    async fn test_idempotency_key_with_different_config_is_rejected() {
        let repo = setup_test_repository().await;

        repo.create_or_get_vm("vm-009", "host-001", "config-key", 2, 512)
            .await
            .unwrap();

        let result = repo
            .create_or_get_vm("vm-010", "host-001", "config-key", 4, 1024)
            .await;

        assert!(result.is_err());
    }


    #[tokio::test]
    async fn test_different_idempotency_keys_create_separate_vms() {
        let repo = setup_test_repository().await;

        let first = repo
            .create_or_get_vm("vm-011", "host-001", "key-one", 2, 512)
            .await
            .unwrap();

        let second = repo
            .create_or_get_vm("vm-012", "host-001", "key-two", 2, 512)
            .await
            .unwrap();

        assert!(first.created);
        assert!(second.created);

        assert_ne!(first.vm.id, second.vm.id);
        assert_eq!(first.vm.id, "vm-011");
        assert_eq!(second.vm.id, "vm-012");
    }

    #[tokio::test]
    async fn test_list_vms_by_state() {
        let repo = setup_test_repository().await;

        repo.create_vm("vm-recovery-001", "host-001", "recovery-test")
            .await
            .unwrap();

        let vms = repo.list_vms_by_state(VmState::Pending).await.unwrap();

        assert_eq!(vms.len(), 1);
        assert_eq!(vms[0].id, "vm-recovery-001");
        assert_eq!(vms[0].state, VmState::Pending);
    }

    #[tokio::test]
    async fn test_concurrent_idempotent_requests_create_only_one_vm() {
        let db_path =
            std::env::temp_dir().join(format!("microvm-test-{}.db", uuid::Uuid::new_v4()));

        let options = SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true)
            .busy_timeout(Duration::from_secs(10));

        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect_with(options)
            .await
            .unwrap();

        sqlx::migrate!("./migrations").run(&pool).await.unwrap();

        let repo = Arc::new(VmRepository::new(pool));

        let repo_a = Arc::clone(&repo);
        let repo_b = Arc::clone(&repo);

        let request_a = tokio::spawn(async move {
            repo_a
                .create_or_get_vm(
                    "concurrent-vm-a",
                    "host-001",
                    "concurrent-request-001",
                    2,
                    512,
                )
                .await
        });

        let request_b = tokio::spawn(async move {
            repo_b
                .create_or_get_vm(
                    "concurrent-vm-b",
                    "host-001",
                    "concurrent-request-001",
                    2,
                    512,
                )
                .await
        });

        let result_a = request_a.await.unwrap().unwrap();
        let result_b = request_b.await.unwrap().unwrap();

        // Exactly one request must create the VM.
        assert_ne!(result_a.created, result_b.created);

        // Both requests must receive the same VM ID.
        assert_eq!(result_a.vm.id, result_b.vm.id);

        // Verify that only one database record exists.
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM vms WHERE host_id = ? AND idempotency_key = ?",
        )
        .bind("host-001")
        .bind("concurrent-request-001")
        .fetch_one(&repo.pool)
        .await
        .unwrap();

        assert_eq!(count, 1);

        repo.pool.close().await;

        let _ = std::fs::remove_file(&db_path);
    }
}
