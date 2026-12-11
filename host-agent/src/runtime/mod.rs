/*
Our lifecycle manager should not know whether the VM runs through:
- A mock implementation.
- Firecracker.
- Another future virtualization backend.
It only needs to know that it can create, boot, and terminate a VM.
*/


pub mod mock;

use anyhow::Result;
use async_trait::async_trait;

#[derive(Debug, Clone)]
pub struct VmConfig {
    pub vm_id: String,
    pub vcpu: u8,
    pub memory_mb: u32,
}

#[derive(Debug, Clone)]
pub struct RuntimeVm {
    pub pid: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeStatus {
    Absent,
    Created,
    Running,
}

#[async_trait]
pub trait VmRuntime: Send + Sync {
    async fn create(&self, config: &VmConfig) -> Result<RuntimeVm>;

    async fn boot(&self, config: &VmConfig) -> Result<()>;

    async fn inspect(&self, vm_id: &str) -> Result<RuntimeStatus>;

    async fn terminate(&self, vm_id: &str) -> Result<()>;
}
