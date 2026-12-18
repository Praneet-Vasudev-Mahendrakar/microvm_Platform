use std::sync::Arc;

use tonic::{Request, Response, Status};

use crate::lifecycle::locks::LifecycleLocks;
use crate::lifecycle::manager::LifecycleManager;
use crate::lifecycle::state::VmState;
use crate::persistence::repository::VmRepository;
use crate::proto::hostagent::v1::{
    GetStatusRequest, GetStatusResponse, ProvisionRequest, ProvisionResponse, TerminateRequest,
    TerminateResponse, VmState as ProtoVmState, host_agent_server::HostAgent,
};
use crate::runtime::{VmConfig, VmRuntime};

pub struct HostAgentService<R: VmRuntime> {
    lifecycle: LifecycleManager<Arc<R>>,
    repository: VmRepository,
}

impl<R: VmRuntime> HostAgentService<R> {
    pub fn new(repository: VmRepository, runtime: Arc<R>, locks: Arc<LifecycleLocks>) -> Self {
        Self {
            lifecycle: LifecycleManager::new(repository.clone(), runtime, locks),
            repository,
        }
    }
}

fn to_proto_state(state: VmState) -> ProtoVmState {
    match state {
        VmState::Pending => ProtoVmState::Pending,
        VmState::Creating => ProtoVmState::Creating,
        VmState::Booting => ProtoVmState::Booting,
        VmState::Ready => ProtoVmState::Ready,
        VmState::Running => ProtoVmState::Running,
        VmState::Terminating => ProtoVmState::Terminating,
        VmState::Terminated => ProtoVmState::Terminated,
    }
}

#[tonic::async_trait]
impl<R: VmRuntime + 'static> HostAgent for HostAgentService<R> {
    async fn provision(
        &self,
        request: Request<ProvisionRequest>,
    ) -> Result<Response<ProvisionResponse>, Status> {
        let request = request.into_inner();

        if request.idempotency_key.trim().is_empty() {
            return Err(Status::invalid_argument(
                "idempotency_key must not be empty",
            ));
        }

        let vcpu = u8::try_from(request.vcpu)
            .map_err(|_| Status::invalid_argument("vcpu is out of range"))?;

        if vcpu == 0 || request.memory_mb == 0 {
            return Err(Status::invalid_argument(
                "vcpu and memory_mb must be greater than zero",
            ));
        }

        let vm_id = self
            .lifecycle
            .provision(
                VmConfig {
                    vm_id: String::new(),
                    vcpu,
                    memory_mb: request.memory_mb,
                },
                &request.idempotency_key,
            )
            .await
            .map_err(|error| Status::internal(format!("{error:#}")))?;

        let vm = self
            .repository
            .get_vm(&vm_id)
            .await
            .map_err(|error| Status::internal(format!("{error:#}")))?;

        Ok(Response::new(ProvisionResponse {
            vm_id,
            state: to_proto_state(vm.state) as i32,
        }))
    }

    async fn terminate(
        &self,
        request: Request<TerminateRequest>,
    ) -> Result<Response<TerminateResponse>, Status> {
        let vm_id = request.into_inner().vm_id;

        if vm_id.trim().is_empty() {
            return Err(Status::invalid_argument("vm_id must not be empty"));
        }

        // Distinguish a missing VM from a termination failure.
        self.repository
            .get_vm(&vm_id)
            .await
            .map_err(|_| Status::not_found("VM not found"))?;

        self.lifecycle
            .terminate(&vm_id)
            .await
            .map_err(|error| Status::internal(format!("{error:#}")))?;

        let vm = self
            .repository
            .get_vm(&vm_id)
            .await
            .map_err(|error| Status::internal(format!("{error:#}")))?;

        Ok(Response::new(TerminateResponse {
            vm_id,
            state: to_proto_state(vm.state) as i32,
        }))
    }

    async fn get_status(
        &self,
        request: Request<GetStatusRequest>,
    ) -> Result<Response<GetStatusResponse>, Status> {
        let vm_id = request.into_inner().vm_id;

        if vm_id.trim().is_empty() {
            return Err(Status::invalid_argument("vm_id must not be empty"));
        }

        let vm = self
            .repository
            .get_vm(&vm_id)
            .await
            .map_err(|_| Status::not_found("VM not found"))?;

        Ok(Response::new(GetStatusResponse {
            vm_id: vm.id,
            state: to_proto_state(vm.state) as i32,
            error: vm.error.unwrap_or_default(),
        }))
    }
}
