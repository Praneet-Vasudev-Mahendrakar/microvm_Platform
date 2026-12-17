
from fastapi import APIRouter, Depends, HTTPException
from grpc import RpcError, StatusCode

from app import host_agent_pb2
from app.dependencies import get_host_agent_stub
from app.schemas import (
    ProvisionVmRequest,
    VmResponse,
    VmStatusResponse,
)

router = APIRouter(prefix="/v1/vms", tags=["VMs"])


def handle_grpc_error(error: RpcError) -> None:
    code = error.code()

    if code == StatusCode.INVALID_ARGUMENT:
        raise HTTPException(status_code=400, detail=error.details())

    if code == StatusCode.NOT_FOUND:
        raise HTTPException(status_code=404, detail="VM not found")

    if code == StatusCode.UNAVAILABLE:
        raise HTTPException(
            status_code=503,
            detail="Host agent unavailable",
        )

    if code == StatusCode.DEADLINE_EXCEEDED:
        raise HTTPException(
            status_code=504,
            detail="Host agent request timed out",
        )

    raise HTTPException(status_code=502, detail="Host agent request failed")


@router.post("", response_model=VmResponse)
async def provision_vm(
    payload: ProvisionVmRequest,
    stub=Depends(get_host_agent_stub),
):
    try:
        response = await stub.Provision(
            host_agent_pb2.ProvisionRequest(
                idempotency_key=payload.idempotency_key,
                vcpu=payload.vcpu,
                memory_mb=payload.memory_mb,
            ),
            timeout=10,
        )

        return VmResponse(
            vm_id=response.vm_id,
            state=host_agent_pb2.VmState.Name(response.state),
        )

    except RpcError as error:
        handle_grpc_error(error)


@router.get("/{vm_id}", response_model=VmStatusResponse)
async def get_vm_status(
    vm_id: str,
    stub=Depends(get_host_agent_stub),
):
    try:
        response = await stub.GetStatus(
            host_agent_pb2.GetStatusRequest(vm_id=vm_id),
            timeout=5,
        )

        return VmStatusResponse(
            vm_id=response.vm_id,
            state=host_agent_pb2.VmState.Name(response.state),
            error=response.error,
        )

    except RpcError as error:
        handle_grpc_error(error)


@router.delete("/{vm_id}", response_model=VmResponse)
async def terminate_vm(
    vm_id: str,
    stub=Depends(get_host_agent_stub),
):
    try:
        response = await stub.Terminate(
            host_agent_pb2.TerminateRequest(vm_id=vm_id),
            timeout=10,
        )

        return VmResponse(
            vm_id=response.vm_id,
            state=host_agent_pb2.VmState.Name(response.state),
        )

    except RpcError as error:
        handle_grpc_error(error)
