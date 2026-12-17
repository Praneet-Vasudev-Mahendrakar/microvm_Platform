
import grpc
from fastapi.testclient import TestClient
import pytest
from app.main import app
from app import host_agent_pb2
from app.dependencies import get_host_agent_stub

@pytest.fixture
def client():
    original_overrides = app.dependency_overrides.copy()

    with TestClient(app) as test_client:
        yield test_client

    app.dependency_overrides = original_overrides


class FakeHostAgentStub:
    async def Provision(self, request, timeout=None):
        assert request.idempotency_key == "test-provision-001"
        assert request.vcpu == 2
        assert request.memory_mb == 512
        

        return host_agent_pb2.ProvisionResponse(
            vm_id="test-vm-123",
            state=host_agent_pb2.VM_STATE_READY,
        )

    async def Terminate(self, request, timeout=None):
        assert request.vm_id == "test-vm-123"

        return host_agent_pb2.TerminateResponse(
            vm_id="test-vm-123",
            state=host_agent_pb2.VM_STATE_TERMINATED,
        )
    
    async def GetStatus(self, request, timeout=None):
        assert request.vm_id == "test-vm-123"

        return host_agent_pb2.GetStatusResponse(
            vm_id="test-vm-123",
            state=host_agent_pb2.VM_STATE_READY,
            error="",
        )
    

class FakeIdempotencyStub:
    def __init__(self):
        self.received_keys = []

    async def Provision(self, request, timeout=None):
        self.received_keys.append(request.idempotency_key)

        return host_agent_pb2.ProvisionResponse(
            vm_id="stable-vm-123",
            state=host_agent_pb2.VM_STATE_READY,
        )
    
class FakeDifferentKeysStub:
    def __init__(self):
        self.received_keys = []

    async def Provision(self, request, timeout=None):
        self.received_keys.append(request.idempotency_key)

        return host_agent_pb2.ProvisionResponse(
            vm_id=f"vm-{len(self.received_keys)}",
            state=host_agent_pb2.VM_STATE_READY,
        )    

class FakeNotFoundStub:
    async def GetStatus(self, request, timeout=None):
        error = grpc.aio.AioRpcError(
            grpc.StatusCode.NOT_FOUND,
            None,
            None,
            "VM not found",
        )
        raise error

class FakeUnavailableStub:
    async def GetStatus(self, request, timeout=None):
        raise grpc.aio.AioRpcError(
            grpc.StatusCode.UNAVAILABLE,
            None,
            None,
            "Host agent unavailable",
        )

class FakeTimeoutStub:
    async def GetStatus(self, request, timeout=None):
        raise grpc.aio.AioRpcError(
            grpc.StatusCode.DEADLINE_EXCEEDED,
            None,
            None,
            "Host agent request timed out",
        )

def test_provision_vm(client):
    fake_stub = FakeHostAgentStub()
    app.dependency_overrides[get_host_agent_stub] = lambda: fake_stub

    response = client.post(
        "/v1/vms",
        json={
            "idempotency_key": "test-provision-001",
            "vcpu": 2,
            "memory_mb": 512,
        },
    )

    assert response.status_code == 200
    assert response.json() == {
        "vm_id": "test-vm-123",
        "state": "VM_STATE_READY",
    }



def test_get_vm_status(client):
    fake_stub = FakeHostAgentStub()
    app.dependency_overrides[get_host_agent_stub] = lambda: fake_stub

    response = client.get("/v1/vms/test-vm-123")

    assert response.status_code == 200
    assert response.json() == {
        "vm_id": "test-vm-123",
        "state": "VM_STATE_READY",
        "error": "",
    }

def test_terminate_vm(client):
    fake_stub = FakeHostAgentStub()
    app.dependency_overrides[get_host_agent_stub] = lambda: fake_stub

    response = client.delete("/v1/vms/test-vm-123")

    assert response.status_code == 200
    assert response.json() == {
        "vm_id": "test-vm-123",
        "state": "VM_STATE_TERMINATED",
    }

def test_provision_vm_rejects_invalid_input(client):
    
    response = client.post(
            "/v1/vms",
            json={
                "idempotency_key": "test-invalid-001",
                "vcpu": 0,
                "memory_mb": 512,
            },
    )

    assert response.status_code == 422

def test_get_missing_vm_returns_404(client):
    fake_stub = FakeNotFoundStub()
    app.dependency_overrides[get_host_agent_stub] = lambda: fake_stub

    response = client.get("/v1/vms/missing-vm")

    assert response.status_code == 404
    assert response.json() == {"detail": "VM not found"}

    

def test_host_agent_unavailable_returns_503(client):
    fake_stub = FakeUnavailableStub()
    app.dependency_overrides[get_host_agent_stub] = lambda: fake_stub

    response = client.get("/v1/vms/test-vm-123")

    assert response.status_code == 503
    assert response.json() == {
        "detail": "Host agent unavailable"
    }

    

def test_host_agent_timeout_returns_504(client):
    fake_stub = FakeTimeoutStub()
    app.dependency_overrides[get_host_agent_stub] = lambda: fake_stub

    response = client.get("/v1/vms/test-vm-123")

    assert response.status_code == 504
    assert response.json() == {
        "detail": "Host agent request timed out"
    }

def test_repeated_provision_forwards_same_idempotency_key(client):
    fake_stub = FakeIdempotencyStub()
    app.dependency_overrides[get_host_agent_stub] = lambda: fake_stub

    payload = {
        "idempotency_key": "retry-test-001",
        "vcpu": 2,
        "memory_mb": 512,
    }

    first_response = client.post("/v1/vms", json=payload)
    second_response = client.post("/v1/vms", json=payload)

    assert first_response.status_code == 200
    assert second_response.status_code == 200

    assert first_response.json()["vm_id"] == "stable-vm-123"
    assert second_response.json()["vm_id"] == "stable-vm-123"

    assert fake_stub.received_keys == [
        "retry-test-001",
        "retry-test-001",
    ]

def test_provision_rejects_empty_idempotency_key(client):
    response = client.post(
        "/v1/vms",
        json={
            "idempotency_key": "   ",
            "vcpu": 2,
            "memory_mb": 512,
        },
    )

    assert response.status_code == 422

def test_different_idempotency_keys_are_forwarded(client):
    fake_stub = FakeDifferentKeysStub()
    app.dependency_overrides[get_host_agent_stub] = lambda: fake_stub

    payload = {
        "vcpu": 2,
        "memory_mb": 512,
    }

    first = client.post(
        "/v1/vms",
        json={**payload, "idempotency_key": "request-001"},
    )

    second = client.post(
        "/v1/vms",
        json={**payload, "idempotency_key": "request-002"},
    )

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json()["vm_id"] != second.json()["vm_id"]
    assert fake_stub.received_keys == ["request-001", "request-002"]