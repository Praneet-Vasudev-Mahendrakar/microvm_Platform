
from pydantic import BaseModel, Field, field_validator


class ProvisionVmRequest(BaseModel):
    idempotency_key: str = Field(min_length=1, max_length=128)
    vcpu: int = Field(ge=1, le=255)
    memory_mb: int = Field(ge=1)

    @field_validator("idempotency_key")
    @classmethod
    def validate_idempotency_key(cls, value: str) -> str:
        value = value.strip()

        if not value:
            raise ValueError("idempotency_key must not be empty")

        return value


class VmResponse(BaseModel):
    vm_id: str
    state: str


class VmStatusResponse(VmResponse):
    error: str = ""
