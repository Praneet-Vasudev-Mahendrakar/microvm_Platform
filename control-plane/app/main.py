
import os
from contextlib import asynccontextmanager

import grpc
from fastapi import FastAPI

from app import host_agent_pb2_grpc
from app.routers.vms import router as vm_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    target = os.getenv("HOST_AGENT_TARGET", "127.0.0.1:50051")

    channel = grpc.aio.insecure_channel(target)

    app.state.host_agent_channel = channel
    app.state.host_agent_stub = host_agent_pb2_grpc.HostAgentStub(channel)

    print(f"Host Agent gRPC target configured: {target}")

    yield

    await channel.close()
    print("Host Agent gRPC channel closed")


app = FastAPI(
    title="MicroVM Control Plane",
    version="0.1.0",
    lifespan=lifespan,
)

app.include_router(vm_router)


@app.get("/health")
async def health():
    return {"status": "ok"}
