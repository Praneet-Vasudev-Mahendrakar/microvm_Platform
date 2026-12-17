
from fastapi import Request

from app import host_agent_pb2_grpc


def get_host_agent_stub(
    request: Request,
) -> host_agent_pb2_grpc.HostAgentStub:
    return request.app.state.host_agent_stub
