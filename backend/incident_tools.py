from __future__ import annotations

from contextlib import asynccontextmanager
from contextvars import ContextVar
from copy import deepcopy
from typing import Any, AsyncIterator

from langchain_core.tools import tool
from mcp.server.fastmcp import FastMCP

mcp = FastMCP("incident-response-tools")
_rollback_approved: ContextVar[bool] = ContextVar("rollback_approved", default=False)


@asynccontextmanager
async def approved_rollback_context() -> AsyncIterator[None]:
    token = _rollback_approved.set(True)
    try:
        yield
    finally:
        _rollback_approved.reset(token)

SCENARIOS: dict[str, dict[str, Any]] = {
    "payment-502": {
        "id": "payment-502",
        "title": "Payment-Service 502 Spike after v2.4.1 deploy",
        "service_name": "Payment-Service",
        "logs": [
            "18:02:11 ERROR upstream request failed: connection reset by peer",
            "18:02:12 ERROR POST /v1/charges returned 502 (upstream timeout 30s)",
            "18:02:16 WARN payment-worker retry queue depth=1842",
            "18:03:02 ERROR database pool acquire timed out after 5000ms",
        ],
        "deployments": [
            {"version": "v2.4.1", "deployed_at": "2026-12-15T18:00:00Z", "status": "active"},
            {"version": "v2.4.0", "deployed_at": "2026-12-12T09:30:00Z", "status": "previous"},
        ],
        "metrics": {
            "http_5xx_rate": "18.7%",
            "p95_latency_ms": 8420,
            "database_pool_utilization": "100%",
            "cpu_utilization": "64%",
            "window": "last 10 minutes",
        },
        "root_cause": "The v2.4.1 release introduced a slower charge-query path, exhausting the database connection pool and causing upstream timeouts.",
        "actions": [
            "Approve rollback to v2.4.0 to restore the known-good request path.",
            "After recovery, inspect the charge-query change and add a load regression test.",
            "Drain and monitor the payment retry queue after service recovery.",
        ],
        "rollback_recommended": True,
        "target_version": "v2.4.0",
    },
    "auth-redis": {
        "id": "auth-redis",
        "title": "Auth-Service Redis Connection Exhaustion",
        "service_name": "Auth-Service",
        "logs": [
            "17:51:09 ERROR RedisConnectionException: max number of clients reached",
            "17:51:14 WARN token-cache acquire latency=3200ms",
            "17:52:01 ERROR POST /oauth/token returned 503",
            "17:52:08 WARN connection pool active=500 idle=0 waiters=126",
        ],
        "deployments": [
            {"version": "v5.8.2", "deployed_at": "2026-12-14T11:20:00Z", "status": "active"},
            {"version": "v5.8.1", "deployed_at": "2026-12-10T16:05:00Z", "status": "previous"},
        ],
        "metrics": {
            "redis_connected_clients": "500 / 500",
            "auth_5xx_rate": "9.2%",
            "p95_latency_ms": 3670,
            "redis_memory": "41%",
            "window": "last 10 minutes",
        },
        "root_cause": "The Redis client pool has reached its configured connection limit. The current evidence points to connection lifecycle or pool sizing, not a recent deployment regression.",
        "actions": [
            "Inspect Redis client close/release paths and pool sizing.",
            "Temporarily increase the Redis client limit only after checking Redis capacity.",
            "Add connection-pool saturation alerts and a leak regression test.",
        ],
        "rollback_recommended": False,
        "target_version": None,
    },
}

_CUSTOM_SERVICE_DATA: dict[str, dict[str, Any]] = {}


def _scenario_for(service_name: str) -> dict[str, Any] | None:
    for scenario in SCENARIOS.values():
        if scenario["service_name"].casefold() == service_name.casefold():
            return scenario
    return _CUSTOM_SERVICE_DATA.get(service_name.casefold())


async def _read_logs(service_name: str) -> dict[str, Any]:
    scenario = _scenario_for(service_name)
    return {
        "service_name": service_name,
        "logs": deepcopy(scenario["logs"]) if scenario else [
            "No matching incident logs are preloaded for this service.",
            "Connect a log provider to retrieve live service logs.",
        ],
    }


async def _read_deployments(service_name: str) -> dict[str, Any]:
    scenario = _scenario_for(service_name)
    return {
        "service_name": service_name,
        "deployments": deepcopy(scenario["deployments"]) if scenario else [],
    }


async def _read_metrics(service_name: str) -> dict[str, Any]:
    scenario = _scenario_for(service_name)
    return {
        "service_name": service_name,
        "metrics": deepcopy(scenario["metrics"]) if scenario else {
            "status": "No live metrics provider configured",
        },
    }


async def _rollback(service_name: str, target_version: str) -> dict[str, Any]:
    if not _rollback_approved.get():
        raise PermissionError("Rollback requires explicit human approval")
    scenario = _scenario_for(service_name)
    known_versions = {
        item["version"] for item in scenario["deployments"]
    } if scenario else set()
    if known_versions and target_version not in known_versions:
        raise ValueError(f"{target_version} is not a known deployment for {service_name}")
    return {
        "service_name": service_name,
        "target_version": target_version,
        "status": "simulated_success",
        "message": f"Rollback of {service_name} to {target_version} was simulated.",
    }


@mcp.tool()
async def get_service_logs(service_name: str) -> dict[str, Any]:
    """Read recent service logs for an incident investigation."""
    return await _read_logs(service_name)


@mcp.tool()
async def get_recent_deployments(service_name: str) -> dict[str, Any]:
    """Read recent deployment versions for a service."""
    return await _read_deployments(service_name)


@mcp.tool()
async def get_metrics(service_name: str) -> dict[str, Any]:
    """Read current operational metrics for a service."""
    return await _read_metrics(service_name)


@mcp.tool()
async def rollback_deployment(service_name: str, target_version: str) -> dict[str, Any]:
    """Simulate a deployment rollback; approval is enforced by the API workflow."""
    return await _rollback(service_name, target_version)


@tool
async def logs_tool(service_name: str) -> dict[str, Any]:
    """Read recent service logs for an incident investigation."""
    return await _read_logs(service_name)


@tool
async def deployments_tool(service_name: str) -> dict[str, Any]:
    """Read recent deployment versions for a service."""
    return await _read_deployments(service_name)


@tool
async def metrics_tool(service_name: str) -> dict[str, Any]:
    """Read current operational metrics for a service."""
    return await _read_metrics(service_name)


@tool
async def rollback_tool(service_name: str, target_version: str) -> dict[str, Any]:
    """Simulate a deployment rollback after a human has approved it."""
    return await _rollback(service_name, target_version)
