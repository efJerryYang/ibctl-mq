"""Server-Sent Events endpoint for real-time multi-instance updates.

Wakes instantly when the instance registry receives a push status update
(via SUBSCRIBE). Falls back to a 15-second browser-health heartbeat.
Only pushes events to the browser when state changes are detected.
"""

from __future__ import annotations

import asyncio
import json
import logging

from fastapi import APIRouter, Request
from sse_starlette.sse import EventSourceResponse

logger = logging.getLogger("dashboard.api.events")
router = APIRouter()


@router.get("/api/v1/events")
async def events(request: Request):
    """SSE stream — pushes state changes and periodic status for all instances."""

    async def event_generator():
        registry = request.app.state.instance_registry
        last_states: dict[str, str] = {}
        last_ready: dict[str, bool] = {}

        while True:
            if await request.is_disconnected():
                break

            # Push-driven during normal operation. Timeout is a connection-health heartbeat.
            notified = await registry.wait_for_update(timeout=15.0)

            try:
                instances = registry.cached_all_status()

                for inst in instances:
                    mode = inst.mode
                    status = inst.status or {}
                    current_state = status.get("state", "unreachable")
                    current_ready = status.get("ready", False)
                    prev_state = last_states.get(mode)
                    prev_ready = last_ready.get(mode)

                    # State change — push immediately
                    if prev_state is not None and current_state != prev_state:
                        yield {
                            "event": "state_change",
                            "data": json.dumps({
                                "mode": mode,
                                "from": prev_state,
                                "to": current_state,
                                "ready": current_ready,
                            }),
                        }

                    # Ready change (connected/disconnected) — push
                    if prev_ready is not None and current_ready != prev_ready:
                        yield {
                            "event": "ready_change",
                            "data": json.dumps({
                                "mode": mode,
                                "ready": current_ready,
                                "state": current_state,
                            }),
                        }

                    last_states[mode] = current_state
                    last_ready[mode] = current_ready

                # Status update (on every push or heartbeat)
                stream_meta = registry.status_stream_metadata()
                yield {
                    "event": "status",
                    "data": json.dumps({
                        "instances": [
                            {
                                "mode": i.mode,
                                "status": i.status,
                                "error": i.error,
                                "cache_age_ms": (
                                    None
                                    if registry.cache_age(i.mode) is None
                                    else round(registry.cache_age(i.mode) * 1000)
                                ),
                            }
                            for i in instances
                        ],
                        "meta": {
                            **stream_meta,
                            "notified": notified,
                            "server_time_unix_ms": __import__("time").time_ns() // 1_000_000,
                        },
                    }),
                }

            except Exception as e:
                logger.debug("SSE event error: %s", e)
                yield {
                    "event": "error",
                    "data": json.dumps({"error": str(e)}),
                }

    return EventSourceResponse(event_generator())
