import json

from a2a.server.request_handlers.default_request_handler_v2 import (
    DefaultRequestHandlerV2,
)
from a2a.server.routes.agent_card_routes import create_agent_card_routes
from a2a.server.routes.fastapi_routes import add_a2a_routes_to_fastapi
from a2a.server.routes.jsonrpc_routes import create_jsonrpc_routes
from a2a.server.routes.rest_routes import create_rest_routes
from a2a.server.tasks.inmemory_task_store import InMemoryTaskStore
from a2a.types import AgentCard
from a2a.utils.constants import AGENT_CARD_WELL_KNOWN_PATH
from fastapi import FastAPI
from starlette.routing import Mount
from starlette.types import ASGIApp, Receive, Scope, Send

from app.a2a.agent_card import (
    A2A_BASE_PATH,
    LEGACY_AGENT_CARD_PATH,
    build_circulex_agent_card,
)
from app.a2a.executor import CirculexAgentExecutor
from app.core.config import settings


class DefaultA2AVersionMiddleware:
    """Defaults omitted ``A2A-Version`` headers to ``1.0`` for v1.0 ``/a2a`` requests.

    Preserves v0.3 compatibility for slash-style JSON-RPC methods (e.g. ``message/send``)
    and ``/a2a/v1/...`` REST routes when no explicit ``A2A-Version`` header is sent.
    """

    def __init__(self, app: ASGIApp, default_version: bytes = b"1.0") -> None:
        self.app = app
        self.default_version = default_version

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        path = scope.get("path", "")
        if scope["type"] == "http" and path.startswith(A2A_BASE_PATH):
            headers = list(scope.get("headers", []))
            if not any(k.lower() == b"a2a-version" for k, _ in headers):
                if path == A2A_BASE_PATH and scope.get("method") == "POST":
                    chunks: list[bytes] = []
                    more_body = True
                    while more_body:
                        message = await receive()
                        chunks.append(message.get("body", b""))
                        more_body = message.get("more_body", False)
                    body = b"".join(chunks)

                    is_v03 = False
                    try:
                        payload = json.loads(body)
                        method = payload.get("method", "") if isinstance(payload, dict) else ""
                        is_v03 = isinstance(method, str) and "/" in method
                    except (ValueError, TypeError):
                        pass

                    if not is_v03:
                        headers.append((b"a2a-version", self.default_version))
                        scope["headers"] = headers

                    body_sent = False

                    async def replay_receive() -> dict[str, object]:
                        nonlocal body_sent
                        if not body_sent:
                            body_sent = True
                            return {"type": "http.request", "body": body, "more_body": False}
                        return await receive()

                    await self.app(scope, replay_receive, send)
                    return

                if not path.startswith(f"{A2A_BASE_PATH}/v1/"):
                    headers.append((b"a2a-version", self.default_version))
                    scope["headers"] = headers

        await self.app(scope, receive, send)


async def _refresh_agent_card(_: AgentCard) -> AgentCard:
    return build_circulex_agent_card(settings.BACKEND_API_URL)


def mount_a2a_routes(app: FastAPI) -> None:
    """
    Mounts the single Circulex A2A Agent Card (`/.well-known/agent-card.json`),
    JSON-RPC (`/a2a`), and HTTP+JSON REST (`/a2a/...`) routes onto FastAPI.
    """
    app.add_middleware(DefaultA2AVersionMiddleware)
    agent_card = build_circulex_agent_card()
    request_handler = DefaultRequestHandlerV2(
        agent_executor=CirculexAgentExecutor(app),
        task_store=InMemoryTaskStore(),
        agent_card=agent_card,
    )

    agent_card_routes = [
        *create_agent_card_routes(
            agent_card,
            card_modifier=_refresh_agent_card,
            card_url=AGENT_CARD_WELL_KNOWN_PATH,
            cache_control="public, max-age=300",
        ),
        *create_agent_card_routes(
            agent_card,
            card_modifier=_refresh_agent_card,
            card_url=LEGACY_AGENT_CARD_PATH,
            cache_control="public, max-age=300",
        ),
    ]

    add_a2a_routes_to_fastapi(
        app,
        agent_card_routes=agent_card_routes,
        jsonrpc_routes=create_jsonrpc_routes(
            request_handler,
            rpc_url=A2A_BASE_PATH,
            enable_v0_3_compat=True,
        ),
        # Circulex scopes tenant via Bearer JWT; drop SDK's root `/{tenant}` catch-all Mount
        # so it cannot shadow later FastAPI routes.
        rest_routes=[
            route
            for route in create_rest_routes(
                request_handler,
                path_prefix=A2A_BASE_PATH,
                enable_v0_3_compat=True,
            )
            if not isinstance(route, Mount)
        ],
    )
