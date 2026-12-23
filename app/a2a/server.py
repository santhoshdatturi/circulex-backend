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

from app.a2a.agent_card import (
    A2A_BASE_PATH,
    LEGACY_AGENT_CARD_PATH,
    build_circulex_agent_card,
)
from app.a2a.executor import CirculexAgentExecutor
from app.core.config import settings


async def _refresh_agent_card(_: AgentCard) -> AgentCard:
    return build_circulex_agent_card(settings.BACKEND_API_URL)


def mount_a2a_routes(app: FastAPI) -> None:
    """
    Mounts the single Circulex A2A Agent Card (`/.well-known/agent-card.json`),
    JSON-RPC (`/a2a`), and HTTP+JSON REST (`/a2a/...`) routes onto FastAPI.
    """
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
