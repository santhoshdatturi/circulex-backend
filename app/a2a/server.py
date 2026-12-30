import json
from collections.abc import AsyncGenerator
from typing import TYPE_CHECKING, Any, override

from a2a.auth.user import UnauthenticatedUser, User
from a2a.extensions.common import HTTP_EXTENSION_HEADER, get_requested_extensions
from a2a.server.agent_execution import SimpleRequestContextBuilder
from a2a.server.context import ServerCallContext
from a2a.server.request_handlers.default_request_handler_v2 import (
    DefaultRequestHandlerV2,
)
from a2a.server.routes.agent_card_routes import create_agent_card_routes
from a2a.server.routes.common import DefaultServerCallContextBuilder
from a2a.server.routes.fastapi_routes import add_a2a_routes_to_fastapi
from a2a.server.routes.jsonrpc_routes import create_jsonrpc_routes
from a2a.server.routes.rest_routes import create_rest_routes
from a2a.types import (
    AgentCard,
    CancelTaskRequest,
    GetTaskRequest,
    ListTasksRequest,
    ListTasksResponse,
    SubscribeToTaskRequest,
    Task,
)
from a2a.utils.constants import AGENT_CARD_WELL_KNOWN_PATH
from a2a.utils.errors import InvalidRequestError
from fastapi import FastAPI
from starlette.routing import Mount
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.a2a.agent_card import (
    A2A_BASE_PATH,
    LEGACY_AGENT_CARD_PATH,
    build_circulex_agent_card,
)
from app.a2a.executor import CirculexAgentExecutor
from app.a2a.store import create_a2a_task_store_and_stream
from app.api.dependencies import (
    AuthenticatedCaller,
    authenticate_authorization_header,
)
from app.core.config import settings
from app.core.errors import AuthenticationError
from app.infrastructure.database import open_app_db_session
from app.models.a2a import team_owner_key

if TYPE_CHECKING:
    from starlette.requests import Request


class CirculexA2AUser(User):
    """A2A User adapter scoping task ownership to the authenticated team."""

    def __init__(self, caller: AuthenticatedCaller) -> None:
        self._caller = caller

    @property
    @override
    def is_authenticated(self) -> bool:
        return True

    @property
    @override
    def user_name(self) -> str:
        return team_owner_key(self._caller.team_id)


class CirculexServerCallContextBuilder(DefaultServerCallContextBuilder):
    """Attaches pre-authenticated team caller / auth errors onto ServerCallContext."""

    @override
    def build(self, request: "Request") -> ServerCallContext:
        state: dict[str, Any] = {}
        if "auth" in request.scope:
            state["auth"] = request.auth
        state["headers"] = dict(request.headers)
        caller = request.scope.get("a2a_caller")
        auth_error = request.scope.get("a2a_auth_error")
        if isinstance(caller, AuthenticatedCaller):
            state["caller"] = caller
        if isinstance(auth_error, AuthenticationError):
            state["auth_error"] = auth_error

        user: User = (
            CirculexA2AUser(caller)
            if isinstance(caller, AuthenticatedCaller)
            else UnauthenticatedUser()
        )
        return ServerCallContext(
            user=user,
            state=state,
            requested_extensions=get_requested_extensions(
                request.headers.getlist(HTTP_EXTENSION_HEADER)
            ),
        )


class CirculexRequestHandler(DefaultRequestHandlerV2):
    """Enforces authenticated team isolation on task-inspection endpoints."""

    @staticmethod
    def _require_authenticated(context: ServerCallContext) -> None:
        if not context.user.is_authenticated:
            raise InvalidRequestError(message="Authentication required.")

    @override
    async def on_get_task(
        self, params: GetTaskRequest, context: ServerCallContext
    ) -> Task | None:
        self._require_authenticated(context)
        return await super().on_get_task(params, context)

    @override
    async def on_list_tasks(
        self, params: ListTasksRequest, context: ServerCallContext
    ) -> ListTasksResponse:
        self._require_authenticated(context)
        return await super().on_list_tasks(params, context)

    @override
    async def on_cancel_task(
        self, params: CancelTaskRequest, context: ServerCallContext
    ) -> Task | None:
        self._require_authenticated(context)
        return await super().on_cancel_task(params, context)

    @override
    async def on_subscribe_to_task(
        self, params: SubscribeToTaskRequest, context: ServerCallContext
    ) -> AsyncGenerator[Any, None]:
        self._require_authenticated(context)
        async for event in super().on_subscribe_to_task(params, context):
            yield event


class A2ACallerAuthMiddleware:
    """Resolves Bearer caller authentication onto ASGI scope for ``/a2a`` requests."""

    def __init__(self, app: ASGIApp, *, fastapi_app: FastAPI | None = None) -> None:
        self.app = app
        self.fastapi_app = fastapi_app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        path = scope.get("path", "")
        if scope["type"] == "http" and path.startswith(A2A_BASE_PATH):
            auth_header: str | None = None
            for key, value in scope.get("headers", []):
                if key.lower() == b"authorization":
                    auth_header = value.decode("latin-1")
                    break
            if auth_header:
                try:
                    async with open_app_db_session(self.fastapi_app) as db:
                        scope["a2a_caller"] = await authenticate_authorization_header(
                            auth_header, db=db
                        )
                except AuthenticationError as exc:
                    scope["a2a_auth_error"] = exc

        await self.app(scope, receive, send)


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
                        method = (
                            payload.get("method", "")
                            if isinstance(payload, dict)
                            else ""
                        )
                        is_v03 = isinstance(method, str) and "/" in method
                    except (ValueError, TypeError):
                        pass

                    if not is_v03:
                        headers.append((b"a2a-version", self.default_version))
                        scope["headers"] = headers

                    body_sent = False

                    async def replay_receive() -> Message:
                        nonlocal body_sent
                        if not body_sent:
                            body_sent = True
                            return {
                                "type": "http.request",
                                "body": body,
                                "more_body": False,
                            }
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
    JSON-RPC (`/a2a`), and HTTP+JSON REST (`/a2a/...`) routes onto FastAPI,
    backed by PostgreSQL task/event persistence and multi-turn conversation memory.
    """
    app.add_middleware(A2ACallerAuthMiddleware, fastapi_app=app)
    app.add_middleware(DefaultA2AVersionMiddleware)
    agent_card = build_circulex_agent_card()
    task_store, event_stream = create_a2a_task_store_and_stream(app)
    context_builder = CirculexServerCallContextBuilder()
    request_handler = CirculexRequestHandler(
        agent_executor=CirculexAgentExecutor(app),
        task_store=task_store,
        event_stream=event_stream,
        interrupted_task_timeout=60.0,
        request_context_builder=SimpleRequestContextBuilder(
            should_populate_referred_tasks=True,
            task_store=task_store.as_task_store,
        ),
        agent_card=agent_card,
    )
    app.state.a2a_request_handler = request_handler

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
            context_builder=context_builder,
            enable_v0_3_compat=True,
        ),
        # Circulex scopes tenant via Bearer JWT; drop SDK's root `/{tenant}` catch-all Mount
        # so it cannot shadow later FastAPI routes.
        rest_routes=[
            route
            for route in create_rest_routes(
                request_handler,
                path_prefix=A2A_BASE_PATH,
                context_builder=context_builder,
                enable_v0_3_compat=True,
            )
            if not isinstance(route, Mount)
        ],
    )
