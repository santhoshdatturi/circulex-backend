from fastapi import APIRouter

from app.api.rest.a2a_contexts import router as a2a_contexts_router
from app.api.rest.agent_tokens import router as agent_tokens_router
from app.api.rest.auth import router as auth_router
from app.api.rest.circulars import router as circulars_router
from app.api.rest.files import router as files_router
from app.api.rest.github import router as github_router
from app.api.rest.internal_sandboxes import router as internal_sandboxes_router
from app.api.rest.mcp import router as mcp_router
from app.api.rest.pricing import router as pricing_router
from app.api.rest.usage import router as usage_router
from app.api.rest.webhooks import router as webhooks_router
from app.core.config import settings

api_router = APIRouter(prefix=settings.API_V1_STR)

if settings.ENV in ("development", "local", "test"):
    api_router.include_router(auth_router)

api_router.include_router(a2a_contexts_router)
api_router.include_router(agent_tokens_router)
api_router.include_router(files_router)
api_router.include_router(circulars_router)
api_router.include_router(github_router)
api_router.include_router(internal_sandboxes_router)
api_router.include_router(mcp_router)
api_router.include_router(pricing_router)
api_router.include_router(usage_router)
api_router.include_router(webhooks_router)
