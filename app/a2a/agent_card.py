from a2a.types import (
    AgentCapabilities,
    AgentCard,
    AgentInterface,
    AgentProvider,
    AgentSkill,
    HTTPAuthSecurityScheme,
    SecurityRequirement,
    SecurityScheme,
    StringList,
)

from app.core.config import settings

A2A_BASE_PATH = "/a2a"
LEGACY_AGENT_CARD_PATH = "/.well-known/agent.json"


AGENT_NAME = "Circulex Compliance Orchestrator"


def build_circulex_skills() -> list[AgentSkill]:
    """Builds the unified skill catalog exposing all Circulex capabilities."""
    bearer_requirement = [SecurityRequirement(schemes={"bearerAuth": StringList()})]
    return [
        AgentSkill(
            id="capabilities",
            name="Describe Circulex Capabilities",
            description=(
                "Explains Circulex's end-to-end regulatory compliance capabilities, "
                "available A2A skills, required inputs, and authentication expectations."
            ),
            tags=["discovery", "help", "capabilities", "compliance"],
            examples=[
                "What capabilities do you support?",
                '{"skill": "capabilities"}',
            ],
            input_modes=["text/plain", "application/json"],
            output_modes=["application/json", "text/plain"],
        ),
        AgentSkill(
            id="list-circulars",
            name="List & Inspect Regulatory Circulars",
            description=(
                "Lists regulatory circulars for the authenticated bank team (optionally "
                "filtered by status) or polls a specific circular_id for live progress, code-change status per "
                "repository, opened GitHub PR links (repositories[*].pr_url, pr_number, "
                "branch_name, status), live_stage, and artifact readiness flags "
                "(report_available, implementation_spec_available). Always poll this "
                "skill with circular_id after submit-circular to track status, repo "
                "changes/PRs, and when get-implementation-spec and get-compliance-report "
                "are ready."
            ),
            tags=["circulars", "compliance", "status", "pull-requests"],
            examples=[
                "List all regulatory circulars",
                '{"skill": "list-circulars", "status": "pr_open", "limit": 20}',
                '{"skill": "list-circulars", "circular_id": "<uuid>"}',
            ],
            input_modes=["application/json", "text/plain"],
            output_modes=["application/json", "text/plain"],
            security_requirements=bearer_requirement,
        ),
        AgentSkill(
            id="request-upload-url",
            name="Request Circular File Upload URL",
            description=(
                "Generates a temporary upload URL and registers a file record "
                "(returning file_id and upload_url) so an agent can upload a "
                "regulatory circular document before calling submit-circular."
            ),
            tags=["files", "upload", "circulars"],
            examples=[
                (
                    '{"skill": "request-upload-url", "filename": "rbi-kyc-update.pdf", '
                    '"mime_type": "application/pdf"}'
                ),
            ],
            input_modes=["application/json", "text/plain"],
            output_modes=["application/json", "text/plain"],
            security_requirements=bearer_requirement,
        ),
        AgentSkill(
            id="submit-circular",
            name="Launch Regulatory Compliance Pipeline",
            description=(
                "Submits a regulatory circular for automated compliance analysis from "
                "either an uploaded file_id (obtained via request-upload-url or "
                "list-connected-resources) OR a public HTTPS source_url (PDF, HTML "
                "notification page, or text/Markdown). Requires at least one target: "
                "supply repository_ids (supported with both source_url and file_id) for "
                "code changes and PRs, or have an active Bank MCP server connected for "
                "DB parameter proposals. Interprets regulatory clauses, "
                "maps obligations against connected bank policies, prepares code and "
                "parameter updates with verification checks, and opens pull requests on "
                "selected target repositories. After submission, poll list-circulars with "
                "the returned circular id to track status, "
                "live_stage, per-repository change status, opened PR links, "
                "report_available, and implementation_spec_available, and fetch "
                "get-implementation-spec and get-compliance-report once ready."
            ),
            tags=[
                "circulars",
                "url",
                "compliance",
                "automation",
                "pull-requests",
            ],
            examples=[
                (
                    '{"skill": "submit-circular", "source_url": '
                    '"https://rbi.org.in/scripts/NotificationUser.aspx?Id=13782&Mode=0", '
                    '"regulator": "RBI", "repository_ids": ["<repo-uuid>"]}'
                ),
                (
                    '{"skill": "submit-circular", "file_id": "<uuid>", '
                    '"title": "RBI KYC Update", "regulator": "RBI", '
                    '"repository_ids": ["<repo-uuid>"]}'
                ),
                "Analyze this circular URL: https://rbidocs.rbi.org.in/rdocs/notification/PDFs/NT79258FF36ECA8F4886B3B01F55D166C2B2.PDF",
            ],
            input_modes=["application/json", "text/plain"],
            output_modes=["application/json", "text/plain"],
            security_requirements=bearer_requirement,
        ),
        AgentSkill(
            id="retry-circular",
            name="Retry Failed Compliance Pipeline",
            description=(
                "Restarts automated compliance processing for a failed regulatory circular."
            ),
            tags=["circulars", "retry", "automation"],
            examples=[
                '{"skill": "retry-circular", "circular_id": "<uuid>"}',
                "Retry circular <uuid>",
            ],
            input_modes=["application/json", "text/plain"],
            output_modes=["application/json", "text/plain"],
            security_requirements=bearer_requirement,
        ),
        AgentSkill(
            id="get-implementation-spec",
            name="Retrieve Implementation Spec",
            description=(
                "Fetches the Markdown coding task specification built from extracted "
                "regulatory clauses, bank policy mappings (when MCP is connected), "
                "target repository names, and detected verification commands (generated "
                "before the coding agent inspects repository source code). Poll "
                "list-circulars with circular_id until implementation_spec_available is "
                "true (or live_stage reaches running_coding_agent), or poll this skill "
                "until it returns non-empty Markdown."
            ),
            tags=["implementation-spec", "clauses", "markdown", "repositories"],
            examples=[
                '{"skill": "get-implementation-spec", "circular_id": "<uuid>"}',
                "Get implementation spec for <uuid>",
            ],
            input_modes=["application/json", "text/plain"],
            output_modes=["text/markdown", "application/json", "text/plain"],
            security_requirements=bearer_requirement,
        ),
        AgentSkill(
            id="get-compliance-report",
            name="Retrieve Compliance Report & Proposals",
            description=(
                "Fetches the generated compliance report for a circular, including "
                "clause references, bank obligation mappings, code/parameter changes, impact "
                "analysis, DB parameter proposals, and opened pull_requests (with pr_url). "
                "Poll list-circulars with circular_id until report_available is true "
                "(typically right after mapping_obligations finishes when MCP mappings "
                "exist, or once processing completes), or poll this skill until "
                "report_available is true."
            ),
            tags=["compliance-report", "clauses", "obligations", "backtesting"],
            examples=[
                '{"skill": "get-compliance-report", "circular_id": "<uuid>"}',
                "Get compliance report for <uuid>",
            ],
            input_modes=["application/json", "text/plain"],
            output_modes=["application/json", "text/plain"],
            security_requirements=bearer_requirement,
        ),
        AgentSkill(
            id="manage-parameter-proposal",
            name="DB Parameter Governance",
            description=(
                "Executes governance steps on a bank DB parameter proposal: "
                "'submit' (analyst/admin submits value) or 'decide' (reviewer/admin approves "
                "or rejects)."
            ),
            tags=["db-parameters", "governance", "parameters", "approval"],
            examples=[
                (
                    '{"skill": "manage-parameter-proposal", "action": "submit", '
                    '"circular_id": "<uuid>", "proposal_id": "prop-1", '
                    '"proposed_value": "50000", "note": "Aligned with Section 4.2"}'
                ),
                (
                    '{"skill": "manage-parameter-proposal", "action": "decide", '
                    '"circular_id": "<uuid>", "proposal_id": "prop-1", '
                    '"decision": "approve", "note": "Verified against policy"}'
                ),
            ],
            input_modes=["application/json", "text/plain"],
            output_modes=["application/json", "text/plain"],
            security_requirements=bearer_requirement,
        ),
        AgentSkill(
            id="list-connected-resources",
            name="List Repositories, MCP Servers & Files",
            description=(
                "Lists the authenticated team's connected GitHub repositories, configured "
                "bank remote MCP servers (without secrets), and uploaded circular files."
            ),
            tags=["github", "mcp", "files", "configuration"],
            examples=[
                '{"skill": "list-connected-resources"}',
                "List connected repositories and MCP servers",
            ],
            input_modes=["application/json", "text/plain"],
            output_modes=["application/json", "text/plain"],
            security_requirements=bearer_requirement,
        ),
        AgentSkill(
            id="get-circular-usage",
            name="Inspect Circular Usage & Billing",
            description=(
                "Retrieves the compute, storage, and AI model token billing breakdown "
                "for a regulatory circular."
            ),
            tags=["usage", "billing", "compute", "ai-tokens", "circulars"],
            examples=[
                '{"skill": "get-circular-usage", "circular_id": "<uuid>"}',
                "Get usage and billing breakdown for circular <uuid>",
            ],
            input_modes=["application/json", "text/plain"],
            output_modes=["application/json", "text/plain"],
            security_requirements=bearer_requirement,
        ),
        AgentSkill(
            id="get-team-usage-summary",
            name="Get Team Usage Summary",
            description=(
                "Retrieves the team-wide unsettled and settled compute, storage, and "
                "AI usage billing summary, including retained deleted circulars."
            ),
            tags=["usage", "billing", "summary", "team"],
            examples=[
                '{"skill": "get-team-usage-summary"}',
                "Show team usage and billing summary",
            ],
            input_modes=["application/json", "text/plain"],
            output_modes=["application/json", "text/plain"],
            security_requirements=bearer_requirement,
        ),
        AgentSkill(
            id="update-circular",
            name="Update Regulatory Circular",
            description=(
                "Updates metadata (title, regulator, reference_number, notes, or target "
                "repository_ids) on an existing regulatory circular."
            ),
            tags=["circulars", "update", "metadata"],
            examples=[
                (
                    '{"skill": "update-circular", "circular_id": "<uuid>", '
                    '"title": "Updated Circular Title", "notes": "Reviewed"}'
                ),
                "Update notes on circular <uuid>",
            ],
            input_modes=["application/json", "text/plain"],
            output_modes=["application/json", "text/plain"],
            security_requirements=bearer_requirement,
        ),
        AgentSkill(
            id="get-file-download-url",
            name="Get File Download URL",
            description=(
                "Generates a temporary download URL for retrieving a stored circular or "
                "report file belonging to the team."
            ),
            tags=["files", "download"],
            examples=[
                '{"skill": "get-file-download-url", "file_id": "<uuid>"}',
                "Get download URL for file <uuid>",
            ],
            input_modes=["application/json", "text/plain"],
            output_modes=["application/json", "text/plain"],
            security_requirements=bearer_requirement,
        ),
        AgentSkill(
            id="test-mcp-server",
            name="Test MCP Server Connection",
            description=(
                "Runs a connectivity and handshake health check against a configured "
                "team MCP server (admin only)."
            ),
            tags=["mcp", "health", "connectivity", "admin"],
            examples=[
                '{"skill": "test-mcp-server", "server_id": "<uuid>"}',
                "Test MCP server <uuid>",
            ],
            input_modes=["application/json", "text/plain"],
            output_modes=["application/json", "text/plain"],
            security_requirements=bearer_requirement,
        ),
        AgentSkill(
            id="manage-mcp-servers",
            name="Manage Team MCP Servers",
            description=(
                "Creates, updates, deletes, or tests team remote MCP server "
                "connections (admin only)."
            ),
            tags=["mcp", "configuration", "admin"],
            examples=[
                (
                    '{"skill": "manage-mcp-servers", "action": "create", '
                    '"name": "Core Banking MCP", "url": "https://mcp.bank.internal/sse"}'
                ),
                '{"skill": "manage-mcp-servers", "action": "delete", "server_id": "<uuid>"}',
            ],
            input_modes=["application/json", "text/plain"],
            output_modes=["application/json", "text/plain"],
            security_requirements=bearer_requirement,
        ),
    ]


def build_circulex_agent_card(base_url: str = settings.BACKEND_API_URL) -> AgentCard:
    """
    Constructs the single canonical Circulex AgentCard publishing all
    application capabilities under one discoverable A2A endpoint.
    """
    resolved_base = base_url.strip().rstrip("/")
    api_prefix = settings.API_V1_STR.rstrip("/")
    if api_prefix and resolved_base.endswith(api_prefix):
        resolved_base = resolved_base.removesuffix(api_prefix).rstrip("/")
    if not resolved_base:
        raise ValueError("base_url (BACKEND_API_URL) must not be empty.")
    rpc_url = f"{resolved_base}{A2A_BASE_PATH}"

    return AgentCard(
        name=AGENT_NAME,
        description=(
            "Single entry-point A2A agent for the Circulex regulatory compliance platform. "
            "Ingests regulatory circulars (from uploaded files or public URLs), extracts "
            "obligations and maps them against connected bank policies, implements the "
            "required compliance updates across repository code, business rules, "
            "parameters, and verification tests, opens review-ready pull requests, and "
            "exposes structured compliance reports, DB parameter governance, "
            "and workspace/usage inspection."
        ),
        version="0.1.0",
        provider=AgentProvider(
            organization="Circulex",
            url=resolved_base,
        ),
        documentation_url=f"{resolved_base}/docs",
        supported_interfaces=[
            AgentInterface(
                url=rpc_url,
                protocol_binding="JSONRPC",
                protocol_version="1.0",
            ),
            AgentInterface(
                url=rpc_url,
                protocol_binding="HTTP+JSON",
                protocol_version="1.0",
            ),
        ],
        capabilities=AgentCapabilities(
            streaming=True,
            push_notifications=False,
            extended_agent_card=False,
        ),
        security_schemes={
            "bearerAuth": SecurityScheme(
                http_auth_security_scheme=HTTPAuthSecurityScheme(
                    scheme="bearer",
                    bearer_format="JWT",
                    description=(
                        "Dashboard-minted Circulex Agent Bearer JWT (or Clerk session JWT) "
                        "required for team-scoped operations. Public discovery and the "
                        "'capabilities' skill do not require auth."
                    ),
                )
            )
        },
        default_input_modes=["application/json", "text/plain"],
        default_output_modes=["application/json", "text/plain"],
        skills=build_circulex_skills(),
    )
