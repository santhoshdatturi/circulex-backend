from enum import StrEnum
from typing import Any


class ErrorCode(StrEnum):
    AUTHENTICATION_REQUIRED = "authentication_required"
    INVALID_AUTHENTICATION_TOKEN = "invalid_authentication_token"
    AUTHENTICATION_SERVICE_UNAVAILABLE = "authentication_service_unavailable"
    FORBIDDEN = "forbidden"
    VALIDATION_FAILED = "validation_failed"
    INVALID_REQUEST = "invalid_request"
    CONFLICT = "conflict"
    NOT_FOUND = "not_found"
    USER_NOT_FOUND = "user_not_found"
    TEAM_NOT_FOUND = "team_not_found"
    FILE_NOT_FOUND = "file_not_found"
    CIRCULAR_NOT_FOUND = "circular_not_found"
    GITHUB_INSTALLATION_NOT_FOUND = "github_installation_not_found"
    GITHUB_INSTALLATION_CONFLICT = "github_installation_conflict"
    REPOSITORY_NOT_FOUND = "repository_not_found"
    REPOSITORY_ALREADY_CONNECTED = "repository_already_connected"
    MCP_SERVER_NOT_FOUND = "mcp_server_not_found"
    MCP_SERVER_CONFLICT = "mcp_server_conflict"
    MCP_UNSAFE_URL = "mcp_unsafe_url"
    MCP_ENCRYPTION_UNAVAILABLE = "mcp_encryption_unavailable"
    MCP_AUTH_FAILED = "mcp_auth_failed"
    MCP_CONNECTION_FAILED = "mcp_connection_failed"
    SANDBOX_NOT_FOUND = "sandbox_not_found"
    AGENT_TOKEN_NOT_FOUND = "agent_token_not_found"
    COMPLIANCE_REPORT_NOT_FOUND = "compliance_report_not_found"
    PROPOSAL_NOT_FOUND = "proposal_not_found"
    OUTSTANDING_BILLS_EXIST = "outstanding_bills_exist"
    WORKFLOW_UNAVAILABLE = "workflow_unavailable"
    DEPENDENCY_UNAVAILABLE = "dependency_unavailable"
    EXTERNAL_SERVICE_FAILED = "external_service_failed"
    URL_ACCESS_BLOCKED = "url_access_blocked"
    URL_UNSUPPORTED_FORMAT = "url_unsupported_format"
    STORAGE_UNAVAILABLE = "storage_unavailable"
    STORAGE_OPERATION_FAILED = "storage_operation_failed"
    INTERNAL_OPERATION_FAILED = "internal_operation_failed"
    FILENAME_REQUIRED = "filename_required"
    INVALID_FILE_STATE = "invalid_file_state"
    CIRCULAR_TARGETS_REQUIRED = "circular_targets_required"


class AppError(Exception):
    """Base application error with a safe public message and private context."""

    code: ErrorCode
    safe_message: str
    context: dict[str, Any]

    def __init__(
        self,
        safe_message: str,
        *,
        code: ErrorCode,
        context: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(safe_message)
        self.safe_message = safe_message
        self.code = code
        self.context = context or {}


class AuthenticationError(AppError):
    pass


class AuthenticationRequired(AuthenticationError):
    def __init__(self) -> None:
        super().__init__(
            "Authentication is required.",
            code=ErrorCode.AUTHENTICATION_REQUIRED,
        )


class InvalidAuthenticationToken(AuthenticationError):
    def __init__(self, message: str = "Invalid authentication token.") -> None:
        super().__init__(
            message,
            code=ErrorCode.INVALID_AUTHENTICATION_TOKEN,
        )


class AuthenticationServiceUnavailable(AppError):
    def __init__(self) -> None:
        super().__init__(
            "Authentication service unavailable.",
            code=ErrorCode.AUTHENTICATION_SERVICE_UNAVAILABLE,
        )


class Forbidden(AppError):
    def __init__(
        self,
        message: str = "You do not have permission to perform this action.",
        *,
        context: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message, code=ErrorCode.FORBIDDEN, context=context)


class ValidationFailed(AppError):
    def __init__(
        self,
        message: str = "Request validation failed.",
        *,
        code: ErrorCode = ErrorCode.VALIDATION_FAILED,
        context: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message, code=code, context=context)


class UrlAccessBlocked(ValidationFailed):
    def __init__(
        self,
        message: str = (
            "The source website blocked automated access to this URL. "
            "Download the circular manually and upload the file directly."
        ),
        *,
        context: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            code=ErrorCode.URL_ACCESS_BLOCKED,
            context=context,
        )


class CircularTargetsRequired(ValidationFailed):
    def __init__(self) -> None:
        super().__init__(
            "Select at least one repository or connect an active MCP server.",
            code=ErrorCode.CIRCULAR_TARGETS_REQUIRED,
        )


class ConflictError(AppError):
    def __init__(
        self,
        message: str = "Request conflicts with the current resource state.",
        *,
        code: ErrorCode = ErrorCode.CONFLICT,
        context: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message, code=code, context=context)


class NotFoundError(AppError):
    def __init__(
        self,
        message: str = "Resource not found.",
        *,
        code: ErrorCode = ErrorCode.NOT_FOUND,
        context: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message, code=code, context=context)


class DependencyUnavailable(AppError):
    def __init__(
        self,
        message: str = "A required dependency is unavailable.",
        *,
        code: ErrorCode = ErrorCode.DEPENDENCY_UNAVAILABLE,
        context: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message, code=code, context=context)


class ExternalServiceFailed(AppError):
    def __init__(
        self,
        message: str = "External service request failed.",
        *,
        code: ErrorCode = ErrorCode.EXTERNAL_SERVICE_FAILED,
        context: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message, code=code, context=context)


class InternalOperationFailed(AppError):
    def __init__(
        self,
        message: str = "Internal operation failed.",
        *,
        code: ErrorCode = ErrorCode.INTERNAL_OPERATION_FAILED,
        context: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message, code=code, context=context)


class TeamNotFound(NotFoundError):
    def __init__(self, team_id: str) -> None:
        super().__init__(
            "Team not found.",
            code=ErrorCode.TEAM_NOT_FOUND,
            context={"team_id": team_id},
        )


class FileNotFound(NotFoundError):
    def __init__(self, file_id: str) -> None:
        super().__init__(
            "File not found.",
            code=ErrorCode.FILE_NOT_FOUND,
            context={"file_id": file_id},
        )


class CircularNotFound(NotFoundError):
    def __init__(self, circular_id: str) -> None:
        super().__init__(
            "Regulatory circular not found.",
            code=ErrorCode.CIRCULAR_NOT_FOUND,
            context={"circular_id": circular_id},
        )


class GitHubInstallationNotFound(NotFoundError):
    def __init__(self, installation_id: str) -> None:
        super().__init__(
            "GitHub App installation not found.",
            code=ErrorCode.GITHUB_INSTALLATION_NOT_FOUND,
            context={"installation_id": installation_id},
        )


class RepositoryNotFound(NotFoundError):
    def __init__(self, repository_id: str) -> None:
        super().__init__(
            "Connected repository not found.",
            code=ErrorCode.REPOSITORY_NOT_FOUND,
            context={"repository_id": repository_id},
        )


class McpServerNotFound(NotFoundError):
    def __init__(self, server_id: str) -> None:
        super().__init__(
            "MCP server not found.",
            code=ErrorCode.MCP_SERVER_NOT_FOUND,
            context={"server_id": server_id},
        )


class SandboxNotFound(NotFoundError):
    def __init__(self, circular_id: str) -> None:
        super().__init__(
            "Sandbox instance not found for circular.",
            code=ErrorCode.SANDBOX_NOT_FOUND,
            context={"circular_id": circular_id},
        )


class AgentTokenNotFound(NotFoundError):
    def __init__(self, token_id: str) -> None:
        super().__init__(
            "Agent token not found.",
            code=ErrorCode.AGENT_TOKEN_NOT_FOUND,
            context={"token_id": token_id},
        )


class ComplianceReportNotFound(NotFoundError):
    def __init__(self, circular_id: str) -> None:
        super().__init__(
            "Compliance report not found for circular.",
            code=ErrorCode.COMPLIANCE_REPORT_NOT_FOUND,
            context={"circular_id": circular_id},
        )


class ProposalNotFound(NotFoundError):
    def __init__(self, proposal_id: str, circular_id: str) -> None:
        super().__init__(
            "Parameter change proposal not found.",
            code=ErrorCode.PROPOSAL_NOT_FOUND,
            context={"proposal_id": proposal_id, "circular_id": circular_id},
        )
