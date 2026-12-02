"""Structured domain and messaging error definitions."""

from __future__ import annotations

from enum import StrEnum
from typing import Any


class ErrorCode(StrEnum):
    TENANT_NOT_FOUND = "tenant_not_found"
    TENANT_ALREADY_EXISTS = "tenant_already_exists"
    TENANT_UPDATE_NOT_ALLOWED = "tenant_update_not_allowed"
    TENANT_VERSION_CONFLICT = "tenant_version_conflict"
    TASK_NOT_FOUND = "task_not_found"
    VALIDATION_ERROR = "validation_error"
    INTERNAL_ERROR = "internal_error"


class DomainError(Exception):
    """Base structured error surfaced by domain and service layers."""

    code: ErrorCode
    http_status: int

    def __init__(
        self,
        code: ErrorCode,
        message: str,
        http_status: int,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.http_status = http_status
        self.details = details or {}


class ValidationDomainError(DomainError):
    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(ErrorCode.VALIDATION_ERROR, message, 422, details)


class TenantNotFoundError(DomainError):
    def __init__(self, tenant_id: str) -> None:
        super().__init__(
            ErrorCode.TENANT_NOT_FOUND,
            f"Tenant '{tenant_id}' was not found.",
            404,
            {"tenant_id": tenant_id},
        )


class TenantAlreadyExistsError(DomainError):
    def __init__(self, slug: str) -> None:
        super().__init__(
            ErrorCode.TENANT_ALREADY_EXISTS,
            f"Tenant with slug '{slug}' already exists.",
            409,
            {"slug": slug},
        )


class TenantUpdateNotAllowedError(DomainError):
    def __init__(self, tenant_id: str, current_status: str, operation: str) -> None:
        super().__init__(
            ErrorCode.TENANT_UPDATE_NOT_ALLOWED,
            f"Cannot {operation} tenant '{tenant_id}' while in status '{current_status}'.",
            409,
            {
                "tenant_id": tenant_id,
                "current_status": current_status,
                "operation": operation,
            },
        )


class TenantVersionConflictError(DomainError):
    def __init__(self, tenant_id: str, expected_version: int, current_version: int) -> None:
        super().__init__(
            ErrorCode.TENANT_VERSION_CONFLICT,
            (
                f"Tenant '{tenant_id}' version conflict: "
                f"expected {expected_version}, current {current_version}."
            ),
            409,
            {
                "tenant_id": tenant_id,
                "expected_version": expected_version,
                "current_version": current_version,
            },
        )


class TaskNotFoundError(DomainError):
    def __init__(self, task_id: str) -> None:
        super().__init__(
            ErrorCode.TASK_NOT_FOUND,
            f"Task '{task_id}' was not found.",
            404,
            {"task_id": task_id},
        )


class RetryableError(Exception):
    """Transient error (e.g. DB/broker unavailability) eligible for bounded backoff retry."""


class RetryLimitExceededError(Exception):
    """Raised once bounded retries for a transient failure are exhausted."""


class PoisonMessageError(Exception):
    """Permanent malformed or semantically invalid broker message; route directly to DLQ."""
