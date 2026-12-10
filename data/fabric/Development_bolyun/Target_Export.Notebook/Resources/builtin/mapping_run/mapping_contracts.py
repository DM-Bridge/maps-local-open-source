"""Execution request contract and the replaceable interfaces the engine depends on.

Nothing in this module knows an application-SQL table or column. ``AuthorizationProvider`` is
the call contract the SQL/backend team must satisfy; ``ReleaseAuthorization`` lists the fields
that call must return. Until a real implementation exists the engine fails closed.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from dataclasses import asdict, dataclass, fields
from typing import Any, Optional, Protocol

from . import mapping_config as config
from . import mapping_errors as errors

_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:\-]{0,199}$")


@dataclass(frozen=True)
class ExecutionRequest:
    """Fixed execution input. Unknown or missing fields are rejected; nothing is defaulted."""

    file_id: str
    batch_id: str
    silver_snapshot_id: str
    source_schema_id: str
    source_schema_sha256: str  # the schema registry's ``schema_hash`` (see docs: scope of the hash)
    dq_run_id: str
    dq_rule_revision: str
    mapping_release_id: str
    mapping_revision: str
    target_model_id: str
    target_model_revision: str
    idempotency_key: str
    # Optional, human-readable registry label. Recorded but never used as a gate: the immutable
    # schema_id + schema_hash identify the schema.
    source_schema_revision: Optional[str] = None

    @classmethod
    def from_mapping(cls, payload: Any) -> "ExecutionRequest":
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except ValueError as exc:
                raise errors.GateError(errors.REQUEST_INVALID, "request is not valid JSON",
                                       stage=config.STAGE_INTAKE) from exc
        if not isinstance(payload, dict):
            raise errors.GateError(errors.REQUEST_INVALID, "request must be a JSON object",
                                   stage=config.STAGE_INTAKE)
        names = [item.name for item in fields(cls)]
        optional = {"source_schema_revision"}
        problems = [f"missing field: {name}" for name in names if name not in payload and name not in optional]
        problems += [f"unknown field: {name}" for name in sorted(set(payload) - set(names))]
        for name in names:
            value = payload.get(name)
            if name in payload and (not isinstance(value, str) or not value.strip()):
                problems.append(f"field must be a non-empty string: {name}")
            elif name in payload and value != value.strip():
                problems.append(f"field has surrounding whitespace: {name}")
        # Identifier-shaped fields only; the sha256 field is opaque to this contract.
        for name in names:
            value = payload.get(name)
            if (name not in ("source_schema_sha256",) and isinstance(value, str) and value.strip()
                    and not _ID_PATTERN.match(value)):
                problems.append(f"field has unsupported characters: {name}")
        if problems:
            raise errors.GateError(errors.REQUEST_INVALID, "; ".join(problems),
                                   stage=config.STAGE_INTAKE,
                                   diagnostics=[{"problem": item} for item in problems])
        return cls(**{name: payload[name] for name in names if name in payload})

    def to_dict(self) -> dict[str, str]:
        return asdict(self)

    def fingerprint(self) -> str:
        """Stable digest of every request field; detects an idempotency key reused with other inputs."""
        canonical = json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------------------
# SQL-side contract (interface only)
# --------------------------------------------------------------------------------------

APPROVED = "APPROVED"
REVOKED = "REVOKED"
ACTIVE = "ACTIVE"


@dataclass(frozen=True)
class ReleaseAuthorization:
    """What the application-SQL owner must return for one execution request.

    Field semantics (contract, not a table layout):
    - ``authorization_ref``: opaque id/revision of the authoritative decision (for example a
      CAS revision). The engine re-reads it before each Gold write and aborts if it changed.
    - ``mapping_status`` / ``target_model_status``: ``APPROVED`` or any other value (not approved).
      ``REVOKED`` is reported distinctly so the failure is attributable.
    - ``release_status``: ``ACTIVE`` only when the release is activated for execution.
    - ``execution_permitted``: the caller may run this project/file/batch.
    - ``scope_*`` and ``source_schema_id/sha256``: the scope and Source schema the approval was granted for.
    - ``required_target_set_applicable`` / ``required_target_set_confirmed``: whether the scope
      requires a confirmed full Target set, and whether it is confirmed.
    - ``package_uri`` / ``package_sha256``: the immutable release package and its digest
      (sha256 of the package file's UTF-8 text).
    """

    authorization_ref: str
    mapping_release_id: str
    mapping_revision: str
    target_model_id: str
    target_model_revision: str
    mapping_status: str
    target_model_status: str
    release_status: str
    execution_permitted: bool
    scope_file_id: str
    scope_batch_id: str
    source_schema_id: str
    source_schema_sha256: str
    required_target_set_applicable: bool
    required_target_set_confirmed: bool
    package_uri: str
    package_sha256: str


class AuthorizationProvider(Protocol):
    """Replaceable boundary to the application SQL (the authority for approval/revocation/release)."""

    mode: str

    def get_release_authorization(self, request: ExecutionRequest) -> ReleaseAuthorization:
        """Return the current authoritative state. Must raise on unknown or unreachable state."""


class UnconfiguredAuthorizationProvider:
    """Default: no SQL integration exists, so no execution is authorized (fail closed)."""

    mode = config.EXECUTION_MODE_PRODUCTION

    def get_release_authorization(self, request: ExecutionRequest) -> ReleaseAuthorization:
        raise errors.GateError(
            errors.AUTHORIZATION_UNAVAILABLE,
            "no AuthorizationProvider implementation is configured; execution is not authorized",
            stage=config.STAGE_GATE,
        )


DEV_ENVIRONMENTS = frozenset({"dev", "local"})
ENVIRONMENT_VARIABLE = "MAPS_ENVIRONMENT"


class DevFixtureAuthorizationProvider:
    """Fixed fake approval for synthetic local/dev data. Never selected implicitly.

    Guards: the environment must be passed explicitly and be a development environment, and if
    ``MAPS_ENVIRONMENT`` is set it must agree. A missing variable is NOT treated as approval of
    anything; the explicit ``environment`` argument is still required. Runs made through this
    provider are tagged ``DEV_FIXTURE`` in the run history and in every stage event.
    """

    mode = config.EXECUTION_MODE_DEV_FIXTURE

    def __init__(self, *, environment: str, package_uri: str, package_sha256: str):
        env = (environment or "").strip().lower()
        if env not in DEV_ENVIRONMENTS:
            raise errors.GateError(
                errors.DEV_FIXTURE_NOT_PERMITTED,
                f"DEV_FIXTURE requires environment in {sorted(DEV_ENVIRONMENTS)}",
                stage=config.STAGE_GATE,
            )
        declared = os.environ.get(ENVIRONMENT_VARIABLE)
        if declared is not None and declared.strip().lower() not in DEV_ENVIRONMENTS:
            raise errors.GateError(
                errors.DEV_FIXTURE_NOT_PERMITTED,
                f"{ENVIRONMENT_VARIABLE} declares a non-development environment",
                stage=config.STAGE_GATE,
            )
        if not package_uri or not package_sha256:
            raise errors.GateError(errors.DEV_FIXTURE_NOT_PERMITTED,
                                   "DEV_FIXTURE needs an explicit package uri and sha256",
                                   stage=config.STAGE_GATE)
        self._package_uri = package_uri
        self._package_sha256 = package_sha256

    def get_release_authorization(self, request: ExecutionRequest) -> ReleaseAuthorization:
        return ReleaseAuthorization(
            authorization_ref=f"dev-fixture:{request.mapping_release_id}:{request.mapping_revision}",
            mapping_release_id=request.mapping_release_id,
            mapping_revision=request.mapping_revision,
            target_model_id=request.target_model_id,
            target_model_revision=request.target_model_revision,
            mapping_status=APPROVED,
            target_model_status=APPROVED,
            release_status=ACTIVE,
            execution_permitted=True,
            scope_file_id=request.file_id,
            scope_batch_id=request.batch_id,
            source_schema_id=request.source_schema_id,
            source_schema_sha256=request.source_schema_sha256,
            required_target_set_applicable=False,
            required_target_set_confirmed=True,
            package_uri=self._package_uri,
            package_sha256=self._package_sha256,
        )


def build_authorization_provider(
    mode: str,
    *,
    sql_provider: Optional[AuthorizationProvider] = None,
    environment: str = "",
    fixture_package_uri: str = "",
    fixture_package_sha256: str = "",
) -> AuthorizationProvider:
    """Select a provider explicitly. Empty/unknown input never falls back to approval."""
    selected = (mode or "").strip().upper()
    if selected in ("", "SQL"):
        return sql_provider if (selected == "SQL" and sql_provider is not None) \
            else UnconfiguredAuthorizationProvider()
    if selected == config.EXECUTION_MODE_DEV_FIXTURE:
        return DevFixtureAuthorizationProvider(
            environment=environment, package_uri=fixture_package_uri,
            package_sha256=fixture_package_sha256,
        )
    raise errors.GateError(errors.REQUEST_INVALID, "unknown authorization provider mode",
                           stage=config.STAGE_INTAKE)


# --------------------------------------------------------------------------------------
# Fabric-side state interfaces
# --------------------------------------------------------------------------------------

SNAPSHOT_PUBLISHED = "PUBLISHED"  # the only snapshot status a mapping run may read


@dataclass(frozen=True)
class SilverSnapshot:
    """One published Silver result, as recorded in the Silver publication history.

    The history is a MANIFEST: it says where the input is and which exact version to read. The
    engine reads the Silver Delta table at ``delta_version``; it never uses history rows as data.

    - ``silver_snapshot_id``: logical id of one publication (not a column of the Silver table).
    - ``delta_version``: physical Delta version of ``table`` produced by that publication. ``None``
      means the publication cannot be re-read exactly, so a run must not claim reproducibility.
    - ``schema_id`` / ``schema_hash``: Source schema the published rows conform to.
    - ``dq_run_id``: the DQ run whose Candidate was published as this snapshot.
    """

    status: str
    silver_snapshot_id: str
    file_id: str
    batch_id: str
    table: str
    dq_run_id: str
    schema_id: Optional[str]
    schema_hash: Optional[str]
    delta_version: Optional[int]
    row_count: Optional[int]
    # Candidate -> Silver copy result (silver_load_history.copy_status). Only "COMPLETED" is mappable;
    # None (legacy row), NOT_REQUIRED, PENDING and FAILED all block. Default None = fail-closed.
    copy_status: Optional[str] = None


@dataclass(frozen=True)
class SourceSchema:
    """Registry view of a file's Source schema: identity plus the ordered business column names."""

    schema_id: str
    schema_hash: str
    column_names: tuple[str, ...]


@dataclass(frozen=True)
class DqRunInfo:
    """What the DQ history says about one run. The two statuses are DIFFERENT facts and are checked
    separately: ``run_status`` (did the DQ run succeed) and ``publish_status`` (was its Candidate
    published). Neither implies the other, and neither implies a Silver publication."""

    dq_run_id: str
    run_status: str
    publish_status: str
    file_id: str
    batch_id: str
    rule_revision: str
    schema_id: Optional[str]


class SilverSnapshotCatalog(Protocol):
    def get_snapshot(self, file_id: str, batch_id: str, silver_snapshot_id: str) -> Optional[SilverSnapshot]:
        """Return exactly this snapshot (any status), or None when it is not recorded."""


class SchemaCatalog(Protocol):
    def get_schema(self, file_id: str) -> Optional[SourceSchema]:
        ...


class TypeProfileCatalog(Protocol):
    def get_profile_sha256(self, file_id: str, batch_id: str, schema_id: str) -> Optional[str]:
        """Fingerprint of the file's CURRENT type inference results, or None when there are none."""


class DqCatalog(Protocol):
    def get_run(self, dq_run_id: str) -> Optional[DqRunInfo]:
        ...


class ReleasePackageReader(Protocol):
    def read_text(self, uri: str) -> str:
        """Return the exact package text. Must not follow a mutable 'latest' pointer."""
