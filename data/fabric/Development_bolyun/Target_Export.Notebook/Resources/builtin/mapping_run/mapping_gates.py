"""Execution gates (design 7), owned by ``MappingExecutionPipeline`` (not by the TransformationEngine).

Order follows the processing order: authorization (step 2), Silver snapshot and Source schema
(step 3), DQ success for that exact snapshot (step 4). Any failure raises ``GateError`` before the
release package is read, so nothing can reach Gold.
"""

from __future__ import annotations

from typing import Callable

from . import mapping_config as config
from . import mapping_errors as errors
from .mapping_contracts import (
    ACTIVE, APPROVED, REVOKED, SNAPSHOT_PUBLISHED, AuthorizationProvider, DqCatalog, ExecutionRequest,
    ReleaseAuthorization, SchemaCatalog, SilverSnapshot, SilverSnapshotCatalog,
)

DQ_SUCCEEDED = "SUCCEEDED"
CANDIDATE_PUBLISHED = "CANDIDATE_PUBLISHED"
COPY_COMPLETED = "COMPLETED"
# NOT confirmed with the data team: whether a DQ run that SUCCEEDED but flagged warnings or
# quarantined rows is "acceptable". Only run_status == SUCCEEDED is accepted here; this is a
# conservative reading of the existing history, not an agreed business rule.


def _fail(code: str, detail: str) -> errors.GateError:
    return errors.GateError(code, detail, stage=config.STAGE_GATE)


def check_authorization(request: ExecutionRequest, auth: ReleaseAuthorization) -> None:
    """Approval, revocation, release state, scope and package reference. Raises GateError."""
    if not isinstance(auth, ReleaseAuthorization):
        raise _fail(errors.AUTHORIZATION_UNAVAILABLE, "provider returned an unexpected response type")
    echoed = {
        "mapping_release_id": (auth.mapping_release_id, request.mapping_release_id),
        "mapping_revision": (auth.mapping_revision, request.mapping_revision),
        "target_model_id": (auth.target_model_id, request.target_model_id),
        "target_model_revision": (auth.target_model_revision, request.target_model_revision),
    }
    differing = [name for name, (got, wanted) in echoed.items() if got != wanted]
    if differing:
        raise _fail(errors.AUTHORIZATION_REFERENCE_MISMATCH,
                    "authorization answers for different references: " + ", ".join(differing))
    if auth.execution_permitted is not True:
        raise _fail(errors.EXECUTION_NOT_PERMITTED, "caller is not permitted to run this scope")
    if auth.mapping_status == REVOKED or auth.release_status == REVOKED:
        raise _fail(errors.MAPPING_REVOKED, "mapping approval or release has been revoked")
    if auth.mapping_status != APPROVED:
        raise _fail(errors.MAPPING_NOT_APPROVED, "mapping is not approved")
    if auth.target_model_status == REVOKED:
        raise _fail(errors.TARGET_MODEL_REVOKED, "target model approval has been revoked")
    if auth.target_model_status != APPROVED:
        raise _fail(errors.TARGET_MODEL_NOT_APPROVED, "target model is not approved")
    if auth.release_status != ACTIVE:
        raise _fail(errors.RELEASE_NOT_ACTIVE, "release is not active")
    if (auth.scope_file_id, auth.scope_batch_id) != (request.file_id, request.batch_id):
        raise _fail(errors.SOURCE_SCOPE_MISMATCH, "approval scope differs from the requested file/batch")
    if (auth.source_schema_id, auth.source_schema_sha256) != (
            request.source_schema_id, request.source_schema_sha256):
        raise _fail(errors.SOURCE_SCHEMA_MISMATCH, "approved Source schema differs from the request")
    if auth.required_target_set_applicable and auth.required_target_set_confirmed is not True:
        raise _fail(errors.REQUIRED_TARGET_SET_UNCONFIRMED, "required Target set is not confirmed")
    if not auth.package_uri or not auth.package_sha256:
        raise _fail(errors.RELEASE_PACKAGE_UNREADABLE, "authorization carries no package reference")


def fetch_authorization(provider: AuthorizationProvider, request: ExecutionRequest) -> ReleaseAuthorization:
    """Read the SQL decision; an unreachable or failing provider is never treated as approval."""
    try:
        return provider.get_release_authorization(request)
    except errors.MappingError:
        raise
    except Exception as exc:
        raise _fail(errors.AUTHORIZATION_UNAVAILABLE,
                    f"authorization lookup failed: {type(exc).__name__}") from exc


def require_unchanged(fetch: Callable[[ExecutionRequest], ReleaseAuthorization], request: ExecutionRequest,
                      original: ReleaseAuthorization, stage: str) -> None:
    """Re-read the SQL decision immediately before a data write; any change aborts the run."""
    try:
        current = fetch(request)
        check_authorization(request, current)
    except errors.GateError as exc:
        raise errors.WriteError(errors.AUTHORIZATION_CHANGED_DURING_RUN,
                                f"authorization no longer valid: {exc.code}", stage=stage) from exc
    if (current.authorization_ref, current.package_sha256) != (original.authorization_ref, original.package_sha256):
        raise errors.WriteError(errors.AUTHORIZATION_CHANGED_DURING_RUN,
                                "authorization reference or package digest changed during the run", stage=stage)


def check_snapshot_schema_and_dq(
    request: ExecutionRequest, snapshots: SilverSnapshotCatalog, schemas: SchemaCatalog, dq: DqCatalog
) -> SilverSnapshot:
    """Snapshot is PUBLISHED, readable at an exact version, and the Source schema and DQ run match it."""
    snapshot = snapshots.get_snapshot(request.file_id, request.batch_id, request.silver_snapshot_id)
    if snapshot is None or snapshot.status != SNAPSHOT_PUBLISHED:
        raise _fail(errors.SILVER_NOT_PUBLISHED,
                    "the requested Silver snapshot is not recorded as PUBLISHED for this file/batch")
    if (snapshot.file_id, snapshot.batch_id, snapshot.silver_snapshot_id) != (
            request.file_id, request.batch_id, request.silver_snapshot_id):
        raise _fail(errors.SILVER_SNAPSHOT_MISMATCH, "snapshot belongs to another file/batch/snapshot id")
    if snapshot.copy_status != COPY_COMPLETED:
        # NOT_REQUIRED means Silver was not copied: that is neither a publication nor DQ success.
        raise _fail(errors.SILVER_COPY_NOT_COMPLETED,
                    f"Silver copy_status is {snapshot.copy_status!r}; only COMPLETED can be mapped")
    if snapshot.delta_version is None:
        # Without a recorded physical version the input cannot be re-read exactly.
        raise _fail(errors.SILVER_SNAPSHOT_NOT_REPRODUCIBLE,
                    "the snapshot has no recorded Silver Delta version; its input cannot be re-read")

    # Source schema: immutable schema_id + schema_hash must agree across request, snapshot and registry.
    registry = schemas.get_schema(request.file_id)
    if registry is None:
        raise _fail(errors.SOURCE_SCHEMA_MISMATCH, "no Source schema is registered for this file")
    identities = {
        "request": (request.source_schema_id, request.source_schema_sha256),
        "snapshot": (snapshot.schema_id, snapshot.schema_hash),
        "registry": (registry.schema_id, registry.schema_hash),
    }
    if len(set(identities.values())) != 1 or None in set(identities["snapshot"]):
        differing = sorted(name for name, value in identities.items() if value != identities["request"])
        raise _fail(errors.SOURCE_SCHEMA_MISMATCH,
                    "schema_id/schema_hash differ between request and: " + ", ".join(differing or ["snapshot"]))

    # Four separate facts, none a substitute for another:
    #   (1) DQ run SUCCEEDED for this file/batch   (2) its Candidate is published
    #   (3) the Silver publication that references this dq_run_id is PUBLISHED (checked above)
    #   (4) the snapshot is readable at its silver_delta_version (checked when the data is read)
    if snapshot.dq_run_id != request.dq_run_id:
        raise _fail(errors.DQ_VERSION_MISMATCH, "requested DQ run is not the one linked to this Silver snapshot")
    run = dq.get_run(request.dq_run_id)
    if run is None or run.run_status != DQ_SUCCEEDED:
        raise _fail(errors.DQ_NOT_SUCCESS, "DQ run is missing or did not succeed")
    if run.publish_status != CANDIDATE_PUBLISHED:
        raise _fail(errors.DQ_CANDIDATE_NOT_PUBLISHED, "DQ run succeeded but its Candidate is not published")
    if (run.file_id, run.batch_id) != (request.file_id, request.batch_id) \
            or run.rule_revision != request.dq_rule_revision:
        raise _fail(errors.DQ_VERSION_MISMATCH, "DQ run scope or rule revision differs from the request")
    if run.schema_id != snapshot.schema_id:
        raise _fail(errors.DQ_VERSION_MISMATCH, "DQ run was made for a different Source schema")
    return snapshot
