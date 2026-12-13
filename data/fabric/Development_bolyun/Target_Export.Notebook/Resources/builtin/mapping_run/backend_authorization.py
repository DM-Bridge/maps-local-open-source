"""Authenticated bridge to the application SQL execution authority."""
from __future__ import annotations

import json
import logging
import os
import re
import time
from dataclasses import fields
from typing import Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener
from uuid import UUID

from . import mapping_config as config
from . import mapping_errors as errors
from .mapping_contracts import ExecutionRequest, ReleaseAuthorization
from .mapping_gates import check_authorization

_HASH = re.compile(r"[a-f0-9]{64}")
_ROOT = re.compile(r"abfss://[a-f0-9-]{36}@onelake\.dfs\.fabric\.microsoft\.com/[a-f0-9-]{36}/Files/pipeline")
_MAX_RESPONSE = 1024 * 1024
LOCAL_DELIVERY_URI = "file:///data/ai-results/delivery"
_LOG = logging.getLogger(__name__)
_LOG_ACTIONS = frozenset({"preparation", "claim", "authorization", "completion",
                          "gold-load/claim", "gold-load/authorization", "gold-load/completion"})


def delivery_root(value: str) -> str:
    if not _ROOT.fullmatch(value):
        raise ValueError("invalid OneLake delivery root configuration")
    workspace, tail = value.removeprefix("abfss://").split("@", 1)
    lakehouse = tail.split("/")[1]
    if any(str(UUID(v)) != v or UUID(v).int == 0 for v in (workspace, lakehouse)):
        raise ValueError("invalid OneLake delivery root configuration")
    return value


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class _RetryableCompletionError(errors.GateError):
    """A transient failure of an idempotent mapping completion report."""


class BackendExecutionClient:
    def __init__(self, base_url: str, token: Callable[[], str], batch_id: str, release_id: str, *, local=False):
        base = urlsplit(base_url)
        if ((base_url != "http://api:8080" if local else base.scheme != "https")
                or not base.hostname or base.username or base.password
                or base.path not in ("", "/") or base.query or base.fragment):
            raise ValueError("invalid execution authority URL configuration")
        if any(str(UUID(value)) != value or UUID(value).int == 0 for value in (batch_id, release_id)):
            raise ValueError("invalid execution scope identifier")
        self._url = f"{base.scheme}://{base.netloc}/api/internal/mapping-execution/{batch_id}/{release_id}"
        self._token = token
        self._http = build_opener(_NoRedirect(), ProxyHandler({})) if local else build_opener(_NoRedirect())
        self._timeout = 180 if local else None

    def call(self, action: str, body: dict | None = None) -> dict | None:
        # Never retry claim, preparation, authorization, or any Gold action here.
        for attempt in range(3):
            try:
                return self._call_once(action, body)
            except _RetryableCompletionError:
                if attempt == 2:
                    raise
                time.sleep(2 ** attempt)
        raise AssertionError("unreachable completion retry")

    def _call_once(self, action: str, body: dict | None = None) -> dict | None:
        timeout = self._timeout
        method = "GET" if body is None else "POST"
        log_action = action if action in _LOG_ACTIONS else "unknown"
        started = time.monotonic()
        phase = "token"
        status = None
        try:
            token = self._token()
            phase = "request"
            request = Request(f"{self._url}/{action}",
                              data=None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8"),
                              headers={"Authorization": f"Bearer {token}",
                                       "Content-Type": "application/json", "Accept": "application/json"})
            phase = "http"
            with self._http.open(request, timeout=timeout) as response:
                status = response.status
                if status == 204:
                    _LOG.info("Execution authority completed: action=%s elapsed_ms=%d", log_action,
                              int((time.monotonic() - started) * 1000))
                    return None
                phase = "response"
                raw = response.read(_MAX_RESPONSE + 1)
                value = json.loads(raw) if len(raw) <= _MAX_RESPONSE else None
                if status == 200 and isinstance(value, dict):
                    _LOG.info("Execution authority completed: action=%s elapsed_ms=%d", log_action,
                              int((time.monotonic() - started) * 1000))
                    return value
        except Exception as exc:
            reason = type(exc.reason).__name__ if isinstance(exc, URLError) else None
            if isinstance(exc, HTTPError):
                status = exc.code
                exc.close()
            _LOG.warning(
                "Execution authority request failed: action=%s method=%s phase=%s status=%s "
                "exception=%s reason_type=%s elapsed_ms=%d timeout_s=%s",
                log_action, method, phase, status, type(exc).__name__, reason,
                int((time.monotonic() - started) * 1000), timeout,
            )
            transient = (status in (408, 500, 502, 503, 504) if isinstance(exc, HTTPError)
                         else isinstance(exc, (URLError, TimeoutError, ConnectionError, OSError)))
            error_type = (_RetryableCompletionError
                          if action == "completion" and body is not None and phase in ("http", "response")
                          and transient else errors.GateError)
            raise error_type(errors.AUTHORIZATION_UNAVAILABLE,
                             "execution authority request failed", stage=config.STAGE_GATE) from None
        _LOG.warning(
            "Execution authority response invalid: action=%s method=%s status=%s elapsed_ms=%d timeout_s=%s",
            log_action, method, status, int((time.monotonic() - started) * 1000), timeout,
        )
        raise errors.GateError(errors.AUTHORIZATION_UNAVAILABLE,
                               "execution authority response invalid", stage=config.STAGE_GATE)


class BackendSqlAuthorizationProvider:
    mode = config.EXECUTION_MODE_PRODUCTION

    def __init__(self, client: BackendExecutionClient, *, dispatch_id: str, claim_id: str,
                 root: str, customer_id: str, check_current: Callable[[], object],
                 action: str = "authorization", extra_identity: dict | None = None, local=False):
        self._client = client
        self._identity = {"dispatchId": dispatch_id, "claimId": claim_id, **(extra_identity or {})}
        self._action = action
        self._root = LOCAL_DELIVERY_URI if local and root == LOCAL_DELIVERY_URI else delivery_root(root)
        if str(UUID(customer_id)) != customer_id or UUID(customer_id).int == 0:
            raise ValueError("invalid execution customer identifier")
        self._customer_id = customer_id
        self._check_current = check_current

    def get_release_authorization(self, request: ExecutionRequest) -> ReleaseAuthorization:
        self._check_current()
        wire_request = {key: value for key, value in request.to_dict().items() if value is not None}
        response = self._client.call(self._action, {**self._identity, "request": wire_request})
        names = {field.name for field in fields(ReleaseAuthorization)}
        flags = {"execution_permitted", "required_target_set_applicable", "required_target_set_confirmed"}
        if (not isinstance(response, dict) or set(response) != names
                or any(type(response[k]) is not bool for k in flags)
                or any(not isinstance(response[k], str) or not response[k].strip() for k in names - flags)):
            raise errors.GateError(errors.AUTHORIZATION_UNAVAILABLE,
                                   "execution authority contract invalid", stage=config.STAGE_GATE)
        authorization = ReleaseAuthorization(**response)
        check_authorization(request, authorization)
        sha = authorization.package_sha256
        package_uri = (f"{self._root}/customers/{self._customer_id}/projects/{request.batch_id}"
                       f"/mapping_release/{request.mapping_release_id}/{sha}.json")
        if (not _HASH.fullmatch(sha) or authorization.package_uri != package_uri
                or authorization.authorization_ref != self._identity["claimId"]
                or not authorization.required_target_set_applicable):
            raise errors.GateError(errors.AUTHORIZATION_REFERENCE_MISMATCH,
                                   "execution package or claim is outside the approved scope", stage=config.STAGE_GATE)
        return authorization


def notebook_client(notebookutils, batch_id: str, release_id: str) -> BackendExecutionClient:
    from azure.identity import ClientSecretCredential

    tenant = os.environ["MAPS_EXECUTION_TENANT_ID"]
    client = os.environ["MAPS_EXECUTION_CLIENT_ID"]
    vault = os.environ["MAPS_EXECUTION_KEY_VAULT_URL"]
    name = os.environ["MAPS_EXECUTION_KEY_VAULT_SECRET_NAME"]
    secret = notebookutils.credentials.getSecret(vault, name)
    credential = ClientSecretCredential(tenant, client, secret)
    audience = f"api://{UUID(os.environ['MAPS_EXECUTION_API_CLIENT_ID'])}/.default"
    return BackendExecutionClient(os.environ["MAPS_EXECUTION_API_URL"],
                                  lambda: credential.get_token(audience).token, batch_id, release_id)
