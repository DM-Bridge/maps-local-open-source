"""Exercise HTTP timeouts and safe diagnostics with synthetic requests."""
import io
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, Mock
from urllib.error import HTTPError, URLError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from data_pipeline.mapping_run import backend_authorization as auth
from data_pipeline.mapping_run import mapping_errors as errors


class BackendExecutionHttpTests(unittest.TestCase):
    def setUp(self):
        self.client = auth.BackendExecutionClient(
            "https://example.invalid", Mock(return_value="synthetic-token"),
            "20000000-0000-4000-8000-000000000001",
            "30000000-0000-4000-8000-000000000001",
        )
        self.client._http = Mock()

    def response(self, status, body=b""):
        response = MagicMock()
        response.__enter__.return_value = response
        response.status = status
        response.read.return_value = body
        self.client._http.open.return_value = response
        return response

    def test_preparation_get_and_post_have_no_timeout(self):
        self.response(200, b'{"ready": true}')
        self.assertEqual(self.client.call("preparation"), {"ready": True})
        self.assertIsNone(self.client._http.open.call_args.kwargs["timeout"])
        self.assertEqual(self.client._http.open.call_args.args[0].get_method(), "GET")
        self.response(204)
        self.assertIsNone(self.client.call("preparation", {"blockers": ["synthetic"]}))
        self.assertIsNone(self.client._http.open.call_args.kwargs["timeout"])
        self.assertEqual(self.client._http.open.call_args.args[0].get_method(), "POST")

    def test_other_actions_have_no_timeout(self):
        self.response(204)
        for action in ("claim", "authorization", "completion", "gold-load/claim",
                       "gold-load/authorization", "gold-load/completion"):
            with self.subTest(action=action):
                self.assertIsNone(self.client.call(action, {}))
                self.assertIsNone(self.client._http.open.call_args.kwargs["timeout"])

    def assert_safe_failure(self, action, body, expected):
        with self.assertLogs(auth.__name__, level="WARNING") as logs:
            with self.assertRaises(errors.GateError) as caught:
                self.client.call(action, body)
        self.assertEqual(caught.exception.code, errors.AUTHORIZATION_UNAVAILABLE)
        output = "\n".join(logs.output)
        for part in expected:
            self.assertIn(part, output)
        for forbidden in ("synthetic-token", "synthetic-secret", "example.invalid",
                          "20000000-0000-4000-8000-000000000001",
                          "30000000-0000-4000-8000-000000000001"):
            self.assertNotIn(forbidden, output)

    def test_http_error_reports_status_without_body_or_url(self):
        self.client._http.open.side_effect = HTTPError(
            "https://example.invalid", 409, "synthetic-secret", {}, io.BytesIO(b"synthetic-secret")
        )
        self.assert_safe_failure("preparation", {"packageText": "synthetic-secret"},
                                 ("action=preparation", "method=POST", "phase=http", "status=409",
                                  "exception=HTTPError", "timeout_s=None", "elapsed_ms="))

    def test_wrapped_timeout_reports_reason_type(self):
        self.client._http.open.side_effect = URLError(TimeoutError("synthetic-secret"))
        self.assert_safe_failure("preparation", {}, ("exception=URLError", "reason_type=TimeoutError"))

    def test_token_failure_is_distinguished(self):
        self.client._token.side_effect = RuntimeError("synthetic-secret")
        self.assert_safe_failure("preparation", None, ("method=GET", "phase=token", "exception=RuntimeError"))
        self.client._http.open.assert_not_called()

    def test_invalid_response_fails_closed(self):
        self.response(200, b'[]')
        self.assert_safe_failure("preparation", None, ("response invalid", "status=200"))

    def test_unrecognized_action_is_not_logged_verbatim(self):
        self.client._http.open.side_effect = TimeoutError("synthetic-secret")
        self.assert_safe_failure("synthetic-secret", {}, ("action=unknown", "timeout_s=None"))


if __name__ == "__main__":
    unittest.main()
