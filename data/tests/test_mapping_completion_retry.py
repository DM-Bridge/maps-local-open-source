"""The mapping completion report may be retried; dispatch and claim may not."""
import sys
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import URLError, HTTPError
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from data_pipeline.mapping_run import backend_authorization as auth
from data_pipeline.mapping_run import mapping_errors as errors


class CompletionRetryTests(unittest.TestCase):
    def client(self):
        return auth.BackendExecutionClient('https://example.invalid', lambda: 'synthetic-token', str(uuid4()), str(uuid4()))

    @patch.object(auth.time, 'sleep')
    def test_completion_retries_transient_response_loss(self, sleep):
        client = self.client()
        failure = auth._RetryableCompletionError(errors.AUTHORIZATION_UNAVAILABLE)
        payload = {'status': 'CANDIDATE_READY'}
        with patch.object(client, '_call_once', side_effect=[failure, None]) as call:
            self.assertIsNone(client.call('completion', payload))
            self.assertEqual(call.call_count, 2)
            self.assertEqual(call.call_args_list[0], call.call_args_list[1])
        sleep.assert_called_once_with(1)

    @patch.object(auth.time, 'sleep')
    def test_noncompletion_network_failure_is_not_retried(self, sleep):
        client = self.client()
        for action in ('claim', 'preparation', 'authorization', 'gold-load/completion'):
            with patch.object(client._http, 'open', side_effect=URLError('synthetic')) as open_call:
                with self.assertRaises(errors.GateError):
                    client.call(action, {'synthetic': True})
                self.assertEqual(open_call.call_count, 1)
        sleep.assert_not_called()

    @patch.object(auth.time, 'sleep')
    def test_conflict_does_not_retry_completion(self, sleep):
        client = self.client()
        error = HTTPError('https://example.invalid', 409, 'Conflict', {}, None)
        with patch.object(client._http, 'open', side_effect=error) as open_call:
            with self.assertRaises(errors.GateError):
                client.call('completion', {'status': 'FAILED'})
            self.assertEqual(open_call.call_count, 1)
        sleep.assert_not_called()

    @patch.object(auth.time, 'sleep')
    def test_completion_network_retry_budget_is_bounded(self, sleep):
        client = self.client()
        with patch.object(client._http, 'open', side_effect=URLError('synthetic')) as open_call:
            with self.assertRaises(errors.GateError):
                client.call('completion', {'status': 'FAILED'})
            self.assertEqual(open_call.call_count, 3)
        self.assertEqual(sleep.call_count, 2)


if __name__ == '__main__':
    unittest.main()
