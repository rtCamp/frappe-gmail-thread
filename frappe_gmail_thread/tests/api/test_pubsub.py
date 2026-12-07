import base64
import json
from unittest.mock import MagicMock, patch

import frappe
from frappe.tests import IntegrationTestCase, change_settings
from frappe.tests.test_api import FrappeAPITestCase

from frappe_gmail_thread.api.pubsub import callback
from frappe_gmail_thread.tests import (
    TEST_USER,
    as_user,
    make_test_gmail_account,
    make_test_user,
    set_password_field,
)
from frappe_gmail_thread.utils.sync_pause import pause_sync

PUBSUB_MODULE = "frappe_gmail_thread.api.pubsub"
PUBSUB_TOKEN = "test-pubsub-token"
TOKEN_FIELD = "custom_gmail_pubsub_token"


def _build_request(message_dict):
    """Build a Pub/Sub request body with the inner message dict base64-encoded inside the standard {message: {data: ...}} envelope."""
    inner = json.dumps(message_dict).encode()
    encoded = base64.b64encode(inner).decode()
    return json.dumps({"message": {"data": encoded}})


def _mock_request(body, token=PUBSUB_TOKEN):
    """A push request carrying `body`, with `token` as the ?token of the push endpoint URL."""
    request = MagicMock()
    request.get_data.return_value = body
    request.args = {} if token is None else {"token": token}
    return request


class TestPubsubCallback(IntegrationTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        make_test_user(TEST_USER)
        frappe.db.set_value("User", TEST_USER, "enabled", 1)
        with as_user(TEST_USER):
            account = make_test_gmail_account(linked_user=TEST_USER)
        frappe.db.set_value("Gmail Account", account.name, "gmail_enabled", 1)
        set_password_field("Gmail Account", account.name, "refresh_token", "rt")
        cls.account = account.name

    def test_allows_push_when_no_token_configured(self):
        """Backward compatible: with no PubSub Token set, a push is processed as before (the token check is skipped), so upgrading does not break an existing subscription."""
        body = _build_request({"emailAddress": TEST_USER, "historyId": 500})
        request = _mock_request(body, token=None)
        frappe.db.set_value("User", TEST_USER, "user_type", "System User")
        with change_settings(
            "Google Settings",
            enable=1,
            custom_gmail_sync_in_realtime=1,
            custom_gmail_pubsub_topic="topic",
            custom_gmail_pubsub_token="",
        ):
            with (
                patch(f"{PUBSUB_MODULE}.frappe.request", request),
                patch(f"{PUBSUB_MODULE}.is_job_enqueued", return_value=False),
                patch(f"{PUBSUB_MODULE}.frappe.enqueue") as mock_enqueue,
            ):
                result = callback()
        self.assertEqual(result, "OK")
        mock_enqueue.assert_called_once()

    def test_rejects_missing_or_wrong_token(self):
        """callback refuses a push whose ?token is absent or does not match the configured PubSub Token, before any sync is queued."""
        body = _build_request({"emailAddress": TEST_USER, "historyId": 100})
        request = _mock_request(body)
        # a mailbox that would sync if the check let the push through
        frappe.db.set_value("User", TEST_USER, "user_type", "System User")
        with change_settings(
            "Google Settings",
            enable=1,
            custom_gmail_sync_in_realtime=1,
            custom_gmail_pubsub_topic="topic",
            custom_gmail_pubsub_token=PUBSUB_TOKEN,
        ):
            with (
                patch(f"{PUBSUB_MODULE}.frappe.request", request),
                patch(f"{PUBSUB_MODULE}.is_job_enqueued", return_value=False),
                patch(f"{PUBSUB_MODULE}.frappe.enqueue") as mock_enqueue,
            ):
                near_misses = (
                    PUBSUB_TOKEN.upper(),
                    PUBSUB_TOKEN[:1],
                    PUBSUB_TOKEN[:-1],
                    PUBSUB_TOKEN + "x",
                    "x" + PUBSUB_TOKEN,
                )
                for token in (None, "", "wrong", *near_misses):
                    request.args = {} if token is None else {"token": token}
                    with self.assertRaises(frappe.AuthenticationError):
                        callback()
        mock_enqueue.assert_not_called()

    def test_rejects_push_when_stored_token_cannot_be_decrypted(self):
        """A token that is set but unreadable (a site restored with another encryption_key) refuses every push instead of switching the check off, and Frappe's decrypt message is not left for the caller."""
        body = _build_request({"emailAddress": TEST_USER, "historyId": 500})
        request = _mock_request(body)
        frappe.db.set_value("User", TEST_USER, "user_type", "System User")
        self.addCleanup(frappe.clear_messages)
        auth = frappe.qb.Table("__Auth")
        with change_settings(
            "Google Settings",
            enable=1,
            custom_gmail_sync_in_realtime=1,
            custom_gmail_pubsub_topic="topic",
            custom_gmail_pubsub_token=PUBSUB_TOKEN,
        ):
            (
                frappe.qb.update(auth)
                .set(auth.password, "not-decryptable")
                .where(
                    (auth.doctype == "Google Settings")
                    & (auth.fieldname == TOKEN_FIELD)
                )
                .run()
            )
            with (
                patch(f"{PUBSUB_MODULE}.frappe.request", request),
                patch(f"{PUBSUB_MODULE}.is_job_enqueued", return_value=False),
                patch(f"{PUBSUB_MODULE}.frappe.enqueue") as mock_enqueue,
            ):
                for token in (None, "", PUBSUB_TOKEN):
                    request.args = {} if token is None else {"token": token}
                    with self.assertRaises(frappe.AuthenticationError):
                        callback()
        mock_enqueue.assert_not_called()
        self.assertNotIn("ncryption", str(frappe.local.message_log))

    def test_token_is_checked_before_the_payload_is_decoded(self):
        """A push without a valid token is refused before the callback decodes its payload. Frappe has already parsed the JSON body by then; this covers the callback's own decoding."""
        request = _mock_request("[]", token=None)
        with change_settings(
            "Google Settings",
            enable=1,
            custom_gmail_sync_in_realtime=1,
            custom_gmail_pubsub_topic="topic",
            custom_gmail_pubsub_token=PUBSUB_TOKEN,
        ):
            with patch(f"{PUBSUB_MODULE}.frappe.request", request):
                with self.assertRaises(frappe.AuthenticationError):
                    callback()
        request.get_data.assert_not_called()

    def test_returns_ok_without_enqueue_when_google_settings_disabled(self):
        """callback returns 'OK' without enqueuing when Google Settings.enable=0."""
        body = _build_request({"emailAddress": TEST_USER, "historyId": 100})
        request = _mock_request(body)
        with change_settings(
            "Google Settings",
            enable=0,
            custom_gmail_sync_in_realtime=1,
            custom_gmail_pubsub_topic="topic",
            custom_gmail_pubsub_token=PUBSUB_TOKEN,
        ):
            with (
                patch(f"{PUBSUB_MODULE}.frappe.request", request),
                patch(f"{PUBSUB_MODULE}.frappe.enqueue") as mock_enqueue,
            ):
                result = callback()
        self.assertEqual(result, "OK")
        mock_enqueue.assert_not_called()

    def test_returns_ok_without_enqueue_when_realtime_disabled(self):
        """callback returns 'OK' without enqueuing when custom_gmail_sync_in_realtime=0."""
        body = _build_request({"emailAddress": TEST_USER, "historyId": 100})
        request = _mock_request(body)
        with change_settings(
            "Google Settings",
            enable=1,
            custom_gmail_sync_in_realtime=0,
            custom_gmail_pubsub_topic="topic",
            custom_gmail_pubsub_token=PUBSUB_TOKEN,
        ):
            with (
                patch(f"{PUBSUB_MODULE}.frappe.request", request),
                patch(f"{PUBSUB_MODULE}.frappe.enqueue") as mock_enqueue,
            ):
                result = callback()
        self.assertEqual(result, "OK")
        mock_enqueue.assert_not_called()

    def test_returns_ok_without_enqueue_when_no_topic_configured(self):
        """callback returns 'OK' without enqueuing when custom_gmail_pubsub_topic is empty."""
        body = _build_request({"emailAddress": TEST_USER, "historyId": 100})
        request = _mock_request(body)
        with change_settings(
            "Google Settings",
            enable=1,
            custom_gmail_sync_in_realtime=1,
            custom_gmail_pubsub_topic="",
        ):
            with (
                patch(f"{PUBSUB_MODULE}.frappe.request", request),
                patch(f"{PUBSUB_MODULE}.frappe.enqueue") as mock_enqueue,
            ):
                result = callback()
        self.assertEqual(result, "OK")
        mock_enqueue.assert_not_called()

    def test_enqueues_sync_job_for_matching_system_user(self):
        """callback decodes the base64 payload, looks up the System User by email, and enqueues a gmail_thread_sync_<user> job."""
        body = _build_request({"emailAddress": TEST_USER, "historyId": 500})
        request = _mock_request(body)
        frappe.db.set_value("User", TEST_USER, "user_type", "System User")
        with change_settings(
            "Google Settings",
            enable=1,
            custom_gmail_sync_in_realtime=1,
            custom_gmail_pubsub_topic="topic",
            custom_gmail_pubsub_token=PUBSUB_TOKEN,
        ):
            with (
                patch(f"{PUBSUB_MODULE}.frappe.request", request),
                patch(f"{PUBSUB_MODULE}.is_job_enqueued", return_value=False),
                patch(f"{PUBSUB_MODULE}.frappe.enqueue") as mock_enqueue,
            ):
                result = callback()
        self.assertEqual(result, "OK")
        mock_enqueue.assert_called_once()
        kwargs = mock_enqueue.call_args.kwargs
        self.assertEqual(kwargs["user"], TEST_USER)
        self.assertEqual(kwargs["job_name"], f"gmail_thread_sync_{TEST_USER}")

    def test_does_not_reenqueue_when_job_already_running(self):
        """callback skips enqueue when is_job_enqueued returns True for the user's sync job."""
        body = _build_request({"emailAddress": TEST_USER, "historyId": 500})
        request = _mock_request(body)
        frappe.db.set_value("User", TEST_USER, "user_type", "System User")
        with change_settings(
            "Google Settings",
            enable=1,
            custom_gmail_sync_in_realtime=1,
            custom_gmail_pubsub_topic="topic",
            custom_gmail_pubsub_token=PUBSUB_TOKEN,
        ):
            with (
                patch(f"{PUBSUB_MODULE}.frappe.request", request),
                patch(f"{PUBSUB_MODULE}.is_job_enqueued", return_value=True),
                patch(f"{PUBSUB_MODULE}.frappe.enqueue") as mock_enqueue,
            ):
                callback()
        mock_enqueue.assert_not_called()

    def test_logs_error_and_returns_ok_on_malformed_json(self):
        """A malformed JSON payload inside the base64 blob is captured via frappe.log_error and the endpoint still returns 'OK'."""
        bad_inner = base64.b64encode(b"not-json{{{").decode()
        body = json.dumps({"message": {"data": bad_inner}})
        request = _mock_request(body)
        with change_settings(
            "Google Settings",
            enable=1,
            custom_gmail_sync_in_realtime=1,
            custom_gmail_pubsub_topic="topic",
            custom_gmail_pubsub_token=PUBSUB_TOKEN,
        ):
            with (
                patch(f"{PUBSUB_MODULE}.frappe.request", request),
                patch(f"{PUBSUB_MODULE}.frappe.log_error") as mock_log,
                patch(f"{PUBSUB_MODULE}.frappe.enqueue") as mock_enqueue,
            ):
                result = callback()
        self.assertEqual(result, "OK")
        mock_log.assert_called_once()
        mock_enqueue.assert_not_called()

    def _post(self, message_dict):
        request = _mock_request(_build_request(message_dict))
        with change_settings(
            "Google Settings",
            enable=1,
            custom_gmail_sync_in_realtime=1,
            custom_gmail_pubsub_topic="topic",
            custom_gmail_pubsub_token=PUBSUB_TOKEN,
        ):
            with (
                patch(f"{PUBSUB_MODULE}.frappe.request", request),
                patch(f"{PUBSUB_MODULE}.is_job_enqueued", return_value=False),
                patch(f"{PUBSUB_MODULE}.frappe.enqueue") as mock_enqueue,
            ):
                result = callback()
        return result, mock_enqueue

    def test_acknowledges_notification_for_unknown_mailbox(self):
        """A notification for a mailbox with no enabled System User is acknowledged, so Pub/Sub doesn't redeliver it."""
        result, mock_enqueue = self._post(
            {"emailAddress": "test_fgt_unknown_mailbox@example.com", "historyId": 1}
        )
        self.assertEqual(result, "OK")
        mock_enqueue.assert_not_called()

    def test_does_not_enqueue_sync_for_unauthorized_account(self):
        """No sync job is queued for an account without a refresh token (never authorized, or authorization expired)."""
        frappe.db.set_value("User", TEST_USER, "user_type", "System User")
        set_password_field("Gmail Account", self.account, "refresh_token", "")
        try:
            result, mock_enqueue = self._post(
                {"emailAddress": TEST_USER, "historyId": 500}
            )
        finally:
            set_password_field("Gmail Account", self.account, "refresh_token", "rt")
        self.assertEqual(result, "OK")
        mock_enqueue.assert_not_called()

    def test_does_not_enqueue_sync_for_paused_mailbox(self):
        """A notification for a mailbox Gmail asked to back off is acknowledged without queuing a sync."""
        body = _build_request({"emailAddress": TEST_USER, "historyId": 500})
        request = _mock_request(body)
        frappe.db.set_value("User", TEST_USER, "user_type", "System User")
        pause_sync(TEST_USER, 60)
        self.addCleanup(
            frappe.cache.delete_value, f"gmail_thread_sync_paused:{TEST_USER}"
        )
        with change_settings(
            "Google Settings",
            enable=1,
            custom_gmail_sync_in_realtime=1,
            custom_gmail_pubsub_topic="topic",
            custom_gmail_pubsub_token=PUBSUB_TOKEN,
        ):
            with (
                patch(f"{PUBSUB_MODULE}.frappe.request", request),
                patch(f"{PUBSUB_MODULE}.is_job_enqueued", return_value=False),
                patch(f"{PUBSUB_MODULE}.frappe.enqueue") as mock_enqueue,
            ):
                result = callback()
        self.assertEqual(result, "OK")
        mock_enqueue.assert_not_called()


def _google_settings_with_token(token):
    """Stand-in for the saved Google Settings: real-time sync on and `token` as the PubSub Token.

    The route tests' request is served on another DB connection, so it could only read
    settings that were committed, and a committed save runs Google Settings' on_update,
    which re-registers the real Gmail watches. The password store itself is covered by
    TestPubsubCallback, which saves a real token.
    """

    def get_password(fieldname, raise_exception=True):
        if fieldname != TOKEN_FIELD:
            raise frappe.ValidationError(fieldname)
        return token

    return frappe._dict(
        {
            "enable": 1,
            "custom_gmail_sync_in_realtime": 1,
            "custom_gmail_pubsub_topic": "topic",
            TOKEN_FIELD: "*" * len(token),  # a saved Password field holds a mask
            "get_password": get_password,
        }
    )


class TestPubsubCallbackRoute(FrappeAPITestCase):
    """Calls the endpoint through Frappe's request handling: the HTTP method is enforced and the ?token arrives the way a real Pub/Sub push (a JSON POST) delivers it."""

    def _push(self, query="", body=None, token=PUBSUB_TOKEN):
        settings = _google_settings_with_token(token)
        get_single = frappe.get_single

        def fake_get_single(doctype, *args, **kwargs):
            if doctype == "Google Settings":
                return settings
            return get_single(doctype, *args, **kwargs)

        with patch(f"{PUBSUB_MODULE}.frappe.get_single", fake_get_single):
            return self.post(
                self.method("frappe_gmail_thread.api.pubsub.callback") + query,
                body or {"message": {}},
            )

    def test_accepts_json_push_with_token_in_url(self):
        """A guest JSON POST whose push endpoint URL carries the right ?token reaches the callback."""
        response = self._push(f"?token={PUBSUB_TOKEN}")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json["message"], "OK")

    def test_rejects_json_push_without_token_in_url(self):
        """A missing or wrong ?token is a 401; a token in the JSON body does not count."""
        cases = (
            ("", None),
            ("?token=wrong", None),
            ("", {"message": {}, "token": PUBSUB_TOKEN}),
        )
        for query, body in cases:
            response = self._push(query, body)
            self.assertEqual(response.status_code, 401, (query, body))

    def test_accepts_json_push_when_no_token_configured(self):
        """Backward compatible over HTTP: with no PubSub Token saved, a push without ?token is accepted."""
        response = self._push(token="")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json["message"], "OK")

    def test_rejects_get(self):
        """A GET request is refused before the callback runs."""
        response = self.get(self.method("frappe_gmail_thread.api.pubsub.callback"))
        self.assertEqual(response.status_code, 403)
