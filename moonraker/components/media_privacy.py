"""Authenticated bridge to the SDK-owned media permissions.

This component is loaded even when AI detection is disabled.  It never stores
permission state and cannot start a camera or change AI detection policy.
"""

import asyncio
import json
import urllib.error
import urllib.request
import uuid


PROTOCOL_VERSION = "MEDIA_PRIVACY_V1"
SDK_URL = "http://127.0.0.1:7127/api/v1/media-privacy"
REQUEST_FIELDS = {
    "protocolVersion", "privacyInstanceId", "baseRevision", "aiImprovementEnabled",
    "remoteMonitoringEnabled", "consentAccepted", "consentTextVersion",
}
SAFE_ERRORS = {
    "INVALID_REQUEST", "REVISION_CONFLICT", "CONSENT_REQUIRED",
    "CONSENT_VERSION_MISMATCH", "TRAINING_NOTICE_UNAVAILABLE",
    "PRIVACY_STORAGE_UNAVAILABLE", "PRIVACY_APPLY_FAILED",
    "MEDIA_PRIVACY_OWNER_REQUIRED", "MEDIA_PRIVACY_OWNER_CHANGED", "MEDIA_PRIVACY_UNAVAILABLE",
}


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class MediaPrivacy:
    def __init__(self, config):
        self.server = config.get_server()
        # Deliberately fixed to loopback: this endpoint is not an HTTP proxy.
        self.server.register_endpoint(
            "/server/media_privacy", ["GET", "POST"], self._handle_request
        )

    async def _handle_request(self, web_request):
        method, body = "GET", None
        if web_request.get_action() == "POST":
            body = web_request.get_args()
            self._validate_request(body)
            body = dict(body)
            method = "PUT"
        loop = asyncio.get_running_loop()
        try:
            return await loop.run_in_executor(None, self._request, method, body)
        except urllib.error.HTTPError as error:
            code = "PRIVACY_REQUEST_FAILED"
            try:
                payload = json.loads(error.read(4096).decode("utf-8"))
                candidate = payload.get("error")
                if isinstance(candidate, dict):
                    candidate = candidate.get("code")
                if candidate in SAFE_ERRORS:
                    code = candidate
            except (ValueError, UnicodeError, AttributeError, TypeError):
                pass
            raise self.server.error(code, error.code)
        except Exception:
            # Do not expose local paths, transport diagnostics or SDK details.
            raise self.server.error("MEDIA_PRIVACY_UNAVAILABLE", 503)

    def _validate_request(self, body):
        if not isinstance(body, dict) or set(body) - REQUEST_FIELDS:
            raise self.server.error("INVALID_REQUEST", 400)
        if body.get("protocolVersion") != PROTOCOL_VERSION:
            raise self.server.error("MEDIA_PRIVACY_V1_REQUIRED", 426)
        instance = body.get("privacyInstanceId")
        if not isinstance(instance, str) or len(instance) != 36:
            raise self.server.error("INVALID_REQUEST", 400)
        try:
            uuid.UUID(instance)
        except ValueError:
            raise self.server.error("INVALID_REQUEST", 400)
        revision = body.get("baseRevision")
        if type(revision) is not int or revision < 0:
            raise self.server.error("INVALID_REQUEST", 400)
        flags = {"aiImprovementEnabled", "remoteMonitoringEnabled"} & set(body)
        if not flags or any(type(body[key]) is not bool for key in flags):
            raise self.server.error("INVALID_REQUEST", 400)
        if "consentAccepted" in body and type(body["consentAccepted"]) is not bool:
            raise self.server.error("INVALID_REQUEST", 400)
        if "consentTextVersion" in body and (
            not isinstance(body["consentTextVersion"], str)
            or not 1 <= len(body["consentTextVersion"]) <= 128
        ):
            raise self.server.error("INVALID_REQUEST", 400)

    @staticmethod
    def _request(method, body):
        encoded = None if body is None else json.dumps(body).encode("utf-8")
        request = urllib.request.Request(
            SDK_URL, data=encoded, method=method,
            headers={"Content-Type": "application/json"},
        )
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), _NoRedirect()
        )
        with opener.open(request, timeout=8) as response:
            raw = response.read(65537)
        if len(raw) > 65536:
            raise ValueError("Invalid media privacy response")
        result = json.loads(raw.decode("utf-8"))
        if not isinstance(result, dict) or result.get("protocolVersion") != PROTOCOL_VERSION:
            raise ValueError("Invalid media privacy response")
        return result


def load_component(config):
    return MediaPrivacy(config)
