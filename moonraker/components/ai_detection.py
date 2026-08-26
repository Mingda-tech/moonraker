"""Moonraker bridge for the local MINGDA AI Platform V3 Agent.

This component intentionally contains no camera, inference, risk, incident, or
printer-action logic. It exposes the Agent's loopback API through Moonraker's
authenticated API surface.
"""

import asyncio
import json
import urllib.error
import urllib.request


PROTOCOL_VERSION = "AI_PLATFORM_V3"
POLICY_SCHEMA_VERSION = 3
POLICY_FIELDS = {
    "protocolVersion",
    "policySchemaVersion",
    "basePolicyVersion",
    "enabled",
    "sensitivity",
    "actionMode",
    "defectOverrides",
    "clientRequestId",
}


class AiDetectionComponent:
    def __init__(self, config):
        self.server = config.get_server()
        self.agent_url = config.get("agent_url", "http://127.0.0.1:7126").rstrip("/")
        self.timeout = config.getfloat("timeout", 5.0, above=0.1)
        self.preflight_timeout = config.getfloat("preflight_timeout", 45.0, above=1.0)
        self.server.register_endpoint(
            "/server/ai_detection/status", ["GET"], self._handle_status
        )
        self.server.register_endpoint(
            "/server/ai_detection/policy", ["GET", "POST"], self._handle_policy
        )
        self.server.register_endpoint(
            "/server/ai_detection/latest", ["GET"], self._handle_latest
        )
        self.server.register_endpoint(
            "/server/ai_detection/preflight", ["POST"], self._handle_preflight
        )

    async def _handle_status(self, web_request):
        return await self._request("GET", "/api/v3/status")

    async def _handle_latest(self, web_request):
        return await self._request("GET", "/api/v3/latest")

    async def _handle_policy(self, web_request):
        if web_request.get_action() == "GET":
            return await self._request("GET", "/api/v3/policy")
        body = self._request_body(web_request)
        unexpected = set(body) - POLICY_FIELDS
        if unexpected:
            raise self.server.error(
                "Unsupported AI policy field: {}".format(sorted(unexpected)[0]), 400
            )
        if body.get("protocolVersion") != PROTOCOL_VERSION:
            raise self.server.error(
                "AI policy requires {}".format(PROTOCOL_VERSION), 426
            )
        if int(body.get("policySchemaVersion") or 0) != POLICY_SCHEMA_VERSION:
            raise self.server.error("AI policy schema version must be 3", 400)
        required = {
            "basePolicyVersion", "enabled", "sensitivity", "actionMode",
            "defectOverrides", "clientRequestId",
        }
        missing = required - set(body)
        if missing:
            raise self.server.error(
                "Missing AI policy field: {}".format(sorted(missing)[0]), 400
            )
        return await self._request("PUT", "/api/v3/policy", body)

    async def _handle_preflight(self, web_request):
        body = self._request_body(web_request)
        unexpected = set(body) - {"filename"}
        if unexpected:
            raise self.server.error(
                "Unsupported AI preflight field: {}".format(sorted(unexpected)[0]), 400
            )
        return await self.run_preflight(body.get("filename"))

    async def run_preflight(self, filename=None):
        try:
            return await self._request(
                "POST", "/api/v3/preflight", {"filename": filename} if filename else {},
                timeout=self.preflight_timeout,
            )
        except Exception as error:
            return {
                "protocolVersion": PROTOCOL_VERSION,
                "result": "UNAVAILABLE",
                "riskLevel": "UNKNOWN",
                "allowPrint": True,
                "reason": "AI_AGENT_UNAVAILABLE",
                "message": str(error),
            }

    @staticmethod
    def _request_body(web_request):
        if hasattr(web_request, "get_args"):
            body = web_request.get_args()
        elif hasattr(web_request, "get_json"):
            body = web_request.get_json()
        else:
            body = {}
        if not isinstance(body, dict):
            raise ValueError("AI request body must be a JSON object")
        return dict(body)

    async def _request(self, method, path, body=None, timeout=None):
        loop = asyncio.get_running_loop()
        try:
            return await loop.run_in_executor(
                None, self._blocking_request, method, path, body, timeout
            )
        except urllib.error.HTTPError as error:
            raise self.server.error(
                "AI Agent rejected request: {}".format(error.code), error.code
            )
        except Exception as error:
            raise self.server.error("AI Agent unavailable: {}".format(error), 503)

    def _blocking_request(self, method, path, body, timeout=None):
        encoded = (
            None
            if body is None
            else json.dumps(body, separators=(",", ":")).encode("utf-8")
        )
        request = urllib.request.Request(
            self.agent_url + path,
            data=encoded,
            method=method,
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=timeout or self.timeout) as response:
            return json.loads(response.read().decode("utf-8"))


AIDetection = AiDetectionComponent


def load_component(config):
    return AiDetectionComponent(config)
