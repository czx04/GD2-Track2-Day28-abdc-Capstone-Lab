import os
import time
import unittest

import jwt
from fastapi import HTTPException
from fastapi.testclient import TestClient

from auth import authenticate_header, decode_token, issue_token, require_tool_role
from backend import app as backend_app
from mcp_server import app
from research_agent import app as research_app


class JwtAuthorizationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ["JWT_SECRET"] = "cp4-test-secret"

    def test_issued_token_contains_expected_identity(self):
        claims = decode_token(issue_token("analyst", "analyst"))
        self.assertEqual(claims["sub"], "analyst")
        self.assertEqual(claims["role"], "analyst")
        self.assertEqual(claims["iss"], "vin-day28")

    def test_expired_or_wrong_issuer_tokens_are_rejected(self):
        with self.assertRaises(HTTPException) as expired:
            decode_token(issue_token("viewer", "viewer", ttl_seconds=-1))
        self.assertEqual(expired.exception.status_code, 401)

        wrong_issuer = jwt.encode(
            {
                "iss": "wrong-issuer",
                "sub": "viewer",
                "role": "viewer",
                "iat": int(time.time()),
                "exp": int(time.time()) + 60,
            },
            os.environ["JWT_SECRET"],
            algorithm="HS256",
        )
        with self.assertRaises(HTTPException) as invalid:
            decode_token(wrong_issuer)
        self.assertEqual(invalid.exception.status_code, 401)

    def test_viewer_cannot_call_erp_and_unknown_roles_are_denied(self):
        with self.assertRaises(HTTPException) as denied:
            require_tool_role("read_erp", "viewer")
        self.assertEqual(denied.exception.status_code, 403)

        invalid_role = jwt.encode(
            {
                "iss": "vin-day28",
                "sub": "intruder",
                "role": "unknown",
                "iat": int(time.time()),
                "exp": int(time.time()) + 60,
            },
            os.environ["JWT_SECRET"],
            algorithm="HS256",
        )
        with self.assertRaises(HTTPException) as rejected:
            authenticate_header(f"Bearer {invalid_role}")
        self.assertEqual(rejected.exception.status_code, 403)

    def test_mcp_lists_tools_and_denies_viewer_erp_call(self):
        client = TestClient(app)
        viewer_token = issue_token("viewer", "viewer")
        response = client.post(
            "/mcp",
            headers={"Authorization": f"Bearer {viewer_token}"},
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
        )
        self.assertEqual(response.status_code, 200)
        names = {tool["name"] for tool in response.json()["result"]["tools"]}
        self.assertIn("read_erp", names)

        denied = client.post(
            "/mcp",
            headers={"Authorization": f"Bearer {viewer_token}"},
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "read_erp", "arguments": {"limit": 1}},
            },
        )
        self.assertEqual(denied.status_code, 403)

    def test_backend_denies_viewer_and_a2a_card_is_public_but_tasks_are_protected(self):
        viewer_token = issue_token("viewer", "viewer")
        backend = TestClient(backend_app)
        denied = backend.post(
            "/tools/call",
            headers={"Authorization": f"Bearer {viewer_token}"},
            json={"tool": "read_erp", "args": {"limit": 1}},
        )
        self.assertEqual(denied.status_code, 403)

        research = TestClient(research_app)
        self.assertEqual(research.get("/.well-known/agent-card.json").status_code, 200)
        protected = research.post(
            "/",
            json={"jsonrpc": "2.0", "id": 1, "method": "tasks/send", "params": {}},
        )
        self.assertEqual(protected.status_code, 401)


if __name__ == "__main__":
    unittest.main()
