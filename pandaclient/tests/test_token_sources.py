"""Offline unit tests for token_sources and the token handling of Client._HttpClient.

External tools (oidc-add, oidc-token, oidc-gen) and the native device flow are mocked, so
nothing touches the network or the user's oidc-agent.

Run with: python -m unittest pandaclient.tests.test_token_sources
"""

import base64
import json
import os
import socket
import subprocess
import tempfile
import time
import unittest
from unittest import mock

# importing Client resolves the cache server's name unless this is set
os.environ.setdefault("PANDA_BEHIND_REAL_LB", "1")

from pandaclient import Client, openidc_utils, token_sources  # noqa: E402

STATIC_TOKEN_ENVS = ("PANDA_AUTH_ID_TOKEN", "OIDC_AUTH_TOKEN_FILE", "OIDC_AUTH_ID_TOKEN")
AUTH_CONFIG = {
    "client_id": "panda-client-id",
    "client_secret": "panda-secret",
    "audience": "https://pandaserver.example.org",
    "oidc_config_url": "https://iam.example.org/.well-known/openid-configuration",
}
ENDPOINT_CONFIG = {"issuer": "https://iam.example.org/"}
SERVICE_SOCK = "/tmp/oidc-agent-service-1000/oidc-agent.sock"
SERVICE_OUTPUT = f"OIDC_SOCK={SERVICE_SOCK}; export OIDC_SOCK;\nOIDCD_PID=123; export OIDCD_PID;\necho Agent pid $OIDCD_PID\n"


def make_token(exp_in=3600, **claims):
    """An unsigned JWT with the given claims, expiring exp_in seconds from now"""

    def encode(obj):
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip("=")

    payload = {"exp": time.time() + exp_in}
    payload.update(claims)
    return f"{encode({'alg': 'none'})}.{encode(payload)}.sig"


def oidc_env(**extra):
    """Environment for PANDA_AUTH=oidc with no pre-supplied token"""
    env = {key: value for key, value in os.environ.items() if key not in STATIC_TOKEN_ENVS}
    env.update({"PANDA_AUTH": "oidc", "PANDA_AUTH_VO": "atlas"})
    for key in (token_sources.TOKEN_SOURCE_ENV, token_sources.TOKEN_TYPE_ENV):
        env.pop(key, None)
    env.update(extra)
    return env


class FakeCommands:
    """Stand-in for subprocess.run, answering each tool from a table and recording the calls"""

    def __init__(self, accounts=("panda-atlas",), token=None, fail=(), missing=(), service_output=SERVICE_OUTPUT):
        self.accounts = list(accounts)
        self.token = token or make_token()
        self.fail = fail
        self.missing = missing
        self.service_output = service_output
        self.calls = []

    def __call__(self, args, **kwargs):
        self.calls.append(list(args))
        tool = args[0]
        if tool in self.missing:
            raise FileNotFoundError(tool)
        if tool in self.fail:
            return subprocess.CompletedProcess(args, 1, stdout="")
        if tool == "oidc-agent-service":
            return subprocess.CompletedProcess(args, 0, stdout=self.service_output)
        if tool == "oidc-add":
            return subprocess.CompletedProcess(args, 0, stdout="".join(f"{a}\n" for a in self.accounts))
        if tool == "oidc-token":
            return subprocess.CompletedProcess(args, 0, stdout=self.token + "\n")
        if tool == "oidc-gen":
            self.accounts.append(args[1])
            return subprocess.CompletedProcess(args, 0, stdout="")
        raise FileNotFoundError(tool)

    def called(self, tool):
        return [c for c in self.calls if c[0] == tool]

    def tools(self):
        return [c[0] for c in self.calls]


class TestBuildScopes(unittest.TestCase):
    def test_scopes_unchanged(self):
        self.assertEqual(openidc_utils.build_scopes(None), "openid profile email offline_access ")
        self.assertEqual(openidc_utils.build_scopes("wlcg"), "openid profile email offline_access wlcg wlcg.groups ")

    def test_device_code_request_uses_them(self):
        token_dir = tempfile.TemporaryDirectory()
        self.addCleanup(token_dir.cleanup)
        oidc = openidc_utils.OpenIdConnect_Utils("https://x/auth.json", token_dir=token_dir.name, log_stream=mock.MagicMock())
        with mock.patch.object(openidc_utils, "urlopen") as urlopen:
            urlopen.return_value.read.return_value = b"{}"
            oidc.get_device_code("https://iam/device", "cid", "aud", "wlcg")
        sent = urlopen.call_args[0][0].data.decode()
        self.assertIn("scope=openid+profile+email+offline_access+wlcg+wlcg.groups+", sent)


class TestUserinfo(unittest.TestCase):
    ENDPOINT = "https://iam.example.org/userinfo"

    def setUp(self):
        token_dir = tempfile.TemporaryDirectory()
        self.addCleanup(token_dir.cleanup)
        self.token_dir = token_dir.name
        self.oidc = openidc_utils.OpenIdConnect_Utils("https://x/auth.json", token_dir=self.token_dir, log_stream=mock.MagicMock())
        self.endpoint_config = dict(ENDPOINT_CONFIG, userinfo_endpoint=self.ENDPOINT)
        pages = {"https://x/auth.json": AUTH_CONFIG, AUTH_CONFIG["oidc_config_url"]: self.endpoint_config}
        patcher = mock.patch.object(self.oidc, "fetch_page", side_effect=lambda url: (True, pages[url]))
        patcher.start()
        self.addCleanup(patcher.stop)
        patcher = mock.patch.object(openidc_utils, "urlopen")
        self.urlopen = patcher.start()
        self.addCleanup(patcher.stop)
        self.answer({"sub": "u1", "name": "jane doe", "preferred_username": "jdoe", "email": "jdoe@example.org"})
        self.token = make_token(sub="u1")

    def answer(self, data):
        self.urlopen.return_value.read.return_value = json.dumps(data).encode()

    def cache_files(self):
        return [f for f in os.listdir(self.token_dir) if f.startswith(openidc_utils.CACHE_PREFIX)]

    def test_fetch(self):
        self.assertEqual(self.oidc.get_userinfo(self.token), (True, {"sub": "u1", "name": "jane doe", "preferred_username": "jdoe"}))
        req = self.urlopen.call_args[0][0]
        self.assertEqual(req.full_url, self.ENDPOINT)
        self.assertEqual(req.get_header("Authorization"), f"Bearer {self.token}")
        # the bearer token is only sent with the host verified
        self.assertNotEqual(self.urlopen.call_args[1]["context"].verify_mode, openidc_utils.ssl.CERT_NONE)
        files = self.cache_files()
        self.assertEqual(len(files), 1)
        path = os.path.join(self.token_dir, files[0])
        self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)
        with open(path) as f:
            self.assertNotIn("email", json.load(f))

    def test_cached(self):
        first = self.oidc.get_userinfo(self.token)
        self.assertEqual(self.oidc.get_userinfo(self.token), first)
        self.assertEqual(self.urlopen.call_count, 1)

    def test_cache_per_user(self):
        self.oidc.get_userinfo(self.token)
        self.answer({"sub": "u2", "name": "john doe"})
        self.assertEqual(self.oidc.get_userinfo(make_token(sub="u2")), (True, {"sub": "u2", "name": "john doe"}))
        self.assertEqual(self.urlopen.call_count, 2)

    def test_expired_cache(self):
        self.oidc.get_userinfo(self.token)
        old = time.time() - openidc_utils.USERINFO_CACHE_LIFETIME.total_seconds() - 60
        path = os.path.join(self.token_dir, self.cache_files()[0])
        os.utime(path, (old, old))
        self.oidc.get_userinfo(self.token)
        self.assertEqual(self.urlopen.call_count, 2)

    def test_sub_mismatch(self):
        self.answer({"sub": "other", "name": "john doe"})
        s, o = self.oidc.get_userinfo(self.token)
        self.assertFalse(s)
        self.assertIn("does not match", o)
        self.assertEqual(self.cache_files(), [])

    def test_http_error(self):
        self.urlopen.side_effect = openidc_utils.HTTPError(self.ENDPOINT, 401, "Unauthorized", {}, None)
        s, o = self.oidc.get_userinfo(self.token)
        self.assertFalse(s)
        self.assertIn("code=401", o)

    def test_no_endpoint(self):
        del self.endpoint_config["userinfo_endpoint"]
        s, o = self.oidc.get_userinfo(self.token)
        self.assertFalse(s)
        self.assertIn("no userinfo_endpoint", o)
        self.urlopen.assert_not_called()

    def test_cleanup_removes_cache(self):
        self.oidc.get_userinfo(self.token)
        self.oidc.cleanup()
        self.assertEqual(self.cache_files(), [])


class TestNativeTokenType(unittest.TestCase):
    def setUp(self):
        token_dir = tempfile.TemporaryDirectory()
        self.addCleanup(token_dir.cleanup)
        self.token_dir = token_dir.name
        self.id_token = make_token(sub="u1", name="jane doe", preferred_username="jdoe")
        self.access_token = make_token(sub="u1", aud=AUTH_CONFIG["audience"])
        self.response = {"id_token": self.id_token, "access_token": self.access_token, "refresh_token": "rt"}

    def oidc(self, token_type):
        return openidc_utils.OpenIdConnect_Utils("https://x/auth.json", token_dir=self.token_dir, log_stream=mock.MagicMock(), token_type=token_type)

    def write(self, response):
        self.oidc("id").write_token(json.dumps(response))

    def test_check_token_by_type(self):
        self.write(self.response)
        self.assertEqual(self.oidc("id").check_token()[:2], (True, self.id_token))
        self.assertEqual(self.oidc("access").check_token()[:2], (True, self.access_token))

    def test_expired_access_token_refreshed(self):
        self.write(dict(self.response, access_token=make_token(exp_in=60)))
        self.assertEqual(self.oidc("access").check_token()[:2], (False, "rt"))

    def test_missing_access_token_refreshed(self):
        # refreshed rather than signing in again
        self.write({"id_token": self.id_token, "refresh_token": "rt"})
        self.assertEqual(self.oidc("access").check_token(), (False, "rt", None))

    def test_refresh_returns_access_token(self):
        with mock.patch.object(openidc_utils, "urlopen") as urlopen:
            urlopen.return_value.read.return_value = json.dumps(self.response).encode()
            self.assertEqual(self.oidc("access").refresh_token("https://iam/token", "cid", None, "rt"), (True, self.access_token))
        # the whole response is kept, so the ID token is at hand too
        self.assertEqual(self.oidc("id").check_token()[:2], (True, self.id_token))

    def refresh_body(self, **kwargs):
        with mock.patch.object(openidc_utils, "urlopen") as urlopen:
            urlopen.return_value.read.return_value = json.dumps(self.response).encode()
            self.oidc("access").refresh_token("https://iam/token", "cid", None, "rt", **kwargs)
        return urlopen.call_args[0][0].data.decode()

    def test_refresh_asks_for_audience(self):
        self.assertIn("audience=https%3A%2F%2Fpandaserver.example.org", self.refresh_body(audience=AUTH_CONFIG["audience"]))

    def test_refresh_without_audience(self):
        self.assertNotIn("audience", self.refresh_body())

    def test_flow_refreshes_with_audience_of_auth_config(self):
        # a public client: no client secret in the auth config
        auth_config = {k: v for k, v in AUTH_CONFIG.items() if k != "client_secret"}
        pages = {"https://x/auth.json": auth_config, AUTH_CONFIG["oidc_config_url"]: dict(ENDPOINT_CONFIG, token_endpoint="https://iam/token")}
        self.write(dict(self.response, access_token=make_token(exp_in=60)))
        oidc = self.oidc("access")
        with mock.patch.object(oidc, "fetch_page", side_effect=lambda url: (True, pages[url])), mock.patch.object(openidc_utils, "urlopen") as urlopen:
            urlopen.return_value.read.return_value = json.dumps(self.response).encode()
            self.assertEqual(oidc.run_device_authorization_flow(), (True, self.access_token))
        req = urlopen.call_args[0][0]
        self.assertEqual(req.full_url, "https://iam/token")
        body = req.data.decode()
        self.assertIn("grant_type=refresh_token", body)
        self.assertIn("audience=https%3A%2F%2Fpandaserver.example.org", body)
        self.assertNotIn("client_secret", body)

    def test_device_flow_returns_access_token(self):
        with mock.patch.object(openidc_utils, "urlopen") as urlopen:
            urlopen.return_value.read.return_value = json.dumps(self.response).encode()
            self.assertEqual(self.oidc("access").get_token_by_device_code("https://iam/token", "cid", None, "dc", 0, 60), (True, self.access_token))

    def poll_body(self, **kwargs):
        with mock.patch.object(openidc_utils, "urlopen") as urlopen:
            urlopen.return_value.read.return_value = json.dumps(self.response).encode()
            self.oidc("access").get_token_by_device_code("https://iam/token", "cid", None, "dc", 0, 60, **kwargs)
        return urlopen.call_args[0][0].data.decode()

    def test_device_flow_asks_for_audience(self):
        # IAM takes the audience from the token request, not from the device code request
        self.assertIn("audience=https%3A%2F%2Fpandaserver.example.org", self.poll_body(audience=AUTH_CONFIG["audience"]))

    def test_device_flow_without_audience(self):
        self.assertNotIn("audience", self.poll_body())

    def test_device_code_request_without_audience(self):
        with mock.patch.object(openidc_utils, "urlopen") as urlopen:
            urlopen.return_value.read.return_value = b"{}"
            self.oidc("access").get_device_code("https://iam/device", "cid", None, None)
        self.assertNotIn("audience", urlopen.call_args[0][0].data.decode())

    def test_flow_signs_in_with_audience_of_auth_config(self):
        endpoint_config = dict(ENDPOINT_CONFIG, token_endpoint="https://iam/token", device_authorization_endpoint="https://iam/device")
        pages = {"https://x/auth.json": AUTH_CONFIG, AUTH_CONFIG["oidc_config_url"]: endpoint_config}
        device_code = {"device_code": "dc", "verification_uri_complete": "https://iam/device?user_code=X", "expires_in": 60}
        answers = {"https://iam/device": device_code, "https://iam/token": self.response}

        def answer(req, **kwargs):
            conn = mock.MagicMock()
            conn.read.return_value = json.dumps(answers[req.full_url]).encode()
            return conn

        oidc = self.oidc("access")
        with (
            mock.patch.object(oidc, "fetch_page", side_effect=lambda url: (True, pages[url])),
            mock.patch.object(openidc_utils, "urlopen", side_effect=answer) as urlopen,
        ):
            self.assertEqual(oidc.run_device_authorization_flow(), (True, self.access_token))
        self.assertEqual([c[0][0].full_url for c in urlopen.call_args_list], ["https://iam/device", "https://iam/token"])
        for call in urlopen.call_args_list:
            self.assertIn("audience=https%3A%2F%2Fpandaserver.example.org", call[0][0].data.decode())

    def test_id_token_claims(self):
        self.write(self.response)
        self.assertEqual(self.oidc("access").get_id_token_claims()["preferred_username"], "jdoe")

    def test_id_token_claims_unavailable(self):
        self.assertIsNone(self.oidc("access").get_id_token_claims())
        self.write({"access_token": self.access_token, "refresh_token": "rt"})
        self.assertIsNone(self.oidc("access").get_id_token_claims())


class TestSourceSelection(unittest.TestCase):
    def test_default_is_native(self):
        with mock.patch.dict(os.environ, oidc_env(), clear=True):
            self.assertEqual(token_sources.get_token_source_name(), "native")
            self.assertEqual(Client._HttpClient().token_source, "native")

    def test_oidc_agent(self):
        with mock.patch.dict(os.environ, oidc_env(PANDA_TOKEN_SOURCE="oidc-agent"), clear=True):
            self.assertEqual(Client._HttpClient().token_source, "oidc-agent")

    def test_unknown_source_exits(self):
        with mock.patch.dict(os.environ, oidc_env(PANDA_TOKEN_SOURCE="nosuch"), clear=True):
            with self.assertRaises(SystemExit):
                Client._HttpClient()

    def test_not_checked_without_oidc(self):
        env = oidc_env(PANDA_TOKEN_SOURCE="nosuch")
        env.pop("PANDA_AUTH")
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(Client._HttpClient().auth_mode, "voms")


class TestNativeTokenSource(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch.dict(os.environ, oidc_env(), clear=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.source = token_sources.NativeTokenSource("atlas", "https://x/auth.json", mock.MagicMock())

    def get_token(self, force_new):
        with mock.patch.object(openidc_utils, "OpenIdConnect_Utils") as utils:
            oidc = utils.return_value
            oidc.run_device_authorization_flow.return_value = (True, "tok")
            self.assertEqual(self.source.get_token(force_new=force_new), (True, "tok"))
        self.utils = utils
        return oidc

    def test_access_token_by_default(self):
        self.get_token(False)
        self.assertEqual(self.utils.call_args[1]["token_type"], "access")

    def test_id_token(self):
        os.environ[token_sources.TOKEN_TYPE_ENV] = "id"
        self.get_token(False)
        self.assertEqual(self.utils.call_args[1]["token_type"], "id")

    def test_invalid_token_type(self):
        os.environ[token_sources.TOKEN_TYPE_ENV] = "refresh"
        with mock.patch.object(openidc_utils, "OpenIdConnect_Utils") as utils:
            s, o = self.source.get_token()
        self.assertFalse(s)
        self.assertIn("PANDA_TOKEN_TYPE=refresh", o)
        utils.assert_not_called()

    def test_local_id_claims(self):
        with mock.patch.object(openidc_utils, "OpenIdConnect_Utils") as utils:
            utils.return_value.get_id_token_claims.return_value = {"sub": "u1"}
            self.assertEqual(self.source.get_local_id_claims(), {"sub": "u1"})

    def test_reuses_cached_token(self):
        self.get_token(False).cleanup.assert_not_called()

    def test_force_new_cleans_up_first(self):
        oidc = self.get_token(True)
        oidc.cleanup.assert_called_once_with()
        oidc.run_device_authorization_flow.assert_called_once_with()


class TestOidcAgentTokenSource(unittest.TestCase):
    def setUp(self):
        self.log = mock.MagicMock()
        patcher = mock.patch.dict(os.environ, oidc_env(OIDC_SOCK="/tmp/sock"), clear=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        patcher = mock.patch.object(token_sources.TokenSource, "_get_server_configs", return_value=(True, (dict(AUTH_CONFIG), ENDPOINT_CONFIG)))
        self.server_configs = patcher.start()
        self.addCleanup(patcher.stop)
        # sockets an agent answers on
        self.live_sockets = {"/tmp/sock", SERVICE_SOCK}
        patcher = mock.patch.object(token_sources, "_can_connect", side_effect=lambda path: path in self.live_sockets)
        patcher.start()
        self.addCleanup(patcher.stop)

    def get_token(self, commands, vo="atlas", interactive=True, **kwargs):
        source = token_sources.OidcAgentTokenSource(vo, "https://x/auth.json", self.log)
        with (
            mock.patch.object(token_sources.subprocess, "run", side_effect=commands),
            mock.patch.object(token_sources, "_is_interactive", return_value=interactive),
        ):
            return source.get_token(**kwargs)

    def test_no_local_id_claims(self):
        self.assertIsNone(token_sources.OidcAgentTokenSource("atlas", "https://x/auth.json", self.log).get_local_id_claims())

    def test_account_name(self):
        self.assertEqual(token_sources.get_oidc_agent_account("atlas"), "panda-atlas")
        self.assertEqual(token_sources.get_oidc_agent_account("atlas:production"), "panda-atlas.production")

    def test_access_token_by_default(self):
        commands = FakeCommands()
        self.assertEqual(self.get_token(commands), (True, commands.token))
        self.assertEqual(commands.called("oidc-token"), [["oidc-token", "--time=300", "--aud=https://pandaserver.example.org", "panda-atlas"]])
        self.assertEqual(commands.called("oidc-gen"), [])

    def test_id_token(self):
        os.environ[token_sources.TOKEN_TYPE_ENV] = "id"
        commands = FakeCommands()
        self.get_token(commands)
        self.assertEqual(commands.called("oidc-token"), [["oidc-token", "--time=300", "--id-token", "panda-atlas"]])

    def test_access_token_without_audience(self):
        os.environ[token_sources.TOKEN_TYPE_ENV] = "access"
        auth_config = {k: v for k, v in AUTH_CONFIG.items() if k != "audience"}
        self.server_configs.return_value = (True, (auth_config, ENDPOINT_CONFIG))
        commands = FakeCommands()
        self.get_token(commands)
        self.assertEqual(commands.called("oidc-token"), [["oidc-token", "--time=300", "panda-atlas"]])

    def test_access_token_without_auth_config(self):
        os.environ[token_sources.TOKEN_TYPE_ENV] = "access"
        self.server_configs.return_value = (False, "Failed to get Auth configuration: timeout")
        commands = FakeCommands()
        self.assertEqual(self.get_token(commands), (False, "Failed to get Auth configuration: timeout"))
        self.assertEqual(commands.called("oidc-token"), [])

    def test_force_new(self):
        commands = FakeCommands()
        self.get_token(commands, force_new=True)
        self.assertIn("--force-new", commands.called("oidc-token")[0])

    def test_invalid_token_type(self):
        os.environ[token_sources.TOKEN_TYPE_ENV] = "refresh"
        commands = FakeCommands()
        s, o = self.get_token(commands)
        self.assertFalse(s)
        self.assertIn("PANDA_TOKEN_TYPE=refresh", o)
        self.assertEqual(commands.calls, [])

    def test_not_installed(self):
        s, o = self.get_token(mock.MagicMock(side_effect=FileNotFoundError))
        self.assertFalse(s)
        self.assertIn("oidc-add not found in PATH", o)

    def test_oidc_token_failure_hints(self):
        os.environ[token_sources.TOKEN_TYPE_ENV] = "id"
        s, o = self.get_token(FakeCommands(fail=("oidc-token",)))
        self.assertFalse(s)
        self.assertIn("exit code 1", o)
        self.assertIn("--always-allow-idtoken panda-atlas", o)

    def test_agent_reachable(self):
        commands = FakeCommands()
        self.assertTrue(self.get_token(commands)[0])
        self.assertEqual(commands.called("oidc-agent-service"), [])
        self.assertEqual(os.environ["OIDC_SOCK"], "/tmp/sock")

    def test_agent_from_service(self):
        del os.environ["OIDC_SOCK"]
        commands = FakeCommands()
        self.assertEqual(self.get_token(commands), (True, commands.token))
        self.assertEqual(commands.called("oidc-agent-service"), [["oidc-agent-service", "use"]])
        self.assertEqual(os.environ["OIDC_SOCK"], SERVICE_SOCK)
        self.assertEqual(commands.tools(), ["oidc-agent-service", "oidc-add", "oidc-token"])

    def test_dead_socket_replaced(self):
        os.environ["OIDC_SOCK"] = "/tmp/dead"
        commands = FakeCommands()
        self.assertTrue(self.get_token(commands)[0])
        self.assertEqual(os.environ["OIDC_SOCK"], SERVICE_SOCK)

    def test_agent_before_account_creation(self):
        del os.environ["OIDC_SOCK"]
        commands = FakeCommands(accounts=[])
        self.assertTrue(self.get_token(commands)[0])
        self.assertEqual(commands.tools(), ["oidc-agent-service", "oidc-add", "oidc-gen", "oidc-token"])

    def assert_no_agent(self, commands, reason):
        del os.environ["OIDC_SOCK"]
        s, o = self.get_token(commands)
        self.assertFalse(s)
        self.assertIn(reason, o)
        self.assertIn("eval $(oidc-agent-service use)", o)
        self.assertEqual(commands.tools(), ["oidc-agent-service"])
        self.assertNotIn("OIDC_SOCK", os.environ)

    def test_service_missing(self):
        self.assert_no_agent(FakeCommands(missing=("oidc-agent-service",)), "oidc-agent-service not found in PATH")

    def test_service_failure(self):
        self.assert_no_agent(FakeCommands(fail=("oidc-agent-service",)), "exit code 1")

    def test_service_output_without_sock(self):
        self.assert_no_agent(FakeCommands(service_output="Agent pid 123\n"), "no OIDC_SOCK")

    def test_service_sock_unreachable(self):
        self.live_sockets.discard(SERVICE_SOCK)
        self.assert_no_agent(FakeCommands(), f"cannot connect to {SERVICE_SOCK}")

    def test_empty_token(self):
        s, o = self.get_token(FakeCommands(token=" "))
        self.assertFalse(s)

    def test_creates_missing_account(self):
        commands = FakeCommands(accounts=["other"])
        self.assertEqual(self.get_token(commands), (True, commands.token))
        self.assertEqual(
            commands.called("oidc-gen"),
            [
                [
                    "oidc-gen",
                    "panda-atlas",
                    "--manual",
                    "--issuer=https://iam.example.org/",
                    "--client-id=panda-client-id",
                    "--client-secret=panda-secret",
                    "--scope=openid profile email offline_access",
                    "--aud=https://pandaserver.example.org",
                    "--flow=device",
                    "--confirm-default",
                ]
            ],
        )
        # created before the token is asked for
        self.assertEqual([c[0] for c in commands.calls], ["oidc-add", "oidc-gen", "oidc-token"])

    def test_secret_not_logged(self):
        source = token_sources.OidcAgentTokenSource("atlas", "https://x/auth.json", self.log, verbose=True)
        commands = FakeCommands(accounts=[])
        with mock.patch.object(token_sources.subprocess, "run", side_effect=commands), mock.patch.object(token_sources, "_is_interactive", return_value=True):
            source.get_token()
        logged = " ".join(str(c) for c in self.log.method_calls)
        self.assertNotIn("panda-secret", logged)
        self.assertIn("--client-secret=***", logged)

    def test_no_account_without_terminal(self):
        commands = FakeCommands(accounts=[])
        s, o = self.get_token(commands, interactive=False)
        self.assertFalse(s)
        self.assertIn("oidc-gen panda-atlas --manual", o)
        self.assertEqual(commands.called("oidc-gen"), [])
        self.assertEqual(commands.called("oidc-token"), [])

    def test_failed_creation(self):
        s, o = self.get_token(FakeCommands(accounts=[], fail=("oidc-gen",)))
        self.assertFalse(s)
        self.assertIn("failed to create oidc-agent account panda-atlas", o)

    def test_gen_command_wlcg_without_secret(self):
        config = dict(AUTH_CONFIG, jwt_profile="wlcg")
        del config["client_secret"]
        self.server_configs.return_value = (True, (config, ENDPOINT_CONFIG))
        s, args = token_sources.OidcAgentTokenSource("atlas", "https://x/auth.json", self.log).build_gen_command()
        self.assertTrue(s)
        self.assertIn("--scope=openid profile email offline_access wlcg wlcg.groups", args)
        self.assertFalse([a for a in args if a.startswith("--client-secret")])


class FakeSource:
    """Token source handing out the given tokens in turn"""

    def __init__(self, *tokens, id_claims=None):
        self.tokens = list(tokens)
        self.calls = []
        self.id_claims = id_claims

    def __call__(self, name, auth_vo, auth_config_url, log_stream, verbose=False):
        return self

    def get_token(self, force_new=False):
        self.calls.append(force_new)
        return True, self.tokens.pop(0)

    def get_local_id_claims(self):
        return self.id_claims


class TestHttpClientToken(unittest.TestCase):
    def setUp(self):
        token_sources._token_cache.clear()
        self.addCleanup(token_sources._token_cache.clear)
        patcher = mock.patch.dict(os.environ, oidc_env(PANDA_TOKEN_SOURCE="oidc-agent"), clear=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        # never reach the network or the user's token directory for userinfo
        patcher = mock.patch.object(openidc_utils, "OpenIdConnect_Utils")
        self.utils = patcher.start()
        self.addCleanup(patcher.stop)
        self.use_userinfo((False, "no userinfo in tests"))

    def use_source(self, source):
        patcher = mock.patch.object(token_sources, "get_token_source", side_effect=source)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_token_cached_across_clients(self):
        first, second = make_token(), make_token()
        source = FakeSource(first, second)
        self.use_source(source)
        for _ in range(2):
            client = Client._HttpClient()
            client.get_oidc_token()
            self.assertEqual(client.oidc_token, first)
        self.assertEqual(source.calls, [False])
        client.get_oidc_token(force_new=True)
        self.assertEqual(client.oidc_token, second)
        self.assertEqual(source.calls, [False, True])

    def test_token_near_expiry_renewed(self):
        source = FakeSource(make_token(exp_in=60), make_token())
        self.use_source(source)
        Client._HttpClient().get_oidc_token()
        Client._HttpClient().get_oidc_token()
        self.assertEqual(source.calls, [False, False])

    def test_static_token_first(self):
        source = FakeSource(make_token())
        self.use_source(source)
        os.environ["PANDA_AUTH_ID_TOKEN"] = "static"
        client = Client._HttpClient()
        client.get_oidc_token()
        self.assertEqual(client.oidc_token, "static")
        self.assertEqual(source.calls, [])

    def test_failure_exits(self):
        source = mock.MagicMock()
        source.get_token.return_value = (False, "no token")
        self.use_source(lambda *args, **kwargs: source)
        with self.assertRaises(SystemExit):
            Client._HttpClient().get_oidc_token()

    def test_token_info_normalized(self):
        self.use_source(FakeSource(make_token(name="jane doe", **{"wlcg.groups": ["/atlas", "/atlas/production"]})))
        info = Client._HttpClient().get_token_info()
        self.assertEqual(info["groups"], ["atlas", "atlas/production"])

    def test_token_info_failure(self):
        source = mock.MagicMock()
        source.get_token.return_value = (False, "no token")
        self.use_source(lambda *args, **kwargs: source)
        self.assertIsNone(Client._HttpClient().get_token_info())

    def use_userinfo(self, result):
        """Answer get_userinfo with result; returns the mocked get_userinfo"""
        get_userinfo = self.utils.return_value.get_userinfo
        get_userinfo.return_value = result
        return get_userinfo

    def test_user_name(self):
        get_userinfo = self.use_userinfo((False, "not to be called"))
        self.use_source(FakeSource(make_token(name="jane doe", groups=["atlas"], preferred_username="jdoe")))
        self.assertEqual(Client.get_user_name_from_token(), ("Jane Doe", ["atlas"], "jdoe"))
        get_userinfo.assert_not_called()

    def test_user_name_from_userinfo(self):
        token = make_token(sub="u1", **{"wlcg.groups": ["/atlas"]})
        get_userinfo = self.use_userinfo((True, {"sub": "u1", "name": "jane doe", "preferred_username": "jdoe", "groups": ["other"]}))
        self.use_source(FakeSource(token))
        # groups of the token win over those of userinfo
        self.assertEqual(Client.get_user_name_from_token(), ("Jane Doe", ["atlas"], "jdoe"))
        get_userinfo.assert_called_once_with(token)

    def test_groups_from_userinfo(self):
        self.use_userinfo((True, {"sub": "u1", "name": "jane doe", "preferred_username": "jdoe", "wlcg.groups": ["/atlas/production"]}))
        self.use_source(FakeSource(make_token(sub="u1")))
        self.assertEqual(Client.get_user_name_from_token(), ("Jane Doe", ["atlas/production"], "jdoe"))

    def test_static_access_token_uses_userinfo(self):
        token = make_token(sub="u1")
        get_userinfo = self.use_userinfo((True, {"sub": "u1", "name": "jane doe", "preferred_username": "jdoe"}))
        source = FakeSource(id_claims={"sub": "u1", "name": "someone else", "preferred_username": "other"})
        self.use_source(source)
        os.environ["PANDA_AUTH_ID_TOKEN"] = token
        self.assertEqual(Client.get_user_name_from_token(), ("Jane Doe", None, "jdoe"))
        get_userinfo.assert_called_once_with(token)
        self.assertEqual(source.calls, [])

    def test_user_name_from_local_id_token(self):
        get_userinfo = self.use_userinfo((False, "not to be called"))
        id_claims = {"sub": "u1", "name": "jane doe", "preferred_username": "jdoe", "groups": ["other"], "aud": "client"}
        self.use_source(FakeSource(make_token(sub="u1", aud="panda", **{"wlcg.groups": ["/atlas"]}), id_claims=id_claims))
        info = Client._HttpClient().get_token_info()
        # the token's own claims win, and only user claims are taken from the ID token
        self.assertEqual((info["name"], info["preferred_username"], info["groups"], info["aud"]), ("jane doe", "jdoe", ["atlas"], "panda"))
        get_userinfo.assert_not_called()

    def test_local_id_token_of_other_user(self):
        get_userinfo = self.use_userinfo((True, {"sub": "u1", "name": "jane doe", "preferred_username": "jdoe"}))
        self.use_source(FakeSource(make_token(sub="u1"), id_claims={"sub": "u2", "name": "john doe", "preferred_username": "john"}))
        self.assertEqual(Client.get_user_name_from_token(), ("Jane Doe", None, "jdoe"))
        get_userinfo.assert_called_once()

    def test_token_type_in_cache_key(self):
        first, second = make_token(), make_token()
        source = FakeSource(first, second)
        self.use_source(source)
        client = Client._HttpClient()
        client.get_oidc_token()
        os.environ[token_sources.TOKEN_TYPE_ENV] = "id"
        client.get_oidc_token()
        self.assertEqual(client.oidc_token, second)
        self.assertEqual(source.calls, [False, False])

    def test_user_name_missing(self):
        self.use_userinfo((False, "code=401"))
        self.use_source(FakeSource(make_token(groups=["atlas"])))
        with mock.patch.object(Client.PLogger, "getPandaLogger") as logger:
            self.assertEqual(Client.get_user_name_from_token(), (None, None, None))
        messages = [c[0][0] for c in logger.return_value.error.call_args_list]
        self.assertIn("failed to get userinfo: code=401", messages)
        self.assertIn("Neither the token nor userinfo has the name claim", messages[-1])


class TestCanConnect(unittest.TestCase):
    def setUp(self):
        # short base directory, since socket paths are limited to about 100 characters
        tmp_dir = tempfile.TemporaryDirectory(dir="/tmp" if os.path.isdir("/tmp") else None)
        self.addCleanup(tmp_dir.cleanup)
        self.path = os.path.join(tmp_dir.name, "agent.sock")

    def test_listening(self):
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
            server.bind(self.path)
            server.listen(1)
            self.assertTrue(token_sources._can_connect(self.path))

    def test_left_by_dead_agent(self):
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
            server.bind(self.path)
        self.assertTrue(os.path.exists(self.path))
        self.assertFalse(token_sources._can_connect(self.path))

    def test_missing(self):
        self.assertFalse(token_sources._can_connect(self.path))


class TestNormalizeClaims(unittest.TestCase):
    def test_groups_kept(self):
        claims = {"groups": ["atlas"], "wlcg.groups": ["/other"]}
        self.assertEqual(token_sources.normalize_claims(claims), claims)

    def test_groups_from_wlcg(self):
        claims = {"wlcg.groups": ["/atlas/production"]}
        self.assertEqual(token_sources.normalize_claims(claims)["groups"], ["atlas/production"])
        # the input is left as it was
        self.assertNotIn("groups", claims)

    def test_no_groups(self):
        self.assertEqual(token_sources.normalize_claims({"sub": "x"}), {"sub": "x"})


if __name__ == "__main__":
    unittest.main()
