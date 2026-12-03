"""Tests for PsubUtils.check_proxy with the auth modes other than the grid proxy.

The token handling of Client is mocked, so nothing touches the network or the user's tokens.

Run with: python -m unittest pandaclient.tests.test_psub_utils
"""

import os
import unittest
from unittest import mock

# importing Client resolves the cache server's name unless this is set
os.environ.setdefault("PANDA_BEHIND_REAL_LB", "1")

from pandaclient import Client, MiscUtils, PsubUtils  # noqa: E402

USER_INFO = ("Taro Panda", ["atlas", "atlas/production", "atlas/phys-higgs", "atlas/phys-higgs/production"], "tpanda")
NO_USER_INFO = (None, None, None)


class ConvertVomsRoleToGroupTest(unittest.TestCase):
    def test_role(self):
        self.assertEqual(PsubUtils.convert_voms_role_to_group("atlas:/atlas/phys-higgs/Role=production"), "atlas/phys-higgs/production")

    def test_without_vo(self):
        self.assertEqual(PsubUtils.convert_voms_role_to_group("atlas/phys-higgs/Role=production"), "atlas/phys-higgs/production")

    def test_group_only(self):
        self.assertEqual(PsubUtils.convert_voms_role_to_group("atlas:/atlas/phys-higgs"), "atlas/phys-higgs")
        self.assertEqual(PsubUtils.convert_voms_role_to_group("atlas"), "atlas")

    def test_null_role_and_capability(self):
        self.assertEqual(PsubUtils.convert_voms_role_to_group("atlas:/atlas/phys-higgs/Role=NULL/Capability=NULL"), "atlas/phys-higgs")

    def test_vo_with_dots(self):
        self.assertEqual(PsubUtils.convert_voms_role_to_group("vo.example.org:/vo.example.org/Role=production"), "vo.example.org/production")


class StripVoRoleTest(unittest.TestCase):
    def test_without_role(self):
        self.assertEqual(PsubUtils.strip_vo_role("atlas"), "atlas")
        self.assertEqual(PsubUtils.strip_vo_role("phys-higgs"), "phys-higgs")

    def test_role(self):
        self.assertEqual(PsubUtils.strip_vo_role("sphenix:production"), "sphenix")
        self.assertEqual(PsubUtils.strip_vo_role("Rubin.production"), "Rubin")

    def test_vo_with_dots(self):
        self.assertEqual(PsubUtils.strip_vo_role("vo.example.org"), "vo.example.org")
        self.assertEqual(PsubUtils.strip_vo_role("vo.example.org:production"), "vo.example.org")


class CheckProxyTestBase(unittest.TestCase):
    auth = None

    def setUp(self):
        patcher = mock.patch.dict(os.environ, {"PANDA_AUTH": self.auth})
        patcher.start()
        self.addCleanup(patcher.stop)
        patcher = mock.patch.object(PsubUtils, "cacheVomsInfo", None)
        patcher.start()
        self.addCleanup(patcher.stop)
        # voms-proxy-init must never run
        patcher = mock.patch.object(PsubUtils, "commands_get_status_output_with_env", side_effect=AssertionError("grid command called"))
        patcher.start()
        self.addCleanup(patcher.stop)


class CheckProxyOidcTest(CheckProxyTestBase):
    auth = "oidc"

    def check_proxy(self, user_info, *args, **kwargs):
        """check_proxy with the token claims of user_info, a tuple or a list of tuples for each call, returning the result and the get_new_token mock"""
        side_effect = user_info if isinstance(user_info, list) else None
        return_value = None if side_effect else user_info
        with (
            mock.patch.object(Client, "get_user_name_from_token", side_effect=side_effect, return_value=return_value),
            mock.patch.object(Client, "get_new_token") as new_token,
        ):
            return PsubUtils.check_proxy(False, *args, **kwargs), new_token

    def assert_exit(self, user_info, *args, **kwargs):
        with self.assertRaises(SystemExit) as context:
            self.check_proxy(user_info, *args, **kwargs)
        self.assertEqual(context.exception.code, MiscUtils.EC_Config)

    def test_valid_token(self):
        result, new_token = self.check_proxy(USER_INFO, None)
        self.assertTrue(result)
        new_token.assert_not_called()

    def test_voms_role_in_groups(self):
        for voms_role in ["atlas:/atlas/phys-higgs/Role=production", "atlas:/atlas/Role=production,atlas:/atlas/phys-higgs/Role=production"]:
            result, new_token = self.check_proxy(USER_INFO, voms_role)
            self.assertTrue(result)
            new_token.assert_not_called()

    def test_voms_role_in_groups_of_other_vo(self):
        result, _ = self.check_proxy((USER_INFO[0], ["sphenix", "sphenix/production"], USER_INFO[2]), "sphenix:/sphenix/Role=production")
        self.assertTrue(result)

    def test_voms_role_not_in_groups(self):
        for voms_role in ["atlas:/atlas/phys-top/Role=production", "atlas:/atlas/phys-higgs/Role=production,atlas:/atlas/phys-top/Role=production"]:
            self.assert_exit(USER_INFO, voms_role)

    def test_voms_role_without_groups_claim(self):
        self.assert_exit((USER_INFO[0], None, USER_INFO[2]), "atlas:/atlas/phys-higgs/Role=production")

    def test_voms_role_not_in_groups_without_exit(self):
        result, _ = self.check_proxy(USER_INFO, "atlas:/atlas/phys-top/Role=production", generate_new=False)
        self.assertFalse(result)

    def test_new_token(self):
        result, new_token = self.check_proxy([NO_USER_INFO, USER_INFO], "atlas:/atlas/phys-higgs/Role=production")
        self.assertTrue(result)
        new_token.assert_called_once_with(False)

    def test_new_token_voms_role_not_in_groups(self):
        self.assert_exit([NO_USER_INFO, USER_INFO], "atlas:/atlas/phys-top/Role=production")

    def test_new_token_still_invalid(self):
        result, new_token = self.check_proxy(NO_USER_INFO, None)
        self.assertFalse(result)
        new_token.assert_called_once_with(False)

    def test_no_new_token(self):
        result, new_token = self.check_proxy(NO_USER_INFO, None, generate_new=False)
        self.assertFalse(result)
        new_token.assert_not_called()


class CheckProxyX509NoGridTest(CheckProxyTestBase):
    auth = "x509_no_grid"

    def test_voms_role_ignored(self):
        with mock.patch.dict(os.environ, {"PANDA_NICKNAME": "tpanda"}):
            self.assertTrue(PsubUtils.check_proxy(False, "atlas:/atlas/phys-higgs/Role=production"))

    def test_no_nickname(self):
        env = {key: value for key, value in os.environ.items() if key != "PANDA_NICKNAME"}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertFalse(PsubUtils.check_proxy(False, None))


class CheckOutDsNameOidcTest(unittest.TestCase):
    def setUp(self):
        env = {key: value for key, value in os.environ.items() if key not in ["PANDA_PRODUCTION_ROLE", "OIDC_AUTH_VO"]}
        env.update({"PANDA_AUTH": "oidc", "PANDA_AUTH_VO": "atlas"})
        patcher = mock.patch.dict(os.environ, env, clear=True)
        patcher.start()
        self.addCleanup(patcher.stop)

    def check_official(self, groups, out_ds, auth_vo=None):
        with (
            mock.patch.dict(os.environ, {"PANDA_AUTH_VO": auth_vo} if auth_vo else {}),
            mock.patch.object(PsubUtils, "get_proxy_info", return_value=(0, (USER_INFO[0], groups, USER_INFO[2]))),
        ):
            return PsubUtils.checkOutDsName(out_ds, True)

    def test_atlas_group(self):
        self.assertTrue(self.check_official(USER_INFO[1], "group.phys-higgs.test"))
        self.assertFalse(self.check_official(USER_INFO[1], "group.phys-top.test"))

    def test_atlas_production_ignored(self):
        self.assertFalse(self.check_official(["atlas", "atlas/production"], "group.atlas.test"))

    def test_other_vo(self):
        self.assertFalse(self.check_official(["sphenix", "sphenix/production"], "group.sphenix.test", "sphenix"))
        self.assertTrue(self.check_official(["sphenix", "sphenix/calo/production"], "group.calo.test", "sphenix"))

    def test_auth_vo_with_role(self):
        for auth_vo in ["sphenix:production", "sphenix.production"]:
            self.assertFalse(self.check_official(["sphenix", "sphenix/production"], "group.sphenix.test", auth_vo))
            self.assertTrue(self.check_official(["sphenix", "sphenix/calo/production"], "group.calo.test", auth_vo))

    def test_vo_with_dots(self):
        groups = ["vo.example.org", "vo.example.org/production", "vo.example.org/calo/production"]
        self.assertFalse(self.check_official(groups, "group.vo.example.org.test", "vo.example.org"))
        self.assertTrue(self.check_official(groups, "group.calo.test", "vo.example.org"))

    def test_without_groups_claim(self):
        self.assertFalse(self.check_official(None, "group.phys-higgs.test"))


if __name__ == "__main__":
    unittest.main()
