"""Focused synthetic cache setup and firewall checks. Starts no services."""

from pathlib import Path
import os
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import demo_cache as cache


class CacheTests(unittest.TestCase):
    def setUp(self):
        private = tempfile.TemporaryDirectory()
        self.addCleanup(private.cleanup)
        previous = os.umask(0o077)
        self.addCleanup(os.umask, previous)
        self.path = Path(private.name) / "cache"

    def test_local_bundle_and_no_overwrite(self):
        cache.create(self.path)
        self.assertEqual(len(cache.parameters(self.path)), 6)
        with self.assertRaises(FileExistsError):
            cache.create(self.path)
        (self.path / "server.pem").chmod(0o644)
        with self.assertRaisesRegex(ValueError, "owner-only"):
            cache.parameters(self.path)

    def test_expired_key_and_trust_pair_is_rejected(self):
        keytool = cache.keytool

        def backdate(action, path, password, *args):
            if action == "-genkeypair":
                args += ("-startdate", "-40d")
            return keytool(action, path, password, *args)

        with patch.object(cache, "keytool", side_effect=backdate):
            cache.create(self.path)
        with self.assertRaisesRegex(ValueError, "openssl verify failed"):
            cache.parameters(self.path)

    def test_loaded_guard_requires_chain_and_ipv6_drop(self):
        table = "blr_nifi_cache_guard"
        entries = [{"chain": {"family": "inet", "table": table, "name": "input", "type": "filter",
                              "hook": "input", "prio": -10, "policy": "accept"}}]
        for left, destination in (({"meta": {"key": "iifname"}}, "lo"),
                                  ({"payload": {"protocol": "ip", "field": "daddr"}}, "127.0.0.1"),
                                  ({"payload": {"protocol": "ip6", "field": "daddr"}}, "::1")):
            entries.append({"rule": {"family": "inet", "table": table, "chain": "input", "expr": [
                {"match": {"op": "!=", "left": left, "right": destination}},
                {"match": {"op": "==", "left": {"payload": {"protocol": "tcp", "field": "dport"}}, "right": 14559}},
                {"counter": {"packets": 42, "bytes": 1024}}, {"drop": None}]}})
        cache.verify_rules({"nftables": entries})
        with self.assertRaisesRegex(ValueError, "Loaded cache firewall rules", msg="IPv6 protection is mandatory"):
            cache.verify_rules({"nftables": entries[:-1]})


if __name__ == "__main__":
    unittest.main()
