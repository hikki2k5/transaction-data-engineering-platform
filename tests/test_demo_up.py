"""Focused checks for the non-destructive UI demo preparation command."""
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import manage


class DemoUpTests(unittest.TestCase):
    def setUp(self):
        self.compose = patch.object(manage, "compose", return_value="ok").start()
        self.run = patch.object(manage, "run", return_value="").start()
        self.quiet = patch("builtins.print").start()
        self.addCleanup(patch.stopall)
        self.container = {
            "Config": {"Labels": {"com.docker.compose.project": "transaction-de"},
                       "Env": ["TRANSACTION_EVENTS_TOPIC=transaction_events", "DATA_LAKE_ROOT=/data-lake/default"]},
            "HostConfig": {"PortBindings": {"4040/tcp": [{"HostIp": "127.0.0.1", "HostPort": "4040"}]}},
            "State": {"Running": True},
        }

    def existing(self):
        self.run.side_effect = ["de-live-stream", json.dumps([self.container]), "de-live-stream"]

    def test_new_demo_publishes_local_ui_without_reset(self):
        manage.demo_up()
        self.assertEqual(self.compose.call_args.args,
                         ("run", "-d", "--no-deps", "--name", "de-live-stream", "-p", "127.0.0.1:4040:4040", "stream"))
        self.assertIn("--if-not-exists", self.compose.call_args_list[1].args)
        self.assertNotIn("reset", str(self.compose.call_args_list))

    def test_running_demo_is_reused(self):
        self.existing()
        manage.demo_up()
        self.assertEqual(self.compose.call_count, 2)
        self.assertEqual(self.run.call_count, 2)

    def test_stopped_demo_is_started(self):
        self.container["State"]["Running"] = False
        self.existing()
        manage.demo_up()
        self.run.assert_called_with(["docker", "start", "de-live-stream"])
        self.assertEqual(self.compose.call_count, 2)

    def test_missing_ui_binding_does_not_delete_container(self):
        self.container["HostConfig"]["PortBindings"] = {}
        self.existing()
        with self.assertRaisesRegex(RuntimeError, "lacks localhost:4040"):
            manage.demo_up()
        self.assertEqual(self.run.call_count, 2)

    def test_other_project_is_not_reused(self):
        self.container["Config"]["Labels"]["com.docker.compose.project"] = "other"
        self.existing()
        with self.assertRaisesRegex(RuntimeError, "different project"):
            manage.demo_up()

    def test_cli_dispatches_demo_without_smoke_test(self):
        with patch.object(sys, "argv", ["manage.py", "demo-up"]), patch.object(manage, "demo_up") as demo:
            manage.main()
        demo.assert_called_once_with()
