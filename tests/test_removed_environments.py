from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from dev_env_lease_manager.config import load_config
from dev_env_lease_manager.manager import LeaseManager


class RemovedEnvironmentTests(unittest.TestCase):
    def test_removed_environment_cannot_be_selected_but_history_is_retained(self):
        with tempfile.TemporaryDirectory() as directory:
            config_path = Path(directory) / "environments.json"
            environments = [
                {"id": "crm-dev", "tags": ["crm", "dev"]},
                {"id": "obsolete-crm-dev", "tags": ["crm", "dev", "poc"]},
            ]
            config = {"data_path": str(Path(directory) / "state.sqlite3"), "environments": environments}
            config_path.write_text(json.dumps(config))
            manager = LeaseManager(load_config(str(config_path)))
            lease = manager.acquire("obsolete-crm-dev", "1830", "test")["lease"]
            manager.force_release("test", "retired", lease_id=lease["id"], sweep_queue_after_release=False)
            manager.close()

            config["environments"] = environments[:1]
            config_path.write_text(json.dumps(config))
            manager = LeaseManager(load_config(str(config_path)))
            try:
                self.assertEqual([row["environment"]["id"] for row in manager.status()["environments"]], ["crm-dev"])
                self.assertEqual(manager.status("obsolete-crm-dev")["environments"], [])
                self.assertEqual(manager.acquire("obsolete-crm-dev", "1830", "test")["error"], "environment_not_found")
                manager.acquire("crm-dev", "1828", "test")
                self.assertIsNone(manager._available_environment_for_request("crm-dev"))
                self.assertEqual(manager.conn.execute("SELECT COUNT(*) FROM environments").fetchone()[0], 2)
                self.assertEqual(manager.conn.execute("SELECT status FROM leases WHERE id = ?", (lease["id"],)).fetchone()[0], "force_released")
                self.assertEqual(len(manager.events(lease["id"])["events"]), 2)
            finally:
                manager.close()


if __name__ == "__main__":
    unittest.main()
