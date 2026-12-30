import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from dev_env_lease_manager.config import LeaseManagerConfig, EnvironmentConfig
from dev_env_lease_manager.manager import LeaseManager
from dev_env_lease_manager.releases import record, verify, signature


class ReleaseTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        key = Path(temp.name, "key")
        key.write_text("k"*40)
        self.cfg = dict(tenant_id=1, project_id=99, workflow_id=115, qa_agent=43, approver=44,
                        types=["backend"], key_file=str(key))
        env = EnvironmentConfig(id="dev",label="dev",repo_path=temp.name,
                                metadata=dict(production_repo_path=temp.name,release_events=self.cfg))
        self.config = LeaseManagerConfig(str(Path(temp.name,"state")),3600,[env])
        self.m = LeaseManager(self.config)
        self.addCleanup(self.m.close)
        self.env = self.m._environment("dev")
        self.commit = "b"*40
        self.lease = self.m.acquire("dev","10849","dev",commit=self.commit)["lease"]["id"]
        for step in ("mark_deploying","mark_deployed_for_qa"):
            self.assertTrue(self.m.transition(self.lease,step,"dev")["ok"])
        self.qa = dict(version=1,tenant_id=1,project_id=99,workflow_id=115,task_type="backend",task_id=10849,
                event_id="5",outcome="qa_pass",previous_status="review",current_status="awaiting_release_approval",
                agent_id=43, instance_id=1,evidence=dict(environment_id="dev",commit_sha=self.commit,
                    lease_id=self.lease,review_commit=self.commit,qa_verified_commit=self.commit))
        self.approval = dict(self.qa,agent_id=44,event_id="6",outcome="approved_for_merge",instance_id=2,
                           previous_status="awaiting_release_approval",current_status="ready_to_merge")

    def send(self,data):
        with patch("dev_env_lease_manager.releases.head",return_value=self.commit):
            return record(self.m,self.env,data)

    def deploy(self):
        return self.m.deploy_production("dev",self.lease,"10849","rook",self.commit,dry_run=False)

    def test_two_tasks_and_replay(self):
        self.assertRaises(ValueError,self.send,self.approval)
        self.assertEqual(self.send(self.qa),"processed")
        self.assertTrue(self.deploy()["retryable"])
        b=self.m.acquire("dev","10850","dev",commit="a"*40)["lease"]["id"]
        self.assertEqual(self.send(self.qa),"duplicate")
        self.assertEqual(self.send(self.approval),"processed")
        with patch("dev_env_lease_manager.releases.NativeProductionDeployer.deploy",
                   return_value={"deployed_commit":self.commit}) as deploy:
            self.assertTrue(self.deploy()["ok"])
            self.assertFalse(self.deploy()["ok"])
            self.assertEqual(deploy.call_count,1)
        self.assertEqual(self.m._active_lease("dev")["id"],b)

    def test_invalidation(self):
        self.send(self.qa)
        self.send(self.approval)
        self.send(dict(self.approval,event_id="7",outcome="changes_requested"))
        self.assertEqual(self.send(self.approval),"duplicate")
        self.assertFalse(self.deploy()["ok"])

    def test_fail_closed(self):
        for data in [dict(self.qa,agent_id=44),dict(self.qa,workflow_id=114),
                     dict(self.qa,evidence=dict(self.qa["evidence"],review_commit="d"*40))]:
            self.assertRaises(ValueError,self.send,data)
        self.assertFalse(self.m.release(self.lease,"dev","qa_passed")["ok"])
        self.assertEqual(self.m._active_lease("dev")["id"],self.lease)
        self.send(self.qa)
        self.assertRaises(ValueError,self.send,dict(self.approval,agent_id=43))
        self.assertFalse(self.deploy()["ok"])

    def test_cancellation(self):
        self.send(dict(self.qa,outcome="task.cancelled"))
        self.assertIsNone(self.m._active_lease("dev"))
        self.assertFalse(self.deploy()["ok"])

    def test_signature(self):
        now=str(int(time.time()))
        sig=signature(b"k"*40,"out",now,b"test")
        self.assertTrue(verify(self.cfg,now,b"test",sig))
        self.assertFalse(verify(self.cfg,now,b"other",sig))
        self.assertFalse(verify(self.cfg,now,b"test",signature(b"k"*40,"in",now,b"test")))
