"""Durable, signed Agent HQ outcomes. SQLite writes are serialized per lease."""
from __future__ import annotations

import hashlib
import hmac
import json
from pathlib import Path
import re
import subprocess
import time
from typing import Any

from .deploy import NativeProductionDeployer, NativeDeployError

SOURCE = "dev_environment_lease_manager"


def policy(env):
    return (env.get("metadata") or {}).get("release_events")


def secret(settings):
    value = Path(settings["key_file"]).expanduser().read_bytes().strip()
    if len(value) < 32:
        raise ValueError("invalid signing key")
    return value


def signature(key, direction, stamp, raw):
    return hmac.new(key, f"{direction}.{stamp}.".encode() + raw, hashlib.sha256).hexdigest()


def signed_callback(settings, raw):
    stamp = str(int(time.time()))
    return {"Content-Type": "application/json", "X-HQ-Time": stamp,
            "X-HQ-Signature": signature(secret(settings), "in", stamp, raw)}


def verify(settings, stamp, raw, sig):
    return bool(re.fullmatch(r"[0-9]{10}", stamp) and abs(time.time()-int(stamp)) < 300
                and hmac.compare_digest(signature(secret(settings), "out", stamp, raw), sig))


def head(repo):
    return subprocess.check_output(["git", "-C", str(Path(repo).expanduser()), "rev-parse", "HEAD"],
                                   text=True, timeout=5).strip()


def check(condition, msg):
    if not condition:
        raise ValueError(msg)


def record(manager, env, data):
    cfg = policy(env)
    check(cfg and data["version"] == 1, "unknown event version")
    for field in ("tenant_id", "project_id", "workflow_id"):
        check(data[field] == cfg[field], "wrong scope")
    check(data["task_type"] in cfg["types"], "wrong task type")
    ev = data["evidence"]
    outcome = data["outcome"]
    task, seq = str(data["task_id"]), int(data["event_id"])
    check(seq > 0 and task.isdigit(), "invalid identity")
    db = manager.conn
    db.execute("BEGIN IMMEDIATE")
    try:
        previous = db.execute("SELECT max(seq) FROM release_events WHERE task_id=?", (task,)).fetchone()[0]
        if previous and seq <= previous:
            db.rollback()
            return "duplicate"
        lease_id = ev.get("lease_id")
        lease = manager._lease(lease_id) if lease_id else None
        if outcome == "task.cancelled" and not lease:
            active = manager._active_lease(env["id"])
            if active and active["task_id"] == task:
                lease = active
                lease_id = lease["id"]
        check(lease and lease["task_id"] == task and lease["environment_id"] == env["id"], "lease mismatch")
        commit = manager._attested_commit(lease)
        if outcome in ("qa_pass", "approved_for_merge"):
            check(ev.get("environment_id") == env["id"] and re.fullmatch("[a-f0-9]{40}", commit or "")
                  and commit == ev.get("review_commit") == ev.get("qa_verified_commit") == ev.get("commit_sha"),
                  "revision mismatch")
            check(data.get("instance_id") and data.get("agent_id") == cfg["qa_agent" if outcome=="qa_pass" else "approver"],
                  "unauthorized reviewer")
        reason = None
        if outcome == "qa_pass":
            check(data["previous_status"]=="review" and data["current_status"]=="awaiting_release_approval", "wrong QA stage")
            check(lease["status"]=="deployed_for_qa" and head(env["repo_path"])==commit, "dev changed")
            base = head(env["metadata"]["production_repo_path"])
            db.execute("""UPDATE release_candidates SET state='invalidated' WHERE task_id=?
                AND state IN ('awaiting_approval','approved')""", (task,))
            db.execute("""INSERT INTO release_candidates(lease_id,task_id,environment_id,sha,baseline,qa_event,state)
                          VALUES(?,?,?,?,?,?,'awaiting_approval')""", (lease_id,task,env["id"],commit,base,seq))
            reason = "qa_passed"
        elif outcome == "approved_for_merge":
            check(data["previous_status"]=="awaiting_release_approval" and data["current_status"]=="ready_to_merge",
                  "wrong approval stage")
            updated = db.execute("""UPDATE release_candidates SET state='approved',approval_event=?
                      WHERE lease_id=? AND sha=? AND state='awaiting_approval' AND qa_event<?""", (seq,lease_id,commit,seq))
            check(updated.rowcount==1, "no matching QA candidate")
        elif outcome in ("qa_fail","changes_requested","task.cancelled","approval_blocked"):
            if outcome=="approval_blocked":
                db.execute("""UPDATE release_candidates SET state='awaiting_approval',approval_event=NULL
                              WHERE lease_id=? AND state='approved'""",(lease_id,))
            else:
                db.execute("""UPDATE release_candidates SET state='invalidated' WHERE lease_id=?
                              AND state IN ('awaiting_approval','approved')""",(lease_id,))
                if lease["status"]=="deployed_for_qa":
                    reason = "qa_failed" if outcome=="qa_fail" else "cancelled"
        else:
            raise ValueError("unexpected outcome")
        if reason:
            result = manager.release(lease_id,"agent-hq",reason,sweep_queue_after_release=False)
            check(result["ok"], "lease release failed")
        db.execute("INSERT INTO release_events(seq,task_id,lease_id,payload,wake) VALUES(?,?,?,?,?)",
                   (seq,task,lease_id,json.dumps(data,sort_keys=True),int(bool(reason))))
        db.commit()
        return "processed"
    except Exception:
        db.rollback()
        raise


def deploy(manager,env,lease,task,actor,commit,services,health,dry_run,timeout,db_policy):
    db = manager.conn
    lease_id = lease["id"]
    candidate = db.execute("SELECT * FROM release_candidates WHERE lease_id=?", (lease_id,)).fetchone()
    if not candidate or candidate["state"]=="awaiting_approval":
        return {"ok":False, "error":"release_event_pending", "retryable":True,
                "next_action":"Wait for signed QA and approval events. Retry with this lease ID, never reacquire dev."}
    if (candidate["task_id"]!=str(task) or candidate["sha"]!=commit or candidate["environment_id"]!=env["id"]
            or not candidate["approval_event"] or lease["release_reason"]!="qa_passed" or candidate["state"]!="approved"):
        return {"ok":False,"error":"release_candidate_not_eligible","state":candidate["state"]}
    if not dry_run and not db.execute("""UPDATE release_candidates SET state='deploying'
                WHERE lease_id=? AND state='approved' AND approval_event=?""",(lease_id,candidate["approval_event"])).rowcount:
        return {"ok":False,"error":"release_candidate_changed"}
    try:
        result = NativeProductionDeployer().deploy(env, services=services, health_check=True,
                 expected_commit=commit,timeout_seconds=timeout,database_policy=db_policy,dry_run=dry_run,
                 lock_metadata={"actor":actor,"task_id":task,"lease_id":lease_id,"approved_baseline":candidate["baseline"]})
        if not dry_run:
            check(result["deployed_commit"]==commit,"production revision mismatch")
            db.execute("UPDATE release_candidates SET state='deployed',result=? WHERE lease_id=?",(json.dumps(result),lease_id))
        return {"ok":True,"dry_run":dry_run,"production_deploy":result,"production_evidence":{
            "task_id":task,"lease_id":lease_id,"environment_id":env["id"],"deployed_commit":result.get("deployed_commit"),
            "expected_commit":commit,"approval_event":candidate["approval_event"],"health":result.get("health")}}
    except Exception as exc:
        if not dry_run:
            db.execute("UPDATE release_candidates SET state='failed',result=? WHERE lease_id=?",(str(exc)[:300],lease_id))
        return {"ok":False,"error":str(exc)[:300],"requires_review":True}
