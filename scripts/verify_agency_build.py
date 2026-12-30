"""Verify that the port belongs to the just-started PM2 process and Next build."""
import json
import re
import subprocess
import urllib.request
from pathlib import Path


def verify_build(repo, name, port):
    build = (Path(repo) / ".next/BUILD_ID").read_text().strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]+", build):
        raise SystemExit("invalid Next build identifier")
    pid = subprocess.check_output(["pm2","pid",name], text=True, timeout=15).strip()
    owners = set(subprocess.check_output(["/usr/sbin/lsof","-nP","-t","-iTCP:"+str(port),
                                           "-sTCP:LISTEN"],text=True,timeout=15).split())
    if not pid.isdigit() or owners != {pid}:
        raise SystemExit(f"unexpected listener on {port}, expected PM2 PID {pid}, found {owners}")
    manifest = f"_next/static/{build}/_buildManifest.js"
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/{manifest}",timeout=5) as response:
        data = response.read(2000000)
    if data != (Path(repo)/".next/static"/build/"_buildManifest.js").read_bytes():
        raise SystemExit("running Next build manifest mismatch")
