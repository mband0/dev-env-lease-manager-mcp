"""Local Agent HQ receiver. Acknowledge only after the lease transaction commits."""
import argparse
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
import threading
import time

from .config import load_config
from .manager import LeaseManager
from .releases import policy, record, verify


def drain(config):
    manager = LeaseManager(config)
    while True:
        try:
            row = manager.conn.execute("""SELECT e.seq,l.environment_id FROM release_events e JOIN leases l
                      ON l.id=e.lease_id WHERE e.wake=1 ORDER BY e.seq LIMIT 1""").fetchone()
            if row:
                manager._wake_deploy_queue(row["environment_id"])
                manager.conn.execute("UPDATE release_events SET wake=0 WHERE seq=?", (row["seq"],))
        except Exception as exc:
            print("queue wake failed",type(exc).__name__,flush=True)
        time.sleep(2)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config",required=True)
    parser.add_argument("--environment",required=True)
    parser.add_argument("--port",type=int,default=3652)
    args=parser.parse_args()
    config=load_config(args.config)
    manager=LeaseManager(config)
    env=manager._environment(args.environment)
    cfg=policy(env)
    if not cfg:
        raise SystemExit("release_events policy required")

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_error(404) if self.path!="/health" else self.finish_request(200)

        def finish_request(self,code):
            self.send_response(code)
            self.end_headers()

        def do_POST(self):
            self.connection.settimeout(5)
            if self.path!="/events":
                return self.finish_request(404)
            try:
                size=int(self.headers.get("Content-Length","0"))
                if not 0<size<=65536:
                    return self.finish_request(413)
                raw=self.rfile.read(size)
                if not verify(cfg,self.headers.get("X-HQ-Time",""),raw,self.headers.get("X-HQ-Signature","")):
                    return self.finish_request(401)
                result=record(manager,env,json.loads(raw))
                print("event",json.loads(raw)["event_id"],result,flush=True)
            except (KeyError,ValueError,TypeError) as exc:
                print("rejected",str(exc)[:120],flush=True)
                return self.finish_request(409)
            except Exception as exc:
                print("processing failed",type(exc).__name__,flush=True)
                return self.finish_request(503)
            self.finish_request(204)

    server=HTTPServer(("127.0.0.1",args.port),Handler)
    threading.Thread(target=drain,args=(config,),daemon=True).start()
    server.serve_forever()


if __name__=="__main__":
    main()
