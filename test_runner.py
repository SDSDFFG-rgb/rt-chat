import contextlib
import io
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

from runner import ConfigError, Runner, Settings, TransferError, Transport, cursor_url, run


class Memory:
    def __init__(self):
        self.records = []
        self.writes = []
        self.fail = None

    def pull(self, after):
        values = sorted(self.records, key=lambda r: r["id"])
        return {"items": values[-50:] if after is None else [r for r in values if r["id"] > after][:50]}

    def push(self, value):
        self.writes.append(value)
        if self.fail:
            raise self.fail
        return {"ok": True}


def base(**overrides):
    return {"read_url": "http://127.0.0.1:9999/input?stream=a", "write_url": "http://127.0.0.1:9999/output",
            "own_id": "x", "items_field": "items", "origin_field": "actor", "interval": 1,
            "duration": 5, "output_static": {"class": "text"}, **overrides}


class Tests(unittest.TestCase):
    def test_validation(self):
        for changes in ({"read_url": "http://example.test/input"},
                        {"write_url": "https://example.test/out"},
                        {"read_url": "https://user:pass@example.test/"},
                        {"interval": 0}, {"handler_command": "unsafe"}, {"own_id": None}):
            with self.assertRaises(ConfigError):
                Settings(base(**changes))
        self.assertEqual(cursor_url("https://example.test/x?stream=1&after=4", "after", 8),
                         "https://example.test/x?stream=1&after=8")

    def test_start_and_order(self):
        c = Settings(base())
        m = Memory()
        m.records = [{"id": 3, "actor": "y"}, {"id": 1, "actor": "z"}]
        events = []
        r = Runner(c, m, lambda k, **v: events.append((k, v)))
        self.assertEqual(r.pull(), [])
        self.assertEqual(r.cursor, 3)
        m.records.extend([{"id": 6, "actor": "y"}, {"id": 4, "actor": "x"},
                          {"id": 5, "actor": "z"}, {"id": 6, "actor": "y"}])
        self.assertEqual([v["id"] for v in r.pull()], [5, 6])
        self.assertEqual(r.pull(), [])
        self.assertEqual([v["id"] for v in r.history], [1, 3, 4, 5, 6])

    def test_send_once(self):
        cfg = Settings(base(start_cursor=0))
        m = Memory()
        ticks = [10]
        r = Runner(cfg, m, lambda *a, **k: None, now=lambda: ticks[0])
        r.send("First")
        self.assertEqual(m.writes, [{"class": "text", "payload": "First"}])
        with self.assertRaises(ConfigError):
            r.send("Too soon")
        ticks[0] += 3
        m.fail = TransferError(504)
        with self.assertRaises(TransferError):
            r.send("Once only")
        self.assertEqual(len(m.writes), 2)
        ticks[0] += 3
        m.fail = TransferError(403)
        with self.assertRaises(TransferError):
            r.send("Denied")
        self.assertTrue(r.blocked)

    def test_handler_without_credentials(self):
        with patch.dict(os.environ, {"PRIVATE_TEST": "a"}, clear=False):
            code = ("import os,sys,json;"
                    "d=json.load(sys.stdin);"
                    "assert 'PRIVATE_TEST' not in os.environ;"
                    "print(json.dumps({'out': str(d['records'][0]['id'])}))")
            c = Settings(base(header_env={"X-Test": "PRIVATE_TEST"}, start_cursor=0,
                              handler_command=[sys.executable, "-c", code]))
            m = Memory();m.records = [{"id": 9, "actor": "z"}]
            r = Runner(c, m, lambda *a, **k: None)
            r.handle(r.pull(), 10)
            self.assertEqual(m.writes, [{"class": "text", "payload": "9"}])

    def test_local_transport(self):
        script = ("import sys,json;"
                  "v=json.load(sys.stdin);"
                  "print(json.dumps({'items':[{'id':1,'actor':'b'}]} if v['op']=='pull' else {'ok':True}))")
        c = Settings({"transport_command": [sys.executable, "-c", script], "own_id": "a", "start_cursor": 0})
        t = Transport(c)
        self.assertEqual(t.pull(0)["items"][0]["id"], 1)
        self.assertEqual(t.push({"payload": "sample"}), {"ok": True})

    def test_http_roundtrip_and_redirect_rejection(self):
        observed = []
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def do_GET(self):
                observed.append(("GET", self.path, self.headers.get("X-Unit")))
                if self.path.startswith("/redirect"):
                    self.send_response(302)
                    self.send_header("Location", "/secret")
                    self.end_headers()
                    return
                data = json.dumps({"items": [{"id": 2, "actor": "b"}]}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(data)
            def do_POST(self):
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                observed.append(("POST", data, self.headers.get("X-Unit")))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"ok":true}')
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = threading.Thread(target=server.serve_forever, daemon=True);worker.start()
        origin = f"http://127.0.0.1:{server.server_port}"
        try:
            with patch.dict(os.environ, {"RT_UNIT_TEST": "token"}):
                cfg = Settings(base(read_url=origin+"/input?stream=one", write_url=origin+"/output",
                                    start_cursor=0, header_env={"X-Unit":"RT_UNIT_TEST"}))
                r = Runner(cfg, Transport(cfg), lambda *a, **k: None)
                self.assertEqual(r.pull()[0]["id"], 2)
                r.send("test")
                self.assertEqual(observed[0], ("GET", "/input?stream=one&after=0", "token"))
                self.assertEqual(observed[1], ("POST", {"class":"text","payload":"test"}, "token"))
                with self.assertRaises(TransferError) as err:
                    Transport(Settings(base(read_url=origin+"/redirect", write_url=origin+"/output"))).pull(None)
                self.assertEqual(err.exception.code,302)
                self.assertFalse(any(x[1] == "/secret" for x in observed))
        finally:
            server.shutdown();server.server_close();worker.join()

    def test_cli_with_local_adapter(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)/"sample.local.json"
            script = "import sys,json; v=json.load(sys.stdin); print(json.dumps({'items':[{'id':4,'actor':'b','payload':'v'}]}))"
            p.write_text(json.dumps({"own_id":"a","start_cursor":0,
                                     "transport_command":[sys.executable,"-c",script]}))
            import subprocess
            proc = subprocess.run([sys.executable,"runner.py","--config",str(p),"--once","--no-input"],
                                  capture_output=True,text=True,timeout=10)
            self.assertEqual(proc.returncode,0)
            record = json.loads(proc.stdout.strip())
            self.assertEqual(record["type"],"records")
            self.assertEqual(record["records"][0]["id"],4)

    def test_three_running_processes(self):
        import queue
        import subprocess
        records = []
        lock = threading.Lock()
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def do_GET(self):
                import urllib.parse
                params = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                after = int(params.get("after", [0])[0])
                with lock:
                    data = json.dumps({"items":[x for x in records if x["id"]>after]}).encode()
                self.send_response(200);self.end_headers();self.wfile.write(data)
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                with lock:
                    records.append({"id":len(records)+1,"actor":self.headers.get("X-Unit"),"payload":body["payload"]})
                self.send_response(200);self.end_headers();self.wfile.write(b'{}')
        srv=ThreadingHTTPServer(("127.0.0.1",0),Handler)
        serving=threading.Thread(target=srv.serve_forever,daemon=True);serving.start()
        origin=f"http://127.0.0.1:{srv.server_port}"
        procs=[]
        try:
            with tempfile.TemporaryDirectory() as tmp:
                def wait_record(q, kind, timeout=5):
                    deadline=time.monotonic()+timeout
                    while time.monotonic()<deadline:
                        event=q.get(timeout=max(0.1,deadline-time.monotonic()))
                        if event["type"]==kind:return event
                    raise AssertionError("expected event not received")
                for member in ("a","b","c"):
                    config=Path(tmp)/(member+".local.json")
                    config.write_text(json.dumps(base(read_url=origin+"/x", write_url=origin+"/x",
                                                  own_id=member, header_env={"X-Unit":"IDENTITY"},duration=12)))
                    proc=subprocess.Popen([sys.executable,"runner.py","--config",str(config)],text=True,encoding="utf-8",
                                          stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,
                                          env={**os.environ,"IDENTITY":member})
                    q=queue.Queue()
                    def collect(p, events):
                        for line in p.stdout:
                            events.put(json.loads(line))
                    threading.Thread(target=collect,args=(proc,q),daemon=True).start()
                    procs.append((proc,q));wait_record(q,"ready")
                first,second,third=procs
                first[0].stdin.write(json.dumps({"out":"hello"})+"\n");first[0].stdin.flush()
                wait_record(first[1],"sent")
                received=[wait_record(p[1],"records") for p in (second,third)]
                self.assertTrue(all(x["records"][0]["payload"]=="hello" for x in received))
                second[0].stdin.write(json.dumps({"out":"response"})+"\n");second[0].stdin.flush()
                wait_record(second[1],"sent")
                for proc,q in (first,third):
                    event=wait_record(q,"records")
                    self.assertEqual(event["records"][0]["payload"],"response")
                self.assertEqual(len(records),2)
                for proc,q in procs:
                    proc.stdin.write(json.dumps({"stop":True})+"\n");proc.stdin.flush()
                for proc,q in procs:
                    self.assertEqual(proc.wait(timeout=5),0)
        finally:
            for proc,q in procs:
                if proc.poll() is None:proc.terminate();proc.wait(timeout=5)
                for f in (proc.stdin,proc.stdout,proc.stderr):
                    if f:f.close()
            srv.shutdown();srv.server_close();serving.join()

    def test_shutdown(self):
        c=Settings(base())
        stop=threading.Event();stop.set()
        with contextlib.redirect_stdout(io.StringIO()) as out:
            self.assertEqual(run(c,Memory(),interactive=False,stop=stop),0)
        self.assertEqual(json.loads(out.getvalue())["type"],"stopped")


if __name__ == "__main__":
    unittest.main()
