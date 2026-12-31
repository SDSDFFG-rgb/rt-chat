#!/usr/bin/env python3
import argparse
import collections
import json
import math
import os
import queue
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

MAX_RESPONSE = 2 * 1024 * 1024


class ConfigError(Exception):
    pass


class TransferError(Exception):
    def __init__(self, code=None, retry_after=None):
        self.code = code
        self.retry_after = retry_after
        super().__init__("transfer failed")


def emit(kind, **values):
    print(json.dumps({"type": kind, **values}, ensure_ascii=False), flush=True)


def numeric_id(value):
    if isinstance(value, bool):
        raise ConfigError("invalid sequence")
    if isinstance(value, int) and 0 <= value <= 10**18:
        return value
    if isinstance(value, str) and value.isascii() and value.isdigit() and len(value) <= 18:
        return int(value)
    raise ConfigError("invalid sequence")


def number(value, lower, upper):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or not lower <= value <= upper:
        raise ConfigError("invalid numeric setting")
    return value


def string(value):
    if not isinstance(value, str) or not value:
        raise ConfigError("invalid field setting")
    return value


def command(value):
    if not isinstance(value, list) or not value or any(not isinstance(v, str) or not v for v in value):
        raise ConfigError("command must be a nonempty argv array")
    return value


def checked_url(value):
    value = string(value)
    parsed = urllib.parse.urlsplit(value)
    if parsed.username or parsed.password or parsed.fragment or not parsed.hostname:
        raise ConfigError("invalid URL")
    if parsed.scheme == "https":
        return value
    if parsed.scheme == "http" and parsed.hostname in ("localhost", "127.0.0.1", "::1"):
        return value
    raise ConfigError("HTTPS required (except local loopback)")


def cursor_url(url, field, cursor):
    if cursor is None:
        return url
    parts = urllib.parse.urlsplit(url)
    query = [(k, v) for k, v in urllib.parse.parse_qsl(parts.query, keep_blank_values=True) if k != field]
    query.append((field, str(cursor)))
    return urllib.parse.urlunsplit((*parts[:3], urllib.parse.urlencode(query), parts.fragment))


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Settings:
    def __init__(self, raw):
        if not isinstance(raw, dict):
            raise ConfigError("invalid config")
        self.items = string(raw.get("items_field", "items"))
        self.sequence = string(raw.get("sequence_field", "id"))
        self.origin = string(raw.get("origin_field", "actor"))
        self.own_id = string(raw.get("own_id"))
        self.cursor = string(raw.get("cursor_param", "after"))
        self.output = string(raw.get("output_field", "payload"))
        self.static = raw.get("output_static", {})
        if not isinstance(self.static, dict) or self.output in self.static:
            raise ConfigError("invalid static output")
        self.interval = number(raw.get("interval", 2), 1, 300)
        self.duration = number(raw.get("duration", 1200), 1, 86400)
        self.timeout = number(raw.get("timeout", 15), 1, 120)
        self.handler_timeout = number(raw.get("handler_timeout", 90), 1, 300)
        self.history_limit = int(number(raw.get("history_limit", 30), 1, 200))
        self.max_output = int(number(raw.get("max_output", 4000), 1, 16000))
        self.cooldown = number(raw.get("send_interval", 2), 1, 300)
        self.page_size = int(number(raw.get("page_size", 50), 1, 1000))
        self.start = raw.get("start_cursor", "latest")
        if self.start != "latest":
            self.start = numeric_id(self.start)
        self.handler = command(raw["handler_command"]) if raw.get("handler_command") else None
        self.transport = command(raw["transport_command"]) if raw.get("transport_command") else None
        self.header_env = raw.get("header_env", {})
        if not isinstance(self.header_env, dict):
            raise ConfigError("invalid header references")
        self.headers = {}
        for header, env_name in self.header_env.items():
            if not isinstance(header, str) or not header or any(c in header for c in "\r\n:"):
                raise ConfigError("invalid header name")
            value = os.environ.get(string(env_name))
            if not value or "\r" in value or "\n" in value:
                raise ConfigError("required environment variable missing or invalid")
            self.headers[header] = value
        self.read_url = self.write_url = None
        if not self.transport:
            self.read_url = checked_url(raw.get("read_url"))
            self.write_url = checked_url(raw.get("write_url"))
            # A single credential mapping is scoped to exactly one origin.
            a = urllib.parse.urlsplit(self.read_url)
            b = urllib.parse.urlsplit(self.write_url)
            if (a.scheme, a.hostname, a.port) != (b.scheme, b.hostname, b.port):
                raise ConfigError("read/write origins must match")
        elif self.header_env:
            raise ConfigError("configure credentials in the trusted transport instead")

    def child_env(self):
        # The local handler need not inherit the relay's access credentials.
        return {k: v for k, v in os.environ.items() if k not in self.header_env.values()}


class Transport:
    def __init__(self, cfg):
        self.cfg = cfg
        self.opener = urllib.request.build_opener(NoRedirect())

    def _request(self, url, method, body=None):
        headers = {"Accept": "application/json", **self.cfg.headers}
        if body is not None:
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            url, method=method, headers=headers,
            data=None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        )
        try:
            with self.opener.open(req, timeout=self.cfg.timeout) as response:
                data = response.read(MAX_RESPONSE + 1)
                if len(data) > MAX_RESPONSE:
                    raise TransferError(response.status)
                return json.loads(data.decode("utf-8")) if data else {}
        except urllib.error.HTTPError as exc:
            value = exc.headers.get("Retry-After") if exc.headers else None
            delay = int(value) if value is not None and value.isdigit() else None
            code = exc.code
            exc.close()
            raise TransferError(code, delay) from None
        except (urllib.error.URLError, TimeoutError, OSError, ValueError, UnicodeError):
            raise TransferError() from None

    def _local(self, request):
        try:
            result = subprocess.run(self.cfg.transport, input=json.dumps(request, ensure_ascii=False),
                                    encoding="utf-8", stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                    timeout=self.cfg.timeout, shell=False, check=False)
            if result.returncode or len(result.stdout.encode("utf-8")) > MAX_RESPONSE:
                raise TransferError()
            data = json.loads(result.stdout)
            if isinstance(data, dict) and data.get("error_code"):
                raise TransferError(data["error_code"])
            return data
        except (OSError, subprocess.TimeoutExpired, ValueError, UnicodeError):
            raise TransferError() from None

    def pull(self, after):
        if self.cfg.transport:
            return self._local({"op": "pull", "cursor": after})
        return self._request(cursor_url(self.cfg.read_url, self.cfg.cursor, after), "GET")

    def push(self, value):
        if self.cfg.transport:
            return self._local({"op": "push", "data": value})
        return self._request(self.cfg.write_url, "POST", value)


class Runner:
    def __init__(self, cfg, transport, printer=emit, now=time.monotonic):
        self.cfg, self.transport, self.emit, self.now = cfg, transport, printer, now
        self.cursor = None if cfg.start == "latest" else cfg.start
        self.initial = cfg.start == "latest"
        self.history = collections.deque(maxlen=cfg.history_limit)
        self.last_send = -float("inf")
        self.blocked = False
        self.page_full = False

    def pull(self):
        doc = self.transport.pull(self.cursor)
        if not isinstance(doc, dict) or not isinstance(doc.get(self.cfg.items), list):
            raise ConfigError("invalid result structure")
        records = []
        for entry in doc[self.cfg.items]:
            if not isinstance(entry, dict) or not isinstance(entry.get(self.cfg.origin), str):
                raise ConfigError("invalid record structure")
            records.append((numeric_id(entry.get(self.cfg.sequence)), entry))
        records.sort(key=lambda pair: pair[0])
        self.page_full = not self.initial and len(records) >= self.cfg.page_size
        batch = []
        if self.initial:
            for seq, record in records:
                if self.cursor is None or seq > self.cursor:
                    self.history.append(record)
                    self.cursor = seq
            if self.cursor is None:
                self.cursor = 0
            self.initial = False
            self.emit("ready", cursor=self.cursor)
            return []
        for seq, record in records:
            if self.cursor is not None and seq <= self.cursor:
                continue
            self.cursor = seq
            self.history.append(record)
            if record[self.cfg.origin] != self.cfg.own_id:
                batch.append(record)
        return batch

    def send(self, value):
        if not isinstance(value, str) or not value.strip() or len(value) > self.cfg.max_output:
            raise ConfigError("invalid output")
        if self.now() - self.last_send < self.cfg.cooldown:
            raise ConfigError("output rate limit")
        data = {**self.cfg.static, self.cfg.output: value.strip()}
        self.last_send = self.now()
        # Never repeat an uncertain side-effectful send automatically.
        try:
            ack = self.transport.push(data)
        except TransferError as error:
            if error.code in (401, 403) or (isinstance(error.code, int) and 300 <= error.code < 400):
                self.blocked = True
            raise
        self.emit("sent")
        return ack

    def handle(self, batch, remaining):
        if not batch:
            return
        if not self.cfg.handler:
            self.emit("records", cursor=self.cursor, records=batch, recent=list(self.history))
            return
        try:
            expires = self.now() + remaining
            payload = {"records": batch, "recent": list(self.history), "cursor": self.cursor}
            result = subprocess.run(
                self.cfg.handler, input=json.dumps(payload, ensure_ascii=False), encoding="utf-8",
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, shell=False, check=False,
                env=self.cfg.child_env(), timeout=min(self.cfg.handler_timeout, max(1, remaining))
            )
            if result.returncode or len(result.stdout.encode("utf-8")) > MAX_RESPONSE:
                raise ConfigError("handler failed")
            output = json.loads(result.stdout)
            if output is None:
                return
            if not isinstance(output, dict) or set(output) != {"out"}:
                raise ConfigError("invalid handler output")
            if output["out"] is None or self.now() >= expires:
                return
            self.send(output["out"])
        except TransferError as error:
            self.emit("send_uncertain", status=error.code)
        except (ConfigError, OSError, subprocess.TimeoutExpired, ValueError, UnicodeError):
            self.emit("handler_error")


def read_input(inputs, stream):
    for line in stream:
        try:
            obj = json.loads(line)
        except (ValueError, UnicodeError):
            obj = None
        # Bound memory usage; back-pressure on the explicit local input.
        inputs.put(obj)


def run(cfg, transport, once=False, interactive=True, stop=None, stream=None):
    stop = stop or threading.Event()
    runner = Runner(cfg, transport)
    inbox = queue.Queue(maxsize=64)
    if interactive and not cfg.handler:
        threading.Thread(target=read_input, args=(inbox, stream or sys.stdin), daemon=True).start()
    deadline = time.monotonic() + cfg.duration
    backoff = cfg.interval
    while not stop.is_set() and time.monotonic() < deadline:
        while not inbox.empty() and not stop.is_set() and time.monotonic() < deadline:
            item = inbox.get_nowait()
            if item == {"stop": True}:
                stop.set()
                break
            if not isinstance(item, dict) or set(item) != {"out"}:
                emit("input_error")
                continue
            try:
                runner.send(item["out"])
            except ConfigError:
                emit("input_error")
            except TransferError as e:
                emit("send_uncertain", status=e.code)
                if runner.blocked:
                    stop.set()
                    return 2
        if stop.is_set() or time.monotonic() >= deadline:
            break
        try:
            batch = runner.pull()
            runner.handle(batch, deadline - time.monotonic())
            if runner.blocked:
                return 2
            backoff = min(cfg.interval, 1) if runner.page_full else cfg.interval
        except ConfigError:
            emit("protocol_error")
            return 2
        except TransferError as e:
            emit("receive_error", status=e.code)
            if e.code in (401, 403) or (isinstance(e.code, int) and 300 <= e.code < 400):
                return 2
            backoff = min(max(backoff * 2, 2), 60)
            if e.retry_after is not None:
                backoff = max(backoff, e.retry_after)
            if once:
                return 2
        if once:
            return 0
        stop.wait(max(0, min(backoff, deadline - time.monotonic())))
    emit("stopped", cursor=runner.cursor)
    return 0


def main():
    parser = argparse.ArgumentParser(add_help=True)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--no-input", action="store_true")
    parser.add_argument("--send", action="store_true")
    parser.add_argument("--duration", type=float)
    args = parser.parse_args()
    try:
        raw = json.loads(args.config.read_text(encoding="utf-8"))
        if args.duration is not None:
            raw["duration"] = args.duration
        cfg = Settings(raw)
    except (OSError, ValueError, UnicodeError, ConfigError, TypeError):
        emit("config_error")
        return 2
    transport = Transport(cfg)
    if args.send:
        try:
            payload = json.load(sys.stdin)
            if not isinstance(payload, dict) or set(payload) != {"out"}:
                raise ConfigError("invalid input")
            Runner(cfg, transport).send(payload["out"])
            return 0
        except (ValueError, ConfigError, UnicodeError):
            emit("input_error")
            return 2
        except TransferError as e:
            emit("send_uncertain", status=e.code)
            return 2
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    return run(cfg, transport, once=args.once, interactive=not args.no_input, stop=stop)


if __name__ == "__main__":
    raise SystemExit(main())
