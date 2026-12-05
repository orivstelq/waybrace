#!/usr/bin/env python3
"""Deterministic OpenAI-protocol mock for the Waybrace local quickstart."""

import argparse
import hmac
import json
import os
import re
from http.server import BaseHTTPRequestHandler, HTTPServer


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def reply(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        if self.path != "/v1/chat/completions":
            self.reply(404, {"error": "unknown mock endpoint"})
            return
        presented = self.headers.get("Authorization", "").encode()
        if not hmac.compare_digest(presented, self.server.authorization):
            self.reply(401, {"error": "invalid mock credential"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 1024 * 1024:
                raise ValueError
            request = json.loads(self.rfile.read(length))
            if not isinstance(request, dict) or request.get("model") != "mock-text":
                raise ValueError
        except (ValueError, OSError):
            self.reply(400, {"error": "invalid mock request"})
            return

        if request.get("stream") is True:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Connection", "close")
            self.end_headers()
            for delta, finish in [
                ({"role": "assistant", "content": "mock "}, None),
                ({"content": "reply"}, None),
                ({}, "stop"),
            ]:
                event = {"choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
                self.wfile.write(f"data: {json.dumps(event)}\n\n".encode())
            self.wfile.write(b"data: [DONE]\n\n")
            return

        self.reply(200, {
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "mock reply"},
                "finish_reason": "stop",
            }]
        })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=18081)
    args = parser.parse_args()
    token = os.environ.get("WAYBRACE_MOCK_TOKEN", "")
    if not re.fullmatch(r"wb_mock_[0-9a-fA-F]{64}", token):
        parser.exit(1, "Set WAYBRACE_MOCK_TOKEN to a local mock credential.\n")
    with HTTPServer(("127.0.0.1", args.port), Handler) as server:
        server.authorization = f"Bearer {token}".encode()
        print(f"Mock listening on 127.0.0.1:{server.server_port}.", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
