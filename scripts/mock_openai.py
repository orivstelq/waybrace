#!/usr/bin/env python3
"""Loopback fixtures for the three Waybrace provider protocols."""

import argparse
import hmac
import json
import os
import re
from http.server import BaseHTTPRequestHandler, HTTPServer


OPENAI_PATH = "/v1/chat/completions"
ANTHROPIC_PATH = "/v1/messages"
OLLAMA_PATH = "/api/chat"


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

    def frames(self, content_type, records):
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Connection", "close")
        self.end_headers()
        for record in records:
            self.wfile.write(record.encode())
            self.wfile.flush()

    def authorized(self):
        if self.path == OPENAI_PATH:
            token = self.headers.get("Authorization", "").encode()
            return hmac.compare_digest(token, self.server.authorization)
        if self.path == ANTHROPIC_PATH:
            token = self.headers.get("x-api-key", "").encode()
            return (
                self.server.anthropic_token is not None
                and self.headers.get("anthropic-version") == "2023-06-01"
                and "Authorization" not in self.headers
                and hmac.compare_digest(token, self.server.anthropic_token)
            )
        return "Authorization" not in self.headers and "x-api-key" not in self.headers

    def do_POST(self):
        if self.path not in {OPENAI_PATH, ANTHROPIC_PATH, OLLAMA_PATH}:
            self.reply(404, {"error": "unknown mock endpoint"})
            return
        if not self.authorized():
            self.reply(401, {"error": "invalid mock credential"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 1024 * 1024:
                raise ValueError
            request = json.loads(self.rfile.read(length))
            if not isinstance(request, dict):
                raise ValueError
        except (ValueError, OSError):
            self.reply(400, {"error": "invalid mock request"})
            return

        streaming = request.get("stream") is True
        model = request.get("model")
        if self.path == OPENAI_PATH and model in {"mock-text", "mock-unavailable"}:
            if model == "mock-unavailable":
                self.reply(503, {"error": "configured mock failure"})
            else:
                self.openai(streaming)
        elif self.path == ANTHROPIC_PATH and model == "mock-claude":
            self.anthropic(streaming)
        elif self.path == OLLAMA_PATH and model == "mock-ollama":
            self.ollama(streaming)
        else:
            self.reply(400, {"error": "invalid mock model"})

    def openai(self, streaming):
        usage = {
            "prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8,
            "prompt_tokens_details": {"cached_tokens": 2},
        }
        if streaming:
            events = (
                {"choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
                for delta, finish in [
                    ({"role": "assistant", "content": "mock reply"}, None),
                    ({}, "stop"),
                ]
            )
            self.frames("text/event-stream", [*(f"data: {json.dumps(e)}\n\n" for e in events),
                         f"data: {json.dumps({'choices': [], 'usage': usage})}\n\n", "data: [DONE]\n\n"])
        else:
            self.reply(200, {
                "usage": usage,
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "mock reply"},
                    "finish_reason": "stop",
                }]
            })

    def anthropic(self, streaming):
        text = {"type": "text", "text": "mock Anthropic reply"}
        usage = {"input_tokens": 2, "cache_read_input_tokens": 3, "cache_creation_input_tokens": 0, "output_tokens": 7}
        if streaming:
            events = [
                {"type": "message_start", "message": {
                    "role": "assistant", "content": [], "usage": usage | {"output_tokens": 1},
                }},
                {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
                {"type": "content_block_delta", "index": 0, "delta": text | {"type": "text_delta"}},
                {"type": "content_block_stop", "index": 0},
                {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 7}},
                {"type": "message_stop"},
            ]
            self.frames("text/event-stream", (f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events))
        else:
            self.reply(200, {"role": "assistant", "content": [text], "stop_reason": "end_turn", "usage": usage})

    def ollama(self, streaming):
        message = {"role": "assistant", "content": "mock Ollama reply"}
        terminal = {"done": True, "done_reason": "stop", "prompt_eval_count": 4, "eval_count": 5}
        if streaming:
            self.frames("application/x-ndjson", (f"{json.dumps(e)}\n" for e in [
                {"message": message, "done": False}, terminal,
            ]))
        else:
            self.reply(200, terminal | {"message": message})


class MockServer(HTTPServer):
    def handle_error(self, _request, _client_address):
        # A fixture peer may close early on purpose. Never print its inputs.
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=18081)
    args = parser.parse_args()
    token = os.environ.get("WAYBRACE_MOCK_TOKEN", "")
    anthropic = os.environ.get("WAYBRACE_ANTHROPIC_MOCK_TOKEN")
    if not re.fullmatch(r"wb_mock_[0-9a-fA-F]{64}", token):
        parser.exit(1, "Set WAYBRACE_MOCK_TOKEN to a local OpenAI mock credential.\n")
    if anthropic is not None and not re.fullmatch(r"wb_anthropic_[0-9a-fA-F]{64}", anthropic):
        parser.exit(1, "Set WAYBRACE_ANTHROPIC_MOCK_TOKEN to a local Anthropic mock credential.\n")
    with MockServer(("127.0.0.1", args.port), Handler) as server:
        server.authorization = f"Bearer {token}".encode()
        server.anthropic_token = anthropic.encode() if anthropic is not None else None
        print(f"Mock listening on 127.0.0.1:{server.server_port}.", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
