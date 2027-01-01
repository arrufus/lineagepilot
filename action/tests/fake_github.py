"""A stand-in for the part of GitHub's REST API the action calls: a pull request's comments.

The tests start it in a thread. CI starts it as a program, before it runs the action:

    python fake_github.py --port-file PORT --log CALLS.jsonl

It serves 127.0.0.1 on a free port, which it writes to PORT, and writes each call it gets to
CALLS.jsonl as a line of JSON: method, path and body. It stops when it is killed.
"""

from __future__ import annotations

import argparse
import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

LIST = re.compile(r"^/repos/([^/]+/[^/]+)/issues/(\d+)/comments$")
ONE = re.compile(r"^/repos/([^/]+/[^/]+)/issues/comments/(\d+)$")


class FakeGitHub(ThreadingHTTPServer):
    """Comments by pull request. `author` leaves the new ones; `refuse` answers every call that
    writes with that HTTP status; `page_size` caps a page, as GitHub's per_page does."""

    def __init__(self, author: str = "github-actions[bot]", log: Path | None = None) -> None:
        super().__init__(("127.0.0.1", 0), Handler)
        self.author = author
        self.log = log
        self.refuse: int | None = None
        self.page_size = 100
        self.comments: dict[int, list[dict]] = {}
        self.calls: list[dict] = []
        self.next_id = 1000
        self.lock = threading.Lock()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server_address[1]}"

    def add(self, number: int, body: str, author: str) -> dict:
        with self.lock:
            self.next_id += 1
            comment = {
                "id": self.next_id,
                "body": body,
                "user": {"login": author},
                "html_url": f"https://github.com/o/r/pull/{number}#issuecomment-{self.next_id}",
            }
            self.comments.setdefault(number, []).append(comment)
            return comment

    def record(self, call: dict) -> None:
        with self.lock:
            self.calls.append(call)
            if self.log is not None:
                with self.log.open("a", encoding="utf-8") as out:
                    out.write(json.dumps(call) + "\n")


class Handler(BaseHTTPRequestHandler):
    server: FakeGitHub

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002 (the base's name)
        pass

    def send(self, status: int, body: object, headers: dict[str, str] | None = None) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(data)

    def body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(length) or b"{}")

    def do_GET(self) -> None:  # noqa: N802 (the base's name)
        url = urlsplit(self.path)
        self.server.record(
            {"method": "GET", "path": self.path, "auth": self.headers["Authorization"]}
        )
        match = LIST.match(url.path)
        if not match:
            return self.send(404, {"message": "Not Found"})
        query = parse_qs(url.query)
        size = min(int(query.get("per_page", ["30"])[0]), self.server.page_size)
        page = int(query.get("page", ["1"])[0])
        comments = self.server.comments.get(int(match[2]), [])
        headers = {}
        if page * size < len(comments):
            headers["Link"] = (
                f'<{self.server.url}{url.path}?per_page={size}&page={page + 1}>; rel="next", '
                f'<{self.server.url}{url.path}?per_page={size}&page=1>; rel="first"'
            )
        self.send(200, comments[(page - 1) * size : page * size], headers)

    def do_POST(self) -> None:  # noqa: N802
        body = self.body()
        self.server.record({"method": "POST", "path": self.path, "body": body.get("body")})
        match = LIST.match(urlsplit(self.path).path)
        if self.server.refuse:
            return self.send(self.server.refuse, {"message": "Resource not accessible"})
        if not match:
            return self.send(404, {"message": "Not Found"})
        self.send(201, self.server.add(int(match[2]), body["body"], self.server.author))

    def do_PATCH(self) -> None:  # noqa: N802
        body = self.body()
        self.server.record({"method": "PATCH", "path": self.path, "body": body.get("body")})
        match = ONE.match(urlsplit(self.path).path)
        if self.server.refuse:
            return self.send(self.server.refuse, {"message": "Resource not accessible"})
        found = [
            c
            for comments in self.server.comments.values()
            for c in comments
            if match and c["id"] == int(match[2])
        ]
        if not found:
            return self.send(404, {"message": "Not Found"})
        found[0]["body"] = body["body"]
        self.send(200, found[0])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--port-file", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--author", default="github-actions[bot]")
    args = parser.parse_args()
    server = FakeGitHub(args.author, args.log)
    args.port_file.write_text(str(server.server_address[1]), encoding="utf-8")
    server.serve_forever()


if __name__ == "__main__":
    main()
