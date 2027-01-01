"""CI's check of its runs of the action on shop.py's pull request, with the wheel this commit
builds: what they asked the stand-in API for, and the review they wrote.

    python check_run.py CALLS.jsonl CHECKOUT MARKDOWN URL...

URL is each run's comment-url output, in order. On a pull request the first run leaves the
comment and each later one edits it. On any other event no run calls the API. Either way, the
review is the golden one.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))

from shop import git, golden_prefix  # noqa: E402

from lineagepilot_action import MARKER  # noqa: E402


def main() -> int:
    calls_file, checkout, markdown_file, *urls = sys.argv[1:]
    calls_path = Path(calls_file)
    lines = calls_path.read_text(encoding="utf-8").splitlines() if calls_path.exists() else []
    calls = [json.loads(line) for line in lines]
    markdown = Path(markdown_file).read_text(encoding="utf-8")
    base = git(Path(checkout), "merge-base", "HEAD", "origin/main")
    problems = []
    if markdown.rstrip("\n") != golden_prefix(base).rstrip("\n"):
        problems.append("the review is not the golden one")
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8"))
    if "pull_request" in event:
        number = event["pull_request"]["number"]
        expected = ["GET", "POST"] + ["GET", "PATCH"] * (len(urls) - 1)
        if [c["method"] for c in calls] != expected:
            problems.append(f"the calls were {[c['method'] for c in calls]}, not {expected}")
        elif not calls[1]["path"].endswith(f"/issues/{number}/comments"):
            problems.append(f"the comment went to {calls[1]['path']}")
        if any(c.get("body") not in (None, f"{MARKER}\n{markdown}") for c in calls):
            problems.append("a comment is not the review")
        if not urls[0] or len(set(urls)) != 1:
            problems.append(f"the comment's URLs are {urls}")
    elif calls or any(urls):
        problems.append(f"with no pull request, the action called the API: {calls}")
    for problem in problems:
        print(f"::error title=The action's runs::{problem}")
    print(f"{len(urls)} runs, {len(calls)} calls; the review has {len(markdown)} characters")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
