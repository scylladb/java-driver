#!/usr/bin/env python3
"""Prepare version-only release PRs and bind publication to a merged, validated one.

Repository-specific version handling lives in release_project.py.
"""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

import release_project as project

WORKFLOW = ".github/workflows/release-pr.yml"
GATE = "Release PR validation"
PREFIX = "release/"


class ReleaseError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise ReleaseError(message)


def run(args, data=None, env=None):
    result = subprocess.run(args, input=data, capture_output=True, env=env, timeout=180)
    if result.returncode:
        detail = result.stderr.decode(errors="replace").strip()
        raise ReleaseError(f"{' '.join(args[:4])} failed: {detail}")
    return result.stdout


def git_bytes(*args, data=None, env=None):
    return run(["git", "-c", "core.hooksPath=/dev/null", *args], data, env)


def git(*args, **kwargs):
    return git_bytes(*args, **kwargs).decode().strip()


def api(endpoint):
    return json.loads(run(["gh", "api", f"repos/{project.REPOSITORY}/{endpoint}"]))


def sha(value):
    require(isinstance(value, str) and re.fullmatch(r"[0-9a-f]{40}", value),
            "Expected a full lowercase commit SHA.")
    return value


def output(**values):
    for name, value in values.items():
        line = f"{name}={str(value).lower() if isinstance(value, bool) else value}\n"
        sys.stdout.write(line)
        if os.environ.get("GITHUB_OUTPUT"):
            with open(os.environ["GITHUB_OUTPUT"], "a") as stream:
                stream.write(line)


class Source:
    """Read regular files of one commit without checking it out."""

    def __init__(self, ref):
        self.ref = ref

    def paths(self):
        rows = git_bytes("ls-tree", "-rz", self.ref).split(b"\0")
        return [row.split(b"\t", 1)[1].decode() for row in rows
                if row.startswith((b"100644 blob ", b"100755 blob "))]

    def read(self, path):
        row = git("ls-tree", self.ref, "--", path)
        require(row.startswith(("100644 blob ", "100755 blob ")), f"{path} must be a regular file.")
        return git_bytes("cat-file", "blob", row.split()[2])


def release_edits(ref, version):
    """Return the only file contents a release of version may change at ref."""
    require(re.fullmatch(project.VERSION, version), "Unsupported release version.")
    source = Source(ref)
    try:
        edits = project.release_edits(source, version)
    except project.VersionError as error:
        raise ReleaseError(str(error)) from None
    return {path: data for path, data in edits.items() if source.read(path) != data}


def release_tree(ref, version):
    edits = release_edits(ref, version)
    require(edits, "The release does not change any version metadata.")
    with tempfile.TemporaryDirectory(prefix="release-index-") as temp:
        env = {**os.environ, "GIT_INDEX_FILE": str(Path(temp) / "index")}
        git("read-tree", ref, env=env)
        for path, data in edits.items():
            mode = git("ls-tree", ref, "--", path).split()[0]
            blob = git("hash-object", "-w", "--stdin", data=data)
            git("update-index", "--cacheinfo", f"{mode},{blob},{path}", env=env)
        return git("write-tree", env=env)


def tree(ref):
    return git("rev-parse", "--verify", ref + "^{tree}")


def parent(ref):
    parents = git("show", "-s", "--format=%P", ref).split()
    require(len(parents) == 1, "A release must be exactly one non-merge commit.")
    return parents[0]


def require_unused(version):
    refs = ["refs/tags/" + tag for tag in project.tags(version)]
    require(not git("ls-remote", "origin", *refs), f"Version {version} is already tagged.")


def write_edits(edits):
    root = Path(git("rev-parse", "--show-toplevel"))
    for path, data in edits.items():
        (root / path).write_bytes(data)
        print("Updated " + path)


def clean_head():
    require(not git("status", "--porcelain", "--untracked-files=no"), "Start from a clean checkout.")
    git("fetch", "--no-tags", "origin", "refs/heads/" + project.BRANCH)
    head = git("rev-parse", "HEAD")
    require(git("rev-parse", "FETCH_HEAD") == head, f"Start from current {project.BRANCH}.")
    return head


def prepare(version):
    head = clean_head()
    edits = release_edits(head, version)
    require(edits, "The release does not change any version metadata.")
    require_unused(version)
    write_edits(edits)


def prepare_next(version):
    head = clean_head()
    try:
        write_edits(project.development_edits(Source(head), version))
    except project.VersionError as error:
        raise ReleaseError(str(error)) from None


def event():
    require(os.environ.get("GITHUB_REPOSITORY") == project.REPOSITORY,
            "Releases run only in the upstream repository.")
    return json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())


def check_source(pr):
    require(pr["base"]["ref"] == project.BRANCH and pr["commits"] == 1
            and (pr["head"]["repo"] or {}).get("full_name") == project.REPOSITORY,
            f"Use a single-commit release PR from an upstream branch against {project.BRANCH}.")
    require(pr["head"]["ref"].startswith(PREFIX), f"Use a {PREFIX}VERSION branch.")
    return pr["head"]["ref"][len(PREFIX):], sha(pr["head"]["sha"])


def validate_pr():
    """Check an open PR. Run from the trusted base revision."""
    payload = event()
    pr = payload["pull_request"]
    version, head = check_source(pr)
    base = sha(pr["base"]["sha"])
    git("fetch", "--no-tags", "origin", head)
    require(parent(head) == base, f"Update the release branch: it must start from current {project.BRANCH}.")
    require(tree(head) == release_tree(base, version),
            "A release PR may contain only the generated version changes; run the prepare command again.")
    require_unused(version)
    output(version=version, target=head)


def validation_run(pr, run_id=None):
    head = pr["head"]["sha"]
    if run_id is None:
        runs = api(f"actions/runs?event=pull_request&head_sha={head}&per_page=100")
        require(runs["total_count"] <= 100, "Validation run list is truncated.")
        ids = [item["id"] for item in runs["workflow_runs"] if item["path"].split("@")[0] == WORKFLOW]
        require(ids, "Release PR validation has not run on this head.")
        run_id = max(ids)
    result = api(f"actions/runs/{run_id}")
    require(result["path"].split("@")[0] == WORKFLOW
            and result["event"] == "pull_request"
            and result["status"] == "completed"
            and result["conclusion"] == "success"
            and result["head_sha"] == head
            and result["head_branch"] == pr["head"]["ref"]
            and result["repository"]["full_name"] == project.REPOSITORY
            and result["head_repository"]["full_name"] == project.REPOSITORY,
            "Publication requires successful Release PR validation on the exact PR head.")
    jobs = api(f"actions/runs/{run_id}/attempts/{result['run_attempt']}/jobs?per_page=100")
    require(jobs["total_count"] <= 100, "Validation job list is truncated.")
    gates = [job for job in jobs["jobs"] if job["name"] == GATE]
    require(len(gates) == 1 and gates[0]["conclusion"] == "success" and gates[0]["head_sha"] == head,
            "The release validation gate did not pass on the exact PR head.")
    return result


def inspect(number, run_id=None):
    pr = api(f"pulls/{number}")
    require(pr["merged"] and pr["state"] == "closed", "Publication requires a merged release PR.")
    version, head = check_source(pr)
    landed = sha(pr["merge_commit_sha"])
    remote = "refs/remotes/origin/" + project.BRANCH
    git("fetch", "--no-tags", "origin", f"+refs/heads/{project.BRANCH}:{remote}")
    git("fetch", "--no-tags", "origin", head)
    history = git("rev-list", "--first-parent", remote).splitlines()
    require(landed in history, f"The release must be on the first-parent history of {project.BRANCH}.")
    base = parent(landed)
    require(parent(head) in history, f"The release branch must start from {project.BRANCH}.")
    expected = release_tree(base, version)
    require(tree(landed) == expected == tree(head),
            "The merged source differs from the validated release PR.")
    result = validation_run(pr, run_id)
    return {"schema": 1, "repository": project.REPOSITORY, "pr": number, "head": head,
            "base": base, "landed": landed, "tree": expected, "version": version,
            "run": result["id"], "attempt": result["run_attempt"]}


def requested_pr():
    """Return the release PR selected by dispatch, or merged by this push, if any."""
    require(os.environ.get("GITHUB_REF") == "refs/heads/" + project.BRANCH,
            f"Publish only from {project.BRANCH}.")
    payload = event()
    name = os.environ["GITHUB_EVENT_NAME"]
    if name == "workflow_dispatch":
        value = os.environ.get("RELEASE_PR", "")
        require(re.fullmatch(r"[1-9][0-9]*", value), "A positive release PR number is required.")
        return int(value)
    require(name == "push", "Unsupported publication event.")
    commit = sha(payload["after"])
    version = project.release_version(Source(commit))
    if version is None or version == project.release_version(Source(commit + "^1")):
        return None
    # GitHub can link a merge commit to its PR with a delay. Never skip a release silently.
    for delay in (0, 10, 20, 30):
        time.sleep(delay)
        numbers = [pr["number"] for pr in api(f"commits/{commit}/pulls?per_page=100")
                   if pr["merged_at"] and pr["merge_commit_sha"] == commit
                   and pr["base"]["ref"] == project.BRANCH
                   and pr["head"]["ref"] == PREFIX + version]
        if len(numbers) == 1:
            return numbers[0]
    raise ReleaseError(f"Version {version} landed without a merged {PREFIX}{version} PR; nothing was published.")


def handoff(path):
    number = requested_pr()
    if number is None:
        output(release=False)
        return
    info = inspect(number)
    path.mkdir(parents=True)
    (path / "release.json").write_text(json.dumps(info, sort_keys=True) + "\n")
    output(release=True, version=info["version"], base=info["base"], tree=info["tree"])


def publish_input(path):
    original = json.loads((path / "release.json").read_text())
    number = requested_pr()
    require(number == original["pr"], "The release PR changed since verification.")
    info = inspect(number, original["run"])
    require(info == original, "The validation attempt or merged source changed; start a new publication run.")
    output(version=info["version"], base=info["base"], tree=info["tree"])


def verify_tags(version, base, expected):
    """Require the prepared local tags to hold exactly the merged release source."""
    for tag in project.tags(version):
        commit = git("rev-parse", "--verify", f"refs/tags/{tag}^{{commit}}")
        require(parent(commit) == sha(base) and tree(commit) == sha(expected),
                f"Prepared tag {tag} differs from the merged release PR.")


def previous_tag(version):
    """Return the highest earlier stable release tag, or None, to start release notes from."""
    # Release commits are reachable only through their tags, so ancestry cannot find it.
    prefix = project.tags("0.0.0")[0].removesuffix("0.0.0")

    def key(value):
        return tuple(int(part) for part in re.match(r"[0-9.]+", value)[0].rstrip(".").split("."))

    earlier = [tag for tag in git("tag", "--list", prefix + "*").splitlines()
               if re.fullmatch(r"[0-9]+(?:[.][0-9]+)+", tag[len(prefix):])
               and re.fullmatch(project.VERSION, tag[len(prefix):])
               and key(tag[len(prefix):]) < key(version)]
    return max(earlier, key=lambda tag: key(tag[len(prefix):]), default=None)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("prepare", "prepare-next"):
        commands.add_parser(name).add_argument("--version", required=True)
    commands.add_parser("validate-pr")
    for name in ("handoff", "publish-input"):
        commands.add_parser(name).add_argument("path", type=Path)
    commands.add_parser("previous-tag").add_argument("version")
    verify = commands.add_parser("verify-tags")
    for name in ("version", "base", "tree"):
        verify.add_argument(name)
    args = parser.parse_args()
    try:
        if args.command == "prepare":
            prepare(args.version)
        elif args.command == "prepare-next":
            prepare_next(args.version)
        elif args.command == "validate-pr":
            validate_pr()
        elif args.command == "handoff":
            handoff(args.path)
        elif args.command == "publish-input":
            publish_input(args.path)
        elif args.command == "previous-tag":
            print(previous_tag(args.version) or "")
        else:
            verify_tags(args.version, args.base, args.tree)
    except (ReleaseError, subprocess.TimeoutExpired) as error:
        print("::error::" + str(error).replace("\n", " "), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
