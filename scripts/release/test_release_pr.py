"""Exercise release PR checks against disposable repositories and a stubbed GitHub API."""

import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

import release_pr
import release_project as project

ROOT = Path(__file__).resolve().parents[2]


def git(*args, cwd):
    return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com",
                           "-c", "commit.gpgsign=false", *map(str, args)],
                          cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


class ReleasePRTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.temp = Path(temp.name)
        origin, self.repo = self.temp / "origin.git", self.temp / "repo"
        git("init", "--bare", "--initial-branch=" + project.BRANCH, origin, cwd=self.temp)
        git("clone", origin, self.repo, cwd=self.temp)
        # Version files come from this checkout, so the tests follow the real layout.
        with contextlib.chdir(ROOT):
            source = release_pr.Source("HEAD")
            for path in source.paths():
                if self.is_version_file(path):
                    (self.repo / path).parent.mkdir(parents=True, exist_ok=True)
                    (self.repo / path).write_bytes((ROOT / path).read_bytes())
        self.previous = Path.cwd()
        os.chdir(self.repo)
        self.addCleanup(os.chdir, self.previous)
        self.base = self.commit("base")
        self.push()
        if project.release_version(release_pr.Source("HEAD")):
            # These tests also run on a release PR, before development reopens.
            self.reopen_development()
        self.version = self.next_version()
        self.env = {"GITHUB_REPOSITORY": project.REPOSITORY,
                    "GITHUB_REF": "refs/heads/" + project.BRANCH}

    @staticmethod
    def is_version_file(path):
        return path == "pom.xml" or path.endswith("/pom.xml")

    def reopen_development(self):
        major = int(self.next_version().split(".")[0]) + 1
        current = self.next_version().split(".")
        with contextlib.redirect_stdout(io.StringIO()):
            release_pr.prepare_next(".".join([str(major), *["0"] * (len(current) - 1)]) + "-SNAPSHOT")
        self.base = self.commit("Next development version")
        self.push()

    @staticmethod
    def next_version():
        return project.current_version(release_pr.Source("HEAD")).removesuffix("-SNAPSHOT")

    def commit(self, message):
        git("add", "-A", cwd=self.repo)
        git("commit", "--allow-empty", "-m", message, cwd=self.repo)
        return git("rev-parse", "HEAD", cwd=self.repo)

    def push(self):
        git("push", "origin", "HEAD:refs/heads/" + project.BRANCH, cwd=self.repo)

    def prepare(self):
        with contextlib.redirect_stdout(io.StringIO()):
            release_pr.prepare(self.version)

    def release_head(self):
        self.prepare()
        head = self.commit("Release")
        git("push", "origin", "HEAD:refs/heads/release/" + self.version, cwd=self.repo)
        return head

    def land(self, head):
        """Squash-merge head as GitHub does: same tree, new commit."""
        landed = git("commit-tree", head + "^{tree}", "-p", self.base, "-m", "squash", cwd=self.repo)
        git("push", "origin", landed + ":refs/heads/" + project.BRANCH, cwd=self.repo)
        return landed

    def pr(self, head, landed=None, **changes):
        pr = {"number": 7, "commits": 1, "state": "closed" if landed else "open",
              "merged": bool(landed), "merged_at": "now" if landed else None,
              "merge_commit_sha": landed, "base": {"ref": project.BRANCH, "sha": self.base},
              "head": {"ref": "release/" + self.version, "sha": head,
                       "repo": {"full_name": project.REPOSITORY}}}
        return {**pr, **changes}

    def api(self, pr, **run):
        head = pr["head"]["sha"]
        workflow = {"id": 5, "path": release_pr.WORKFLOW, "event": "pull_request", "status": "completed",
                    "conclusion": "success", "head_sha": head, "head_branch": pr["head"]["ref"],
                    "run_attempt": 1, "repository": {"full_name": project.REPOSITORY},
                    "head_repository": {"full_name": project.REPOSITORY}, **run}
        job = {"name": release_pr.GATE, "conclusion": workflow["conclusion"], "head_sha": head}

        def call(endpoint):
            if endpoint.startswith("commits/"):
                return [pr]
            if endpoint.startswith("pulls/"):
                return pr
            if endpoint.startswith("actions/runs?"):
                return {"total_count": 1, "workflow_runs": [workflow]}
            if endpoint.endswith("jobs?per_page=100"):
                return {"total_count": 1, "jobs": [job]}
            return workflow
        return mock.patch.object(release_pr, "api", call)

    def call(self, function, *args, event="push", payload=None, **env):
        path = self.temp / "event.json"
        path.write_text(json.dumps(payload or {}))
        output = io.StringIO()
        with mock.patch.dict(os.environ, {**self.env, "GITHUB_EVENT_NAME": event,
                                          "GITHUB_EVENT_PATH": str(path), **env}), \
                contextlib.redirect_stdout(output):
            os.environ.pop("GITHUB_OUTPUT", None)
            function(*args)
        return dict(line.split("=", 1) for line in output.getvalue().splitlines())

    def rejects(self, message, function, *args, **kwargs):
        with self.assertRaisesRegex(release_pr.ReleaseError, message):
            self.call(function, *args, **kwargs)

    def test_generated_pr_is_accepted(self):
        head = self.release_head()
        result = self.call(release_pr.validate_pr, event="pull_request",
                           payload={"pull_request": self.pr(head)})
        self.assertEqual(result, {"version": self.version, "target": head})

    def test_other_changes_are_rejected(self):
        self.prepare()
        (self.repo / "extra").write_text("x")
        head = self.commit("Release")
        git("push", "origin", "HEAD:refs/heads/extra", cwd=self.repo)
        self.rejects("only the generated version changes", release_pr.validate_pr,
                     payload={"pull_request": self.pr(head)})

    def test_wrong_pr_identity_is_rejected(self):
        head = self.release_head()
        good = self.pr(head)
        for change in ({"commits": 2}, {"base": {"ref": "other", "sha": self.base}},
                       {"head": {**good["head"], "ref": "feature"}},
                       {"head": {**good["head"], "repo": {"full_name": "fork/repo"}}},
                       {"head": {**good["head"], "repo": None}}):
            with self.subTest(change=change):
                self.rejects("release PR|branch", release_pr.validate_pr,
                             payload={"pull_request": {**good, **change}})

    def test_stale_branch_and_used_version_are_rejected(self):
        head = self.release_head()
        stale = self.pr(head, base={"ref": project.BRANCH, "sha": "0" * 40})
        self.rejects("must start from current", release_pr.validate_pr, payload={"pull_request": stale})
        git("push", "origin", f"{self.base}:refs/tags/{project.tags(self.version)[0]}", cwd=self.repo)
        self.rejects("already tagged", release_pr.validate_pr, payload={"pull_request": self.pr(head)})

    def test_merged_release_is_handed_to_publication(self):
        head = self.release_head()
        landed = self.land(head)
        state = self.temp / "state"
        with self.api(self.pr(head, landed)):
            first = self.call(release_pr.handoff, state, payload={"after": landed})
            second = self.call(release_pr.publish_input, state, payload={"after": landed})
            manual = self.call(release_pr.handoff, self.temp / "manual", event="workflow_dispatch",
                               RELEASE_PR="7")
        self.assertEqual(first, manual)
        self.assertEqual(first, {"release": "true", **second})
        self.assertEqual((first["version"], first["base"]), (self.version, self.base))
        with self.api(self.pr(head, landed), run_attempt=2):
            self.rejects("changed", release_pr.publish_input, state, payload={"after": landed})

    def test_ordinary_push_does_not_publish(self):
        (self.repo / "extra").write_text("x")
        commit = self.commit("Ordinary change")
        self.push()
        with mock.patch.object(release_pr, "api", side_effect=AssertionError):
            result = self.call(release_pr.handoff, self.temp / "state", payload={"after": commit})
        self.assertEqual(result, {"release": "false"})

    def test_release_landing_without_pr_fails(self):
        landed = self.land(self.release_head())
        with mock.patch.object(release_pr, "api", return_value=[]), \
                mock.patch.object(release_pr.time, "sleep"):
            self.rejects("nothing was published", release_pr.handoff, self.temp / "state",
                         payload={"after": landed})

    def test_unvalidated_or_changed_release_is_rejected(self):
        head = self.release_head()
        landed = self.land(head)
        for run in ({"conclusion": "failure"}, {"event": "push"}, {"head_sha": self.base},
                    {"head_repository": {"full_name": "fork/repo"}}):
            with self.subTest(run=run), self.api(self.pr(head, landed), **run):
                self.rejects("successful Release PR validation", release_pr.handoff,
                             self.temp / "state", payload={"after": landed})
        with self.api(self.pr(head, self.base)):
            self.rejects("", release_pr.handoff, self.temp / "state", event="workflow_dispatch", RELEASE_PR="7")
        with self.api(self.pr(head)):
            self.rejects("merged release PR", release_pr.handoff, self.temp / "state",
                         event="workflow_dispatch", RELEASE_PR="7")

    def test_publication_requires_release_branch_and_pr_number(self):
        self.rejects("Publish only from", release_pr.requested_pr, GITHUB_REF="refs/heads/other")
        for value in ("", "0", "7;x"):
            self.rejects("positive release PR", release_pr.requested_pr, event="workflow_dispatch",
                         RELEASE_PR=value)

    def test_previous_tag_ignores_ancestry_and_later_releases(self):
        self.assertIsNone(release_pr.previous_tag(self.version))
        numbers = [int(part) for part in self.version.split(".")]
        newer = [numbers[0] + 1, *numbers[1:]]
        older = [[0, 9, *[0] * (len(numbers) - 2)], [0, 10, *[0] * (len(numbers) - 2)]]
        side = git("commit-tree", "HEAD^{tree}", "-m", "unrelated history", cwd=self.repo)
        for parts in (newer, *older, numbers):
            git("tag", project.tags(".".join(map(str, parts)))[0], side, cwd=self.repo)
        git("tag", project.tags("0.0.0")[0].removesuffix("0.0.0") + "nightly", side, cwd=self.repo)
        self.assertEqual(release_pr.previous_tag(self.version),
                         project.tags(".".join(map(str, older[1])))[0])

    def test_wrapped_project_tag_is_rejected(self):
        # maven-release-plugin joins this tag, so its tree would differ from the merged PR.
        pom = Path("pom.xml")
        pom.write_text(pom.read_text().replace("<project ", "<project\n    ", 1))
        self.commit("Wrapped tag")
        with self.assertRaisesRegex(release_pr.ReleaseError, "one line"):
            release_pr.release_edits("HEAD", self.version)

    def test_tags_must_hold_the_merged_source(self):
        landed = self.land(self.release_head())
        expected = release_pr.tree(landed)
        for tag in project.tags(self.version):
            git("tag", tag, landed, cwd=self.repo)
        release_pr.verify_tags(self.version, self.base, expected)
        with self.assertRaisesRegex(release_pr.ReleaseError, "differs"):
            release_pr.verify_tags(self.version, self.base, release_pr.tree(self.base))

    def test_release_and_next_development_round_trip(self):
        self.prepare()
        pom = Path("pom.xml").read_text()
        self.assertIn(f"<version>{self.version}</version>", pom)
        self.assertIn(f"<tag>{project.tags(self.version)[0]}</tag>", pom)
        released = self.commit("Release")
        self.push()
        self.assertEqual(project.release_version(release_pr.Source(released)), self.version)
        with self.assertRaisesRegex(release_pr.ReleaseError, "next -SNAPSHOT"):
            release_pr.release_edits(released, self.version)
        parts = self.version.split(".")
        following = ".".join([*parts[:-1], str(int(parts[-1]) + 1)]) + "-SNAPSHOT"
        with contextlib.redirect_stdout(io.StringIO()):
            release_pr.prepare_next(following)
        commit = self.commit("Next")
        self.assertEqual(project.current_version(release_pr.Source(commit)), following)
        self.assertIsNone(project.release_version(release_pr.Source(commit)))
        self.assertIn("<tag>HEAD</tag>", Path("pom.xml").read_text())

    def test_invalid_versions_are_rejected(self):
        for value in ("v" + self.version, self.version + "-SNAPSHOT", self.version + "\n",
                      "0" + self.version, "0.0.0", "0.0.0.0"):
            with self.subTest(value=value), self.assertRaises(release_pr.ReleaseError):
                release_pr.release_edits("HEAD", value)


if __name__ == "__main__":
    unittest.main()
