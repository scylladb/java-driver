"""Driver release policy and workflow tests, without production credentials."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import guard
import release_pr
import target

ROOT = Path(__file__).resolve().parents[2]


class TargetTests(unittest.TestCase):
    def git(self, directory, *args):
        return subprocess.check_output([
            'git', '-c', 'commit.gpgsign=false', '-c', 'tag.gpgSign=false',
            '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
            '-C', str(directory), *args,
        ], text=True, stderr=subprocess.PIPE).strip()

    @contextmanager
    def fixture(self, major):
        previous = Path.cwd()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / 'source'
            source.mkdir()
            self.git(source, 'init', '-q', '--initial-branch=scylla-' + major + '.x')
            commits = []
            for value in (major + '.1.2.3-SNAPSHOT', major + '.1.2.3', major + '.1.2.4-SNAPSHOT'):
                (source / 'pom.xml').write_text(
                    '<project xmlns="http://maven.apache.org/POM/4.0.0">'
                    '<version>' + value + '</version></project>')
                self.git(source, 'add', '.')
                self.git(source, 'commit', '-qm', 'Version ' + value)
                commits.append(self.git(source, 'rev-parse', 'HEAD'))
                if value == major + '.1.2.3':
                    self.git(source, 'tag', value)
            self.git(root, 'clone', '-q', str(source), str(root / 'checkout'))
            os.chdir(root / 'checkout')
            try:
                yield root, source, commits
            finally:
                os.chdir(previous)

    def test_both_branch_versions_overrides_and_historical_matching(self):
        for major in ('3', '4'):
            with self.subTest(major=major), self.fixture(major) as (_, _, commits):
                branch = f'scylla-{major}.x'
                ref = 'refs/heads/' + branch
                self.assertEqual(target.resolve(major, branch, '', commits[-1], ref),
                                 (commits[-1], major + '.1.2.4'))
                self.assertEqual(target.resolve(major, branch, major + '.9.8.7', commits[-1], ref),
                                 (commits[-1], major + '.9.8.7'))
                self.assertEqual(target.resolve(major, major + '.1.2.3', '', commits[-1], ref),
                                 (commits[0], major + '.1.2.3'))
                for invalid in ('feature', 'scylla-5.x', 'v' + major + '.1.2.3', '--help',
                                major + '.1.2', '../other'):
                    with self.subTest(invalid=invalid), self.assertRaises(target.Invalid):
                        target.resolve(major, invalid, '', commits[-1], ref)
                for invalid in ('2.1.2.3', '3.1.2' if major == '3' else '4.1.2',
                                major + '.1.2.3-SNAPSHOT', major + '.1.2.3\n'):
                    with self.assertRaises(target.Invalid):
                        target.resolve(major, branch, invalid, commits[-1], ref)
                with self.assertRaises(target.Invalid):
                    target.resolve(major, branch, '', commits[-1], 'refs/heads/feature')
                with self.assertRaises(target.Invalid):
                    target.resolve(major, major + '.1.2.3', major + '.9.8.7', commits[-1], ref)
                self.git(Path.cwd(), 'tag', major + '.1.2.5', commits[-1])
                with self.assertRaises(target.Invalid):
                    target.resolve(major, major + '.1.2.5', '', commits[-1], ref)

    def test_branch_moving_during_approval_is_rejected_for_both_lines(self):
        for major in ('3', '4'):
            with self.subTest(major=major), self.fixture(major) as (_, source, commits):
                target.checkout(major, f'scylla-{major}.x', commits[-1])
                self.assertEqual(target.git('rev-parse', 'HEAD'), commits[-1])
                self.git(source, 'commit', '--allow-empty', '-qm', 'Advance')
                with self.assertRaisesRegex(target.Invalid, 'advanced'):
                    target.checkout(major, f'scylla-{major}.x', commits[-1])

    def test_historical_checkout_uses_validated_sha_even_when_tag_moves(self):
        for major in ('3', '4'):
            with self.subTest(major=major), self.fixture(major) as (_, source, commits):
                self.git(source, 'tag', '-f', major + '.1.2.3', commits[-1])
                target.checkout(major, major + '.1.2.3', commits[0])
                self.assertEqual(target.git('rev-parse', 'HEAD'), commits[0])
                self.assertEqual(target.git('tag', '--list', major + '.1.2.3'), '')

    def test_release_pr_uses_its_parent_after_the_branch_advances(self):
        for major in ('3', '4'):
            with self.subTest(major=major), self.fixture(major) as (_, source, commits):
                self.git(source, 'commit', '--allow-empty', '-qm', 'Advance')
                target.checkout(major, target.RELEASE_PR, commits[-1])
                self.assertEqual(target.git('rev-parse', 'HEAD'), commits[-1])
                self.assertEqual(target.git('branch', '--show-current'), f'scylla-{major}.x')
                self.git(source, 'checkout', '-q', '--orphan', 'unrelated')
                self.git(source, 'commit', '--allow-empty', '-qm', 'Unrelated')
                with self.assertRaisesRegex(target.Invalid, 'not on the release branch'):
                    target.checkout(major, target.RELEASE_PR, self.git(source, 'rev-parse', 'HEAD'))
                # The dispatch input of the dry run cannot select this target.
                with self.assertRaises(target.Invalid):
                    target.resolve(major, target.RELEASE_PR, '', commits[-1], f'refs/heads/scylla-{major}.x')

    def test_release_pushes_only_the_signed_tag(self):
        workflow = (ROOT / '.github/workflows/release.yml').read_text()
        pushes = [script for script in guard.workflow_commands(workflow) if 'git push' in script]
        self.assertEqual(len(pushes), 1)
        with self.fixture('4') as (root, source, commits):
            bare = root / 'remote.git'
            self.git(root, 'clone', '-q', '--bare', str(source), str(bare))
            self.git(Path.cwd(), 'remote', 'set-url', 'origin', str(bare))
            self.git(Path.cwd(), 'commit', '--allow-empty', '-qm', 'Release')
            self.git(Path.cwd(), 'tag', '-a', '4.1.2.4', '-m', 'Release')
            prepared = target.git('rev-parse', 'HEAD')
            self.git(Path.cwd(), 'commit', '--allow-empty', '-qm', 'Development')
            gh = root / 'gh'
            gh.write_text('#!/bin/sh\n[ "$*" = "auth setup-git" ]\n')
            gh.chmod(0o700)
            result = subprocess.run(['bash', '-eo', 'pipefail', '-c', pushes[0]], capture_output=True, env={
                **os.environ, 'PATH': str(root) + os.pathsep + os.environ['PATH'], 'RELEASE_VERSION': '4.1.2.4'})
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(self.git(bare, 'rev-parse', '4.1.2.4^{}'), prepared)
            self.assertEqual(self.git(bare, 'rev-parse', 'refs/heads/scylla-4.x'), commits[-1])

    def test_placeholder_or_empty_central_credentials_fail_before_preparation(self):
        for name in ('SONATYPE_TOKEN_USERNAME', 'SONATYPE_TOKEN_PASSWORD'):
            for value in ('', 'REPLACE_ME', '  REPLACE_ME  ', ' \n'):
                with self.subTest(name=name, value=value), patch.dict(os.environ, {
                        'SONATYPE_TOKEN_USERNAME': 'synthetic-user',
                        'SONATYPE_TOKEN_PASSWORD': 'synthetic-password', name: value}, clear=True):
                    with self.assertRaisesRegex(target.Invalid, name):
                        target.preflight()

    def test_blocker_scope_and_pagination_for_both_lines(self):
        for major in ('3', '4'):
            other = '4' if major == '3' else '3'
            for lines, blocks in (([], True), ([major], True), ([other], False),
                                  ([major, other], True)):
                issue = {'html_url': 'https://example.invalid/issue',
                         'labels': [{'name': f'area/Driver_-_java-driver-{line}.x'} for line in lines]}
                payload = json.dumps([[], [issue]])
                with patch.dict(os.environ, {'GITHUB_REPOSITORY': 'test/repo'}), \
                        patch.object(subprocess, 'check_output', return_value=payload) as query:
                    if blocks:
                        with self.assertRaises(target.Invalid):
                            target.blockers(major)
                    else:
                        target.blockers(major)
                    self.assertIn('--paginate', query.call_args.args[0])

    def test_blocker_message_keeps_links_bare(self):
        urls = ['https://example.invalid/issues/1', 'https://example.invalid/issues/2']
        payload = json.dumps([[{'html_url': url, 'labels': []} for url in urls]])
        with patch.object(subprocess, 'check_output', return_value=payload):
            with self.assertRaises(target.Invalid) as raised:
                target.blockers('4')
        self.assertEqual(str(raised.exception).splitlines()[1:], urls)

    def test_readme_stamps_effective_version(self):
        previous = Path.cwd()
        with tempfile.TemporaryDirectory() as directory:
            os.chdir(directory)
            try:
                Path('README.md').write_text('Use 3.11.5.20 and 3.11.5.20, with Java 8.\n')
                with patch.dict(os.environ, {'RELEASE_VERSION': '3.11.6.1'}), patch.object(target, 'git'):
                    target.stamp_readme()
                self.assertEqual(Path('README.md').read_text(),
                                 'Use 3.11.6.1 and 3.11.6.1, with Java 8.\n')
            finally:
                os.chdir(previous)

    def test_merged_pr_is_verified_before_approval_and_has_no_shared_cache(self):
        workflow = (ROOT / '.github/workflows/release.yml').read_text()
        handoff, publish = workflow.split('\n  release:\n', 1)
        publish, docs = publish.split('\n  publish-docs:\n', 1)
        self.assertNotIn('pull_request_target', workflow)
        self.assertIn('release_pr.py handoff', handoff)
        self.assertNotIn('secrets.', handoff)
        self.assertNotIn('environment:', handoff)
        self.assertNotIn(': write', handoff)
        # A workflow-level group would let an ordinary push displace a waiting release.
        self.assertNotIn('concurrency:', handoff)
        self.assertIn("    needs: handoff\n    if: needs.handoff.outputs.release == 'true'\n", publish)
        self.assertIn('    environment: release\n', publish)
        self.assertNotIn('cache:', publish)
        self.assertIn('ref: ${{ github.sha }}', publish)
        self.assertIn('persist-credentials: false', publish)
        self.assertIn('RELEASE_TARGET_COMMIT: ${{ steps.landed.outputs.base }}', publish)
        self.assertIn('RELEASE_TARGET_TAG: ' + target.RELEASE_PR + '\n', handoff)
        self.assertEqual(publish.count("RELEASE_SKIP_TESTS: 'true'"), 2)
        for earlier, later in (
                ('release_pr.py publish-input', 'secrets.'),
                ('Preserve release guard', 'target.py" checkout'),
                ('Check release credential safety', 'secrets.'),
                ('Check Central credentials', '- name: Prepare release'),
                ('verify-prepared', 'verify-tags'),
                ('git bundle create', 'verify-tags'),
                ('Recheck for open release blockers', '- name: Perform release'),
                ('verify-tags', '- name: Perform release'),
                ('- name: Perform release', 'Push signed release tag')):
            self.assertLess(publish.index(earlier), publish.index(later), (earlier, later))
        self.assertNotIn('gpg-private-key:', publish)
        self.assertNotIn('signing.py" configure', publish)
        self.assertNotIn('refs/heads/', publish)
        self.assertIn('uses: ./.github/workflows/docs-pages.yml', docs)

    def test_release_pr_validation_covers_every_check_without_release_credentials(self):
        workflow = (ROOT / '.github/workflows/release-pr.yml').read_text()
        self.assertEqual(release_pr.WORKFLOW, '.github/workflows/release-pr.yml')
        self.assertIn('    name: ' + release_pr.GATE + '\n', workflow)
        self.assertIn('needs: [candidate, checks, full-internal-ci, pre-release-integration]', workflow)
        self.assertEqual(set(re.findall(r'secrets\.(\w+)', workflow)), {'CODECOV_TOKEN'})
        self.assertNotIn(': write', workflow)
        self.assertNotIn('environment:', workflow)
        self.assertIn('ref: ${{ github.event.pull_request.base.sha }}', workflow)
        self.assertIn('target.py blockers', workflow)
        self.assertIn('python3 -m unittest discover', workflow)
        self.assertIn('driver_ref: ${{ needs.candidate.outputs.target }}', workflow)
        self.assertIn('driver_version: ${{ needs.candidate.outputs.version }}', workflow)

    def test_dry_run_validates_before_approval(self):
        workflow = (ROOT / '.github/workflows/release-dry-run.yml').read_text()
        validate, stage = workflow.split('\n  release:\n', 1)
        self.assertNotIn('secrets.', validate)
        self.assertNotIn('environment:', validate)
        self.assertIn('python3 -m unittest discover', validate)
        self.assertIn('    needs: validate\n', stage)
        self.assertIn('    environment: release\n', stage)
        self.assertLess(stage.index('check-branch'), stage.index('Perform release dry-run'))


if __name__ == '__main__':
    unittest.main()
