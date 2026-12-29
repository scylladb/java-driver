#!/usr/bin/env python3
"""Publish an immutable GitHub Release for the exact prepared and pushed signed tag."""

import json
import os
import subprocess
import sys

import signing
import target


class Invalid(ValueError):
    pass


def gh(*arguments, missing_ok=False):
    result = subprocess.run(
        ['gh', *arguments], capture_output=True, text=True, timeout=60,
    )
    output = result.stdout
    if missing_ok:
        # gh api --include supplies the HTTP status independently of error JSON
        # or stderr diagnostics. Denied access and network errors are not absence.
        headers, separator, output = output.partition('\n\n')
        status = headers.splitlines()[0].split() if headers else []
        if not separator or len(status) < 2 or not status[0].startswith('HTTP/'):
            raise Invalid('GitHub release request failed; response withheld.')
        if result.returncode and status[1] == '404':
            return None
        if status[1] != '200':
            raise Invalid('GitHub release request failed; response withheld.')
    if result.returncode:
        raise Invalid('GitHub release request failed; response withheld.')
    return output


def release(repository, version):
    value = gh('api', '--hostname', 'github.com', '--include',
               f'repos/{repository}/releases/tags/{version}', missing_ok=True)
    return json.loads(value) if value is not None else None


def verify_remote_tag(version):
    ref = 'refs/tags/' + version
    expected = target.git('rev-parse', ref)
    if target.git('ls-remote', '--exit-code', 'origin', ref) != expected + '\t' + ref:
        raise Invalid('Remote release tag differs from the verified signed tag.')


def verify_immutable(value, version):
    if (not isinstance(value, dict) or value.get('tag_name') != version
            or value.get('draft') is not False or value.get('immutable') is not True):
        raise Invalid('GitHub Release must be published and immutable; inspect it before recovery.')


def previous_tag(version, source):
    """Return the newest earlier release on source's line, for the start of the notes."""
    # Release commits are reachable only through their tags, so git describe misses them.
    # Their parents are on the branch.
    major = version.split('.')[0]
    for tag in target.git('tag', '--list', '--sort=-version:refname', f'{major}.*.*.*').splitlines():
        if tag != version and target.is_ancestor(tag + '^', source):
            return tag
    raise Invalid('No previous release was found for the release notes.')


def publish():
    major = os.environ['RELEASE_MAJOR']
    if (major not in ('3', '4') or os.environ.get('RELEASE_DRY_RUN') != 'false'
            or os.environ.get('RELEASE_TARGET_TAG') != target.RELEASE_PR):
        raise Invalid('GitHub Releases require a real release from a merged release PR.')
    repository = os.environ['GITHUB_REPOSITORY']
    if repository != 'scylladb/java-driver':
        raise Invalid('Unexpected driver release repository.')
    version = target.version(major, os.environ['RELEASE_VERSION'])
    # This uses only the public certificate and the original preparation baseline.
    # release:perform has deleted release.properties, so check the validated version's tag.
    signing.verify_release(version)
    verify_remote_tag(version)
    existing = release(repository, version)
    if existing is None:
        # Like earlier releases: notes generated since this line's previous release, titled
        # by the tag. Four parts skip upstream tags; gh rejects --notes-from-tag with --repo.
        since = previous_tag(version, version + '^')
        gh('release', 'create', version, '--repo', 'github.com/' + repository,
           '--verify-tag', '--generate-notes', '--notes-start-tag', since,
           '--latest' if major == '4' else '--latest=false')
        existing = release(repository, version)
    # Accept a matching immutable release on recovery without editing it. Refuse
    # drafts and mutable releases rather than silently changing published state.
    verify_immutable(existing, version)
    verify_remote_tag(version)
    print(f'Verified immutable GitHub Release and signed tag: {version}')


def main():
    try:
        if sys.argv[1:2] == ['previous-tag']:
            print(previous_tag(*sys.argv[2:]))
        else:
            publish()
        return 0
    except Invalid as error:
        print(str(error), file=sys.stderr)
    except Exception:
        print('GitHub release publication failed; values withheld.', file=sys.stderr)
    return 1


if __name__ == '__main__':
    sys.exit(main())
