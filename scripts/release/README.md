# Driver releases and publisher signing

This describes `scylla-4.x`. `scylla-3.x` still releases by direct dispatch; see its own copy.
Signing and publication on both lines follow the
[Alternator release process](https://github.com/scylladb/alternator-client-java/blob/96839d9c1aba6cea23c5065515e6ce1d9a05df8e/.github/workflows/release.yml).
Java APIs, coordinates, module exclusions, and compilation targets are unchanged.

## Protected environment

The shared GitHub `release` environment must require `scylladb/drivers` review, permit
self-review, disable administrator bypass, and allow deployment from exactly the branches
`scylla-4.x` and `scylla-3.x`. Dispatch from the corresponding release branch, including
historical dry runs. Validation must finish before approval.
Enable GitHub's **release immutability** repository setting. Publishing a GitHub Release
locks its associated tag and release assets; signed tags alone do not enable that lock.

Environment secrets:

| Secret | Source |
| --- | --- |
| `GPG_PRIVATE_KEY` | Protected `~/.repos-gpg/scylladb/java-driver/signing-private.asc` |
| `GPG_PASSPHRASE` | Matching `~/.repos-gpg/scylladb/java-driver/passphrase.txt` |
| `SONATYPE_TOKEN_USERNAME` | Fresh Central Portal user token username |
| `SONATYPE_TOKEN_PASSWORD` | Fresh Central Portal user token password |

The initial Central values are `REPLACE_ME`; both must be replaced before a dry run or
release can prepare commits. Generate a token with driver namespace publishing rights
using [Central's token instructions](https://central.sonatype.org/publish/generate-portal-token/).
Upload secret files through stdin (`gh secret set NAME --repo scylladb/java-driver
--env release < FILE`); never place their contents in command arguments or Git.

Token expiration: **none** (configured during cutover). Keep the full
primary backup and revocation certificate offline. Retain `CODECOV_TOKEN`.

## Release through a pull request

Releases are published from a merged, version-only pull request. Nothing is pushed to
`scylla-4.x`: the signed release commit is published through its tag.

1. Complete the [release notes checks](../../CONTRIBUTING.md#github-release-notes). From a clean
   checkout of current `scylla-4.x`, generate the version change and push it to a
   `release/VERSION` branch of this repository (not a fork):

   ```sh
   git switch -c release/4.19.4.2 origin/scylla-4.x
   python3 scripts/release/release_pr.py prepare --version 4.19.4.2
   git commit -am 'Release 4.19.4.2'
   git push origin release/4.19.4.2
   ```

2. Open the pull request against `scylla-4.x`. Keep exactly one commit. **Release PR**
   (`release-pr.yml`) recomputes the change from the base revision and rejects any other
   difference. On the exact PR head it checks release blockers, runs the release helper tests,
   builds the unsigned release profile with unit tests (`-Prelease -Dgpg.skip=true
   -DskipITs=true verify`), and runs the full internal CI suite and the external driver
   integration matrix. It has no release credentials.
3. After approval and a successful **Release PR validation** job, use **Squash and merge**.
   `scylla-4.x` requires signed commits, which GitHub's rebase merge does not create. If
   `scylla-4.x` advanced, update the branch and let validation run again first.
4. The merge starts **Release ScyllaDB Java Driver** (`release.yml`). Its `handoff` job checks
   the PR, the exact merged source and the successful validation of that PR head. The `release`
   job waits for approval of the `release` environment, then repeats those checks.
5. Maven prepares the signed release commit and tag from the parent of the merged commit.
   Publication stops unless the tagged source equals the merged PR exactly. After Central
   publishes the release, only the tag is pushed; then the GitHub Release and docs are
   published. `scylla-4.x` may advance meanwhile without affecting the release.
6. Reopen development with an ordinary reviewed PR. Another release cannot be prepared until it
   merges:

   ```sh
   python3 scripts/release/release_pr.py prepare-next --version 4.19.4.3-SNAPSHOT
   ```

If a merged release never started publishing, dispatch **Release ScyllaDB Java Driver** from
`scylla-4.x` with its PR number. The same checks apply. Do not use this after a partial
publication; follow the recovery steps below.

Open `release-blocker` issues apply to both lines unless labelled solely for the other line.
Blockers are checked by the release PR, after preparation, and again immediately before
publication, including all result pages.

Approval starts a fresh runner with no validation workspace or Maven cache. The runner
preserves the launch SHA's Makefile, guard, signing helper, target helper, and public
certificate before checking out the parent of the merged release commit. Preparation and
publication skip project tests already covered by validation. The release keeps its POM
formatting preparation/completion goals. Its release profile skips archive assembly: the
unpublished distribution archives have no assembly descriptors.

## Dry run

**Release dry run** (`release-dry-run.yml`) stages an unpublished Central deployment, verifies
it and deletes it. It has read-only repository permissions and cannot push or publish.

`target-tag` accepts `scylla-4.x` or a matching four-component version tag
(`4.MINOR.PATCH.DRIVER`). Other refs are rejected. An optional `release-version` sets the
effective version for the branch. Historical targets require both the tag POM and its
preceding commit's POM to match the tag version. Unsafe historical builds fail
credential-safety checks.

The workflow resolves the target SHA and version once, then runs release helper tests and an
unsigned release build at that version without release secrets. `skip-tests` skips only project
tests. It does not run the full internal CI suite or the driver matrix. The approved job uses a
fresh runner and rejects a branch that advanced since validation.

## Signing and verification

The driver retains its existing publisher certificate (`publisher.asc`):

- Primary: `FA5BF24FD656DB6172B6DEDA92CDA600C75CA820`
- Signing subkey: `6633DD12AC5A67675513E2EA998E34B10468CB5B`
- Git identity: `ScyllaDB Publisher <publish.code@scylladb.com>`

Each signing session imports only the protected signing-subkey export into a fresh
keyring, checks both fingerprints and primary-secret absence, tests the passphrase with
a fresh agent, and signs a preflight payload. Credentials travel through environment and
pipes. Git configuration is scoped to the command and inherited by Maven child checkouts.
Maven artifacts, release/development commits, and annotated tags use the signing subkey.
The session stops children, kills its agent, and deletes its keyring on success, failure,
SIGTERM, SIGHUP, or SIGINT. No private key is imported by `setup-java`.

After preparation, public-only verification checks every commit since the original
`RELEASE_BASE_COMMIT`, requires an annotated signed tag on a newly prepared commit, and
requires the prepared tag to equal the effective release version. Publication rechecks
this history before importing signing credentials. Never substitute a newer baseline to
hide an unsigned or unexpected preparation commit.

Maven output is captured and sanitized before console or artifact output, including
encoded credentials. Both stdout and stderr remain available on failure or cancellation.
Do not enable Maven debug output, redirect raw output, pass credential properties on the
command line, or disable `gpg.bestPractices`.

Consumers can import the public certificate into an isolated GnuPG keyring and run
`gpg --verify artifact.jar.asc artifact.jar`, `git verify-tag VERSION`, or
`git verify-commit COMMIT`. Independently compare both fingerprints above, including the
signing subkey in GnuPG's `VALIDSIG` status. Keep historical certificates available.

For local releases, authenticate `gh` as `scylladb-publisher`; protected Actions operators
are authorized by environment review. Export the Central token pair and:

```sh
export RELEASE_GPG_PRIVATE_KEY_FILE="$HOME/.repos-gpg/scylladb/java-driver/signing-private.asc"
export RELEASE_GPG_PASSPHRASE_FILE="$HOME/.repos-gpg/scylladb/java-driver/passphrase.txt"
export RELEASE_VERSION=4.19.2.4 # use the appropriate four-component driver version
export RELEASE_BASE_COMMIT="$(git rev-parse HEAD)"
make release-prepare
python3 scripts/release/signing.py verify-prepared
make release-dry-run
```

Run credential-free helper verification with:

```sh
python3 scripts/release/guard.py check
python3 -m unittest discover -s scripts/release -p 'test_*.py' -v
```

## Cutover and dry runs

Each branch serializes its own releases; the two lines can validate independently.
Pause releases during cutover. Provision the protected environment, merge both
line-specific workflow changes, and replace the Central placeholders. Run an approved
dry run on each branch. Dry runs **upload unpublished Central deployments**. The workflow
verifies every bundle signature and the exact module set, confirms Central validation, and
deletes the unpublished deployment. Download `verified-central-bundle` and the publication
report in the Maven logs for independent inspection. Dry runs push no Git refs, create no
GitHub Releases, and publish no docs. See
[Central publishing behavior](https://central.sonatype.org/publish/publish-portal-maven/).

After both dry runs pass, remove repository-scoped `GPG_PRIVATE_KEY`, `GPG_PASSPHRASE`,
`SONATYPE_TOKEN_USERNAME`, and `SONATYPE_TOKEN_PASSWORD`. Audit all workflow and external
consumers of `OSSRH_USERNAME`/`OSSRH_PASSWORD` before deleting them. Keep `CODECOV_TOKEN`.
Revoke the retired Central token only after checking other repositories and consumers.
Resume releases. Confirm the first real release publishes the expected module
set, signed tag, immutable GitHub Release, and docs. Only the tag is pushed, after the Portal
API confirms `PUBLISHED`. Maven always uploads in manual mode;
`publication.py` verifies signatures, module coordinates, and deployment identity before
requesting a real publication. It rechecks blockers after upload,
then waits for completion before the tag push. After the push, the workflow uses its
existing `contents: write` GitHub token to publish a GitHub Release for the verified tag.
It verifies signatures again using the public certificate and original preparation
baseline, compares the exact remote annotated tag object before and after publication,
and requires the published Release's `immutable` flag before docs can run. No additional
publisher credential is needed. GitHub Release metadata is created by Actions; its
associated tag, commits, and Maven artifacts carry the Publisher GPG signatures.
Historical targets are supported only by the dry run.

Before starting a 4.x release, complete the manual PR classification and intended-label checks in
[GitHub release notes](../../CONTRIBUTING.md#github-release-notes). Preview the intended tag/source
snapshot using the previous four-part tag of the same line, matching the
publisher's `--notes-start-tag`. Pass that tag as `previous_tag_name`; do not save a draft, tag or
release. Verify the actual boundary and every associated PR, including entries
omitted from generated notes. Stop if the boundary or complete PR set cannot be established.
Dispatch needed backfills from `scylla-4.x`, wait for successful current classification, and verify
labels against current files and rename origins. Re-preview after classification; repeat checks
on mismatches or relevant source, tag, release, PR or label changes before releasing.

The preview is a point-in-time check, not input bound to later publication. No atomicity,
race freedom or exact future-range identity is guaranteed. Publication remains asynchronous; there is no automated classification
barrier. Missed or stale verification can leave permanent omissions or unwanted support entries
in immutable notes. Later label backfill does not repair an existing published release.

The `scylla-3.x` branch needs the corresponding change before using filtered notes.

## Partial release recovery and key rotation

If publication stops before the Central upload, fix the cause and dispatch the release
workflow with the merged PR's number. If preparation
fails, inspect sanitized logs and the baseline/commits/tag before retrying; discard only
unpublished local state in a disposable checkout. Never move a published release tag.

If Central upload/validation fails, inspect the deployment status and module set before
retrying. Delete an unpublished deployment when appropriate. If some artifacts are already
public, Maven Central versions are immutable: do not blindly rerun or overwrite them.
Download `prepared-release-state`: its Git bundle retains the original signed commits
and tag, with the matching public certificate. In a clone containing the original
baseline, run `git bundle verify prepared-release.bundle` and fetch its HEAD and tag
into recovery refs. Verify against the original baseline and
reconcile the actual Central state first. If publication succeeded but the tag push failed,
verify and push that exact signed tag; never push the prepared commits to `scylla-4.x`. Do not
prepare another release under the same version. If GitHub Release publication fails after
the push, preserve the existing tag and reconcile the published Central state first.
Check out the recovered signed history and set the original `RELEASE_BASE_COMMIT`;
`release.properties` is not needed. Set `RELEASE_MAJOR`, `RELEASE_VERSION`,
`RELEASE_TARGET_TAG=release-pr`, `RELEASE_DRY_RUN=false`, and
`GITHUB_REPOSITORY=scylladb/java-driver`, then run `python3 scripts/release/github_release.py`
with the trusted launch SHA's helper scripts and public certificate. The helper accepts an
existing matching immutable Release without editing it. A draft or mutable Release needs
manual inspection; restore repository release immutability before publishing a missing
Release. Do not delete or recreate an existing published Release or move its tag.
Run docs publication only after the SCM release state and immutable GitHub Release are
correct. Retain sanitized logs and deployment identifiers for recovery.

For rotation, pause releases, export a new protected signing subkey without the primary
secret, update both pinned fingerprints and the public certificate on both branches, and
replace the environment key/passphrase together. Register the publisher identity on GitHub
and publish the certificate to the public keyserver required by Central. Repeat disposable
key tests and approved dry runs before resuming. Preserve old certificates, published tags,
and revocation records so consumers can verify historical artifacts.
