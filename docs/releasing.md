# Publishing a release

`main` is the release promotion branch. `3.x.x` is the development branch and
production line for the 3.x series, whose current release is 3.1.3; `2.x.x` is
the maintenance branch of the 2.x series. A release cut from an earlier point
of a development branch gets its own branch at that cutoff, as `3.0.x` does
for 3.0.0. A version is published only when its tag and GitHub release exist.
A version bump or merged preparation PR alone does not publish it.

## Prepare one release candidate

Keep one pending release version across `VERSION`, `[workspace.package].version`
in the root `Cargo.toml` (which every crate inherits), both `Cargo.lock` files
(the root and `crates/qbit-prism-server/fuzz`), and
`doc/release-notes-<version>.md`. `scripts/check_version_skew.py`, which CI
runs, checks that every workspace crate, and every workspace crate either
lockfile lists, has `VERSION`'s version, and that `VERSION`'s notes exist.
While a release is pending, its notes exist undated; the release block
below refuses notes without a release date. Ordinary development PRs
contribute to that pending release's notes; they do not each create a patch
release.
Choose the next version after reconciling the last published release and
any identifiers already distributed to operators.

For the first 2.x release, PR #246 is the single **2.0.0** promotion into
`main`. It includes the changes temporarily labelled 2.0.1 and 2.0.2 on
`2.x.x`; neither identifier was tagged or published as a GitHub release.
Their changes and migration requirements are consolidated in
[the 2.0.0 notes](../doc/release-notes-2.0.0.md). Do not create retrospective
2.0.1 or 2.0.2 tags for those preparation commits.

For 3.0.0, the cutoff is `4c134913` on `3.x.x`, the last commit before the
3.1 dual writer. `3.0.x` starts there and takes the version bump, the 3.0.0
notes and the release's dependency fixes (#776, merged as `aabe470f`). Unlike
2.0.0, `v3.0.0` was tagged and published on `3.0.x` at `aabe470f`, before the
promotion. The promotion into `main` (#778) then gives `main` the tagged tree,
plus this guide and a README banner that doesn't name a branch; it adds no
tag. The 3.0.0-rc.N pre-releases were tagged on `3.x.x`. 3.0.0-rc.7 was
prepared (#772) but never tagged, and its changes ship in 3.0.0. The L3
matrix for the release is recorded in #779.

3.1.0 needed no release branch: `v3.1.0` was tagged and published on `3.x.x`
itself, at the squash of its version bump and notes (#782, `59194d03`), as
`v3.1.0-rc.1` was. The promotion into `main` gives `main` that tagged tree,
plus this guide, a README banner that names the version, and the released
3.0.0 notes in place of `3.x.x`'s pre-release copy; the links in the
development-line note, the migration guide and the ledger operations guide,
which pointed at the notes at the `v3.0.0` tag, point at that local copy. It
also keeps #781's disposition-poll change: 3.1.0 made #781's tokio update
itself (#782) but not the poll change, since it changed no runtime code after
its release candidate. It adds no tag. #779 records the 400k two-frontend L3
failures on 3.0.0's tree; 3.1.0 doesn't fix their cause, #716.

3.1.1, a patch release of 3.1.0, was prepared on `3.x.x` (#810, `60309f95`)
and is tagged on the promoted `main` commit, as this guide's default is: its
notes were undated at #810's squash. The promotion's review led to #818 to
#821 on `3.x.x`, and the promotion takes `3.x.x` after them (`987027fe`) as
its cutoff. `3.x.x` already carried everything `main` had, since #786
merged 3.1.0's promotion back, so the promotion gives `main` `3.x.x`'s tree
at `987027fe` plus the release date, the fix PRs' numbers in the notes and
this record.

3.1.2, a patch release of 3.1.1, was prepared on `3.x.x` (#943, `80110898`)
and is tagged on the promoted `main` commit, as 3.1.1 was: its notes were
undated at #943's squash. `3.x.x` already carried everything `main` had,
since #875 and #918 merged `main` back after 3.1.1, so the promotion gives
`main` `3.x.x`'s tree at `80110898` plus the release date, the version
bump's CI and L3 results in the notes and this record.

3.1.3, a patch release of 3.1.2, was prepared on `3.x.x` (#966, `9c81bbcb`)
and is tagged on the promoted `main` commit, as 3.1.2 was: its notes were
undated at #966's squash. No synchronization had merged 3.1.2's promotion
back, so the promotion's branch first merges `main` at `96e6097f` into
`3.x.x` at `9c81bbcb`: that merge keeps `3.x.x`'s tree and takes the two
documents 3.1.2's promotion edited, its notes and this guide. The promotion
gives `main` that tree plus the release date, the version bump's CI and L3
results in the 3.1.3 notes and this record.

Merge the intended development cutoff into the promotion branch and retain
fixes already made during promotion review. The repository squash-merges
every pull request but a synchronization, and every commit on `main` needs a
verified signature. A maintainer squashes the promotion into one commit,
signs it and pushes it, and GitHub's squash merge then lands it on `main` as
one commit, which GitHub makes with the signed commit's message and signs, and
no merge commit. The rulesets are in [`.github/rulesets/`](../.github/rulesets/). Check package versions together,
run Docker lint and the relevant test gates, and review upgrade and rollback
instructions. Leave the release date out while publication is unscheduled;
set the actual release date in a reviewed commit before the final merge.

## Publish the reviewed main commit

Tag the promoted `main` commit unless the release was already tagged on its
release or development branch, as 3.0.0 and 3.1.0 were. After the promotion PR
passes required checks and is merged, identify the exact resulting commit on
`main`: GitHub's squash commit, which
`gh pr view <promotion-pr> --json mergeCommit -q .mergeCommit.oid` prints. The
maintainer's signed squash is a different commit from the promotion branch's
earlier head, and GitHub's squash commit is another: the signed one stays as
the pull request's head and isn't on `main`, so it is never the one to tag.

A `v*` tag on GitHub is permanent. The `release-tags` ruleset
([`.github/rulesets/`](../.github/rulesets/)) refuses moving or deleting one
and has no bypass list, and no rule restricts creating one: any writer can
create a `v*` tag at any commit, and then no one can take it back. So a `v*`
tag reaches GitHub only through the block below, which pushes exactly
`refs/tags/v<version>` (`--no-follow-tags`, whatever the clone's
`push.followTags`), and only after its checks. The block tags only a commit
on `main`. A release tagged on its release or development branch instead, as
3.0.0, 3.1.0 and the 3.x pre-releases were, has no block of its own: tagging
one is the release coordinator's decision, after the same checks by hand,
and its tag is pushed by name alone
(`git push --no-follow-tags origin refs/tags/v<version>`). From a clone, never run
`git push --tags`, `git push --follow-tags` (or push with `push.followTags`
set) or `git push --mirror`, which push local tags as they are; push a branch
by name (`git push origin <branch>`). Never run `gh release create` without
`--verify-tag`, or publish from GitHub's release form with a new tag: both
create the tag on GitHub, at the default branch's head or the given target,
with no check at all. A `v*` tag pushed by mistake stays where it is: report
it to the release coordinator, don't create a release for it, and leave the
L3 run its push started for the coordinator to cancel or keep. If it names
the version being released at any other commit, the block refuses that
version for good, and the release has to take the next version.

Then run the block below. Put the version in place of `<version>` and that
commit's full 40-character id in place of `<release-main-sha>`, in its
`version=` and `sha=` lines, and paste it into bash or zsh, in any directory
of a clone whose `origin` is this repository on GitHub, with `gh` signed in,
`python3` 3.11 or later and `cargo` on `PATH`, and your signing key set up
for `git tag -s`. It makes
the tag as `v2.0.0` was made, a signed annotated tag with the message
`qbit-mining-bootstrap <version>`; `v3.0.0` and `v3.1.0` are signed annotated
tags on their branches' commits, with their own messages. A version with a
pre-release part, such as `3.2.0-rc.1`, is published as a pre-release:

```bash
(
  set -e -o pipefail
  version='<version>'
  sha='<release-main-sha>'
  repo=Qbit-Org/qbit-mining-bootstrap
  tag="v$version"
  stage='Not tagging'
  refuse() { printf '%s: %s\n' "$stage" "$*" >&2; exit 1; }
  printf '%s\n' "$version" | grep -Eqx '[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?' ||
    refuse "version= must be the version to publish, such as 3.1.2"
  printf '%s\n' "$sha" | grep -Eqx '[0-9a-f]{40}' ||
    refuse "sha= must be the promoted commit's full 40-character id"
  prerelease=false
  case "$version" in *-*) prerelease=true ;; esac
  url=$(git config --get remote.origin.url) || refuse "run this in a clone of $repo, with origin"
  printf '%s\n' "$url" | grep -Eiqx '(https://([^@/]+@)?github\.com/|git@github\.com:|ssh://git@github\.com/)Qbit-Org/qbit-mining-bootstrap(\.git)?/?' ||
    refuse "origin is $url, not github.com/$repo"
  tmp=$(mktemp -d)
  made=
  trap 'if [ -n "$made" ]; then git tag -d "$tag" >/dev/null; fi; rm -rf "$tmp"' EXIT
  trap 'exit 1' HUP INT TERM
  git fetch origin '+refs/heads/main:refs/remotes/origin/main' --tags ||
    refuse "could not fetch main and the tags from origin: git says why above (a local tag that differs from origin's stops it)"
  [ "$(git rev-parse --quiet --verify "$sha^{commit}")" = "$sha" ] ||
    refuse "$sha is not a commit in this clone, so it is not on origin's main: check sha="
  git merge-base --is-ancestor "$sha" refs/remotes/origin/main ||
    refuse "$sha is not on origin's main: tag the commit main gained when the promotion merged, not the pull request's head or a 3.x.x commit"
  git rev-list --first-parent refs/remotes/origin/main > "$tmp/main.txt" ||
    refuse "could not list origin's main: git says why above"
  grep -Fqx "$sha" "$tmp/main.txt" ||
    refuse "$sha is on origin's main only through a merge commit, so it is a pull request's head, not a commit GitHub made on main: tag the commit gh pr view <pr> --json mergeCommit prints"
  remote=$(git ls-remote --tags origin "refs/tags/$tag") ||
    refuse "could not read origin's tags: look with git ls-remote --tags origin $tag"
  public=$(printf '%s\n' "$remote" | awk -v ref="refs/tags/$tag" '$2 == ref { print $1 }')
  existing=
  if git rev-parse --quiet --verify "refs/tags/$tag" >/dev/null; then
    at=$(git rev-parse "refs/tags/$tag^{commit}") || refuse "$tag does not point at a commit"
    [ "$at" = "$sha" ] || [ -n "$public" ] ||
      refuse "this clone has a tag $tag at $at that origin doesn't: delete it (git tag -d $tag) and run this again"
    [ "$at" = "$sha" ] ||
      refuse "origin's $tag is at $at, not $sha, and a v* tag can't be moved: inspect it (git show $tag)"
    [ -z "$public" ] || [ "$public" = "$(git rev-parse "refs/tags/$tag")" ] ||
      refuse "origin's $tag is not the tag this clone has: run this again"
    git verify-tag "$tag" ||
      refuse "$tag is at $sha, but its signature doesn't verify here: if someone else signed it, import their public key; if it is this clone's and unsigned, and origin doesn't have it, delete it (git tag -d $tag) and run this again"
    existing=1
    [ -z "$public" ] || stage="Not creating the release for $tag, which is public at $sha"
  elif [ -n "$public" ]; then
    refuse "origin has $tag, but this clone didn't fetch it: run this again"
  fi
  got=$(git show "${sha}:VERSION" 2>/dev/null) || refuse "$sha has no VERSION file"
  [ "$got" = "$version" ] || refuse "VERSION at $sha is $got, not ${version}: check version= and sha="
  git show "${sha}:doc/release-notes-$version.md" > "$tmp/source.md" 2>/dev/null ||
    refuse "$sha has no doc/release-notes-$version.md"
  grep -Eq '^Release date: [0-9]{4}-[0-9]{2}-[0-9]{2}' "$tmp/source.md" ||
    refuse "doc/release-notes-$version.md at $sha has no 'Release date: YYYY-MM-DD' line: date it through a reviewed pull request into main, and check the commit that lands"
  sed -E \
    -e "s|\]\(\.\./|](https://github.com/$repo/blob/$tag/|g" \
    -e "s|\]\(([^)#/:][^):]*)\)|](https://github.com/$repo/blob/$tag/doc/\1)|g" \
    "$tmp/source.md" > "$tmp/notes.md"
  mkdir "$tmp/tree"
  git --git-dir="$(git rev-parse --absolute-git-dir)" archive --format=tar "$sha" | tar -xf - -C "$tmp/tree" ||
    refuse "could not extract the files of $sha to check its versions"
  python3 -I "$tmp/tree/scripts/check_version_skew.py" --root "$tmp/tree" ||
    refuse "the crates, Cargo.toml and both Cargo.lock files at $sha don't all say $version, or cargo couldn't read them: scripts/check_version_skew.py says which above (it needs cargo on PATH)"
  printf 'On main: %s, VERSION %s, notes dated\n' "$sha" "$version"
  gh run list --repo "$repo" --workflow ci.yml --commit "$sha" --event push --limit 100 \
    --json databaseId,headSha,status,conclusion,url > "$tmp/ci.json" ||
    refuse "could not list CI's runs: check gh auth status, then look with gh run list --repo $repo --workflow ci.yml --commit $sha"
  python3 -I - "$tmp/ci.json" "$sha" "$repo" <<'EOF' || refuse "CI has not passed on $sha"
import json, sys
path, sha, repo = sys.argv[1:]
runs = json.load(open(path, encoding="utf-8"))
if not isinstance(runs, list) or not all(isinstance(run, dict) for run in runs):
    sys.exit("gh listed CI's runs in a shape this block doesn't know")
if not runs:
    sys.exit(f"CI has no push run on {sha}: if main's push run hasn't started yet, wait, and look with gh run list --repo {repo} --workflow ci.yml --commit {sha}")
problems = []
for run in runs:
    number, url = run.get("databaseId"), run.get("url")
    if run.get("headSha") != sha:
        problems.append(f"gh listed run {url} for commit {run.get('headSha')}, not {sha}")
    elif run.get("status") != "completed":
        problems.append(f"CI run {url} is {run.get('status')}: wait for it (gh run watch {number} --repo {repo}) and run this again")
    elif run.get("conclusion") != "success":
        problems.append(f"CI run {url} concluded {run.get('conclusion')}: read it (gh run view {number} --repo {repo} --log-failed); re-run a flaky job (gh run rerun {number} --repo {repo} --failed) and run this again once it passes, or fix the cause on 3.x.x and promote again (docs/releasing.md says how that promotion gets its L3 run)")
    else:
        print(f"CI passed: {url}")
sys.exit("\n".join(problems) or None)
EOF
  if [ -n "$public" ]; then
    gh run list --repo "$repo" --workflow prism-load-l3.yml --commit "$sha" --event push --limit 100 \
      --json databaseId,headBranch,status,conclusion,url > "$tmp/tagl3.json" ||
      refuse "could not list the tag's L3 runs: check gh auth status, then look with gh run list --repo $repo --workflow prism-load-l3.yml --commit $sha"
    python3 -I - "$tmp/tagl3.json" "$tag" "$repo" <<'EOF' || refuse "the tag's own L3 run has not passed"
import json, sys
path, tag, repo = sys.argv[1:]
runs = json.load(open(path, encoding="utf-8"))
if not isinstance(runs, list) or not all(isinstance(run, dict) for run in runs):
    sys.exit("gh listed the L3 runs in a shape this block doesn't know")
runs = [run for run in runs if run.get("headBranch") == tag]
if not runs:
    sys.exit(f"{tag} has no L3 run: if its push started none yet, wait, and look with gh run list --repo {repo} --workflow prism-load-l3.yml --event push")
problems = []
for run in runs:
    number, url = run.get("databaseId"), run.get("url")
    if run.get("status") != "completed":
        problems.append(f"{tag}'s L3 run {url} is {run.get('status')}: wait for it (gh run watch {number} --repo {repo}) and run this again")
    elif run.get("conclusion") != "success":
        problems.append(f"{tag}'s L3 run {url} concluded {run.get('conclusion')}: read it (gh run view {number} --repo {repo}); publishing the release anyway is the release coordinator's decision")
    else:
        print(f"L3 passed on {tag}: {url}")
sys.exit("\n".join(problems) or None)
EOF
  else
    git show "${sha}:scripts/prism_l3_promote.py" > "$tmp/l3_promote.py" 2>/dev/null ||
      refuse "$sha has no scripts/prism_l3_promote.py"
    tree=$(git rev-parse "$sha^{tree}")
    python3 -I "$tmp/l3_promote.py" --repo "$repo" --tree "$tree" --run-id 0 --out "$tmp/l3.json" >/dev/null ||
      refuse "scripts/prism_l3_promote.py could not decide"
    python3 -I - "$tmp/l3.json" "$tree" "$sha" "$repo" "$tmp/l3run.txt" <<'EOF' || refuse "a tag on $sha would not carry a passing L3 verdict"
import json, sys
path, tree, sha, repo, out = sys.argv[1:]
decision = json.load(open(path, encoding="utf-8"))
if not isinstance(decision, dict):
    sys.exit("scripts/prism_l3_promote.py printed a decision this block doesn't know")
verdict = decision.get("verdict")
if decision.get("promote") is not True or not isinstance(verdict, dict):
    lines = [f"L3: a tag would run l3-full again, after the release is public: {decision.get('reason')}"]
    lines += [f"  run {c.get('run')}: {c.get('rejected')}" for c in decision.get("considered") or [] if isinstance(c, dict)]
    lines.append(f"If the L3 run of the pull request that landed this commit is still going, wait for it (gh run list --repo {repo} --workflow prism-load-l3.yml --event pull_request) and run this again. Otherwise a pull request into main has to bring one, and a tag_dry_run can't: its suite run is not a pull request run. A pull request into main that doesn't change VERSION gets that run only from release-candidate applied after its last change, before it merges; then run this on the commit it lands as (docs/releasing.md says how).")
    sys.exit("\n".join(lines))
if decision.get("tree") != tree or verdict.get("tree") != tree:
    sys.exit(f"L3: the decision is for tree {decision.get('tree')}, verdict tree {verdict.get('tree')}, not {tree}")
unknown = []
for c in decision.get("considered") or []:
    why = str(c.get("rejected")) if isinstance(c, dict) else ""
    if why.startswith(("lookup failed", "its verdict could not be read")) or (why.startswith("did not finish") and "status 'completed'" not in why):
        unknown.append(f"  run {c.get('run')}: {why}")
if unknown:
    sys.exit("\n".join([f"L3: a newer verdict for this tree than run {decision.get('source_run')}'s is not known yet, and the tag's run could promote it instead:"] + unknown + ["Wait until the run finishes, or GitHub answers, and run this again"]))
if verdict.get("passed") is not True:
    sys.exit(f"L3: run {decision.get('source_url')} ran l3-full on this tree and not every run passed, so a tag would carry that failure")
run = decision.get("source_run")
if type(run) is not int or run <= 0:
    sys.exit(f"L3: scripts/prism_l3_promote.py named run {run}, not a run id")
open(out, "w", encoding="utf-8").write(f"{run}\n")
EOF
    read -r l3run < "$tmp/l3run.txt"
    gh run download "$l3run" --repo "$repo" -n prism-l3-collated -D "$tmp/collated" ||
      refuse "could not download prism-l3-collated from L3 run $l3run, which the tag's run promotes: look with gh run view $l3run --repo $repo, and run this again"
    python3 -I - "$tmp/collated" "$tree" "$l3run" "$repo" <<'EOF' || refuse "a tag on $sha would not carry a passing L3 verdict"
import json, os, sys
folder, tree, run, repo = sys.argv[1:]
url = f"https://github.com/{repo}/actions/runs/{run}"
again = f"A later attempt of run {url} replaced the tables and verdict a tag promotes (prism-l3-collated) with ones that don't pass, as a re-run does when the 3-day binaries have expired and its build fails or doesn't run, so the tag's run would fail. Get a new pull request run of the suite on this tree (docs/releasing.md), or, while that run's pull request is still open, re-run all its jobs (gh run rerun {run} --repo {repo}, not --failed), and run this again"
try:
    verdict = json.load(open(os.path.join(folder, "verdict.json"), encoding="utf-8"))
except (OSError, ValueError) as error:
    sys.exit(f"L3: prism-l3-collated has no verdict.json the tag's run can read ({error}).\n{again}")
if not isinstance(verdict, dict) or verdict.get("tree") != tree or verdict.get("passed") is not True:
    sys.exit(f"L3: prism-l3-collated's verdict is for tree {verdict.get('tree') if isinstance(verdict, dict) else None}, passed {verdict.get('passed') if isinstance(verdict, dict) else None}, not a pass on {tree}.\n{again}")
if not os.path.isfile(os.path.join(folder, "collated.md")):
    sys.exit(f"L3: prism-l3-collated has no collated.md, which the tag's run reads.\n{again}")
print(f"L3 passed: {url}")
EOF
  fi
  if [ -z "$existing" ]; then
    git tag -s "$tag" "$sha" -m "qbit-mining-bootstrap $version"
    made=1
    git verify-tag "$tag"
  fi
  if [ -z "$public" ]; then
    made=
    git push --no-follow-tags origin "refs/tags/$tag"
  fi
  gh release create "$tag" --repo "$repo" --verify-tag --prerelease="$prerelease" \
    --title "qbit-mining-bootstrap $version" \
    --notes-file "$tmp/notes.md" ||
    { printf '%s is public, but gh release create failed: check gh release view %s --repo %s\n' "$tag" "$tag" "$repo" >&2; exit 1; }
)
```

Before it creates the tag, the block refuses, saying what is wrong and what to
do, unless all of these hold:

- `<version>` is a version, `<release-main-sha>` a full commit id, and
  `origin` this repository on GitHub, over HTTPS or SSH. It checks the two
  lines it was given before it runs anything else.
- The commit is on `origin`'s `main`, which the block fetches first into
  `refs/remotes/origin/main`, whatever the clone's own fetch settings, and on
  its first-parent line: a commit GitHub made on `main`, not a pull request's
  head that a merge commit brought in. A local tag that differs from
  `origin`'s stops the fetch, and git names it.
- The commit's `VERSION` is the version, and its
  `doc/release-notes-<version>.md` has a `Release date: YYYY-MM-DD` line.
- Every workspace crate, `[workspace.package].version` in `Cargo.toml` and
  both `Cargo.lock` files say `VERSION`'s version. The block extracts the
  commit's files and runs its own `scripts/check_version_skew.py` on them,
  which reads the crates through `cargo metadata --no-deps`: no build, but
  `cargo` must run, with the toolchain the commit's `rust-toolchain.toml`
  pins.
- CI (`ci.yml`) has at least one push run on the commit, and every one has
  finished and passed. CI isn't a required check, and it reads some things
  live, such as cargo-deny's advisories, so a commit can go red after it
  lands. A run still going, a failed or cancelled run, no run, and a listing
  that fails all refuse, with the command to look.
- A tag on the commit would promote a passing L3 run. The block asks the
  commit's own `scripts/prism_l3_promote.py`, as the tag's run of
  `prism-load-l3.yml` will: it must name a finished same-repository pull
  request run of `l3-full` on the commit's tree whose verdict
  (`prism-l3-verdict-<tree>`) passed. A failed verdict refuses, since the
  tag's run would carry it; so does no promotable run, a lookup that fails
  included, since the tag's run would then run the suite only after the
  release is public. So does a newer verdict for the tree whose run is still
  going or that GitHub didn't answer for, since the tag's run could promote
  that one instead. Then the block downloads that run's `prism-l3-collated`,
  the tables and verdict the tag's run promotes, and requires a
  `verdict.json` that passed on the tree, and a `collated.md`. A later attempt
  of the run can replace `prism-l3-collated` and leave the earlier attempt's
  verdict for the tree: a re-run whose build fails after the binaries (kept 3
  days) have expired uploads tables with no verdict. The tag's run would then
  promote the run and fail on the missing verdict, after the release is
  public. The block then says to get a new pull request run of the tree, or,
  while that run's pull request is open, to re-run all its jobs: re-running
  only the failed ones finds the expired binaries missing again.
- `v<version>` doesn't exist yet, or it points at the commit, is the tag
  `origin` has and its signature verifies (see below). The block looks
  right after the commit's place on `main`, so on a rerun every later
  refusal says the tag is public.
- On a rerun once the tag is public, the tag's own L3 run has finished and
  passed, in place of the L3 check above: the block reads what the tag's run
  did instead of predicting it.

Each check reads GitHub as it is when the block runs, so after fixing the
cause, or once a run finishes, run the block again. While the tag doesn't
exist yet, a cause on `main`, such as the notes, is fixed through a reviewed
PR into `main`, and the commit that PR lands as is the one to check and tag.

`main` and `3.x.x` carry different copies of the workflows and scripts until
a promotion lands, and the block uses none of the clone's checkout. The
version check runs `scripts/check_version_skew.py`, and the L3 decision
`scripts/prism_l3_promote.py`, from the commit it tags. CI is the push run of
`ci.yml` on that commit, which ran the commit's own copy. The tag's run of
`prism-load-l3.yml` is the commit's own copy too, since a tag push reads the
workflow at the tagged commit; the block reads what that copy's promote job
reads, `prism-l3-collated` with its `verdict.json` and `collated.md`, and
refuses if they aren't there. The promoted pull request run ran the copy in
its merge result, which has the tagged tree. A `tag_dry_run` dispatched with
`gh workflow run` runs the default branch's copy, `main`'s, on the commit.

The commit to tag needs a finished L3 run of `l3-full` on its tree, from a
pull request into `main` from a branch of this repository (a fork's run is
never promoted): a run on its merge result after its last change, while
`main` stays where it was until it merges (a maintainer's squash keeps the
tree). That is normally the promotion's run. A promotion changes `VERSION`,
so it runs the suite on every push, and the block refuses for L3 while that
run is still going: wait for it, as it uploads its verdict at the end, and
run the block again.

When there is no such run, the block keeps refusing until a pull request
into `main` brings one: the promotion's run was cancelled or uploaded no
verdict, `main` moved before it merged, its verdict expired after 90 days,
or the commit to tag is one that a pull request not changing `VERSION`
landed, such as one that dates or fixes the notes after the promotion
merged, or a second promotion of the same version. (A failed verdict is
another matter: the tag's run would carry it, so fix the cause on `3.x.x`
and promote again.) A
pull request into `main` that doesn't change `VERSION` runs the suite only
on the `labeled` event of `release-candidate`. So the release owner:

1. Opens a pull request into `main`, from a branch of this repository, with
   what `main` needs: the fix, the release date, or, when it needs nothing
   else, this guide's record of the release.
2. After its last change, removes `release-candidate` if it is there,
   applies it, and lets the run finish before it merges. Applying a label
   the pull request already has starts nothing, and applying it again while
   its run is going cancels that run. If `main` moves before it merges, they
   bring the branch up to date, squash and sign it again, and apply the
   label again.
3. Runs the block on the commit it lands as.

A dry run doesn't stand in for that run. `gh workflow run prism-load-l3.yml
-f ref=<sha> -f tag_dry_run=true` makes the tag's decision without a tag, and
runs `l3-full` when there is nothing to promote, but its suite run is a
dispatch, not a pull request run, and `scripts/prism_l3_promote.py` promotes
only pull request runs. So after a dry run, passing or not, the block still
refuses. Publishing on a dry run's verdict, with the tag's run repeating the
suite after publication, is the release coordinator's decision, not this
block's.

The block sees only verdicts already uploaded, and the tag's run reads
GitHub again when it starts. Until it has decided, don't start another pull
request run of the suite on the same tree (by applying `release-candidate`
again) and don't re-run the promoted run: the tag's run promotes the newest
verdict for the tree, and reads that run's `prism-l3-collated` as it is then.

The `sed` points each inline relative link in the notes, `](path)`, at the
tagged file, since a GitHub release body can't resolve one relative to the
notes; `](#...)` anchors, absolute `](/...)` paths and URLs stay as they are.
It doesn't handle reference-style links or link titles, so keep release
notes to inline links without titles. Its expressions are delimited by `|`,
which neither the patterns nor the replacements contain, so no `sed` has to
tell a delimiter from a `#` in a bracket expression; keep `|` out of them.

The block runs in a subshell that stops at the first failing command
(`set -e`, and `pipefail` for its `printf | grep` checks and its
`git archive | tar`), and keeps its files, the commit's extracted ones
included, in a directory of its own from `mktemp -d`, which it removes
however it exits. It has no
comments, which an interactive zsh doesn't recognize by default, no `!`
other than in `!=`, which history expansion would change, and no `$name:`,
which zsh reads as a modifier: it writes `${sha}:VERSION`. It writes
the release notes from the commit it tags before tagging; their release date
line means they are never blank. It extracts the commit's files with
`git --git-dir=... archive`, since a plain `git archive` run in a
subdirectory of the clone takes only that directory. The commit it checks is
the commit it tags: `"$sha"`, resolved once, which must be a commit's own
id, not a tag's or a tree's.

When it stops after creating the tag, which only a failed `git verify-tag`
does, it deletes the tag it created. When it stops at `git push` or after,
check whether the tag is public:
`git ls-remote --tags origin refs/tags/v<version>`. A public `v*` tag can
never be moved or deleted (`release-tags.json` in
[`.github/rulesets/`](../.github/rulesets/)), so it is never recreated. Run
the block again: it finds the tag, requires it to point at the commit, be
the tag `origin` has and verify, checks the commit again, skips `git tag`
and `git push` for a tag that is already there, and creates the release from
the same notes. For L3 it no longer asks what a tag would promote: it
requires the tag's own run of `prism-load-l3.yml` (a push run on the commit
for that tag) to have finished and passed, and while it is still going,
says to wait. A tag this clone has that `origin` doesn't, from a push that
failed, it pushes once it verifies, after the checks a tag that isn't public
gets. If a check after its tag lookup refuses on such a rerun, it says the
tag is public and the release wasn't created: publishing the release anyway is the release
coordinator's decision. If
`gh release view v<version>` already shows a release, inspect it instead.

Pushing a `v*` tag also runs the L3 production-window matrix
(`prism-load-l3.yml`), which promotes the promotion PR's run on the same tree
or runs `l3-full` (#608). The block has checked that it promotes a run that
passed, and that the tables and verdict it promotes are there.

Run publication commands only when authorized to publish. If a tag or release
already exists, inspect its target and contents instead of replacing it.
Use notes from the tagged tree, then verify the GitHub release points to that
same tag. Keep the upstream qbit binary pin separate from this repository's
release version.

## Reconcile the development branch

A synchronization PR lands as it is, and the version lines accept only
commits with a verified signature. Sign the merge commit you make for it
(`git merge -S`, and `git commit -S` to finish one that stopped on
conflicts), and never squash it: the required `signed-landing` check judges
the PR by its head commit, which a person has to have signed, and that
signature answers for everything the PR brings. A head commit GitHub made,
such as an "Update branch" merge, fails. Name its branch `sync-…`, in this
repository, with nothing before `sync-` and no `/` (`sync-main-into-3.x.x`,
not `yourname/3.x.x-sync-main` or `sync-3.1.1/main`): `signed-landing` lets a
branch with such a name merge as it is, and expects every other pull request
to be one signed commit. The same goes for any pull request that merges one
version line into another.

After promotion, open a synchronization PR from a branch that merges the
released `main` commit into the latest development branch (`3.x.x` after a 3.x
release, `2.x.x` after 2.0.0), and into a release branch such as `3.0.x` that
will take patch releases. Preserve subsequent development and resolve metadata
and notes deliberately; do not reset or force-push the shared branch. Run its
checks before merging.

Land the synchronization PR with the merge button's merge commit
(`gh pr merge <pr> --merge`), not the squash merge that lands every other pull
request since #877; rebase merges are off. Never squash it into one commit:
that drops `main` from the branch's history. The
next merge between them then falls back to the old merge base and conflicts on
changes only one side has made since this synchronization, and GitHub keeps
counting each `main` commit as one the branch is behind. Two rulesets guard
the version lines, and neither has a bypass list
([`.github/rulesets/`](../.github/rulesets/)). Every commit added to a line
needs a verified signature, so the PR's commits land as they are and must be
signed, the merge of `main` included. That rule also refuses an old unsigned
commit that the branch doesn't have yet, so a synchronization can't bring one
in. And a line other than the dormant `1.x.x` and `0.1.x` takes changes only
through a pull request whose `signed-landing` check passes. Pushing the PR's
head to the line as a fast-forward, which was how earlier synchronizations
could land, is refused. Once its checks and review pass:

```sh
gh pr checks <pr>
gh pr merge <pr> --merge
```

If GitHub reports a conflict because the branch has moved, merge the branch
into the synchronization branch, sign that merge too, and run the checks
again. Other PRs into the branch
are squashed into one signed commit by a maintainer and squash-merged, and a
promotion lands on `main` the same way: GitHub makes one commit on the
branch, with the signed commit's message, and no merge commit. A promotion from `3.x.x` or
`3.0.x` can't be merged as it is: they hold three unsigned commits from
September 2026 (`1bcd61e1`, `72e099bc`, `6ed2250b`), which `main` would
refuse. So the branch reads behind `main` from each promotion until its
synchronization lands, and its ahead count keeps growing.
`git diff origin/main origin/<branch>` shows what really differs. A kept merge
base doesn't make every synchronization clean: a line the branch changed
again after the promotion's cutoff still conflicts with the promotion's copy.
Keep the branch's side unless the promotion edited that line.

For 3.1.0 and 3.0.0 this step merges the released `main` (`b9187551`, #783)
into `3.x.x`, and `main` at `b9579c67` into `3.0.x`. That commit is 3.0.0's
promotion (#778) plus #781, before 3.1.0's, because a 3.0 patch branch must
not take the 3.1 dual writer. Both branches gain this guide, the README banner
and #781's disposition-poll change. `3.0.x` also gains #781's tokio update,
and `3.x.x` the released 3.0.0 notes in place of its pre-release copy. The
next release from either branch must not drop them.

For 3.1.1 this step merges the released `main` back into `3.x.x`. It brings
only the promotion's edits: the release date and the fix PRs' numbers in the
3.1.1 notes, and this guide's 3.1.1 record. `3.0.x` takes nothing from it, since 3.1.1 is a 3.1
release.

For 3.1.2 this step merges the released `main` back into `3.x.x`. It brings
only the promotion's edits: the release date and the version bump's CI and
L3 results in the 3.1.2 notes, and this guide's 3.1.2 record. `3.0.x` takes
nothing from it.

That synchronization was not made, so for 3.1.3 this step is 3.1.2's too.
It merges the released `main` back into `3.x.x` and brings both promotions'
edits: the release dates and the version bumps' CI and L3 results in the
3.1.2 and 3.1.3 notes, and this guide's records of the two. `3.0.x` takes
nothing from it.

#826, the 3.1.1 synchronization, was squashed like the earlier ones, so
`3.x.x`'s merge base with `main` stayed at `v1.1.0`. Merge commit
`b51ac732`, landed by fast-forward as a synchronization then could, corrects that: it
has `main` at `60467262` as a parent and changes no file. It takes its tree
from `3.x.x`, as `git merge -s ours` does, because #826's `d0c649b4` already
had `60467262`'s exact tree. Use `-s ours` only when a commit on the branch
has the `main` commit's exact tree, so that
`git diff <main-commit> <that-commit>` prints nothing. Otherwise it marks
`main`'s changes as merged without taking them, as it would on `3.0.x`, which
doesn't hold 3.1. `3.0.x` and `2.x.x` keep `v1.1.0` as their merge base with
`main` for now.

For 2.0.0 this step is required: PR #246 contains promotion fixes and the
consolidated metadata that were not yet on `2.x.x`. Until this synchronization
lands, the old 2.0.2 metadata on that branch is not a published release.
Bring those fixes and the 2.0.0 release record back before selecting the next
version. Start the next pending notes separately and retain published notes.
