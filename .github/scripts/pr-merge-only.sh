#!/usr/bin/env bash
# #11282: exits 0 only when every commit after an approved head, up to a new head, merely merged the
# base branch in. The review workflow's decide job uses it to skip the follow-up pass for a push that
# added nothing of the author's. Any other answer, including a failed read, exits 1 so the follow-up
# runs, the same fail-toward-thorough direction the decide job takes everywhere.
#
# Usage: pr-merge-only.sh <approved-head> <new-head> <base-tip>   (three full 40-character hex SHAs)
# Run it inside a clone that holds the three commits (a blobless fetch is enough: the merge check
# fetches the few blobs it needs). The workflow runs the BASE branch's copy of this file, never the
# pull request's, so the pull request cannot change what counts as "merge-only".
#
# The commits walked are the first-parent chain approved..new. Each one must
#   - be a merge of exactly two parents, the first being the approved head (or the commit before),
#   - take its second parent from the base branch (an ancestor of <base-tip>), and
#   - carry exactly the tree `git merge-tree --write-tree <first> <second>` computes, which is a clean
#     merge with nothing added: a conflict resolved by hand, an extra edit folded into the merge, or
#     a merge that dropped something all give another tree.
# A chain of more than 20 commits is "not merge-only" without a check of any: each commit costs a few git
# calls and the decide job has a few minutes, so a long chain would run it out of time and skip the review
# (a follow-up pass is the safe answer, and 20 base merges in one push is not a normal push).
# An ordinary commit, a force-push (the approved head is not an ancestor of the new head), a
# commit this clone does not hold, and any git command that fails all end in "not merge-only".
set -u

no() { echo "not merge-only: $*"; exit 1; }

[ "$#" -eq 3 ] || no "usage: pr-merge-only.sh <approved-head> <new-head> <base-tip>"
sha_re='^[0-9a-f]{40}$'
for s in "$1" "$2" "$3"; do
  [[ "$s" =~ $sha_re ]] || no "an argument is not a full 40-character hex SHA"
done
approved=$1; new=$2; base=$3

for s in "$approved" "$new" "$base"; do
  git cat-file -e "$s^{commit}" 2>/dev/null || no "commit ${s:0:12} is not in this clone"
done
[ "$approved" != "$new" ] || no "the new head is the approved head: no push to cover"
git merge-base --is-ancestor "$approved" "$new" 2>/dev/null \
  || no "the approved head ${approved:0:12} is not an ancestor of ${new:0:12} (a force-push or rebase)"

chain=$(git rev-list --first-parent --reverse "$approved..$new") || no "the commits cannot be listed"
[ -n "$chain" ] || no "no commit between the two heads"
max_chain=20
count=$(printf '%s\n' "$chain" | wc -l)
[ "$count" -le "$max_chain" ] || no "the push holds $count commits, more than the $max_chain this check walks"

prev=$approved
while IFS= read -r c; do
  line=$(git rev-list --parents -n 1 "$c") || no "the parents of ${c:0:12} cannot be read"
  read -r _ p1 p2 extra <<<"$line"
  [ "${p1:-}" = "$prev" ] || no "${c:0:12} does not continue from ${prev:0:12}"
  [ -n "${p2:-}" ] && [ -z "${extra:-}" ] || no "${c:0:12} is not a merge of two parents"
  git merge-base --is-ancestor "$p2" "$base" 2>/dev/null \
    || no "the merged parent ${p2:0:12} of ${c:0:12} is not on the base branch"
  want=$(git merge-tree --write-tree "$p1" "$p2" 2>/dev/null) \
    || no "merging ${p2:0:12} into ${p1:0:12} is not a clean merge"
  want=${want%%$'\n'*}
  have=$(git rev-parse "$c^{tree}") || no "the tree of ${c:0:12} cannot be read"
  [ -n "$want" ] && [ "$want" = "$have" ] \
    || no "${c:0:12} holds more than the clean merge of ${p2:0:12} into ${p1:0:12}"
  prev=$c
done <<<"$chain"

[ "$prev" = "$new" ] || no "the walk did not end at the new head"
echo "merge-only: every commit from ${approved:0:12} to ${new:0:12} is a clean merge of the base branch"
exit 0
