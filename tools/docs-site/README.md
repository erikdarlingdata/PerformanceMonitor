# Darling docs on erikdarling.com

Audience: the person who cuts a release or publishes a docs fix.

`publish_darling_docs.py` copies the Darling operator pages in `docs/darling/` to erikdarling.com. It makes one WordPress page for `docs/darling/README.md` and one child page for each page that the README lists. The pages are generated from the repo, so the site and the repo cannot drift. The script uses only the Python standard library. It needs `git` and the GitHub CLI (`gh`, signed in).

## What the script does

1. Reads `docs/darling/README.md` and every page it links to, at the git ref that you give. It reads with `git show`, so your working tree does not matter.
2. Renders each page with GitHub's own renderer (`gh api markdown`). Tables, code blocks and headings look as they do on GitHub.
3. Fixes the links:
   - A link to another page in `docs/darling` goes to that page on the site, with its `#anchor` if it has one. Each heading on the site has the same id that GitHub uses, so these anchors work.
   - A link to any other file in the repo goes to that file on GitHub, at the same ref.
   - The script prints a `WARNING` for a link whose `#anchor` is not a heading on the target page.
4. Adds one line at the top of each page. For a tag ref it names the release, for example `v3.12.0`. For any other ref it says "the development build at" and a short commit id. The line also links to the page's source file on GitHub at that ref.
5. Creates or updates the pages. It finds each page by slug and parent. A second run updates the same pages and never makes a copy. It only writes to the `darling-docs` page and its children.
6. Sets the excerpt and the Rank Math description of each page. Both are its first paragraph, cut at a word boundary to about 155 characters. The "Audience:" line is skipped.

The parent page has the slug `darling-docs` and is a child of page 13037 (slug `free-sql-server-performance-monitoring`). Each child has the slug of its file name without `.md`. The parent page also holds a list of every page with its second-level headings. It has no filter box, because no page on the site keeps inline script.

## Arguments

| Argument | Meaning |
|---|---|
| `--ref <git ref>` | The ref to read. Default `origin/dev`. Use the tag for a release. |
| `--credentials <path>` | The WordPress credentials JSON. Required, with no default, unless you use `--dry-run`. |
| `--status draft\|publish` | Default `draft`. A draft run does not unpublish a page that is already public. |
| `--dry-run` | Writes the HTML to the `--out` folder (default `darling-docs-html`) and calls no WordPress endpoint. |
| `--out <folder>` | The folder for the `--dry-run` HTML. |

The credentials file has the keys `site_url`, `username`, `application_password` and `author_id`. The script never prints a value from it.

## Release step

The site pages describe the latest release, not dev. After the tag exists, run:

    python tools/docs-site/publish_darling_docs.py --ref v3.12.0 --credentials <credentials file> --status publish

Then open two pages, add the section to the Feature Docs strip on page 13037, and submit the new URLs to IndexNow. The full list is step 12 of `.claude/skills/release-checklist/SKILL.md`.

To check the output first, run with `--dry-run` or with the default `--status draft`, and read the pages in the WordPress editor.

## Publish a docs fix between two releases

This section is about docs.erikdarling.com, the site that `.github/workflows/docs-site.yml` builds from `docs/`. A push to `main` deploys it, and nothing goes to `main` between two releases. The workflow can also deploy from a branch whose name starts with `docs-site/`.

1. Merge the fix to `dev` by pull request. Then the next release keeps it. If `release/<version>` is cut but not yet merged to `main`, merge the fix to that branch instead. Without this, the release deploys the old text again. The merge-back brings the fix to `dev`.
2. Check that the fix is true for the latest release, because the site describes that release and not `dev`.
3. Find the commit that the live site was built from. These two commands print the last deploy from `main` and the last deploy that was started by hand. Use the `headSha` of the later one:

       gh run list --workflow docs-site.yml --status success --event push --limit 1 --json createdAt,headBranch,headSha
       gh run list --workflow docs-site.yml --status success --event workflow_dispatch --limit 1 --json createdAt,headBranch,headSha

   Start from that commit and not from the release tag. A deploy replaces the whole site. For this reason, a branch from the tag removes the fixes that an earlier branch put live.
4. Create the branch and copy the fix to it:

       git fetch origin
       git switch -c docs-site/<name> <commit of the live site>
       git cherry-pick -x <commit of the fix>
       git push origin docs-site/<name>

5. Start the deploy:

       gh workflow run docs-site.yml --ref docs-site/<name>

6. When the run is green, open the changed page on docs.erikdarling.com and read the changed lines.
7. Keep the branch until the next release. The next docs fix starts from its commit.

The pages on erikdarling.com do not change in these steps. `publish_darling_docs.py` labels every ref that is not a tag as a development build, so do not publish a `docs-site/` branch there. Those pages get the fix with the next release.
