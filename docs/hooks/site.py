"""MkDocs hook: adds pages from outside docs/, builds the nav and rewrites repo links."""

import logging
import posixpath
import re
import subprocess
from pathlib import Path, PurePosixPath
from urllib.parse import unquote

from mkdocs.structure.files import File

log = logging.getLogger("mkdocs.hooks.site")

ROOT = Path(__file__).resolve().parents[2]
GITHUB = "https://github.com/erikdarlingdata/PerformanceMonitor"
RAW = "https://raw.githubusercontent.com/erikdarlingdata/PerformanceMonitor/main"
IMAGES = (".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp")
INDEX = "docs/README.md"
CODEMAP = "codemap.html"

# Site page: (repo source, nav title)
VIRTUAL = {
    "index.md": ("README.md", "Home"),
    "documentation-index.md": (INDEX, "Documentation index"),
    "darling-operator-guide.md": ("Darling/README.md", "Darling operator guide"),
    "darling/helm.md": ("Darling/helm/performancemonitor-darling/README.md", "Darling Helm chart"),
    "darling/compose-secrets.md": ("Darling/compose/secrets/README.md", "Darling Compose secrets"),
    "darling/agents-example.md": ("Darling/AGENTS.example.md", "Darling agent instructions example"),
    "exporter.md": ("Exporter/README.md", "Exporter"),
    "changelog.md": ("CHANGELOG.md", "Changelog"),
}

BULLET = re.compile(r"^- \[(?P<title>[^\]]+)\]\((?P<path>[^)#]+)(?P<anchor>#[^)]*)?\)")

LINK = re.compile(
    r"""
      ^[ ]*(?P<fence>`{3,}|~{3,}).*?^[ ]*(?P=fence)[`~]*[ ]*$
    | (?<!`)(?P<ticks>`+)(?!`)(?:(?!\n[ ]*\n).)+?(?<!`)(?P=ticks)(?!`)
    | (?P<inline>\]\()(?P<inline_url>[^)\s]+)(?=[)\s])
    | (?P<ref>^[ ]{0,3}\[[^\]\n]+\]:[ ]+)(?P<ref_url>\S+)
    | (?P<attr>\b(?:src|href)=")(?P<attr_url>[^"]+)
    """,
    re.M | re.S | re.X,
)

HTML_LINK = re.compile(r'(?P<attr>\b(?:src|href)=")(?P<url>[^"]+)')
FENCE = re.compile(r"(`{3,}|~{3,})")
ITEM = re.compile(r"( {0,3})([-*+]|\d{1,9}[.)])( {1,4})(?=\S)")

tracked = set()
folders = set()


def source_of(src_uri):
    return VIRTUAL[src_uri][0] if src_uri in VIRTUAL else f"docs/{src_uri}"


def on_config(config):
    # git's list is case-exact on every OS, unlike a file system check.
    listing = subprocess.run(
        ["git", "ls-files", "-z"], cwd=ROOT, check=True, capture_output=True
    ).stdout.decode("utf-8")
    tracked.update(filter(None, listing.split("\0")))
    for path in tracked:
        folders.update(str(parent) for parent in PurePosixPath(path).parents)

    config.nav = build_nav((ROOT / INDEX).read_text(encoding="utf-8"), config.exclude_docs)
    return config


def build_nav(index, excluded):
    nav = [{VIRTUAL["index.md"][1]: "index.md"}]
    seen = {"index.md"}
    section = None
    for line in index.splitlines():
        if line.startswith("## "):
            section = []
            nav.append({line[3:].strip(): section})
            continue
        bullet = BULLET.match(line)
        # A nav entry cannot carry an anchor. The page has its own bullet.
        if section is None or not bullet or bullet["anchor"]:
            continue
        path = bullet["path"]
        if path.endswith("/"):
            pages = folder_pages(path)
            seen.update(uri for page in pages for uri in page.values())
            section.append({bullet["title"]: pages})
        elif path not in seen:
            seen.add(path)
            section.append({bullet["title"]: path})
    more = [{title: uri} for uri, (_, title) in VIRTUAL.items() if uri not in seen]
    # The index page itself is in the nav as documentation-index.md.
    rest = {p[len("docs/"):] for p in tracked if p.startswith("docs/") and p.endswith(".md")}
    rest = {uri for uri in rest if not (excluded and excluded.match_file(uri))}
    more += [{heading(uri): uri} for uri in sorted(rest - seen - {"README.md"})]
    return [entry for entry in nav if all(entry.values())] + [{"More": more}]


def heading(uri):
    text = (ROOT / "docs" / uri).read_text(encoding="utf-8")
    title = re.search(r"^# +(.+?) *$", text, re.M)
    return title[1].replace("`", "") if title else uri


def folder_pages(folder):
    names = [Path(p).stem for p in tracked if p.startswith(f"docs/{folder}") and p.endswith(".md")]
    names.sort(key=lambda name: [int(n) for n in re.findall(r"\d+", name)], reverse=True)
    return [{name: f"{folder}{name}.md"} for name in names]


def on_files(files, config):
    files.remove(files.get_file_from_path("README.md"))
    for src_uri, (source, _) in VIRTUAL.items():
        files.append(File.generated(config, src_uri, abs_src_path=str(ROOT / source)))

    # MkDocs copies an HTML file as it is, so its links are rewritten here.
    old = files.get_file_from_path(CODEMAP)
    pages = site_pages(files)

    def replace(match):
        return match["attr"] + resolve(match["url"], source_of(CODEMAP), old, pages, True)

    html = HTML_LINK.sub(replace, old.content_string)
    files.remove(old)
    files.append(File.generated(config, CODEMAP, content=html))
    return files


def site_pages(files):
    return {source_of(f.src_uri): f for f in files if f.src_uri.endswith((".md", ".html"))}


def on_page_markdown(markdown, page, config, files):
    source = source_of(page.file.src_uri)
    page.edit_url = f"{GITHUB}/edit/main/{source}"
    pages = site_pages(files)

    def replace(match):
        for kind in ("inline", "ref", "attr"):
            if match[kind]:
                url = resolve(match[f"{kind}_url"], source, page.file, pages, kind == "attr")
                return match[kind] + url
        return match[0]

    return indent_lists(LINK.sub(replace, markdown))


def resolve(url, source, file, pages, is_html):
    if url.startswith(("#", "/")) or re.match(r"[a-zA-Z][a-zA-Z0-9+.-]*:", url):
        return url
    path, hash_mark, anchor = url.partition("#")
    suffix = hash_mark + anchor
    target = posixpath.normpath(posixpath.join(posixpath.dirname(source), path))
    name = unquote(target)
    if source.startswith("docs/changelog/") and name not in tracked and unquote(path) in tracked:
        # The release notes write some links from the repo root, as CHANGELOG.md does.
        target, name = path, unquote(path)
    if name in pages:
        if is_html:  # MkDocs does not convert paths inside raw HTML.
            return pages[name].url_relative_to(file) + suffix
        start = posixpath.dirname(file.src_uri) or "."
        return posixpath.relpath(pages[name].src_uri, start) + suffix
    if name in tracked:
        if name.lower().endswith(IMAGES):
            return f"{RAW}/{target}"
        return f"{GITHUB}/blob/main/{target}{suffix}"
    if name in folders:
        return f"{GITHUB}/tree/main/{target}{suffix}"
    log.warning("%s links to '%s', which is not in the repository", source, url)
    return url


def indent_lists(markdown):
    """Re-indent list content to the 4 spaces a level that Python-Markdown needs.

    GitHub accepts content aligned with the item text, and a list right after a paragraph.
    """
    out = []
    items = []  # content column of each open list item
    fence = None
    after_marker = False
    block_is_list = False  # the lines since the last blank one start with a list item
    for line in markdown.splitlines():
        text = line.lstrip(" ")
        column = len(line) - len(text)
        base = items[-1] if items else 0
        if fence:
            out.append((" " * 4 * len(items) + line[min(column, base):]) if text else "")
            if text.startswith(fence) and not text.strip(fence[0] + " "):
                fence = None
            continue
        if not text:
            out.append("")
            after_marker = False
            continue

        follows_text = bool(out and out[-1])
        if not follows_text:
            block_is_list = False
        depth = len(items)
        open_items = [content for content in items if content <= column]
        inner = open_items[-1] if open_items else 0
        item = ITEM.match(line[inner:])
        opens_fence = FENCE.match(text)
        starts_block = item or opens_fence or text.startswith(("#", "|", ">", "<"))
        if len(open_items) < depth and follows_text and not starts_block:
            open_items = items  # a wrapped line of the item's paragraph
            inner = column
        items = open_items
        level = len(items)

        if item:
            new_list = level == depth
            interrupts = follows_text and new_list and not after_marker
            if interrupts and item[2][0].isdigit() and item[2][:-1] != "1":
                item = None
            elif interrupts or (follows_text and not block_is_list):
                out.append("")
        if item:
            marker = item[2].replace(")", ".")
            out.append(" " * 4 * level + marker + " " + line[inner + item.end():])
            items = items + [inner + item.end()]
            after_marker = block_is_list = True
            continue

        content = line[inner:]
        if re.match(r"#+[^#\s]", content):
            content = "\\" + content  # Python-Markdown reads "#123" at a line start as a heading
        out.append(" " * 4 * level + content)
        after_marker = False
        if opens_fence and column - inner < 4:
            fence = opens_fence[1]
    return "\n".join(out) + "\n"
