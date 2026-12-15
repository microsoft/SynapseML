#!/usr/bin/env python3
"""
SynapseML Version Bump Script — Context-Anchored Substitution

Replaces SynapseML version strings ONLY when they appear within a known
SynapseML-specific context. A bare version number like "1.1.0" is NEVER
blindly replaced — every replacement must be anchored by surrounding text
that proves it refers to SynapseML (e.g., "synapseml_2.13:1.1.0").
R archive versions must belong to a complete SynapseML archive name.
Development build identifiers such as "1.1.0-16-abcdef01-SNAPSHOT" name a
snapshot rather than a release, so they are never replaced.

Designed for fully unattended automated releases. The script will FAIL
rather than make an ambiguous replacement.

Requires POSIX descriptor APIs (Linux or macOS); use WSL on Windows.

Usage:
    python scripts/bump-version.py --from 1.1.0 --to 1.1.1 --dry-run
    python scripts/bump-version.py --from 1.1.0 --to 1.1.1
    python scripts/bump-version.py --finalize-docs --to 1.1.1

Documentation recovery validates the current source version and complete HEAD
ancestry before finalizing the new, uncommitted snapshot. Unrelated runtime
branches and reflogs do not govern this snapshot's history. Recovery does not
rerun the version bump, notebook conversion, or Docusaurus. Add --dry-run to
validate without writing.
"""

import argparse, errno, os, re, stat, sys
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional, Tuple

# This script prints non-ASCII status glyphs. On a non-UTF-8 console (the
# Windows cp1252 default) that raises UnicodeEncodeError *after* files have
# already been rewritten, leaving a half-applied bump behind a non-zero exit.
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(encoding="utf-8", errors="replace")

# ── Context patterns ───────────────────────────────────────────────────────────
# SELF-ANCHORED: pattern contains SynapseML-identifying text. Safe anywhere.
SELF_ANCHORED = [
    "synapseml_2.12:{V}",
    "synapseml_2.13:{V}",
    "synapseml_2.13:{V}-spark4.0",
    "synapseml_2.13:{V}-spark4.1",
    "synapseml_2.13:{V}-spark4.3",
    "synapseml-deep-learning_2.12:{V}",
    "synapseml-deep-learning_2.13:{V}-spark4.0",
    "synapseml-deep-learning_2.13:{V}-spark4.1",
    "synapseml-deep-learning_2.13:{V}-spark4.3",
    "synapseml=={V}",
    "synapseml:{V}",
    "SynapseMLExamplesv{V}.dbc",
    "SynapseML/v{V}",
    "SynapseML/tree/v{V}",
    "v{V}-spark4.0",
    "v{V}-spark4.1",
    "v{V}-spark4.3",
    "SynapseML v{V}",
    "SynapseML {V}",
    "SYNAPSEML_VERSION={V}",
    'SYNAPSEML_VERSION="{V}"',
    'SYNAPSEML_VERSION", "{V}"',
    'SYNAPSEML_VERSION="{V}-spark4.1"',
    'SYNAPSEML_VERSION", "{V}-spark4.1"',
    'SYNAPSEML_VERSION="{V}-spark4.3"',
    'SYNAPSEML_VERSION", "{V}-spark4.3"',
    "mmlspark/release:{V}",
    "/docs/{V}/",
    "version-{V}-blue",
]

VERIFY_R_CODEGEN = (
    "core/src/test/scala/com/microsoft/azure/synapse/ml/codegen/VerifyRCodegen.scala"
)

# LINE-ANCHORED: pattern + keyword must co-exist on the same line.
LINE_ANCHORED = [
    ("--version {V}", ["SynapseML"]),
    ('% "{V}"', ["synapseml"]),
    ('% "{V}-spark4.0"', ["synapseml"]),
    ('% "{V}-spark4.1"', ["synapseml"]),
    ('% "{V}-spark4.3"', ["synapseml"]),
    ("{V} version for", ["spark", "Spark"]),
    ("`{V}` tag", ["mmlspark"]),
]

# FILE-ANCHORED: pattern only safe in specific files.
FILE_ANCHORED = [
    ('version = "{V}"', ["website/docusaurus.config.js", VERIFY_R_CODEGEN]),
    ('version: "{V}"', ["website/docusaurus.config.js"]),
    ('const version = "{V}";', ["website/src/installArtifacts.js"]),
    (
        "<version>{V}-spark4.1</version>",
        [
            "docs/Explore Algorithms/Deep Learning/ONNX.md",
            "website/docs/Explore Algorithms/Deep Learning/ONNX.md",
        ],
    ),
    (
        "<version>{V}-spark4.3</version>",
        [
            "docs/Explore Algorithms/Deep Learning/ONNX.md",
            "website/docs/Explore Algorithms/Deep Learning/ONNX.md",
        ],
    ),
    ('pythonizedVersion = "{V}",', [VERIFY_R_CODEGEN]),
    ('rVersion = "{V}",', [VERIFY_R_CODEGEN]),
    ("{V}-python3.12-", ["pipeline.yaml"]),
    ("{V}-python3.13-", ["pipeline.yaml"]),
    ("{V}-python3.15-", ["pipeline.yaml"]),
]

# ── Denylists and allowlists ──────────────────────────────────────────────────
DENYLIST_DIRS = {
    ".git",
    ".docusaurus",
    "node_modules",
    "target",
    ".idea",
    ".vscode",
    "__pycache__",
    ".metals",
    ".bloop",
    "versioned_docs",
    "versioned_sidebars",
    "build",
    "dist",
    # Matched by basename at any depth. Review artifacts are immutable evidence,
    # and their growing file set cannot be listed in DENYLIST_PATHS.
    "reviews",
}
DENYLIST_FILES = {
    "CHANGELOG.md",
    "CHANGES.md",
    "bump-version.py",
    "test_bump_version.py",
    "package.json",
    "package-lock.json",
    "yarn.lock",
    "versions.json",
}
# Repo-relative posix file/directory paths whose basenames are too common to denylist
# safely -- the release README documents the version conventions using real
# shipped versions, which must never be rewritten, but "README.md" as a
# basename would also exclude the root README, which does need bumping.
DENYLIST_PATHS = {
    ".github/workflows/release-notes.yml",
    ".github/workflows/release-prepare.yml",
    ".github/workflows/release-tag-spark.yml",
    ".github/workflows/release-tag.yml",
    # Tooling and regression fixtures describe fixed historical and future releases.
    "scripts/release",
    "website/test",
}
ALLOWED_EXTENSIONS = {
    ".md",
    ".sbt",
    ".scala",
    ".csproj",
    ".fsproj",
    ".props",
    ".ipynb",
    ".py",
    ".json",
    ".yaml",
    ".yml",
    ".xml",
    ".txt",
    ".cfg",
    ".toml",
    ".sh",
    ".bash",
    ".ps1",
    ".rst",
    ".html",
    ".htm",
    ".js",
    ".jsx",
    ".ts",
    ".tsx",
    ".mjs",
}
ALLOWED_NAMES = {"Dockerfile", "start", "Makefile"}

EXPECTED_FILES = {
    "README.md",
    "start",
    "docs/Get Started/Install SynapseML.md",
    "docs/Reference/Docker Setup.md",
    "docs/Reference/Dotnet Setup.md",
    "docs/Reference/R Setup.md",
    "docs/Reference/Quickstart - LightGBM in Dotnet.md",
    "docs/Explore Algorithms/Deep Learning/Getting Started.md",
    "docs/Explore Algorithms/Other Algorithms/Cyber ML.md",
    "docs/Explore Algorithms/Regression/Quickstart - Train Regressor.ipynb",
    "tools/docker/demo/Dockerfile",
    "tools/docker/demo/README.md",
    "tools/docker/demo/init_notebook.py",
    "tools/docker/minimal/Dockerfile",
    "website/docusaurus.config.js",
    "website/src/installArtifacts.js",
}

# ── Helpers ────────────────────────────────────────────────────────────────────

# sbt-dynver development versions: <release>-<commits>-<sha>[-<date>-<time>]-SNAPSHOT.
SNAPSHOT_BUILD_SUFFIX = re.compile(
    r"[-+][0-9]+-[0-9a-f]{7,40}(?:[-+][0-9]{8}-[0-9]{4})?-SNAPSHOT(?![\w.-])"
)


def _bare_regex(version):
    return re.compile(r"(?<![\d.])" + re.escape(version) + r"(?!\d|\.\d)")


def _template_regex(template, version):
    parts = template.split("{V}")
    if len(parts) == 2:
        return re.compile(
            re.escape(parts[0]) + re.escape(version) + re.escape(parts[1])
        )
    return re.compile(re.escape(parts[0]) + re.escape(version))


def _skip_dir(name):
    return name in DENYLIST_DIRS or name.startswith(".")


def _denylisted_path(rel):
    return any(path.as_posix() in DENYLIST_PATHS for path in (rel, *rel.parents))


def _skip_file(rel):
    if rel.name in DENYLIST_FILES:
        return True
    if _denylisted_path(rel):
        return True
    for p in rel.parts:
        if p in DENYLIST_DIRS:
            return True
    return rel.suffix not in ALLOWED_EXTENSIONS and rel.name not in ALLOWED_NAMES


class UnsafeRootedPath(ValueError):
    pass


class UnsupportedPlatformError(RuntimeError):
    pass


SAFE_DIR_FD_ERROR = (
    "Race-safe rooted file operations require dir_fd, fwalk, fchdir, "
    "O_DIRECTORY, and O_NOFOLLOW support on this platform."
)
UNSAFE_OPEN_ERRNOS = {errno.ELOOP, errno.ENOTDIR, errno.EMLINK, errno.EISDIR}


def _supports_safe_dir_fd():
    return (
        hasattr(os, "supports_dir_fd")
        and os.open in os.supports_dir_fd
        and hasattr(os, "fwalk")
        and hasattr(os, "fchdir")
        and hasattr(os, "O_NOFOLLOW")
        and hasattr(os, "O_DIRECTORY")
    )


def _root_open_flags():
    if not _supports_safe_dir_fd():
        raise UnsupportedPlatformError(SAFE_DIR_FD_ERROR)
    root_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    if hasattr(os, "O_CLOEXEC"):
        root_flags |= os.O_CLOEXEC
    return root_flags


def _open_root(root):
    root = Path(root)
    flags = _root_open_flags()
    if hasattr(os, "O_NOFOLLOW_ANY"):
        return os.open(root, (flags & ~os.O_NOFOLLOW) | os.O_NOFOLLOW_ANY)

    parts = root.parts[1:] if root.anchor else root.parts
    parent_flags = flags | getattr(os, "O_PATH", 0)
    current_fd = os.open(root.anchor or ".", parent_flags if parts else flags)
    try:
        # O_NOFOLLOW protects only the final component of each open.
        for index, part in enumerate(parts):
            next_fd = os.open(
                part,
                flags if index == len(parts) - 1 else parent_flags,
                dir_fd=current_fd,
            )
            os.close(current_fd)
            current_fd = next_fd
        return current_fd
    except BaseException:
        os.close(current_fd)
        raise


@contextmanager
def _root_directory(root, root_fd=None):
    fd = _open_root(root) if root_fd is None else os.dup(root_fd)
    try:
        yield fd
    finally:
        os.close(fd)


def _run_in_directory(cmd, fd, **kwargs):
    """Set child cwd by descriptor; preexec_fn requires this CLI to be single-threaded."""
    import subprocess

    def enter_directory():
        try:
            os.fchdir(fd)
            os.close(fd)
        except OSError as e:
            os.write(2, f"Cannot enter working directory: {e}\n".encode("utf-8"))
            os._exit(126)

    return subprocess.run(
        cmd,
        preexec_fn=enter_directory,
        pass_fds=(fd,),
        capture_output=True,
        text=True,
        **kwargs,
    )


def _safe_open_relative(root, rel, flags, mode=0, *, root_fd):
    rel = Path(rel)
    if rel.is_absolute() or any(part in ("", ".", "..") for part in rel.parts):
        raise UnsafeRootedPath(f"Unsafe relative path: {rel}")

    parts = rel.parts
    if not parts:
        raise UnsafeRootedPath("Empty relative path")

    root_flags = _root_open_flags()

    current_fd = os.dup(root_fd)
    try:
        for part in parts[:-1]:
            try:
                next_fd = os.open(
                    part,
                    root_flags,
                    dir_fd=current_fd,
                )
            except OSError as e:
                if e.errno not in UNSAFE_OPEN_ERRNOS:
                    raise
                raise UnsafeRootedPath(
                    f"Cannot open parent path: {Path(*parts[:-1])}: {e}"
                ) from e
            os.close(current_fd)
            current_fd = next_fd

        final_flags = flags | os.O_NOFOLLOW
        if hasattr(os, "O_NONBLOCK"):
            final_flags |= os.O_NONBLOCK
        if hasattr(os, "O_CLOEXEC"):
            final_flags |= os.O_CLOEXEC
        try:
            final_fd = os.open(
                parts[-1],
                final_flags,
                mode,
                dir_fd=current_fd,
            )
        except OSError as e:
            if e.errno not in UNSAFE_OPEN_ERRNOS:
                raise
            raise UnsafeRootedPath(f"Cannot open final path: {rel}: {e}") from e

        try:
            st = os.fstat(final_fd)
            if not stat.S_ISREG(st.st_mode):
                raise UnsafeRootedPath(f"Refusing non-regular file: {rel}")
            if flags & (os.O_WRONLY | os.O_RDWR) and st.st_nlink > 1:
                raise UnsafeRootedPath(f"Refusing file with multiple hard links: {rel}")
        except BaseException:
            os.close(final_fd)
            raise
        return final_fd
    finally:
        os.close(current_fd)


def _safe_read_bytes(root, rel, *, root_fd):
    fd = _safe_open_relative(root, rel, os.O_RDONLY, root_fd=root_fd)
    with os.fdopen(fd, "rb") as f:
        return f.read()


def _safe_write_bytes(root, rel, data, *, root_fd):
    fd = _safe_open_relative(
        root,
        rel,
        os.O_WRONLY,
        root_fd=root_fd,
    )
    try:
        os.ftruncate(fd, 0)
        with os.fdopen(fd, "wb", closefd=False) as f:
            f.write(data)
    finally:
        os.close(fd)


def _walk_files(root_fd, *, warn_symlinks=True):
    for dp, dn, fn, directory_fd in os.fwalk(".", dir_fd=root_fd):
        dn[:] = sorted(d for d in dn if not _skip_dir(d))
        for name in sorted(fn):
            rel = Path(dp) / name
            try:
                st = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
            except OSError as e:
                print(f"  WARNING: Cannot inspect {rel}: {e}", file=sys.stderr)
                continue
            if stat.S_ISLNK(st.st_mode):
                if warn_symlinks:
                    print(f"  WARNING: Skipping symlink: {rel}", file=sys.stderr)
                continue
            yield rel


def _find_files(root, *, root_fd):
    with _root_directory(root, root_fd) as fd:
        return sorted(root / rel for rel in _walk_files(fd) if not _skip_file(rel))


def _read(path, root, *, root_fd, quiet_binary=False):
    try:
        rel = path.relative_to(root)
        return _safe_read_bytes(root, rel, root_fd=root_fd).decode("utf-8")
    except UnicodeDecodeError as e:
        if not quiet_binary:
            print(f"  WARNING: {type(e).__name__}: {path}: {e}", file=sys.stderr)
        return None
    except (UnsafeRootedPath, OSError) as e:
        print(f"  WARNING: {type(e).__name__}: {path}: {e}", file=sys.stderr)
        return None


# ── Analysis ───────────────────────────────────────────────────────────────────


@dataclass
class Match:
    line_num: int
    line_text: str
    pattern: str
    start: int
    end: int


@dataclass
class FileResult:
    path: Path
    rel: Path
    content: str
    matches: list = field(default_factory=list)
    unanchored: list = field(default_factory=list)


def analyze(fp, rel, content, old_v, bare_re, self_a, line_a, file_a):
    res = FileResult(fp, rel, content)
    rel_str = rel.as_posix()
    lines = content.split("\n")
    archive_versions = {
        match.span(1)
        for match in re.finditer(
            r"(?<![\w.-])synapseml(?:-[a-z0-9]+)*-("
            + re.escape(old_v)
            + r")\.zip(?![\w-]|\.[\w-])",
            content,
        )
    }

    for m in bare_re.finditer(content):
        ln = content[: m.start()].count("\n") + 1
        lt = lines[ln - 1]
        if SNAPSHOT_BUILD_SUFFIX.match(content, m.end()):
            continue
        # A nearby SynapseML reference must not anchor another archive's version.
        if content.startswith(".zip", m.end()):
            if m.span() in archive_versions:
                res.matches.append(
                    Match(ln, lt.strip(), "SynapseML archive", m.start(), m.end())
                )
            else:
                res.unanchored.append((ln, lt.strip()))
            continue
        # Optional Spark 4.0 consumer examples retain their last published build.
        if rel_str == "website/src/installArtifacts.js" and re.fullmatch(
            r'const spark40Version = "[0-9]+\.[0-9]+\.[0-9]+";', lt.rstrip("\r")
        ):
            continue
        if rel.suffix == ".md" and (
            rel_str == "README.md" or rel_str.startswith(("docs/", "website/docs/"))
        ):
            spark40_coordinate = re.match(r"-spark4\.0(?!\w|\.\d)", content[m.end() :])
            spark40_python = content[: m.start()].endswith("synapseml==") and (
                "| [`spark4.0`]" in lt or '"pyspark>=4.0' in lt
            )
            if spark40_coordinate or spark40_python:
                continue
        anchored = False

        # Self-anchored: check a window around the match
        for tmpl, rx in self_a:
            ws = max(0, m.start() - 200)
            we = min(len(content), m.end() + 200)
            if rx.search(content[ws:we]):
                res.matches.append(Match(ln, lt.strip(), tmpl, m.start(), m.end()))
                anchored = True
                break

        if not anchored:
            for tmpl, rx, kws in line_a:
                if rx.search(lt) and any(k.lower() in lt.lower() for k in kws):
                    res.matches.append(
                        Match(
                            ln,
                            lt.strip(),
                            f"{tmpl} [line:{','.join(kws)}]",
                            m.start(),
                            m.end(),
                        )
                    )
                    anchored = True
                    break

        if not anchored:
            for tmpl, rx, files in file_a:
                if rx.search(lt) and rel_str in files:
                    res.matches.append(
                        Match(
                            ln,
                            lt.strip(),
                            f"{tmpl} [file:{rel_str}]",
                            m.start(),
                            m.end(),
                        )
                    )
                    anchored = True
                    break

        if not anchored:
            res.unanchored.append((ln, lt.strip()))

    return res


def apply(content, old_v, new_v, matches):
    for m in sorted(matches, key=lambda x: x.start, reverse=True):
        content = content[: m.start] + new_v + content[m.end :]
    return content


# ── Main ───────────────────────────────────────────────────────────────────────


def _detect_version(root, *, root_fd):
    """Auto-detect current SynapseML version from docusaurus.config.js."""
    cfg = root / "website" / "docusaurus.config.js"
    content = _read(cfg, root=root, root_fd=root_fd)
    if content is None:
        sys.exit(
            "Error: cannot auto-detect version — website/docusaurus.config.js "
            "not found or unreadable."
        )
    m = re.search(r'let version\s*=\s*"([^"]+)"', content)
    if not m:
        sys.exit("Error: cannot parse version from website/docusaurus.config.js.")
    return m.group(1)


def _validate_version_bump(old_v, new_v):
    """Validate version format and bump direction."""
    vp = re.compile(r"^\d+\.\d+\.\d+$")
    if not vp.match(old_v):
        sys.exit(f"Error: current version '{old_v}' is not X.Y.Z format.")
    if not vp.match(new_v):
        sys.exit(
            f"Error: target version '{new_v}' is not X.Y.Z format. "
            "SynapseML OSS uses exactly 3 components (e.g., 1.1.3)."
        )
    if old_v == new_v:
        sys.exit(f"Error: current version is already {old_v}.")

    old_parts = tuple(int(x) for x in old_v.split("."))
    new_parts = tuple(int(x) for x in new_v.split("."))
    if new_parts <= old_parts:
        sys.exit(f"Error: target version {new_v} is not greater than current {old_v}.")


def _open_docs_directory(parent_fd, name, *, parent=""):
    try:
        return os.open(name, _root_open_flags(), dir_fd=parent_fd)
    except OSError as e:
        if e.errno not in UNSAFE_OPEN_ERRNOS:
            raise
        raise UnsafeRootedPath(
            f"Cannot safely open '{Path(parent) / name}' as a real docs directory "
            f"(symlinks are refused): {e}"
        ) from e


def _open_website(root_fd, *, require_docs):
    website_fd = _open_docs_directory(root_fd, "website")
    try:
        try:
            docs_fd = _open_docs_directory(website_fd, "docs", parent="website")
        except FileNotFoundError:
            if require_docs:
                raise
        else:
            os.close(docs_fd)
    except BaseException:
        os.close(website_fd)
        raise
    return website_fd


def _run_convert_notebooks(root, dry_run, *, root_fd):
    """Run sbt convertNotebooks to generate website/docs/ from source notebooks."""
    import subprocess

    cmd = ["sbt", "convertNotebooks"]
    if dry_run:
        print(f"[DRY RUN] Would run: {' '.join(cmd)} (in {root})")
        return True
    print("Running sbt convertNotebooks (generates website/docs/ from source)...")
    with _root_directory(root, root_fd) as fd:
        try:
            os.close(_open_website(fd, require_docs=False))
            r = _run_in_directory(cmd, fd)
        except (OSError, subprocess.SubprocessError) as e:
            print(f"ERROR: sbt convertNotebooks could not start: {e}", file=sys.stderr)
            return False
    if r.returncode != 0:
        print(
            f"ERROR: sbt convertNotebooks failed:\n{r.stderr[-2000:]}", file=sys.stderr
        )
        return False
    print("✓ website/docs/ generated from notebooks.")
    return True


def _finalize_versioned_docs(root, new_v, dry_run=False, *, root_fd):
    """Keep the new release installation guide independent of moving snapshots."""
    guide = Path(
        "website",
        "versioned_docs",
        f"version-{new_v}",
        "Get Started",
        "Install SynapseML.md",
    )
    try:
        fd = _safe_open_relative(root, guide, os.O_RDONLY, root_fd=root_fd)
    except (FileNotFoundError, UnsafeRootedPath) as error:
        raise ValueError(
            f"new versioned installation guide is missing or linked: {error}"
        ) from error
    with os.fdopen(fd, "rb") as handle:
        if os.fstat(handle.fileno()).st_nlink != 1:
            raise ValueError("new versioned installation guide is missing or linked")
        data = handle.read()
    # Normalize newlines as a text-mode read would.
    content = data.decode("utf-8").replace("\r\n", "\n").replace("\r", "\n")
    released, count = re.subn(
        r"^## Latest master snapshot[ \t]*\n.*?(?=^## |\Z)",
        "",
        content,
        flags=re.MULTILINE | re.DOTALL,
    )
    if count > 1 or "master_version3.svg" in released:
        raise ValueError(
            "new versioned installation guide still uses a moving snapshot"
        )
    if count and not dry_run:
        _safe_write_bytes(root, guide, released.encode("utf-8"), root_fd=root_fd)


def _validate_docs_recovery(root, new_v, *, root_fd):
    """Admit only a current-version snapshot absent from current HEAD ancestry."""
    if not re.fullmatch(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", new_v):
        raise ValueError("documentation recovery target must use X.Y.Z format")
    cfg = Path("website", "docusaurus.config.js")
    try:
        os.close(_safe_open_relative(root, cfg, os.O_RDONLY, root_fd=root_fd))
    except (FileNotFoundError, UnsafeRootedPath) as error:
        raise ValueError(
            "current source version configuration is missing or linked"
        ) from error
    if new_v != _detect_version(root, root_fd=root_fd):
        raise ValueError(
            "documentation recovery target must equal the current source version"
        )

    def git_output(*arguments):
        result = _run_in_directory(
            ["git", "--no-replace-objects", "--no-pager", *arguments],
            root_fd,
            encoding="utf-8",
            env={**os.environ, "GIT_NO_LAZY_FETCH": "1", "GIT_TERMINAL_PROMPT": "0"},
        )
        if result.returncode:
            raise ValueError(
                "cannot verify local Git history: " + result.stderr.strip()[-2000:]
            )
        return result.stdout.strip()

    if Path(git_output("rev-parse", "--show-toplevel")).resolve() != root:
        raise ValueError("documentation recovery requires the Git worktree root")
    if git_output("rev-parse", "--is-shallow-repository") != "false":
        raise ValueError(
            "documentation recovery requires complete, non-shallow local Git history"
        )
    history = git_output(
        "log",
        "HEAD",
        "--full-history",
        "--format=%H",
        "--max-count=1",
        "--",
        f":(literal)website/versioned_docs/version-{new_v}",
        f":(literal)website/versioned_sidebars/version-{new_v}-sidebars.json",
    )
    if history:
        raise ValueError(
            "versioned snapshot already exists in current HEAD history; "
            "recovery only supports new, uncommitted snapshots"
        )


def _print_docs_recovery(root, new_v, *, convert=False, snapshot_created=False):
    """Print the remaining steps without recreating an existing snapshot."""
    snapshot = root / "website" / "versioned_docs" / f"version-{new_v}"
    sidebar = root / "website" / "versioned_sidebars" / f"version-{new_v}-sidebars.json"
    existing = snapshot_created or os.path.lexists(snapshot) or os.path.lexists(sidebar)
    print("Fix the reported issue, then run the remaining steps:")
    print(f'  cd "{root}"')
    if convert:
        print("  sbt convertNotebooks")
    if existing:
        print("  # Repair the existing snapshot if incomplete; do not recreate it.")
    else:
        print("  cd website")
        print(f"  npm exec -- docusaurus docs:version {new_v}")
        print("  cd ..")
    script = Path("scripts") / "bump-version.py"
    print(f"  python {script} --finalize-docs --to {new_v}")


def _run_docusaurus(root, new_v, dry_run, *, root_fd):
    """Create versioned docs snapshot via docusaurus (requires website/docs/)."""
    import subprocess

    website = root / "website"
    cmd = ["npm", "exec", "--", "docusaurus", "docs:version", new_v]
    if dry_run:
        print(f"[DRY RUN] Would run: {' '.join(cmd)} (in {website})")
        return True
    with _root_directory(root, root_fd) as fd:
        website_fd = None
        try:
            try:
                website_fd = _open_website(fd, require_docs=True)
            except FileNotFoundError as e:
                print(
                    f"ERROR: website/docs/ does not exist after convertNotebooks: {e}",
                    file=sys.stderr,
                )
                _print_docs_recovery(root, new_v, convert=True)
                return False
            print(f"Creating docs version snapshot: {new_v}...")
            r = _run_in_directory(cmd, website_fd)
        except (OSError, subprocess.SubprocessError) as e:
            print(
                f"ERROR: docusaurus docs:version could not start: {e}", file=sys.stderr
            )
            _print_docs_recovery(root, new_v)
            return False
        finally:
            if website_fd is not None:
                os.close(website_fd)
    if r.returncode != 0:
        print(f"ERROR: docusaurus docs:version failed:\n{r.stderr}", file=sys.stderr)
        _print_docs_recovery(root, new_v)
        return False
    try:
        _finalize_versioned_docs(root, new_v, root_fd=root_fd)
    except (OSError, ValueError) as error:
        print(
            f"ERROR: release documentation finalization failed: {error}",
            file=sys.stderr,
        )
        _print_docs_recovery(root, new_v, snapshot_created=True)
        return False
    print(f"✓ Docs version {new_v} created.")
    return True


def main():
    ap = argparse.ArgumentParser(
        description="Context-anchored SynapseML version bump.",
        epilog="""
The script performs the full version bump pipeline:
  1. Context-anchored find/replace of version strings in source files
  2. Post-condition verification (no stale versions, correct count)
  3. sbt convertNotebooks (generates website/docs/ with updated versions)
  4. docusaurus docs:version (snapshots versioned docs)
  5. Finalize the new versioned installation guide

Steps 3-5 can be skipped with --skip-docs.
Requires POSIX descriptor APIs (Linux or macOS); use WSL on Windows.
Recovery requires complete local Git history and rejects snapshots in HEAD ancestry.
Unrelated runtime branches and reflogs do not block recovery.

Examples:
    # Preview bump (auto-detects current version):
    python scripts/bump-version.py --to 1.1.3 --dry-run

    # Full bump including docs generation:
    python scripts/bump-version.py --to 1.1.3

    # Bump version strings only (skip sbt + docusaurus):
    python scripts/bump-version.py --to 1.1.3 --skip-docs

    # Override auto-detected current version:
    python scripts/bump-version.py --from 1.1.2 --to 1.1.3

    # Finish an existing, uncommitted snapshot after repairing a docs failure:
    python scripts/bump-version.py --finalize-docs --to 1.1.3
        """,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument(
        "--from",
        dest="old_version",
        default=None,
        help="Current version (auto-detected from docusaurus.config.js if omitted).",
    )
    ap.add_argument(
        "--to",
        dest="new_version",
        required=True,
        help="X.Y.Z target: greater than current for a bump, equal for --finalize-docs.",
    )
    ap.add_argument("--repo-root", dest="repo_root", default=".")
    ap.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview changes without modifying files.",
    )
    ap.add_argument(
        "--skip-docs",
        action="store_true",
        help="Skip sbt convertNotebooks and docusaurus docs:version steps.",
    )
    ap.add_argument(
        "--finalize-docs",
        action="store_true",
        help="Finalize only the current-version, uncommitted docs snapshot; supports --dry-run.",
    )
    ap.add_argument("--verbose", "-v", action="store_true")
    args = ap.parse_args()
    if args.finalize_docs and (
        args.old_version is not None or args.skip_docs or args.verbose
    ):
        ap.error(
            "--finalize-docs cannot be combined with --from, --skip-docs, or --verbose"
        )

    if not _supports_safe_dir_fd():
        ap.error(SAFE_DIR_FD_ERROR)

    root = Path(args.repo_root).resolve()
    if not root.is_dir():
        sys.exit(f"Error: '{root}' is not a directory.")
    try:
        root_fd = _open_root(root)
    except OSError as e:
        sys.exit(f"Error: cannot open repository root '{root}' safely: {e}")
    try:
        try:
            os.stat(".git", dir_fd=root_fd)
        except FileNotFoundError:
            sys.exit(f"Error: '{root}' has no .git — not a repo.")
        _bump(args, root, root_fd)
    except UnsafeRootedPath as e:
        sys.exit(
            f"Error: {e}\nCorrect the unsafe path and rerun this script "
            "without bypassing its checks."
        )
    except OSError as e:
        sys.exit(
            f"Error accessing repository files or docs directories: {e}\n"
            "If documentation generation is not needed, use --skip-docs."
        )
    finally:
        os.close(root_fd)


def _bump(args, root, root_fd):
    new_v = args.new_version.removeprefix("v")
    if args.finalize_docs:
        try:
            _validate_docs_recovery(root, new_v, root_fd=root_fd)
            _finalize_versioned_docs(root, new_v, dry_run=args.dry_run, root_fd=root_fd)
        except (OSError, ValueError) as error:
            sys.exit(f"Error: documentation recovery refused: {error}")
        if args.dry_run:
            print(f"[DRY RUN] Would finalize the new docs snapshot {new_v}.")
        else:
            print(
                f"Docs snapshot {new_v} finalized. Stage the finalized guide before committing."
            )
        return
    old_v = (
        args.old_version.removeprefix("v")
        if args.old_version
        else _detect_version(root, root_fd=root_fd)
    )

    _validate_version_bump(old_v, new_v)
    if not args.skip_docs:
        os.close(_open_website(root_fd, require_docs=False))

    # Build regexes
    bare_re = _bare_regex(old_v)
    self_a = [(t, _template_regex(t, old_v)) for t in SELF_ANCHORED]
    line_a = [(t, _template_regex(t, old_v), k) for t, k in LINE_ANCHORED]
    file_a = [(t, _template_regex(t, old_v), f) for t, f in FILE_ANCHORED]

    mode = "[DRY RUN] " if args.dry_run else ""
    print(f"{mode}Bumping: {old_v} -> {new_v}")
    print(f"Root: {root}")
    print(
        f"Patterns: {len(SELF_ANCHORED)} self + {len(LINE_ANCHORED)} line + {len(FILE_ANCHORED)} file anchored"
    )
    print()

    # Scan
    files = _find_files(root, root_fd=root_fd)
    print(f"Scanning {len(files)} files...")

    results = []
    all_unanchored = []
    for fp in files:
        rel = fp.relative_to(root)
        content = _read(fp, root=root, root_fd=root_fd)
        if content is None:
            continue
        r = analyze(fp, rel, content, old_v, bare_re, self_a, line_a, file_a)
        if r.matches or r.unanchored:
            results.append(r)
        for ln, lt in r.unanchored:
            all_unanchored.append((str(rel), ln, lt))

    # HARD FAIL on unanchored matches
    if all_unanchored:
        print("\n" + "!" * 70)
        print("FATAL: Version references found with NO SynapseML context anchor:")
        print("!" * 70)
        for path, ln, lt in all_unanchored:
            t = lt[:120] + "..." if len(lt) > 120 else lt
            print(f"  {path}:{ln}: {t}")
        print("\nCannot safely replace these. Add a context pattern or add")
        print("SynapseML-identifying text near the version in the source file.")
        sys.exit(1)

    # Manifest check
    modified = {r.rel.as_posix() for r in results if r.matches}
    missing = sorted(EXPECTED_FILES - modified)
    if missing:
        print("\n" + "!" * 70)
        print("WARNING: Expected files NOT updated:")
        print("!" * 70)
        for f in missing:
            try:
                fd = _safe_open_relative(root, f, os.O_RDONLY, root_fd=root_fd)
            except FileNotFoundError:
                status = "FILE MISSING"
            except (OSError, UnsafeRootedPath) as e:
                status = f"UNREADABLE OR REFUSED: {e}"
            else:
                os.close(fd)
                status = "exists, no version match"
            print(f"  {f}  ({status})")
        print()

    # Summary
    total = sum(len(r.matches) for r in results)
    changed = [r for r in results if r.matches]
    print("\n" + "=" * 60)
    print(f"{mode}{len(changed)} files, {total} context-anchored replacements:")
    print("=" * 60)
    for r in changed:
        print(f"\n  {r.rel}  ({len(r.matches)} replacements)")
        if args.verbose or args.dry_run:
            seen = set()
            for m in r.matches:
                k = (m.line_num, m.pattern)
                if k not in seen:
                    seen.add(k)
                    t = (
                        m.line_text[:100] + "..."
                        if len(m.line_text) > 100
                        else m.line_text
                    )
                    print(f"    L{m.line_num} [{m.pattern}]: {t}")
    if not changed:
        print("\n  No contextual matches. Is --from correct?")
    print()

    # Write
    if args.dry_run:
        print("No files modified. Run without --dry-run to apply.")
        if not args.skip_docs:
            _run_convert_notebooks(root, dry_run=True, root_fd=root_fd)
            _run_docusaurus(root, new_v, dry_run=True, root_fd=root_fd)
    else:
        fails = []
        for r in changed:
            new_content = apply(r.content, old_v, new_v, r.matches)
            try:
                _safe_write_bytes(
                    root, r.rel, new_content.encode("utf-8"), root_fd=root_fd
                )
            except (OSError, ValueError) as e:
                print(f"  ERROR writing {r.rel}: {e}", file=sys.stderr)
                fails.append(r.rel)
        if fails:
            print(
                f"ERROR: {len(fails)} writes failed. Inspect partial changes; "
                "preserve edits made before this bump."
            )
            sys.exit(1)

        # Post-condition verification
        old_re = _bare_regex(old_v)
        new_re = _bare_regex(new_v)
        existing_new_count = sum(len(list(new_re.finditer(r.content))) for r in changed)
        expected_new_count = total + existing_new_count
        new_count = 0
        stale = []
        for r in changed:
            written = _read(r.path, root=root, root_fd=root_fd)
            if written is None:
                stale.append((str(r.rel), "unreadable"))
                continue
            remaining = analyze(
                r.path, r.rel, written, old_v, old_re, self_a, line_a, file_a
            )
            if remaining.matches or remaining.unanchored:
                stale.append((str(r.rel), "old version still present"))
            new_count += len(list(new_re.finditer(written)))
        if stale:
            print("\n" + "!" * 70)
            print("Post-condition violated: old version still present")
            print("!" * 70)
            for path, reason in stale:
                print(f"  {path}: {reason}")
            print("\nInspect the changed files; preserve edits made before this bump.")
            sys.exit(1)
        if new_count != expected_new_count:
            print("\n" + "!" * 70)
            print(
                f"Post-condition violated: expected {expected_new_count} "
                f"new-version occurrences, found {new_count}"
            )
            print("!" * 70)
            print("\nInspect the changed files; preserve edits made before this bump.")
            sys.exit(1)
        print(
            f"✓ Post-condition verified: 0 stale selected versions, {total} replacements confirmed"
        )
        if existing_new_count:
            print(f"  {existing_new_count} already-current references preserved.")

        # ── Broad sweep: warn about old version in ANY text file ───────────
        scanned_set = {fp.relative_to(root) for fp in files}
        sweep_hits = []
        for rel in _walk_files(root_fd, warn_symlinks=False):
            rel_str = rel.as_posix()
            if (
                rel in scanned_set
                or rel.name in ("bump-version.py", "test_bump_version.py")
                or _denylisted_path(rel)
            ):
                continue
            text = _read(root / rel, root=root, root_fd=root_fd, quiet_binary=True)
            if text is None:
                continue
            hits = list(bare_re.finditer(text))
            if hits:
                sweep_hits.append((rel_str, len(hits)))
        if sweep_hits:
            print()
            print(
                "⚠ SWEEP WARNING: old version found in files NOT modified by this bump:"
            )
            for path, count in sorted(sweep_hits):
                print(f"  {path} ({count} occurrence{'s' if count != 1 else ''})")
            print("  These may be intentionally excluded (denylisted/unscanned),")
            print("  or may need a new context pattern. Review and update if needed.")

        print(f"\nDone! {len(changed)} files updated.")

        # ── Step 3: Generate docs and create versioned snapshot ──────────
        if not args.skip_docs:
            # Correct sequence: bump versions (done above) → convertNotebooks
            # (generates website/docs/ with new versions) → docusaurus snapshot
            try:
                if not _run_convert_notebooks(root, dry_run=False, root_fd=root_fd):
                    print("Version strings updated but convertNotebooks failed.")
                    _print_docs_recovery(root, new_v, convert=True)
                    sys.exit(1)
                if not _run_docusaurus(root, new_v, dry_run=False, root_fd=root_fd):
                    print(
                        "Version strings updated and docs generated, but documentation processing failed."
                    )
                    sys.exit(1)
            except UnsafeRootedPath as e:
                raise UnsafeRootedPath(
                    f"{e}\nVersion strings were already updated. After correcting the "
                    f"path, rerun with --from {old_v} --to {new_v} and the same --repo-root."
                ) from e

        print(f"\nAll done! Version bumped {old_v} → {new_v}.")
        print(f"\nNext steps:")
        print(f"  git add -u && git commit -m 'chore: Bump version to v{new_v}'")


if __name__ == "__main__":
    main()
