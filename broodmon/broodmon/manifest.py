"""manifest: what a folder holds, within a bound, read without opening anything but its regular files.

Each entry is a path with its kind and size, and a regular file no larger than `hash_cap` its sha256.
To stay within `limit` entries, folders are listed smallest first, and one whose contents no longer fit
is kept as a single entry that counts them; a root that cannot be listed is that single entry.
`changes` compares two manifests of one folder: what was created, changed and removed, a new or removed folder as one
entry, and a folder kept as one entry on either side by its count and size alone.
"""

from __future__ import annotations

import hashlib
import heapq
import os
import stat
from pathlib import Path
from typing import Literal

from pydantic import BaseModel

Kind = Literal["file", "dir", "link", "fifo", "socket", "device", "other"]
_KINDS: dict[int, Kind] = {
    stat.S_IFREG: "file", stat.S_IFDIR: "dir", stat.S_IFLNK: "link",
    stat.S_IFIFO: "fifo", stat.S_IFSOCK: "socket", stat.S_IFCHR: "device", stat.S_IFBLK: "device",
}


class Entry(BaseModel):
    path: str  # from the root; "." is the root itself
    kind: Kind
    size: int  # bytes; a folder's are those of everything it holds
    sha256: str | None = None  # a regular file no larger than the hash cap
    entries: int | None = None  # a folder kept as one entry: how many it holds, unlisted
    target: str | None = None  # where a link points


def _sha256(path: Path, size: int) -> str | None:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)  # a file swapped for a fifo since its lstat must not hang
    except OSError:
        return None
    with os.fdopen(fd, "rb") as f:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode) or before.st_size != size:
            return None
        data = f.read(size + 1)
        return hashlib.sha256(data).hexdigest() if len(data) == size else None


def manifest(root: Path, *, limit: int = 2000, hash_cap: int = 8 * 1024**2) -> list[Entry]:
    """At most `limit` entries for what `root` holds, links not followed."""
    if limit < 1 or hash_cap < 0:
        raise ValueError("limit must be positive and hash_cap nonnegative")
    tree: dict[Path, list[tuple[Path, os.stat_result]]] = {}
    totals: dict[Path, tuple[int, int]] = {}  # a folder's entries below it, and their bytes

    def scan(folder: Path) -> tuple[int, int]:
        try:
            tree[folder] = sorted((Path(e.path), e.stat(follow_symlinks=False)) for e in os.scandir(folder))
        except OSError:
            tree[folder] = []
        n, size = len(tree[folder]), 0
        for path, st in tree[folder]:
            below = scan(path) if stat.S_ISDIR(st.st_mode) else (0, st.st_size)
            n, size = n + below[0], size + below[1]
        totals[folder] = (n, size)
        return totals[folder]

    scan(root)
    listed, count, pending = set(), 0, [(totals[root][0], root)]
    while pending:
        _, folder = heapq.heappop(pending)
        if count + len(tree[folder]) <= limit:
            listed.add(folder)
            count += len(tree[folder])
            for p, st in tree[folder]:
                if stat.S_ISDIR(st.st_mode):
                    heapq.heappush(pending, (totals[p][0], p))
    if root not in listed:
        return [Entry(path=".", kind="dir", size=totals[root][1], entries=totals[root][0])]

    def entry(path: Path, st: os.stat_result) -> Entry:
        kind, rel = _KINDS.get(stat.S_IFMT(st.st_mode), "other"), path.relative_to(root).as_posix()
        if kind == "dir":
            return Entry(path=rel, kind=kind, size=totals[path][1], entries=None if path in listed else totals[path][0])
        sha = _sha256(path, st.st_size) if kind == "file" and st.st_size <= hash_cap else None
        return Entry(path=rel, kind=kind, size=st.st_size, sha256=sha, target=os.readlink(path) if kind == "link" else None)

    return sorted((entry(p, st) for folder in listed for p, st in tree[folder]), key=lambda e: e.path)


class Change(BaseModel):
    path: str
    what: Literal["created", "changed", "removed"]
    kind: Kind
    entries: int | None = None  # a folder: how many it holds now; for one removed, how many it held


def changes(before: list[Entry], after: list[Entry]) -> list[Change]:
    """What changed from `before` to `after`, two manifests of one folder, by path. Owners, permissions and times are
    not in a manifest, so they are not compared."""
    old, new = ({".": Entry(path=".", kind="dir", size=0), **{e.path: e for e in side}} for side in (before, after))
    whole = {p for side in (old, new) for p, e in side.items() if e.entries is not None}  # kept as one entry

    def held(side: dict[str, Entry], folder: str) -> int:
        if side[folder].entries is not None:
            return side[folder].entries
        inside = [e for p, e in side.items() if p != "." and (folder == "." or p.startswith(f"{folder}/"))]
        return sum(1 + (e.entries or 0) for e in inside)

    def change(path: str, what: str, side: dict[str, Entry]) -> Change:
        kind = side[path].kind
        return Change(path=path, what=what, kind=kind, entries=held(side, path) if kind == "dir" else None)

    found = []
    for path in sorted(old.keys() | new.keys()):
        a, b = old.get(path), new.get(path)
        parents = path.split("/")[:-1]
        above = [".", *("/".join(parents[: i + 1]) for i in range(len(parents)))] if path != "." else []
        if whole & set(above):
            continue  # judged with the folder kept as one entry
        if a is None or b is None:
            this, other, what = (new, old, "created") if a is None else (old, new, "removed")
            if above[-1] in this and above[-1] not in other:
                continue  # inside a folder created or removed whole
            found.append(change(path, what, this))
        elif a.kind != b.kind or (
            (a.size, held(old, path)) != (b.size, held(new, path))  # listed on one side only as the limit fell
            if path in whole
            else a.kind != "dir" and a.model_dump(exclude={"path"}) != b.model_dump(exclude={"path"})
        ):
            found.append(change(path, "changed", new))
    return found
