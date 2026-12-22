"""JSON identity, deduplication and atomic IO shared by local reporting scripts."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import tempfile
import threading
import time
from urllib.parse import unquote

if os.name == "nt":
    import msvcrt
else:
    import fcntl

BASE = Path(__file__).resolve().parent

_PROCESS_LOCKS_GUARD = threading.Lock()
_PROCESS_LOCKS: dict[str, threading.Lock] = {}


def _get_thread_lock(path: Path | str) -> threading.Lock:
    key = os.path.normcase(os.path.abspath(str(path)))
    with _PROCESS_LOCKS_GUARD:
        lock = _PROCESS_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _PROCESS_LOCKS[key] = lock
        return lock


def replace_retry(tmp: str | Path, dst: str | Path, tries: int = 30) -> None:
    """os.replace tren Windows co the bi PermissionError khi process khac dang doc file
    (crawler, antivirus, editor) -> retry voi backoff roi don dep tmp neu that bai."""
    tmp_str = str(tmp)
    dst_str = str(dst)
    try:
        for i in range(tries):
            try:
                os.replace(tmp_str, dst_str)
                return
            except PermissionError:
                if i == tries - 1:
                    raise
                time.sleep(min(0.1 * (1.2 ** i), 0.5))
    except BaseException:
        try:
            if os.path.exists(tmp_str):
                os.remove(tmp_str)
        except OSError:
            pass
        raise


@contextmanager
def locked_json_file(path: Path | str, timeout: float = 30.0):
    """Serialize read-modify-write tren cung 1 file JSON giua cac thread va process."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    lock_path = Path(f"{target}.lock")
    thread_lock = _get_thread_lock(target)
    with thread_lock:
        deadline = time.monotonic() + timeout
        fh = open(lock_path, "a+b")
        locked = False
        try:
            fh.seek(0, os.SEEK_END)
            if fh.tell() == 0:
                fh.write(b"0")
                fh.flush()
            while True:
                try:
                    fh.seek(0)
                    if os.name == "nt":
                        msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
                    else:
                        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    locked = True
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"Timed out waiting for lock on {target}")
                    time.sleep(0.05)
            yield
        finally:
            if locked:
                try:
                    fh.seek(0)
                    if os.name == "nt":
                        msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
                    else:
                        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
                except OSError:
                    pass
            fh.close()


def read_json_safe(path: Path | str, default=None, tries: int = 10):
    """Doc JSON an toan, retry khi Windows tam khoa file (PermissionError)."""
    for i in range(tries):
        try:
            with open(path, encoding="utf-8-sig") as fh:
                return json.load(fh)
        except PermissionError:
            if i == tries - 1:
                return default
            time.sleep(0.05)
        except Exception:
            return default
    return default


def read_json_for_update(path: Path | str, tries: int = 10) -> list:
    """Doc JSON array de cap nhat (ben trong lock); khong nuot loi de tranh ghi de mat du lieu."""
    target = Path(path)
    if not target.exists():
        return []
    for i in range(tries):
        try:
            if target.stat().st_size == 0:
                return []
            with open(target, encoding="utf-8-sig") as fh:
                data = json.load(fh)
            if not isinstance(data, list):
                raise ValueError(f"Expected JSON array in {target}")
            return data
        except FileNotFoundError:
            return []
        except PermissionError:
            if i == tries - 1:
                raise
            time.sleep(0.05)
    return []


def atomic_write_json(
    path: Path | str,
    data,
    indent: int = 2,
    trailing_newline: bool = False,
) -> None:
    """Ghi JSON vao file .tmp rieng (PID + unique suffix) roi os.replace co retry."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{target.name}.{os.getpid()}.",
        suffix=".tmp",
        dir=str(target.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=indent)
            if trailing_newline:
                fh.write("\n")
    except BaseException:
        try:
            os.remove(tmp_name)
        except OSError:
            pass
        raise
    replace_retry(tmp_name, target)

def load(path):
    rows = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(rows, list) or any(not isinstance(x, dict) for x in rows):
        raise ValueError(f"Expected array of objects: {path}")
    return rows


def keys(row):
    result = []
    if row.get("id"):
        result.append("id:" + str(row["id"]).strip())
    doi = unquote(str(row.get("doi") or "")).strip().lower()
    for prefix in ("https://doi.org/", "http://doi.org/", "https://dx.doi.org/", "doi:"):
        if doi.startswith(prefix):
            doi = doi[len(prefix):].strip()
    if doi:
        result.append("doi:" + doi)
    if not result:
        url = str(row.get("resolve_url") or row.get("url") or "").strip()
        if url:
            result.append("url:" + url)
    if not result:
        title = " ".join(str(row.get("title") or "").split()).casefold()
        if title:
            result.append("title:" + title)
        else:
            raise ValueError(f"Object has no identity: {row}")
    return result


def rank(row):
    minio = bool(str(row.get("minio_url") or "").strip())
    return (minio, minio and (row.get("db") is True or row.get("status_call_api") == "success"),
            row.get("status") == "success", bool(row.get("status")), bool(row.get("resolve_url")))


def consolidate(rows):
    # Connected components match either ID or DOI, including transitive matches.
    parent = list(range(len(rows)))
    def root(i):
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i
    seen = {}
    for i, row in enumerate(rows):
        for key in keys(row):
            if key in seen:
                parent[root(i)] = root(seen[key])
            seen[key] = i
    groups = {}
    for i, row in enumerate(rows):
        groups.setdefault(root(i), []).append(row)
    result = []
    for group in groups.values():
        merged = {}
        for row in sorted(group, key=rank):
            merged.update({k: v for k, v in row.items() if v is not None and v != ""})
        # Status and upload metadata belong to the highest quality result.
        best = max(group, key=rank)
        for field in ("status", "error_reason", "minio_url", "status_call_api", "db", "api_message"):
            merged.pop(field, None)
            if field in best:
                merged[field] = best[field]
        aliases = {k for row in group for k in keys(row)}
        result.append((merged, aliases))
    return result


def save(path, rows):
    atomic_write_json(path, rows, trailing_newline=True)


# Internal helpers retained for crawler --duplicate-miss.
OUT_BASE = BASE.parent
SOURCES = ("crawler", "auto", "manual")

def dm__s(v) -> str:
    return str(v or '').strip()

def dm_entry_key(e: dict) -> str:
    for k in ('doi', 'id', 'resolve_url'):
        v = dm__s(e.get(k)).lower()
        if v:
            return v
    return ''

def dm_is_uploaded(e: dict) -> bool:
    """minio+ngrok hoac minio_only (giong count.py)."""
    if not isinstance(e, dict):
        return False
    minio = bool(dm__s(e.get('minio_url')))
    if not minio:
        return False
    st = dm__s(e.get('status_call_api')).lower()
    return st in ('success', 'minio_only') or e.get('db') is True

def dm_pdf_exists(pdf_path: str) -> bool:
    if not pdf_path:
        return False
    p = Path(pdf_path)
    if not p.is_absolute():
        p = OUT_BASE / p
    return p.is_file()

def dm_build_state() -> dict:
    """Quet crawler/auto/manual 1 lan.

    Tra ve dict:
      ids/dois/urls/keys : set da tung xuat hien (de tim 'none')
      info[id]           : {success, uploaded, pdf_paths:set}
    """
    st = {'ids': set(), 'dois': set(), 'urls': set(), 'keys': set(), 'info': {}}
    for src in SOURCES:
        folder = OUT_BASE / src
        if not folder.is_dir():
            continue
        for p in sorted(folder.glob('*.json')):
            try:
                data = json.loads(p.read_text(encoding='utf-8'))
            except Exception:
                continue
            if not isinstance(data, list):
                continue
            for x in data:
                if not isinstance(x, dict):
                    continue
                iid = dm__s(x.get('id'))
                doi = dm__s(x.get('doi')).lower()
                url = dm__s(x.get('resolve_url') or x.get('url')).lower()
                k = dm_entry_key(x)
                if iid:
                    st['ids'].add(iid)
                if doi:
                    st['dois'].add(doi)
                if url and 'doi.org' not in url:
                    st['urls'].add(url)
                if k:
                    st['keys'].add(k)
                if not iid:
                    continue
                inf = st['info'].setdefault(iid, {'success': False, 'uploaded': False, 'pdf_paths': set()})
                if dm__s(x.get('status')).lower() == 'success':
                    inf['success'] = True
                    if dm__s(x.get('pdf_path')):
                        inf['pdf_paths'].add(dm__s(x.get('pdf_path')))
                if dm_is_uploaded(x):
                    inf['uploaded'] = True
    return st

def dm_is_duplicate_miss(e: dict, st: dict) -> bool:
    inf = st['info'].get(dm__s(e.get('id')))
    if not inf or not inf['success'] or inf['uploaded']:
        return False
    return not any((dm_pdf_exists(p) for p in inf['pdf_paths']))

def dm_load_other_keys(prefix: str) -> tuple[set, set]:
    """id/doi cua cac file input/output KHAC prefix (de phan biet unique vs trung)."""
    base = prefix.rstrip('_').lower()
    ids, dois = (set(), set())

    def eat(path: Path):
        try:
            data = json.loads(path.read_text(encoding='utf-8'))
        except Exception:
            return
        if isinstance(data, list):
            for x in data:
                if isinstance(x, dict):
                    if dm__s(x.get('id')):
                        ids.add(dm__s(x.get('id')))
                    if dm__s(x.get('doi')):
                        dois.add(dm__s(x.get('doi')).lower())
    inp = BASE / 'input'
    if inp.is_dir():
        for p in inp.glob('*.json'):
            if p.stem.lower() != base:
                eat(p)
    for src in SOURCES:
        folder = OUT_BASE / src
        if folder.is_dir():
            for p in folder.glob('*.json'):
                s = p.stem.lower()
                if s == base or s.startswith(prefix.lower()):
                    continue
                eat(p)
    return (ids, dois)

def dm_is_dup_entry(e: dict, other_ids: set, other_dois: set) -> bool:
    doi = dm__s(e.get('doi')).lower()
    return dm__s(e.get('id')) in other_ids or bool(doi and doi in other_dois)
