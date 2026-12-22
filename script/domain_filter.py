# -*- coding: utf-8 -*-
r"""Domain Filter: Tong hop va phan loai cac domain co the cao duoc (scrapable/passed)
vs khong the cao duoc (failed/unhandled).

Cung cap bo loc cho crawler.py (--filter).
"""
import json
import re
import sys
from pathlib import Path
from urllib.parse import urlsplit

BASE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = BASE_DIR.parent

if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from crawler import DOMAIN_BUILDERS, route_domain


def parse_failed_json(path: Path) -> set[str]:
    """Doc danh sach domain failed tu file JSON."""
    failed = set()
    if not path.is_file():
        return failed
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            for val in data.values():
                if isinstance(val, list):
                    for item in val:
                        if isinstance(item, str) and item.strip():
                            failed.add(item.strip().lower())
                        elif isinstance(item, dict):
                            d = (item.get("domain") or "").strip().lower()
                            if d:
                                failed.add(d)
                elif isinstance(val, str) and val.strip():
                    failed.add(val.strip().lower())
        elif isinstance(data, list):
            for item in data:
                if isinstance(item, str) and item.strip():
                    failed.add(item.strip().lower())
                elif isinstance(item, dict):
                    d = (item.get("domain") or "").strip().lower()
                    if d:
                        failed.add(d)
    except Exception:
        pass
    return failed


def parse_failed_md(path: Path) -> set[str]:
    """Doc danh sach domain failed tu file Markdown."""
    failed = set()
    if not path.is_file():
        return failed
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            # Table row: | domain | url | reason | date |
            parts = [p.strip() for p in line.split("|")]
            if len(parts) >= 3:
                d = parts[1].replace("`", "").strip().lower()
                if d and "." in d and not d.startswith("---") and d != "domain":
                    failed.add(d)
            # Checklist item: - [x] `domain`
            if "- [x]" in line or "- [X]" in line:
                m = re.search(r"`([^`]+)`", line)
                if m:
                    failed.add(m.group(1).strip().lower())
    except Exception:
        pass
    return failed


def parse_task_file(path: Path) -> tuple[set[str], set[str], set[str]]:
    """Doc trang thai passed, failed, unhandled tu mot file task_*.md."""
    passed, failed, unhandled = set(), set(), set()
    if not path.is_file():
        return passed, failed, unhandled
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            parts = [p.strip() for p in line.split("|")]
            if len(parts) >= 6:
                box = parts[1]
                domain = parts[3].replace("`", "").strip().lower()
                note = parts[5].strip().upper()
                if not domain or domain == "domain" or "---" in domain:
                    continue
                if box in ("[x]", "[X]"):
                    if any(k in note for k in ("FAIL", "FAILED", "DOMAIN_FAILED")):
                        failed.add(domain)
                    else:
                        passed.add(domain)
                elif box == "[ ]":
                    unhandled.add(domain)
    except Exception:
        pass
    return passed, failed, unhandled


def load_domain_status(prefix: str = "", root_dir: Path | None = None) -> tuple[set[str], set[str], set[str]]:
    """Doc va tong hop trang thai domain tu task_*.md, domain_failed.md / domain_failed.json va DOMAIN_BUILDERS.
    
    Args:
        prefix: Ten thu muc test cu the (vi du: 'book', 'sheet', ...).
                Neu de trong "", se quet tat ca cac thu muc test trong test/.
        root_dir: Thu muc goc du an (mac dinh: PROJECT_ROOT).

    Returns:
        (passed_domains, failed_domains, unhandled_domains)
    """
    root = root_dir or PROJECT_ROOT
    test_root = root / "test"

    passed = set()
    failed = set()
    unhandled = set()

    # Xac dinh cac thu muc can quet
    target_dirs = []
    if prefix:
        p_dir = test_root / prefix
        if p_dir.is_dir():
            target_dirs.append(p_dir)
        else:
            target_dirs.append(test_root)
    else:
        # Quet tat ca subfolder trong test/ (sheet, book, ...)
        if test_root.is_dir():
            for sub in test_root.iterdir():
                if sub.is_dir() and sub.name not in ("pdf", "__pycache__"):
                    target_dirs.append(sub)
        if not target_dirs:
            target_dirs.append(test_root)

    # 1. Doc cac file task_*.md
    for t_dir in target_dirs:
        task_dir = t_dir / "task" if (t_dir / "task").is_dir() else t_dir
        if task_dir.is_dir():
            for tf in sorted(task_dir.glob("task_*.md")):
                p, f, u = parse_task_file(tf)
                passed.update(p)
                failed.update(f)
                unhandled.update(u)

    # 2. Doc domain_failed.json & domain_failed.md trong tung thu muc
    for t_dir in target_dirs:
        failed.update(parse_failed_json(t_dir / "domain_failed.json"))
        failed.update(parse_failed_md(t_dir / "domain_failed.md"))

    # Fallback cho root test/ neu co
    if test_root.is_dir():
        failed.update(parse_failed_json(test_root / "domain_failed.json"))
        failed.update(parse_failed_md(test_root / "domain_failed.md"))

    # 3. Bo sung cac domain da duoc implement trong DOMAIN_BUILDERS
    for d in DOMAIN_BUILDERS:
        dl = d.lower()
        if dl not in failed:
            passed.add(dl)

    # Clean up: failed overrides passed/unhandled
    passed -= failed
    unhandled -= (passed | failed)

    return passed, failed, unhandled


def is_scrapable_domain(netloc: str, passed: set[str], failed: set[str], unhandled: set[str]) -> tuple[bool, str]:
    """Kiem tra xem mot host/netloc co the cao duoc hay khong.
    
    Returns:
        (is_scrapable: bool, reason: str)
    """
    if not netloc:
        return False, "empty_host"

    h = netloc.lower().split(":")[0]  # remove port neu co

    # 1. Kiem tra xem co trong danh sach FAILED khong
    if h in failed:
        return False, f"failed_domain: {h}"
    for fd in failed:
        if len(fd) > 4 and (h == fd or h.endswith("." + fd) or fd in h):
            return False, f"failed_domain_match: {fd}"

    # 2. Kiem tra xem co trong danh sach UNHANDLED [ ] khong
    if h in unhandled:
        return False, f"unhandled_domain: {h}"
    for ud in unhandled:
        if len(ud) > 4 and (h == ud or h.endswith("." + ud)):
            return False, f"unhandled_domain_match: {ud}"

    # 3. Kiem tra xem co trong danh sach PASSED khong
    if h in passed:
        return True, f"passed_domain: {h}"
    for pd in passed:
        if len(pd) > 4 and (h == pd or h.endswith("." + pd) or pd in h):
            return True, f"passed_domain_match: {pd}"

    # 4. Kiem tra dinh tuyen route_domain trong DOMAIN_BUILDERS
    dk, _, _ = route_domain(h)
    if dk and dk.lower() not in failed:
        return True, f"routed_builder: {dk}"

    return False, f"unsupported_domain: {h}"


def is_scrapable_entry(entry: dict, passed: set[str], failed: set[str], unhandled: set[str]) -> tuple[bool, str]:
    """Kiem tra xem entry co domain hop le de crawl hay khong."""
    url = (entry.get("resolve_url") or "").strip()
    doi = (entry.get("doi") or "").strip()

    if not url:
        if doi:
            # URL rong nhung co DOI -> can resolve de biet domain
            return True, "needs_doi_resolve"
        return False, "empty_url_and_no_doi"

    netloc = urlsplit(url).netloc.lower()
    if not netloc:
        return False, "invalid_url"

    if netloc in ("doi.org", "dx.doi.org", "www.doi.org"):
        # DOI URL chua resolve
        return True, "needs_doi_resolve"

    return is_scrapable_domain(netloc, passed, failed, unhandled)


def main():
    import argparse
    parser = argparse.ArgumentParser(description="Tong hop va thong ke domain co the cao duoc")
    parser.add_argument("--prefix", type=str, default="", help="Prefix folder trong test/ (vi du: 'sheet', 'book')")
    parser.add_argument("--export", type=str, help="Xuat danh sach domain scrapable ra file JSON/TXT")
    args = parser.parse_args()

    passed, failed, unhandled = load_domain_status(prefix=args.prefix)
    print("=" * 60)
    print(f"       TONG HOP TRANG THAI DOMAIN (prefix: '{args.prefix or 'all'}')       ")
    print("=" * 60)
    print(f"  - DOMAIN CO THE CAO DUOC (PASSED/ROUTED) : {len(passed):4d} domains")
    print(f"  - DOMAIN THAT BAI/PAYWALL (FAILED)       : {len(failed):4d} domains")
    print(f"  - DOMAIN CHUA XU LY [ ] (UNHANDLED)      : {len(unhandled):4d} domains")
    print("=" * 60)

    if args.export:
        p = Path(args.export)
        p.parent.mkdir(parents=True, exist_ok=True)
        if p.suffix.lower() == ".json":
            p.write_text(json.dumps(sorted(list(passed)), ensure_ascii=False, indent=2), encoding="utf-8")
        else:
            p.write_text("\n".join(sorted(list(passed))), encoding="utf-8")
        print(f"Da xuat {len(passed)} domain vao: {p}")


if __name__ == "__main__":
    main()

