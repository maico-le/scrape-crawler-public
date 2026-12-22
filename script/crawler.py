"""
Crawler: sequential, resume-aware, append after each entry.

Resume:
    - crawler.json chưa có  -> tạo [], crawl hết input
    - crawler.json có obj   -> giữ success, chỉ retry failed + thêm entry mới

Usage:
    python crawler.py --input output/resolve/output_1.json   -> output/crawler/output_1.json, PDFs -> output/pdf/output_1/
    python crawler.py --input output/resolve/output_1.json --index 5
    python crawler.py --input output/resolve/output_1.json --dry-run
    python crawler.py --none s_ --n-start 3 --n-end 40      -> quet cac obj chua cao trong s_3..s_40
    python crawler.py --duplicate-miss r_ --n-start 1 --n-end 20 --no-rg
        -> cao lai obj success + chua upload MinIO + pdf_path khong con tren dia

Module hop nhat (domains + workers + scholar_captcha + crawler + hdl resolver):
    1. DOMAINS           : domain builders / routing
    2. WORKERS           : process_entry + cac ham fetch
    3. SCHOLAR CAPTCHA   : logger + Gemini key manager + AI agent giai reCAPTCHA Scholar
    4. HDL RESOLVER      : clone logic resolve_hdl.py (hdl.handle.net -> URL dich)
    5. CRAWLER           : CLI / main

    python script/crawler.py --captcha-test [--headful]   # test giai captcha Scholar
"""
import argparse
import ast
import asyncio
import base64
import concurrent.futures
import json
import logging
import os
import re
import ssl
import sys
import threading
import time
import urllib.request
import zlib
from collections import Counter
from html import unescape as html_unescape
from logging.handlers import RotatingFileHandler
from pathlib import Path
from urllib.parse import urlsplit, urljoin, quote, parse_qs

import requests
import urllib3
from bs4 import BeautifulSoup
from cloakbrowser import launch, launch_persistent_context
from curl_cffi import requests as cffi_requests

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

BASE_DIR = Path(__file__).resolve().parent
ROOT_DIR = BASE_DIR.parent
OUT_BASE = ROOT_DIR


# ===========================================================================
# 1. DOMAINS
# ===========================================================================

# --------------------------------------------------------------------------- #
# Constants
# --------------------------------------------------------------------------- #


REQUEST_TIMEOUT = 45

# Proxifly free proxy list (github.com/proxifly/free-proxy-list)
PROXIFLY_HTTP_URL = (
    "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/protocols/http/data.txt"
)
_WORKING_PROXIES: list[str] = []
_PROXIFLY_PROXY_LIST: list[str] = []
_PROXIFLY_TESTED_OFFSET: int = 0
_PROXIFLY_LOCK = threading.Lock()
FALLBACK_PROXY = os.environ.get("CRAWLER_FALLBACK_PROXY", "http://176.111.37.5:39811").strip()


def _refill_proxifly_pool(batch_size: int = 40) -> None:
    """Quét và bổ sung các proxy sống từ proxifly vào pool xoay vòng."""
    global _PROXIFLY_PROXY_LIST, _PROXIFLY_TESTED_OFFSET, _WORKING_PROXIES
    import concurrent.futures

    if not _PROXIFLY_PROXY_LIST:
        try:
            r = cffi_requests.get(PROXIFLY_HTTP_URL, timeout=10)
            if r.status_code == 200:
                _PROXIFLY_PROXY_LIST = [l.strip() for l in r.text.splitlines() if l.strip()]
        except Exception as e:
            print(f"  [proxifly] load list error: {e}")

    if not _PROXIFLY_PROXY_LIST:
        if FALLBACK_PROXY not in _WORKING_PROXIES:
            _WORKING_PROXIES.append(FALLBACK_PROXY)
        return

    def _test_one(px: str) -> str | None:
        try:
            s = cffi_requests.Session(impersonate="chrome131")
            s.proxies = {"http": px, "https": px}
            res = s.get("https://pubmed.ncbi.nlm.nih.gov/?term=test", timeout=3)
            if res.status_code == 200 and "abuse" not in res.url.lower():
                return px
        except Exception:
            pass
        return None

    start = _PROXIFLY_TESTED_OFFSET
    end = start + batch_size
    candidates = _PROXIFLY_PROXY_LIST[start:end]
    if not candidates:
        start = 0
        end = batch_size
        candidates = _PROXIFLY_PROXY_LIST[start:end]
    _PROXIFLY_TESTED_OFFSET = end

    with concurrent.futures.ThreadPoolExecutor(max_workers=25) as ex:
        futures = {ex.submit(_test_one, px): px for px in candidates}
        for f in concurrent.futures.as_completed(futures):
            res = f.result()
            if res and res not in _WORKING_PROXIES:
                _WORKING_PROXIES.append(res)

    if not _WORKING_PROXIES:
        _WORKING_PROXIES.append(FALLBACK_PROXY)


def get_proxifly_proxy(force_refresh: bool = False) -> str:
    """Lấy 1 proxy HTTP khác nhau mỗi lần gọi (xoay vòng / rotate liên tục qua pool proxy)."""
    with _PROXIFLY_LOCK:
        if force_refresh or len(_WORKING_PROXIES) < 3:
            _refill_proxifly_pool()

        if _WORKING_PROXIES:
            # Xoay vòng (pop đầu đưa về cuối) để mỗi lần gọi trả về 1 proxy khác nhau
            px = _WORKING_PROXIES.pop(0)
            _WORKING_PROXIES.append(px)
            print(f"  [proxifly] rotated proxy selected ({len(_WORKING_PROXIES)} in pool): {px}")
            return px

        return FALLBACK_PROXY


KOREASCIENCE_PROXY = FALLBACK_PROXY
MIN_PDF_SIZE = 2_000
IR_PROXY_LIST_URL = (
    "https://api.proxyscrape.com/v4/free-proxy-list/get"
    "?request=display_proxies&proxy_format=ipport&format=text&country=ir"
)

# osti.gov geo-block IP VN (TCP connect timeout) -> bat buoc qua proxy US
OSTI_PROXY_LIST_URL = (
    "https://api.proxyscrape.com/v4/free-proxy-list/get"
    "?request=display_proxies&proxy_format=ipport&format=text"
    "&protocol=http&country=us&timeout=8000"
)
OSTI_PROXY_SEEDS = [
    "http://172.210.12.8:3128",
    "http://172.236.242.244:3128",
    "http://172.234.38.154:3128",
]


def get_free_ir_proxies() -> list[str]:
    """Free Iran HTTP proxies (ProxyScrape). Need for kazerun.iau.ir geo-block."""
    try:
        r = cffi_requests.get(IR_PROXY_LIST_URL, timeout=15)
        return [f"http://{p.strip()}" for p in r.text.strip().splitlines() if p.strip()]
    except Exception as e:
        print(f"  [ir-proxy] list failed: {e}")
        return []

# --------------------------------------------------------------------------- #
# Helpers (used by builders)
# --------------------------------------------------------------------------- #


def is_valid_pdf(data: bytes | None) -> bool:
    if data is None or len(data) <= MIN_PDF_SIZE:
        return False
    if b"%PDF" in data[:50]:
        return True
    # multipart/form-data response: PDF wrapped in boundary (jukuri.luke.fi DSpace 7)
    start = data.find(b"%PDF")
    if start > 0 and start < 200:
        return True
    return False


def create_curl_session(impersonate: str = "chrome131") -> cffi_requests.Session:
    session = cffi_requests.Session(impersonate=impersonate)
    session.headers.update({
        "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                       "AppleWebKit/537.36 (KHTML, like Gecko) "
                       "Chrome/131.0.0.0 Safari/537.36"),
        "Accept-Language": "en-US,en;q=0.9",
    })
    return session


def create_curl_session_with_proxy(proxy_url: str) -> cffi_requests.Session:
    session = cffi_requests.Session(impersonate="chrome131")
    session.headers.update({
        "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                       "AppleWebKit/537.36 (KHTML, like Gecko) "
                       "Chrome/131.0.0.0 Safari/537.36"),
        "Accept-Language": "en-US,en;q=0.9",
    })
    session.proxies = {"http": proxy_url, "https": proxy_url}
    return session


def extract_citation_pdf_url(html: str) -> str | None:
    # bepress_citation_pdf_url (digitalcommons/scholarworks) cung match
    m = re.search(
        r'<meta\s+[^>]*?name=["\'](?:bepress_)?citation_pdf_url["\'][^>]*?content=["\']([^"\']+)["\']',
        html, re.IGNORECASE,
    )
    if not m:
        m = re.search(
            r'<meta\s+[^>]*?content=["\']([^"\']+)["\'][^>]*?name=["\'](?:bepress_)?citation_pdf_url["\']',
            html, re.IGNORECASE,
        )
    if not m:
        m = re.search(
            r'<meta\s+[^>]*?name=["\']eprints\.document_url["\'][^>]*?content=["\']([^"\']+)["\']',
            html, re.IGNORECASE,
        )
    if not m:
        m = re.search(
            r'<meta\s+[^>]*?content=["\']([^"\']+)["\'][^>]*?name=["\']eprints\.document_url["\']',
            html, re.IGNORECASE,
        )
    if not m:
        return None
    val = html_unescape(m.group(1).strip())
    # meta dev/noi bo (vd uminho: localhost:4000) -> bo, khong phai PDF that
    # Chu y: URL relative (vd dergipark: /en/download/article-file/...) co netloc == ""
    # -> khong duoc loai, caller se urljoin voi base
    netloc = urlsplit(val).netloc.lower().split(":")[0]
    if netloc and netloc in ("localhost", "127.0.0.1", "::1"):
        return None
    return val


def extract_pdf_hrefs(html: str, base_url: str) -> list[str]:
    links = []
    base_host = urlsplit(base_url).netloc.lower().split(":")[0]
    # domain goc de allow subdomain (vd base = a.uminho.pt -> chua uminho.pt)
    base_domain = ".".join(base_host.split(".")[-2:])
    for m in re.finditer(
        # DSpace 7: /bitstreams/{uuid}/download (khong co .pdf extension)
        r'''href=["']([^"']*(?:\.pdf(?:\?[^"']*)?|/bitstreams/[0-9a-f-]{36}/download[^"']*))["']''',
        html, re.IGNORECASE,
    ):
        absolute = urljoin(base_url, html_unescape(m.group(1)))
        # bo link localhost/noi bo/lien ket sang host khac (HTML hay embed link ngoai)
        host = urlsplit(absolute).netloc.lower().split(":")[0]
        if host in ("localhost", "127.0.0.1", "::1") or not host:
            continue
        if not (host == base_host or host == base_domain or host.endswith("." + base_domain)):
            continue
        if absolute not in links:
            links.append(absolute)
    return links


def detect_paywall(html: str) -> bool:
    indicators = [
        "accessDenial", "access_denied", "Access Denied",
        "paywall", "Purchase", "Subscribe to download",
        "Buy article", "Get access", "Log in via an institution",
        "Sign in to download", "download denied",
    ]
    return any(ind in html for ind in indicators)


def safe_filename(doi: str) -> str:
    return re.sub(r'[<>:"/\\|?*#%\s]', "_", doi).strip("._ ") or "unknown"


def is_doi_url(url: str) -> bool:
    host = urlsplit(url).netloc.lower()
    return host in ("doi.org", "dx.doi.org") or host.endswith(".doi.org")


# --------------------------------------------------------------------------- #
# Builder functions
# --------------------------------------------------------------------------- #


def build_candidates_chimie(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    return [url] if url else []


def build_candidates_mdpi(entry: dict) -> list[str]:
    return []


def build_candidates_ojs(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []
    if re.search(r"/article/download/\d+/\d+", url, re.I):
        return [url]
    if re.search(r"/article/download/\d+", url, re.I):
        candidates.append(url)
    if re.search(r"/article/view/\d+/\d+", url):
        dlink_direct = re.sub(r"/article/view/", "/article/download/", url)
        candidates.append(dlink_direct)
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        ct = (resp.headers.get("content-type") or "").lower()
        if resp.status_code == 200 and "pdf" not in ct and not is_valid_pdf(resp.content):
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url and pdf_url not in candidates:
                candidates.append(pdf_url)
            for link in extract_pdf_hrefs(resp.text, url):
                if link not in candidates:
                    candidates.append(link)
            # Prioritize direct download links first
            for m in re.finditer(r'href=["\']([^"\']*/article/(?:view|download)/\d+/\d+[^"\']*)["\']', resp.text, re.IGNORECASE):
                glink = urljoin(resp.url, m.group(1))
                dlink = re.sub(r"/article/view/", "/article/download/", glink)
                if dlink not in candidates:
                    candidates.append(dlink)
                if glink not in candidates:
                    candidates.append(glink)
    except Exception:
        pass
    return candidates


def build_candidates_kmutnb(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=90, allow_redirects=True)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(pdf_url)
            for link in extract_pdf_hrefs(resp.text, url):
                if link not in candidates:
                    candidates.append(link)
            for m in re.finditer(
                r'href=["\']([^"\']*/article/view/\d+/pdf_\d+)["\']',
                resp.text, re.IGNORECASE,
            ):
                link = m.group(1)
                if link not in candidates:
                    candidates.append(link)
                dl = link.replace("/article/view/", "/article/download/")
                if dl not in candidates:
                    candidates.append(dl)
    except Exception:
        pass
    return candidates


def build_candidates_koreascience(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    # resolve_url da la PDF truc tiep -> giu luon (khong extract href tu binary)
    if ".pdf" in url.lower():
        candidates.append(url)
    proxy_url = entry.get("proxy_url") or KOREASCIENCE_PROXY

    def _extract_pdf_links(html: str, base_url: str) -> list[str]:
        links = []
        for m in re.finditer(
            r'''href=["']([^"']*?\.pdf(?:\?[^"']*)?)["']''',
            html, re.IGNORECASE,
        ):
            link = urljoin(base_url, m.group(1))
            if link not in links:
                links.append(link)
        return links

    try:
        session = create_curl_session_with_proxy(proxy_url)
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            for link in _extract_pdf_links(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    return candidates


def build_candidates_biomedpharma(entry: dict) -> list[str]:
    """biomedpharmajournal.org: abstract page -> /download/{id} (khong co .pdf href)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            for m in re.finditer(r'href=["\']([^"\']*/download/\d+)["\']', resp.text):
                link = urljoin(resp.url, m.group(1))
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    return candidates


def _extract_wiley_doi(entry: dict) -> str:
    doi = (entry.get("doi") or "").strip()
    if doi:
        return re.sub(r"^https?://(?:dx\.)?doi\.org/", "", doi, flags=re.I)
    url = (entry.get("resolve_url") or "").strip()
    m = re.search(r"/doi/(?:(?:abs|full|pdfdirect|pdf|epdf)/)?(10\.\d+/[^?#\s]+)", url, re.I)
    return m.group(1).rstrip("/") if m else ""


def build_candidates_wiley(entry: dict) -> list[str]:
    doi = _extract_wiley_doi(entry)
    if not doi:
        return []
    return list(dict.fromkeys([
        f"https://onlinelibrary.wiley.com/doi/pdfdirect/{doi}?download=true",
        f"https://onlinelibrary.wiley.com/doi/pdf/{doi}",
        f"https://onlinelibrary.wiley.com/doi/epdf/{doi}",
    ]))


def build_candidates_wiley_advanced(entry: dict) -> list[str]:
    doi = _extract_wiley_doi(entry)
    if not doi:
        return []
    return list(dict.fromkeys([
        f"https://advanced.onlinelibrary.wiley.com/doi/pdfdirect/{doi}?download=true",
        f"https://advanced.onlinelibrary.wiley.com/doi/pdf/{doi}",
        f"https://advanced.onlinelibrary.wiley.com/doi/epdf/{doi}",
        f"https://onlinelibrary.wiley.com/doi/pdfdirect/{doi}?download=true",
        f"https://onlinelibrary.wiley.com/doi/pdf/{doi}",
    ]))


def build_candidates_tandf(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    doi = (entry.get("doi") or "").strip()
    if not doi and url:
        doi = url.rstrip("/").split("/")[-1]
    if not doi:
        return []
    return list(dict.fromkeys([
        f"https://www.tandfonline.com/doi/pdf/{doi}",
        f"https://www.tandfonline.com/doi/epdf/{doi}",
        f"https://www.tandfonline.com/doi/pdf/{doi}?download=1",
    ]))


def build_candidates_acs(entry: dict) -> list[str]:
    doi = (entry.get("doi") or "").strip()
    if not doi:
        return []
    return list(dict.fromkeys([
        f"https://pubs.acs.org/doi/pdf/{doi}",
        f"https://pubs.acs.org/doi/epdf/{doi}",
    ]))


def build_candidates_bjbas(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(pdf_url)
            doi = (entry.get("doi") or "").strip()
            if doi:
                candidates.append(f"https://bjbas.springeropen.com/pdf/{doi}.pdf")
                candidates.append(url.rstrip("/") + f"/pdf/{doi.split('/')[-1]}.pdf")
    except Exception:
        pass
    return candidates


def build_candidates_notulaebotanicae(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=120, allow_redirects=True)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(pdf_url)
            for link in extract_pdf_hrefs(resp.text, url):
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass

    parts = urlsplit(url)
    m = re.search(r'/article/view/(\d+)', parts.path)
    if m:
        art_id = m.group(1)
        base = f"{parts.scheme}://{parts.netloc}"
        prefix = parts.path.split("/article/view/")[0]
        for cand in (
            f"{base}{prefix}/article/download/{art_id}",
            f"{base}{prefix}/article/download/{art_id}/pdf",
        ):
            if cand not in candidates:
                candidates.append(cand)
    return candidates


def build_candidates_arabjchem(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    return candidates


def build_candidates_eurekaselect(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        text = resp.text.lower()
        if any(kw in text for kw in ["purchase", "buy article", "add to cart", "paywall", "subscribe to download"]):
            entry["_paywall"] = True
            return []
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(pdf_url)
            for link in extract_pdf_hrefs(resp.text, url):
                if link not in candidates:
                    candidates.append(link)
            if url.rstrip("/").endswith("/article"):
                article_id = url.rstrip("/").split("/")[-2]
                candidates.append(f"{url.rstrip('/')}/pdf")
                candidates.append(f"https://www.eurekaselect.com/{article_id}/article/pdf")
    except Exception:
        pass
    return candidates


def build_candidates_pdf_direct(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        ctype = (resp.headers.get("Content-Type") or "").lower()
        if resp.status_code == 200 and ("pdf" in ctype or url.lower().endswith(".pdf")):
            candidates.append(resp.url)
    except Exception:
        pass
    # HTTP empty-reply fallback -> HTTPS
    if not candidates and url.startswith("http://"):
        try:
            session = create_curl_session()
            resp = session.get("https://" + url[len("http://"):], timeout=30, allow_redirects=True)
            ctype = (resp.headers.get("Content-Type") or "").lower()
            if resp.status_code == 200 and ("pdf" in ctype or url.lower().endswith(".pdf")):
                candidates.append(resp.url)
        except Exception:
            pass
    return candidates


def build_candidates_pdf_no_probe(entry: dict) -> list[str]:
    """URL da l� PDF endpoint - skip probe GET (site c� th? 403 bot)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    # http:// bi cat ket noi o mot so host (vd pitt) -> them ban https lam fallback
    if url.startswith("http://"):
        return [url, "https://" + url[len("http://"):]]
    return [url]


def build_candidates_nature(entry: dict) -> list[str]:
    """nature.com / www.nature.com: article landing page -> direct .pdf endpoint."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    if "/articles/" in url:
        clean = url.split("?")[0].rstrip("/")
        if not clean.endswith(".pdf"):
            candidates.append(f"{clean}.pdf")
        else:
            candidates.append(clean)
    candidates.append(url)
    return candidates


def build_candidates_cambridge(entry: dict) -> list[str]:
    """cambridge.org / www.cambridge.org (Cambridge Core):
    Article landing page -> /core/services/aop-cambridge-core/content/view/{article_id}
    or probe citation_pdf_url / aop-cambridge-core content view links.
    """
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []

    candidates = []
    # If URL is already a direct PDF endpoint
    if "/core/services/aop-cambridge-core/content/view/" in url or url.lower().endswith(".pdf"):
        candidates.append(url)

    # Cambridge Core article IDs are typically 32 hex chars at the end of the URL
    m_id = re.search(r"/article/(?:[^/]+/)*([A-F0-9]{32})", url, re.IGNORECASE)
    if not m_id:
        m_id = re.search(r"([A-F0-9]{32})(?:[/?#]|$)", url, re.IGNORECASE)

    if m_id:
        art_id = m_id.group(1).upper()
        candidates.append(f"https://www.cambridge.org/core/services/aop-cambridge-core/content/view/{art_id}")

    try:
        session = create_curl_session()
        resp = session.get(url, timeout=REQUEST_TIMEOUT, allow_redirects=True)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.insert(0, urljoin(resp.url, pdf_url))
            for m in re.finditer(r'href=["\'](/core/services/aop-cambridge-core/content/view/[^"\']+)["\']', resp.text, re.IGNORECASE):
                full_link = urljoin(resp.url, m.group(1))
                if full_link not in candidates:
                    candidates.append(full_link)
    except Exception:
        pass

    if url not in candidates:
        candidates.append(url)

    return list(dict.fromkeys(candidates))


def build_candidates_springer(entry: dict) -> list[str]:
    """link.springer.com / springer.com candidate builder.
    Constructs direct PDF and article URLs from DOI or resolve_url.
    """
    url = (entry.get("resolve_url") or entry.get("doi") or "").strip()
    if not url:
        return []
    candidates = []
    doi = (entry.get("doi") or "").strip()
    if doi.lower().endswith(".pdf"):
        doi = doi[:-4]
    if not doi:
        m = re.search(r"10\.\d{4,9}/[-._;()/:A-Za-z0-9]+", url)
        if m:
            doi = m.group(0)
            if doi.endswith(".pdf"):
                doi = doi[:-4]
            doi = doi.rstrip(".,;")
    if doi:
        candidates.append(f"https://link.springer.com/content/pdf/{doi}.pdf")
        candidates.append(f"https://link.springer.com/content/pdf/{doi}")
    if url not in candidates:
        candidates.append(url)
    return list(dict.fromkeys(candidates))


def build_candidates_hku(entry: dict) -> list[str]:
    """hub.hku.hk (The University of Hong Kong Scholars Hub):
    DSpace CRIS with Cloudflare Turnstile protection.
    Candidate bitstream or handle URL.
    """
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []
    if "/bitstream/" in url or url.lower().endswith(".pdf"):
        candidates.append(url)
    m = re.search(r"/handle/10722/(\d+)", url)
    if m:
        item_id = m.group(1)
        candidates.append(f"https://hub.hku.hk/bitstream/10722/{item_id}/1/content.pdf")
    if url not in candidates:
        candidates.append(url)
    return list(dict.fromkeys(candidates))


def build_candidates_jfda(entry: dict) -> list[str]:
    """jfda-online.com: abstract page -> citation_pdf_url -> viewcontent.cgi."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                return [urljoin(resp.url, pdf_url)]
    except Exception:
        pass
    return []


def build_candidates_osf(entry: dict) -> list[str]:
    """osf.io preprints: page -> extract osf.io/download/{file_id} link -> direct PDF."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            import re
            for m in re.finditer(r'https://osf\.io/download/[^"\s&<>]+', resp.text):
                dl = m.group(0)
                if dl not in candidates:
                    candidates.append(dl)
    except Exception:
        pass
    return candidates


def build_candidates_materialscience(entry: dict) -> list[str]:
    """materialsciencejournal.org: abstract page -> /download/{id} link -> PDF."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            import re
            for m in re.finditer(r'href="([^"]*/download/\d+[^"]*)"', resp.text):
                dl = urljoin(resp.url, m.group(1))
                return [dl]
    except Exception:
        pass
    return []


def build_candidates_hal(entry: dict) -> list[str]:
    """hal.science: abstract page -> citation_pdf_url -> /document (Anubis PoW -> skip phase1).
    theses.hal.science: routing falls back here (substring). URLs already at /document or
    needing /document -> no curl probe (Anubis blocks curl), return the document URL directly."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    netloc = urlsplit(url).netloc.lower()
    # theses.hal.science (and any HAL subdomain where the URL is the record/document):
    # curl gets Anubis-challenged, so just point the browser at the /document endpoint.
    if netloc != "hal.science" and not url.rstrip("/").endswith("/document"):
        return [url.rstrip("/") + "/document"]
    if url.rstrip("/").endswith("/document"):
        return [url.rstrip("/")]
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                return [urljoin(resp.url, pdf_url)]
    except Exception:
        pass
    return []


def build_candidates_thieme(entry: dict) -> list[str]:
    """thieme-connect.de: abstract page -> citation_pdf_url (CF challenge -> skip phase1)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = [url]
    # abstract page -> extract citation_pdf_url
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200 and not is_valid_pdf(resp.content):
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                absu = urljoin(resp.url, pdf_url)
                if absu not in candidates:
                    candidates.insert(0, absu)
    except Exception:
        pass
    return candidates


def build_candidates_iop(entry: dict) -> list[str]:
    """iopscience: resolve_url often already .../article/{doi}/pdf — direct GET works with browser Accept."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates: list[str] = []
    if url.rstrip("/").endswith("/pdf"):
        candidates.append(url)
        candidates.append(url.rstrip("/")[:-4])  # article page without /pdf
    else:
        candidates.append(url.rstrip("/") + "/pdf")
        candidates.append(url)
    return list(dict.fromkeys(candidates))


def build_candidates_preprints(entry: dict) -> list[str]:
    """preprints.org: resolve_url may lack /download — return both variants.
    URL da het /download hoac /download_pub -> khong append nua."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = [url]
    path = url.rstrip("/").lower()
    if not path.endswith(("/download", "/download_pub")):
        candidates.append(url.rstrip("/") + "/download")
    return list(dict.fromkeys(candidates))


def build_candidates_figshare(entry: dict) -> list[str]:
    """figshare.com: AWS WAF challenge -> dung API v2 lay download_url.
    URL dang /articles/{type}/{slug}/{id}?file={file_id} hoac /articles/{id}.
    Fallback: ndownloader truc tiep theo file_id tu query param."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    # fallback: file_id tu query param -> ndownloader truc tiep
    m_file = re.search(r"[?&]file=(\d+)", url)
    if m_file:
        candidates.append(f"https://ndownloader.figshare.com/files/{m_file.group(1)}")
    m = re.search(r"/articles/(?:[^/?#]+/)*?(\d+)(?:[/?#]|$)", url)
    if not m:
        return candidates
    article_id = m.group(1)
    try:
        session = create_curl_session()
        resp = session.get(f"https://api.figshare.com/v2/articles/{article_id}", timeout=30)
        data = json.loads(resp.text)
        files = data.get("files", [])
        pdf_links = [f["download_url"] for f in files if f.get("download_url") and f.get("name", "").lower().endswith(".pdf")]
        doc_links = [f["download_url"] for f in files if f.get("download_url") and f.get("name", "").lower().endswith((".docx", ".doc"))]
        other_links = [f["download_url"] for f in files if f.get("download_url") and f["download_url"] not in pdf_links and f["download_url"] not in doc_links]
        for link in pdf_links + doc_links + other_links:
            if link not in candidates:
                candidates.append(link)
    except Exception:
        pass
    return candidates


def build_candidates_spkx(entry: dict) -> list[str]:
    """www.spkx.net.cn (Magtech Chinese journal platform):
    Landing page co articleId -> POST showArticleFile.do -> lay tokenized pdfUrl -> direct PDF curl."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            html = resp.text
            art_id = None
            m = re.search(r"lsdy1\(['\"]PDF['\"],\s*['\"](\d+)['\"]", html)
            if m:
                art_id = m.group(1)
            if not art_id:
                m = re.search(r'<meta\s+name="citation_pdf_url"\s+content="[^"]*[?&]id=(\d+)"', html, re.I)
                if m:
                    art_id = m.group(1)
            if not art_id:
                m = re.search(r'articleId["\']?\s*[:=,]\s*["\']?(\d+)', html)
                if m:
                    art_id = m.group(1)

            if art_id:
                netloc = urlsplit(resp.url).netloc
                scheme = urlsplit(resp.url).scheme or "https"
                base = f"{scheme}://{netloc}"
                ts = int(time.time() * 1000)
                show_url = f"{base}/CN/article/showArticleFile.do?{ts}"
                r2 = session.post(
                    show_url,
                    data={"attachType": "PDF", "id": art_id, "json": "true"},
                    headers={"Referer": resp.url, "X-Requested-With": "XMLHttpRequest"},
                    timeout=30,
                )
                if r2.status_code == 200 and "[json]" in r2.text:
                    raw_json = r2.text.replace("[json]", "").strip()
                    jdata = json.loads(raw_json)
                    pdf_url = jdata.get("pdfUrl") or jdata.get("pdfMobileUrl")
                    if pdf_url and pdf_url not in candidates:
                        candidates.append(pdf_url)
    except Exception:
        pass
    return candidates


def build_candidates_reference_global(entry: dict) -> list[str]:
    """reference-global.com: AWS WAF 202 -> browser extract citation_pdf_url.
    Abstract /article/{doi} -> PDF /download/article/{doi}.pdf."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    m = re.search(r"(/article/.+)$", url)
    if m:
        candidates.append(f"https://reference-global.com/download{m.group(1)}.pdf")
    return candidates


def build_candidates_egms(entry: dict) -> list[str]:
    """egms.de: static site, .shtml abstract -> /static/pdf/... or extract from page."""
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    if ".pdf" in url.lower():
        return [url]
    candidates = []
    # 1. URL pattern: /static/(en|de)/journals/.../{id}.shtml -> /static/pdf/journals/.../{id}.pdf
    pdf_pattern = re.sub(r"/static/(?:en|de)/", "/static/pdf/", re.sub(r"\.s?html?$", ".pdf", url, flags=re.I))
    if pdf_pattern != url:
        candidates.append(pdf_pattern)
    # 2. Heuristic .pdf:
    heuristic = re.sub(r"\.s?html?$", ".pdf", url, flags=re.I)
    if heuristic not in candidates:
        candidates.append(heuristic)
    # 3. Fetch landing HTML to extract PDF hrefs
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=20, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    if url not in candidates:
        candidates.append(url)
    return list(dict.fromkeys(candidates))


def build_candidates_agrisci(entry: dict) -> list[str]:
    """agriscigroup.us: /articles/{ID}.php -> /download/{ID}."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    m = re.search(r"/articles/([^/]+)\.php", url)
    if m:
        base = url.split("/articles/")[0]
        return [f"{base}/download/{m.group(1)}"]
    return []


def build_candidates_mjm_usm(entry: dict) -> list[str]:
    """mjm.usm.my: CMS entry, link PDF nam trong HTML landing page."""
    return build_candidates_generic(entry)


def build_candidates_ithb(entry: dict) -> list[str]:
    """journals.itb.ac.id: OJS, /article/view/{id} -> /article/download/{id}/{galley}."""
    return build_candidates_ojs_generic(entry)


def build_candidates_ijphrd(entry: dict) -> list[str]:
    """medicopublication.com: OJS, /article/view/{id} -> /article/download/{id}/{galley}."""
    return build_candidates_ojs_generic(entry)


def build_candidates_tis_wu(entry: dict) -> list[str]:
    """tis.wu.ac.th: OJS, /article/view/{id} -> /article/download/{id}/{galley}."""
    return build_candidates_ojs_generic(entry)


def build_candidates_ojs2_frameset(entry: dict) -> list[str]:
    """OJS 2.x: citation_pdf_url -> trang frameset HTML -> tim link /article/download/{a}/{g} that."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            m = extract_citation_pdf_url(resp.text)
            if m:
                view_url = urljoin(resp.url, m)
                # thu download URL tuong ung: view/{a}/{g} -> download/{a}/{g}
                md = re.sub(r"/article/view/", "/article/download/", view_url)
                candidates.append(md)
                candidates.append(view_url)
    except Exception:
        pass
    return candidates


def build_candidates_generic(entry: dict, skip_curl_fallback: bool = False) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        px = entry.get("proxy_url")
        curl_timeout = 10 if skip_curl_fallback else 30
        resp = None
        if px:
            proxies_to_try = [px]
            if FALLBACK_PROXY and FALLBACK_PROXY != px:
                proxies_to_try.append(FALLBACK_PROXY)
            for _ in range(4):
                proxies_to_try.append(get_proxifly_proxy())
            for cur_px in proxies_to_try:
                session = create_curl_session_with_proxy(cur_px)
                try:
                    r_try = session.get(url, timeout=12, allow_redirects=True, verify=False)
                    if r_try.status_code < 500:
                        resp = r_try
                        entry["proxy_url"] = cur_px
                        break
                except Exception:
                    continue
            if resp is None:
                return []
        else:
            session = create_curl_session()
            # verify=False: mot so host (unican) thieu intermediate cert
            resp = session.get(url, timeout=curl_timeout, allow_redirects=True, verify=False)
        if resp.status_code != 200 and not skip_curl_fallback:
            try:
                s_std = requests.Session()
                s_std.headers.update({
                    "User-Agent": (
                        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                        "AppleWebKit/537.36 (KHTML, like Gecko) "
                        "Chrome/131.0.0.0 Safari/537.36"
                    )
                })
                r_std = s_std.get(url, timeout=30, allow_redirects=True, verify=False)
                if r_std.status_code != 200 and "window.location" in r_std.text:
                    r_std = s_std.get(url, timeout=30, allow_redirects=True, verify=False)
                if r_std.status_code == 200:
                    resp = r_std
            except Exception:
                pass
        if resp.status_code == 200:
            if b"%PDF" in resp.content[:200]:
                return [resp.url]  # resolve_url da tro toi PDF truc tiep (arxiv /pdf/)
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
            # OJS galley view page: PDF embed qua <iframe src="/article/download/..."> 
            # (vd innovareacademics: view/3781/7959 -> iframe download/3781/7959)
            for m in re.finditer(r'<iframe[^>]+src="([^"]+)"', resp.text, re.I | re.S):
                src = html_unescape(m.group(1).strip())
                if any(k in src for k in ('/download/', '.pdf', 'viewcontent', '/download?')):
                    candidates.append(urljoin(resp.url, src))
            # OJS /article/download/... tu the <a> download hoac JS pdfUrl
            for m in re.finditer(r'href=["\']([^"\']*/article/download/[^"\']*)["\']', resp.text, re.I):
                d_url = urljoin(resp.url, html_unescape(m.group(1).strip()))
                if d_url not in candidates:
                    candidates.append(d_url)
            for m in re.finditer(r'pdfUrl\s*=\s*["\']([^"\']+)["\']', resp.text, re.I):
                d_url = urljoin(resp.url, html_unescape(m.group(1).strip()))
                if d_url not in candidates:
                    candidates.append(d_url)
            if "/article/view/" in url:
                dl_direct = re.sub(r"/article/view/", "/article/download/", url)
                if dl_direct not in candidates:
                    candidates.append(dl_direct)
            # Raw PDF URL trong HTML/JS (vd neliti: media URL + hash .pdf trong JSON/script)
            for m in re.finditer(r'https?://[^\s"\'<>]+?\.pdf(?:\?[^\s"\'<>]*)?', resp.text, re.I):
                candidates.append(m.group(0).rstrip('\\'))
            # pdf.js wrapper: ?file=<url pdf> (vd vujs.vn api/view.aspx, URL co dau/khoang trang)
            m_file = re.search(r'file=([^"\']+?\.pdf[^"\']*)', resp.text, re.I)
            if m_file:
                furl = urljoin(resp.url, html_unescape(m_file.group(1)))
                if furl not in candidates:
                    candidates.append(furl)
    except Exception:
        pass
    if "/article/view/" in url:
        dl_direct = re.sub(r"/article/view/", "/article/download/", url)
        if dl_direct not in candidates:
            candidates.append(dl_direct)
    return _same_host_only(candidates, url)


def _same_host_only(urls: list[str], base_url: str) -> list[str]:
    """Bo candidate localhost/host la (HTML hay embed link dev/noi bo)."""
    base_host = urlsplit(base_url).netloc.lower().split(":")[0]
    base_domain = ".".join(base_host.split(".")[-2:])
    ok = []
    for u in urls:
        host = urlsplit(u).netloc.lower().split(":")[0]
        if host in ("localhost", "127.0.0.1", "::1") or not host:
            continue
        if not (host == base_host or host == base_domain or host.endswith("." + base_domain)):
            continue
        ok.append(u)
    return ok


_OSTI_PROXY_LOCK = threading.Lock()
_OSTI_LIST_CACHE: tuple[float, list[str]] | None = None
_OSTI_HOST_PROXY_CACHE: dict[str, tuple[float, str]] = {}
_OSTI_HOST_TTL_S = 600.0
_OSTI_LIST_TTL_S = 300.0


def invalidate_osti_proxy(url: str, bad_proxy: str | None = None) -> None:
    """Clear cached proxy for target host (and any host using bad_proxy)."""
    host = (urlsplit(url or "").netloc or "").lower()
    with _OSTI_PROXY_LOCK:
        if host and host in _OSTI_HOST_PROXY_CACHE:
            if not bad_proxy or _OSTI_HOST_PROXY_CACHE[host][1] == bad_proxy:
                _OSTI_HOST_PROXY_CACHE.pop(host, None)
        if bad_proxy:
            for h in [k for k, (_, px) in _OSTI_HOST_PROXY_CACHE.items() if px == bad_proxy]:
                _OSTI_HOST_PROXY_CACHE.pop(h, None)


def _get_osti_proxy_candidates(force_refresh: bool = False) -> list[str]:
    """Fetch ProxyScrape US HTTP proxies (cached) followed by fallback seeds."""
    global _OSTI_LIST_CACHE
    now = time.monotonic()
    with _OSTI_PROXY_LOCK:
        if not force_refresh and _OSTI_LIST_CACHE and (now - _OSTI_LIST_CACHE[0]) < _OSTI_LIST_TTL_S:
            return list(_OSTI_LIST_CACHE[1])

    fresh: list[str] = []
    try:
        r = cffi_requests.get(OSTI_PROXY_LIST_URL, timeout=10)
        if r.status_code == 200:
            fresh = [f"http://{p.strip()}" for p in r.text.split() if p.strip()][:15]
    except Exception:
        pass
    combined = list(dict.fromkeys(fresh + list(OSTI_PROXY_SEEDS)))
    if fresh:
        with _OSTI_PROXY_LOCK:
            _OSTI_LIST_CACHE = (time.monotonic(), combined)
    return combined


def _probe_osti_proxy(url: str, px: str) -> tuple[float, str] | None:
    session = create_curl_session()
    t0 = time.perf_counter()
    resp = None
    try:
        resp = session.get(
            url, timeout=8, allow_redirects=True, verify=True,
            proxies={"http": px, "https": px}, stream=True,
        )
        if resp.status_code != 200:
            return None
        got = 0
        for chunk in resp.iter_content(65536):
            got += len(chunk)
            if got >= 262144:
                break
        if got == 0:
            return None
        return time.perf_counter() - t0, px
    except Exception:
        return None
    finally:
        if resp is not None:
            try:
                resp.close()
            except Exception:
                pass


def _pick_osti_proxy(url: str, force_refresh: bool = False) -> str | None:
    """osti.gov bi geo-block IP VN -> chon proxy dang song (co cache theo host + probe song song)."""
    host = (urlsplit(url or "").netloc or "").lower()
    now = time.monotonic()
    if not force_refresh and host:
        with _OSTI_PROXY_LOCK:
            cached = _OSTI_HOST_PROXY_CACHE.get(host)
            if cached and (now - cached[0]) < _OSTI_HOST_TTL_S:
                return cached[1]

    candidates = _get_osti_proxy_candidates(force_refresh=force_refresh)[:12]
    if not candidates:
        return None

    best_dt: float | None = None
    best_px: str | None = None
    ex = concurrent.futures.ThreadPoolExecutor(max_workers=min(8, len(candidates)))
    try:
        futures = {ex.submit(_probe_osti_proxy, url, px): px for px in candidates}
        for fut in concurrent.futures.as_completed(futures):
            try:
                res = fut.result()
            except Exception:
                continue
            if not res:
                continue
            dt, px = res
            if best_dt is None or dt < best_dt:
                best_dt, best_px = dt, px
            if dt <= 4.0:
                break
    finally:
        ex.shutdown(wait=False, cancel_futures=True)

    if best_px and host:
        with _OSTI_PROXY_LOCK:
            _OSTI_HOST_PROXY_CACHE[host] = (time.monotonic(), best_px)
    return best_px


def build_candidates_osti(entry: dict) -> list[str]:
    """osti.gov: can proxy (geo-block); /servlets/purl/{id} = PDF endpoint, /biblio/{id} = landing."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    caller_proxy = entry.get("proxy_url")
    for attempt in range(2):
        px = caller_proxy if (attempt == 0 and caller_proxy) else _pick_osti_proxy(url, force_refresh=(attempt > 0))
        if not px:
            return []
        entry["proxy_url"] = px
        if "/servlets/purl/" in url:
            return [url]
        try:
            resp = create_curl_session_with_proxy(px).get(
                url, timeout=REQUEST_TIMEOUT, allow_redirects=True, verify=False)
            if resp.status_code == 200:
                if b"%PDF" in resp.content[:200]:
                    return [resp.url]
                pdf_url = extract_citation_pdf_url(resp.text)
                if pdf_url:
                    return [urljoin(resp.url, pdf_url)]
                return _same_host_only(extract_pdf_hrefs(resp.text, resp.url), resp.url)
        except Exception:
            pass
        if caller_proxy:
            break
        invalidate_osti_proxy(url, px)
    entry.pop("proxy_url", None)
    return []


def build_candidates_insa(entry: dict) -> list[str]:
    """repositorio.insa.pt: host bi timeout tu IP local -> proxy; DSpace7 /bitstreams/.../download."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    px = entry.get("proxy_url") or _pick_osti_proxy(url)
    if not px:
        print("  [insa] no proxy available")
        return []
    entry["proxy_url"] = px
    try:
        resp = create_curl_session_with_proxy(px).get(
            url, timeout=REQUEST_TIMEOUT, allow_redirects=True, verify=False)
        if resp.status_code != 200:
            print(f"  [insa] HTTP {resp.status_code}")
            return []
        if b"%PDF" in resp.content[:200]:
            return [resp.url]
        out = []
        pdf_url = extract_citation_pdf_url(resp.text)
        if pdf_url:
            out.append(urljoin(resp.url, pdf_url))
        for link in extract_pdf_hrefs(resp.text, resp.url):
            if link not in out:
                out.append(link)
        return out
    except Exception as e:
        print(f"  [insa] error: {str(e)[:80]}")
        return []


def build_candidates_bilkent(entry: dict) -> list[str]:
    """repository.bilkent.edu.tr: geo-block IP VN -> proxy; DSpace7 -> bitstream download."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    px = entry.get("proxy_url") or _pick_osti_proxy(url)
    if not px:
        print("  [bilkent] no proxy available")
        return []
    entry["proxy_url"] = px
    try:
        resp = create_curl_session_with_proxy(px).get(
            url, timeout=REQUEST_TIMEOUT, allow_redirects=True, verify=False)
        if resp.status_code != 200:
            print(f"  [bilkent] HTTP {resp.status_code}")
            return []
        if b"%PDF" in resp.content[:200]:
            return [resp.url]
        out = []
        pdf_url = extract_citation_pdf_url(resp.text)
        if pdf_url:
            out.append(urljoin(resp.url, pdf_url))
        for m in re.finditer(r'/bitstreams/([0-9a-f-]{36})/download', resp.text, re.I):
            cand = f"{urlsplit(resp.url).scheme}://{urlsplit(resp.url).netloc}/bitstreams/{m.group(1)}/download"
            if cand not in out:
                out.append(cand)
        for m in re.finditer(r'/server/api/core/bitstreams/([0-9a-f-]{36})/content', resp.text, re.I):
            cand = f"{urlsplit(resp.url).scheme}://{urlsplit(resp.url).netloc}/server/api/core/bitstreams/{m.group(1)}/content"
            if cand not in out:
                out.append(cand)
        return out
    except Exception as e:
        print(f"  [bilkent] error: {str(e)[:80]}")
        return []


def _fetch_js_challenge(session, url: str, timeout: int = 30):
    """Chan bot bang cookie 'js-challenge' (div#jc-data): GET -> lay data-token -> GET lai."""
    resp = session.get(url, timeout=timeout, allow_redirects=True, verify=False)
    m = re.search(r'data-token="([^"]+)"', resp.text or "")
    if m:
        session.cookies.set("js-challenge", m.group(1),
                            domain=urlsplit(url).hostname, path="/")
        resp = session.get(url, timeout=timeout, allow_redirects=True, verify=False)
    return resp


def _norm_title(t: str) -> str:
    return re.sub(r"[^a-z0-9]+", " ", (t or "").lower()).strip()


def build_candidates_ds_js(entry: dict) -> list[str]:
    """DSpace + cookie js-challenge (s-space.snu.ac.kr): GET -> cookie -> lay PDF href."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if url.startswith("http://"):
        url = "https://" + url[len("http://"):]
    session = create_curl_session()
    try:
        resp = _fetch_js_challenge(session, url)
        if resp.status_code != 200:
            print(f"  [ds_js] HTTP {resp.status_code} on {url[:80]}")
            return []
        out = []
        pdf_url = extract_citation_pdf_url(resp.text)
        if pdf_url:
            out.append(urljoin(resp.url, pdf_url))
        for link in extract_pdf_hrefs(resp.text, resp.url):
            if link not in out:
                out.append(link)
        return out
    except Exception as e:
        print(f"  [ds_js] error: {str(e)[:80]}")
        return []


def build_candidates_ds7_landing(entry: dict) -> list[str]:
    """DSpace 7 SPA (scholarsbank.uoregon.edu): curl 403, PDF chi co trong meta tag sau khi
    JS render -> builder tra ve [] de phase2 cloakbrowser tu extract tu trang da load."""
    url = (entry.get("resolve_url") or "").strip()
    if url and (re.search(r"\.pdf($|\?)", url, re.I) or "/server/api/core/bitstreams/" in url or "/bitstreams/" in url):
        return [url]
    return []


def build_candidates_bridgeport(entry: dict) -> list[str]:
    """scholarworks.bridgeport.edu: DSpace 7, handle cu 123456789/N doi sang 20.500.14548/N
    -> resolve qua pid/find, ghi lai resolve_url, phase2 cloakbrowser extract meta PDF."""
    url = (entry.get("resolve_url") or "").strip()
    m = re.search(r"handle/(\d+)/(\d+)", url or "")
    if m and m.group(1) == "123456789":
        s = create_curl_session()
        suffix = m.group(2)
        for hid in (f"20.500.14548/{suffix}", f"123456789/{suffix}"):
            try:
                r = s.get(f"https://scholarworks.bridgeport.edu/server/api/pid/find?id={hid}",
                          timeout=30, verify=False, headers={"Accept": "application/json"})
                if r.status_code == 200 and "application" in (r.headers.get("Content-Type") or ""):
                    j = r.json()
                    if j.get("uuid"):
                        new_url = f"https://scholarworks.bridgeport.edu/entities/publication/{j['uuid']}"
                        print(f"  [bridgeport] handle {m.group(1)}/{suffix} -> {j.get('handle')}")
                        entry["resolve_url"] = new_url
                        break
            except Exception:
                continue
    return []


def build_candidates_unist(entry: dict) -> list[str]:
    """scholarworks.unist.ac.kr: DSpace 6 + cookie js-challenge.
    Handle cu bi re-index ('Invalid Identifier') -> tim lai bang title tuyet doi."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    url = url if url.startswith("https://") else \
        ("https://" + url[len("http://"):] if url.startswith("http://") else "https://" + url)
    base = f"{urlsplit(url).scheme}://{urlsplit(url).netloc}"
    session = create_curl_session()
    try:
        resp = _fetch_js_challenge(session, url)
        title = (resp.text or "")[:4000]
        if resp.status_code != 200 or "Invalid Identifier" in title or "Document Not Found" in title:
            q = (entry.get("title") or "").strip()
            if not q:
                return []
            s = session.get(f"{base}/simple-search?query={quote(q)}",
                            timeout=30, allow_redirects=True, verify=False)
            want = _norm_title(q)
            hit = None
            for h, t in re.findall(r'href="(/handle/[\d/]+)"[^>]*>([^<]{10,250})<', s.text or ""):
                if _norm_title(html_unescape(t)) == want:
                    hit = urljoin(base, h)
                    break
            if not hit:
                return []
            print(f"  [unist] handle cu het han -> search title -> {hit}")
            resp = _fetch_js_challenge(session, hit)
        if resp.status_code != 200:
            return []
        out = []
        pdf_url = extract_citation_pdf_url(resp.text)
        if pdf_url:
            out.append(urljoin(resp.url, pdf_url))
        out.extend(extract_pdf_hrefs(resp.text, resp.url))
        seen, res = set(), []
        for u in out:
            if u not in seen:
                seen.add(u)
                res.append(u)
        return res
    except Exception:
        return []


def query_unpaywall_pmc(doi: str) -> str | None:
    """Unpaywall API -> URL PMC neu co (best_oa_location host la pubmedcentral/ncbi).
    Tra ve URL PMC dang https://pmc.ncbi.nlm.nih.gov/articles/PMC<id>/ hoac None."""
    if not doi:
        return None
    try:
        req = urllib.request.Request(
            f"https://api.unpaywall.org/v2/{doi}?email=tuanmai@example.org",
            headers={"Accept": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=8) as r:
            data = json.load(r)
    except Exception:
        return None
    for loc in data.get("oa_locations") or []:
        if loc.get("host_type") != "repository":
            continue
        pmh = (loc.get("pmh_id") or "")
        landing = (loc.get("url_for_landing_page") or loc.get("url") or "")
        pdf_u = (loc.get("url_for_pdf") or "")
        for text_src in (pmh, landing, pdf_u):
            m = re.search(r"pubmedcentral\.nih\.gov:(\d+)", text_src, re.I)
            if m:
                return f"https://pmc.ncbi.nlm.nih.gov/articles/PMC{m.group(1)}/"
            m = re.search(r"(?:pmc\.ncbi\.nlm\.nih\.gov|ncbi\.nlm\.nih\.gov/pmc|europepmc\.org)/(?:articles|article)/(?:PMC)?(\d+)", text_src, re.I)
            if m:
                return f"https://pmc.ncbi.nlm.nih.gov/articles/PMC{m.group(1)}/"
    return None


def query_europepmc_pmc(doi: str, title: str = "") -> str | None:
    """EuropePMC REST API -> URL PMC neu DOI/title khop va co PMCID (nhanh, khong can browser)."""
    doi_clean = (doi or "").strip()
    title_clean = _clean_search_title(title) if title else ""
    if doi_clean:
        query = f'DOI:"{doi_clean}"'
    elif title_clean:
        query = f'TITLE:"{title_clean}"'
    else:
        return None
    try:
        r = cffi_requests.get(
            "https://www.ebi.ac.uk/europepmc/webservices/rest/search",
            params={"query": query, "format": "json", "resultType": "lite"},
            timeout=6,
        )
        if r.status_code != 200:
            return None
        results = (r.json() or {}).get("resultList", {}).get("result") or []
    except Exception:
        return None
    doi_low = doi_clean.lower()
    for item in results:
        pmcid = (item.get("pmcid") or "").strip().upper()
        if not pmcid.startswith("PMC"):
            continue
        item_doi = (item.get("doi") or "").strip().lower()
        item_title = (item.get("title") or "").strip()
        if (doi_low and item_doi == doi_low) or (title_clean and item_title and is_title_match(title_clean, item_title)):
            return f"https://pmc.ncbi.nlm.nih.gov/articles/{pmcid}/"
    return None


def build_candidates_cffi_meta_pdf(entry: dict) -> list[str]:
    """Dung curl_cffi (chrome131) lay citation_pdf_url / link .pdf chinh (bo qua /suppl/) cho cac site OA nhanh."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    try:
        r = cffi_requests.get(url, impersonate="chrome131", timeout=15, allow_redirects=True)
        if r.status_code != 200:
            return []
        if is_valid_pdf(r.content):
            return [r.url]
        html = r.text or ""
        out: list[str] = []
        for m in re.finditer(
            r'<meta[^>]+name=["\']citation_pdf_url["\'][^>]+content=["\']([^"\']+)["\']|'
            r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+name=["\']citation_pdf_url["\']',
            html,
            re.I,
        ):
            c = (m.group(1) or m.group(2) or "").strip()
            if c:
                full = urljoin(r.url, c)
                if full not in out:
                    out.append(full)
        for m in re.finditer(r'href=["\']([^"\']+\.pdf(?:\?[^"\']*)?)["\']', html, re.I):
            c = m.group(1).strip()
            if "/suppl/" in c.lower() or "suppl_file" in c.lower() or "_app.pdf" in c.lower():
                continue
            full = urljoin(r.url, c)
            if full not in out:
                out.append(full)
        return out[:5]
    except Exception:
        return []


def build_candidates_zenodo(entry: dict) -> list[str]:
    """zenodo.org: CF 403 -> browser. /records/{id} -> extract /files/*.pdf."""
    url = (entry.get("resolve_url") or "").strip()
    return [url] if url else []


def build_candidates_theses_hal(entry: dict) -> list[str]:
    """theses.hal.science: /{id} or /{id}/document -> direct PDF download."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    # If URL already ends with /document, keep it; otherwise append
    if not url.rstrip("/").endswith("/document"):
        url = url.rstrip("/") + "/document"
    return [url]


def build_candidates_theses_hal(entry: dict) -> list[str]:
    """theses.hal.science: URL is or points to /document -> browser fetch (Anubis challenge)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if not url.rstrip("/").endswith("/document"):
        url = url.rstrip("/") + "/document"
    return [url]


def build_candidates_theses_hal(entry: dict) -> list[str]:
    """theses.hal.science: /{id} -> /{id}/document (Anubis challenge -> browser, no curl probe)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if url.rstrip("/").endswith("/document"):
        return [url.rstrip("/")]
    return [url.rstrip("/") + "/document"]


def build_candidates_macau_kiel(entry: dict) -> list[str]:
    """macau.uni-kiel.de: MCR -> extract /servlets/MCRFileNodeServlet/*.pdf."""
    url = (entry.get("resolve_url") or "").strip()
    return [url] if url else []


def build_candidates_publications_rwth(entry: dict) -> list[str]:
    """publications.rwth-aachen.de: /record/{id} -> /record/{id}/files/{fid}.pdf (browser extract)."""
    url = (entry.get("resolve_url") or "").strip()
    return [url] if url else []


def build_candidates_dspace7_api(entry: dict) -> list[str]:
    """DSpace 7 (gatech, helda): landing -> /server/api/core/bitstreams/{uuid}/content.
    /bitstreams/{uuid}/download tra HTML redirect (khong phai PDF) -> phai dung /content."""
    return _dspace7_api_walk(entry, create_curl_session())


def build_candidates_ds7_api_chrome(entry: dict) -> list[str]:
    """DSpace 7 API bang impersonate='chrome' — host chan chrome131 TLS fingerprint
    (vd cadmus.eui.eu tra 403 Forbidden cho chrome131)."""
    return _dspace7_api_walk(entry, cffi_requests.Session(impersonate="chrome"))


def build_candidates_cgspace(entry: dict) -> list[str]:
    """CGSpace (DSpace 8): item ORIGINAL bundle co the rong (metadata-only) ->
    lay cg.identifier.url (bai goc tren OJS external) va trich PDF link."""
    out = _dspace7_api_walk(entry, create_curl_session())
    if out:
        return out
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    parts = urlsplit(url)
    mh = re.search(r"/handle/([^?#]+)", parts.path)
    mi = re.search(r"/items/([0-9a-f-]{36})", parts.path, re.I) if not mh else None
    pid = mh.group(1) if mh else (mi.group(1) if mi else None)
    if not pid:
        return []
    try:
        session = create_curl_session()
        p = session.get(f"{parts.scheme}://{parts.netloc}/server/api/pid/find",
                        params={"id": pid}, timeout=30, allow_redirects=True)
        if p.status_code != 200:
            return []
        md = ((p.json() or {}).get("metadata") or {})
        ext = ((md.get("cg.identifier.url") or [{}])[0] or {}).get("value")
        if not ext:
            return []
        r = session.get(ext, timeout=40, allow_redirects=True, verify=False)
        if r.status_code != 200:
            return []
        cands = []
        cu = extract_citation_pdf_url(r.text)
        if cu:
            cands.append(urljoin(r.url, cu))
        for link in extract_pdf_hrefs(r.text, r.url):
            if link not in cands:
                cands.append(link)
        return cands
    except Exception:
        return []


def build_candidates_anid(entry: dict) -> list[str]:
    """ANID (repositorio.anid.cl): DSpace 7 Angular SPA.
    Backend REST API is hosted at https://repositorio.be-anid.com/server/api.
    Extract UUID from /entities/articulo/{uuid} or /items/{uuid}.
    Fetch metadata from backend API to populate entry['title'] (enabling RG fallback if metadata-only).
    Fetch bitstreams from /server/api/core/items/{uuid}/bundles if available."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []

    m = re.search(r"/(?:items|entities/[^/]+)/([0-9a-f-]{36})", url, re.I)
    if not m:
        return []
    uuid = m.group(1)

    cands = []
    try:
        session = cffi_requests.Session(impersonate="chrome131")
        api_base = "https://repositorio.be-anid.com/server/api"
        # 1. Fetch item metadata to extract title if missing
        res = session.get(f"{api_base}/core/items/{uuid}", timeout=20)
        if res.status_code == 200:
            md = (res.json() or {}).get("metadata", {})
            t_val = ((md.get("dc.title") or [{}])[0] or {}).get("value")
            if t_val and not entry.get("title"):
                entry["title"] = t_val.strip()

        # 2. Fetch bundles to look for bitstreams
        b_res = session.get(f"{api_base}/core/items/{uuid}/bundles", timeout=20)
        if b_res.status_code == 200:
            bundles = (b_res.json() or {}).get("_embedded", {}).get("bundles", [])
            for b in bundles:
                if (b.get("name") or "") == "ORIGINAL":
                    b_uuid = b.get("uuid")
                    if b_uuid:
                        bs_res = session.get(f"{api_base}/core/bundles/{b_uuid}/bitstreams", timeout=20)
                        if bs_res.status_code == 200:
                            bitstreams = (bs_res.json() or {}).get("_embedded", {}).get("bitstreams", [])
                            for bit in bitstreams:
                                href = ((bit.get("_links") or {}).get("content") or {}).get("href")
                                if href:
                                    cands.append(href)
    except Exception:
        pass

    return cands


def build_candidates_seafdec(entry: dict) -> list[str]:
    """SEAFDEC DSpace: landing /handle/{id} -> citation_pdf_url, /bitstream/,
    hoặc link bài gốc trên tạp chí/kho ngoài (vd fhs-afs.net/daa_vi_files/35.pdf,
    worldfishcenter.org/bitstreams/.../download)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if re.search(r"\.pdf($|\?)", url, re.I):
        return [url]
    out = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            pdf = extract_citation_pdf_url(resp.text)
            if pdf and not re.search(r"\.(?:jpg|jpeg|png|gif)($|\?)", pdf, re.I):
                cand = urljoin(resp.url, pdf)
                if cand not in out:
                    out.append(cand)
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if not re.search(r"\.(?:jpg|jpeg|png|gif)($|\?)", link, re.I) and link not in out:
                    out.append(link)
            for m in re.finditer(r'https?://[^\s<>"\'\\]+\.pdf[^\s<>"\'\\]*', resp.text, re.I):
                cand = re.sub(r'[-.,;]+$', '', m.group(0))
                if not re.search(r"\.(?:jpg|jpeg|png|gif)($|\?)", cand, re.I) and cand not in out:
                    out.append(cand)
            for m in re.finditer(r'https?://[^\s<>"\'\\]+/bitstreams/[0-9a-f-]{36}/download', resp.text, re.I):
                cand = re.sub(r'[-.,;]+$', '', m.group(0))
                if cand not in out:
                    out.append(cand)
    except Exception:
        pass
    return out


def load_hrcak_cookies() -> dict[str, str]:
    ck_file = Path(__file__).resolve().parent / "hrcak_cookies.json"
    if not ck_file.exists():
        return {}
    try:
        data = json.loads(ck_file.read_text(encoding="utf-8"))
        return {c["name"]: c["value"] for c in data.get("cookies", [])}
    except Exception:
        return {}


def build_candidates_hrcak(entry: dict) -> list[str]:
    """Hrcak: /en/file/{id} hoac /file/{id} -> tai truc tiep PDF qua https://hrcak.srce.hr/file/{id}.
    Neu la landing page thi dung session co cookie de load va lay link /file/{id}."""
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    m = re.search(r"hrcak\.srce\.hr/(?:en/)?file/(\d+)", url, re.I)
    if m:
        return [f"https://hrcak.srce.hr/file/{m.group(1)}"]
    try:
        session = create_curl_session()
        cks = load_hrcak_cookies()
        if cks:
            session.cookies.update(cks)
        resp = session.get(url, timeout=20, allow_redirects=True)
        if resp.status_code == 200:
            file_ids = re.findall(r"/file/(\d+)", resp.text, re.I)
            if file_ids:
                return [f"https://hrcak.srce.hr/file/{fid}" for fid in dict.fromkeys(file_ids)]
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                return [urljoin(resp.url, pdf_url)]
    except Exception:
        pass
    return build_candidates_generic(entry)


def build_candidates_proquest(entry: dict) -> list[str]:
    """ProQuest OpenView (/openview/...): extract embedded PDF from <embed id="openViewPdf" src="...">."""
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            m = re.search(r'id=["\']openViewPdf["\']\s+src=["\']([^"\']+)["\']', resp.text, re.I)
            if not m:
                m = re.search(r'<embed[^>]+type=["\']application/pdf["\'][^>]+src=["\']([^"\']+)["\']', resp.text, re.I)
            if not m:
                m = re.search(r'(https://media\.proquest\.com/media/[^\s"\'<>#]+)', resp.text, re.I)
            if m:
                pdf_url = m.group(1).split("#")[0]
                return [pdf_url]
    except Exception:
        pass
    return build_candidates_generic(entry)


def build_candidates_google_patents(entry: dict) -> list[str]:
    """Google Patents (patents.google.com):
    extract citation_pdf_url (patentimages.storage.googleapis.com)."""
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                return [pdf_url]
            m = re.findall(r'https?://patentimages\.storage\.googleapis\.com/[^\s"\'<>]+?\.pdf', resp.text)
            if m:
                return list(dict.fromkeys(m))
    except Exception:
        pass
    return []


def build_candidates_ds7_api_proxy(entry: dict) -> list[str]:
    """DSpace 7/8 SPA bi chan TCP truc tiep tu VN (vd chesterrep.openrepository.com)
    -> builder dung proxy (PROXY_DOMAINS da gan entry['proxy_url'] truoc khi builder chay)."""
    px = entry.get("proxy_url") or KOREASCIENCE_PROXY
    return _dspace7_api_walk(entry, create_curl_session_with_proxy(px))


def build_candidates_enpuir(entry: dict) -> list[str]:
    """enpuir.npu.edu.ua: redirect sang enpuir.udu.edu.ua (DSpace 7).
    Khong filter same-host vi domain goc redirect sang domain khac."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    out = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            base = resp.url
            for m in re.finditer(r'/bitstreams/([0-9a-f-]{36})/download', resp.text, re.I):
                out.append(f"{urlsplit(base).scheme}://{urlsplit(base).netloc}"
                           f"/bitstreams/{m.group(1)}/download")
            for m in re.finditer(r'/server/api/core/bitstreams/([0-9a-f-]{36})/content', resp.text, re.I):
                out.append(f"{urlsplit(base).scheme}://{urlsplit(base).netloc}"
                           f"/server/api/core/bitstreams/{m.group(1)}/content")
    except Exception:
        pass
    seen, res = set(), []
    for u in out:
        if u not in seen:
            seen.add(u)
            res.append(u)
    return res


def build_candidates_eprints_lse(entry: dict) -> list[str]:
    """eprints.lse.ac.uk: redirect sang researchonline.lse.ac.uk (direct PDF).
    Khong filter same-host vi domain goc redirect sang domain khac."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        ctype = (resp.headers.get("Content-Type") or "").lower()
        if resp.status_code == 200 and ("pdf" in ctype or url.lower().endswith(".pdf")):
            candidates.append(resp.url)
    except Exception:
        pass
    return candidates


def build_candidates_eprints_maynooth(entry: dict) -> list[str]:
    """eprints.maynoothuniversity.ie: redirect sang mural.maynoothuniversity.ie.
    Khong filter same-host vi domain goc redirect sang domain khac."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    return candidates


def build_candidates_era_daf(entry: dict) -> list[str]:
    """era.daf.qld.gov.au: redirect sang era.dpi.qld.gov.au.
    Khong filter same-host vi domain goc redirect sang domain khac."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    return candidates


def build_candidates_etheses_dur(entry: dict) -> list[str]:
    """etheses.dur.ac.uk: redirect sang etheses.durham.ac.uk.
    Khong filter same-host vi domain goc redirect sang domain khac."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        px = entry.get("proxy_url") or FALLBACK_PROXY
        session = create_curl_session_with_proxy(px) if px else create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    return candidates


def build_candidates_etheses_durham(entry: dict) -> list[str]:
    """etheses.durham.ac.uk: EPrints (geo-block VN -> can proxy)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    px = entry.get("proxy_url") or FALLBACK_PROXY
    entry["proxy_url"] = px
    if re.search(r"\.pdf($|\?)", url, re.I):
        return [url]
    candidates = []
    try:
        session = create_curl_session_with_proxy(px) if px else create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    return candidates or [url]


def build_candidates_etheses_lse(entry: dict) -> list[str]:
    """etheses.lse.ac.uk: redirect sang researchonline.lse.ac.uk.
    Khong filter same-host vi domain goc redirect sang domain khac."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    return candidates


def build_candidates_oceanrep(entry: dict) -> list[str]:
    """oceanrep.geomar.de (EPrints - GEOMAR Helmholtz Centre):
    - Neu la direct PDF: return [url].
    - Neu la landing page: lay meta eprints.document_url hoac link PDF, loc bo thumbnail preview.
    """
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if re.search(r"\.pdf($|\?)", url, re.I):
        return [url]
    candidates = build_candidates_generic(entry)
    clean = []
    for c in candidates:
        if "haspreviewThumbnailVersion" in c or "thumbnail" in c.lower():
            continue
        if c not in clean:
            clean.append(c)
    return clean or candidates


def build_candidates_qut(entry: dict) -> list[str]:
    """eprints.qut.edu.au (EPrints - Queensland University of Technology):
    - Neu la direct PDF: return [url].
    - Neu la landing page: trich xuat eprints.document_url hoac link PDF, loc bo thumbnail preview.
    """
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if re.search(r"\.pdf($|\?)", url, re.I):
        return [url]
    candidates = build_candidates_generic(entry)
    clean = []
    for c in candidates:
        if "thumbnailversion" in c.lower() or "preview" in c.lower() or "thumbnail" in c.lower():
            continue
        if c not in clean:
            clean.append(c)
    return clean or candidates


def build_candidates_eteze(entry: dict) -> list[str]:
    """eteze.bg.ac.rs: landing page -> fedorabg.bg.ac.rs download.
    Khong filter same-host vi link PDF o subdomain khac."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
            for m in re.finditer(r'href="([^"]*/(?:download|content)[^"]*)"', resp.text, re.I):
                link = urljoin(resp.url, m.group(1))
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    return candidates


def _dspace7_api_walk(entry: dict, session) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    # URL da la /server/api/core/bitstreams/{uuid}/content -> PDF truc tiep
    if re.search(r"/server/api/core/bitstreams/[0-9a-f-]{36}/content", url, re.I):
        return [url]
    # URL da truc tiep /bitstreams/{uuid}/download -> uu tien /server/api/.../content
    m = re.match(r"(https?://[^/]+)(/.*?)?/bitstreams/([0-9a-f-]{36})/(?:download|content).*", url, re.I)
    if m:
        base = m.group(1)
        uuid = m.group(3)
        return [f"{base}/server/api/core/bitstreams/{uuid}/content", url]
    # URL chua /bitstream/ (legacy DSpace bitstream vd /bitstream/1813/5075/1/FLS-069.pdf) -> follow redirect
    if "/bitstream/" in url:
        try:
            head_resp = session.get(url, timeout=20, allow_redirects=True)
            bm = re.search(r'/bitstreams/([0-9a-f-]{36})/(?:download|content)', head_resp.url, re.I)
            if bm:
                base = f"{urlsplit(head_resp.url).scheme}://{urlsplit(head_resp.url).netloc}"
                return [f"{base}/server/api/core/bitstreams/{bm.group(1)}/content", head_resp.url, url]
            if head_resp.status_code == 200 and "pdf" in (head_resp.headers.get("Content-Type") or "").lower():
                return [head_resp.url]
        except Exception:
            pass
        if re.search(r"\.pdf($|[?;])", url, re.I):
            return [url]
    # URL da la PDF truc tiep (hoac co ?/;)
    if re.search(r"\.pdf($|[?;])", url, re.I):
        return [url]
    out = []
    try:
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                out.append(urljoin(resp.url, pdf_url))
                bm = re.search(r'/bitstreams/([0-9a-f-]{36})/(?:download|content)', pdf_url, re.I)
                if bm:
                    out.insert(0, f"{urlsplit(resp.url).scheme}://{urlsplit(resp.url).netloc}"
                                  f"/server/api/core/bitstreams/{bm.group(1)}/content")
            out.extend(extract_pdf_hrefs(resp.text, resp.url))
            for m in re.finditer(r'/bitstreams/([0-9a-f-]{36})/download', resp.text, re.I):
                out.append(f"{urlsplit(resp.url).scheme}://{urlsplit(resp.url).netloc}"
                           f"/server/api/core/bitstreams/{m.group(1)}/content")
                out.append(f"{urlsplit(resp.url).scheme}://{urlsplit(resp.url).netloc}"
                           f"/bitstreams/{m.group(1)}/download")
            # DSpace 7 often embed ready /server/api/core/bitstreams/{uuid}/content in state
            for m in re.finditer(r'/server/api/core/bitstreams/([0-9a-f-]{36})/content', resp.text, re.I):
                out.append(f"{urlsplit(resp.url).scheme}://{urlsplit(resp.url).netloc}"
                           f"/server/api/core/bitstreams/{m.group(1)}/content")
        # SPA (client-rendered) trang khong co link nao trong HTML -> hoi REST API:
        # /server/api/core/items/{uuid}/bundles -> bundle ORIGINAL -> bitstreams -> content
        if not out:
            item_uuid = None
            mi = re.search(r'/(?:items|entities/[^/]+)/([0-9a-f-]{36})', str(resp.url) + " " + url, re.I)
            if mi:
                item_uuid = mi.group(1)
            else:
                mh = re.search(r'(?:handle|bitstream)/(\d+/[^\s?#]+)', str(resp.url) + " " + url)
                if mh:
                    try:
                        base = f"{urlsplit(resp.url).scheme}://{urlsplit(resp.url).netloc}"
                        p = session.get(f"{base}/server/api/pid/find",
                                        params={"id": mh.group(1).rstrip("/")}, timeout=30)
                        if p.status_code == 200:
                            item_uuid = (p.json() or {}).get("uuid") or (p.json() or {}).get("id")
                    except Exception:
                        pass
            if item_uuid:
                try:
                    base = f"{urlsplit(resp.url).scheme}://{urlsplit(resp.url).netloc}"
                    if not entry.get("title"):
                        try:
                            it_res = session.get(f"{base}/server/api/core/items/{item_uuid}", timeout=15)
                            if it_res.status_code == 200:
                                md = (it_res.json() or {}).get("metadata", {})
                                t_val = ((md.get("dc.title") or [{}])[0] or {}).get("value")
                                if t_val:
                                    entry["title"] = t_val.strip()
                        except Exception:
                            pass
                    b = session.get(f"{base}/server/api/core/items/{item_uuid}/bundles",
                                    timeout=30, allow_redirects=True)
                    if b.status_code == 200:
                        bundles = (b.json().get("_embedded") or {}).get("bundles") or []
                        for bun in bundles:
                            if (bun.get("name") or "") != "ORIGINAL":
                                continue
                            bs = session.get(f"{base}/server/api/core/bundles/{bun.get('uuid')}/bitstreams",
                                             timeout=30, allow_redirects=True)
                            if bs.status_code != 200:
                                continue
                            for bit in (bs.json().get("_embedded") or {}).get("bitstreams") or []:
                                href = ((bit.get("_links") or {}).get("content") or {}).get("href")
                                if href:
                                    out.append(href)
                except Exception:
                    pass
    except Exception:
        pass
    seen, res = set(), []
    for u in out:
        if u not in seen:
            seen.add(u)
            res.append(u)
    return res


def build_candidates_ktu(entry: dict) -> list[str]:
    """KTU e-theses:
    - vb.ktu.edu/KTU:ELABAPDB{id} -> https://epubl.ktu.edu/object/elaba:{id}/MAIN (PDF)
    - virtualibiblioteka fulldisplay?docid=alma{num} -> primo pnxs q=any,contains,{num}
      -> elaba link trong JSON."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    m = re.search(r"ELABAPDB(\d+)", url, re.I)
    if m:
        return [f"https://epubl.ktu.edu/object/elaba:{m.group(1)}/MAIN"]
    m = re.search(r"docid=alma(\d+)", url, re.I)
    if m:
        try:
            session = create_curl_session()
            resp = session.get("https://virtualibiblioteka.ktu.edu/primaws/rest/pub/pnxs",
                               params={"q": f"any,contains,{m.group(1)}", "tab": "KTUIR",
                                       "scope": "KTUIR", "vid": "370LABT_KTU:KTU",
                                       "lang": "en", "offset": 0, "limit": 3},
                               timeout=30)
            if resp.status_code == 200:
                hits = re.findall(r'https?://epubl\.ktu\.edu/object/elaba:\d+/MAIN', resp.text)
                if hits:
                    return list(dict.fromkeys(hits))
        except Exception:
            pass
    return []


def build_candidates_dovepress(entry: dict) -> list[str]:
    """dovepress: /article/download/{id} | getfile.php | *.pdf -> truc tiep;
    landing article -> extract citation_pdf_url."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if "getfile.php" in url:
        # dovepress doi endpoint: getfile.php?fileID=N -> /article/download/N
        m = re.search(r"[?&]fileID=(\d+)", url)
        if m:
            host = urlsplit(url).netloc or "www.dovepress.com"
            return [f"https://{host}/article/download/{m.group(1)}", url]
    if ("/article/download/" in url
            or urlsplit(url).path.lower().endswith(".pdf")):
        return [url]
    return build_candidates_generic(entry)


def build_candidates_ojs_bepress(entry: dict) -> list[str]:
    """BePress: landing -> /cgi/viewcontent.cgi?article={aid}&context={ctx}.
    Link co trong HTML curl (khong can browser); curl tai truc tiep duoc PDF (wayne/unm).
    sc_etd bi reCAPTCHA tren viewcontent -> khong crawl duoc."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if "/cgi/viewcontent.cgi" in url:
        return [url]
    out = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            if b"%PDF" in resp.content[:200]:
                return [resp.url]  # resolve_url da la viewcontent PDF truc tiep (surface.syr)
            for m in re.finditer(r'/cgi/viewcontent\.cgi[^"\'\s<>]*', resp.text):
                cand = urljoin(resp.url, html_unescape(m.group(0)))
                if cand not in out:
                    out.append(cand)
    except Exception:
        pass
    return out


def build_candidates_uwo_scholaris_item(entry: dict) -> list[str]:
    """uwo.scholaris.ca: /items/{uuid} -> /bitstreams/{uuid}/download (browser extract)."""
    url = (entry.get("resolve_url") or "").strip()
    return [url] if url else []


def build_candidates_uwspace(entry: dict) -> list[str]:
    """uwspace.uwaterloo.ca: DSpace 7, /items/{uuid} -> /bitstreams/{uuid}/download."""
    url = (entry.get("resolve_url") or "").strip()
    return [url] if url else []


def build_candidates_repository_rice(entry: dict) -> list[str]:
    """repository.rice.edu: DSpace 7, /handle/{id} -> /bitstreams/{uuid}/download."""
    url = (entry.get("resolve_url") or "").strip()
    return [url] if url else []


def build_candidates_scholarsarchive_byu(entry: dict) -> list[str]:
    """scholarsarchive.byu.edu: CF challenge -> viewcontent.cgi."""
    url = (entry.get("resolve_url") or "").strip()
    return [url] if url else []


def build_candidates_gupea(entry: dict) -> list[str]:
    """gupea.ub.gu.se: DSpace 7, /items/{uuid} -> /bitstreams/{uuid}/download."""
    url = (entry.get("resolve_url") or "").strip()
    return [url] if url else []


def build_candidates_mediatum(entry: dict) -> list[str]:
    """mediatum.ub.tum.de: /node?id={id} -> /doc/{id}/{id}.pdf."""
    url = (entry.get("resolve_url") or "").strip()
    return [url] if url else []


def build_candidates_pure_qub(entry: dict) -> list[str]:
    """pure.qub.ac.uk (Pure portal): landing -> citation_pdf_url /files/{fid}/{name}.pdf,
    nhung /files/ bi Cloudflare managed challenge (403). File that cung duoc serve o host
    admin qua endpoint Pure WS: https://pureadmin.qub.ac.uk/ws/portalfiles/portal/{fid}/{name}.pdf
    -> download truc tiep bang curl, khong can browser."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    out: list[str] = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code != 200:
            return []
        pdf_url = extract_citation_pdf_url(resp.text)
        if pdf_url:
            out.append(urljoin(resp.url, pdf_url))
        for link in extract_pdf_hrefs(resp.text, resp.url):
            if link not in out:
                out.append(link)
    except Exception:
        pass

    admin: list[str] = []
    for u in out:
        admin.append(u)
        m = re.match(r"(https?://[^/]+)/files/(\d+)/(.+)$", u, re.I)
        if m:
            direct = f"https://pureadmin.qub.ac.uk/ws/portalfiles/portal/{m.group(2)}/{m.group(3)}"
            if direct not in admin:
                admin.append(direct)
    return admin


def build_candidates_pure_manchester(entry: dict) -> list[str]:
    """research.manchester.ac.uk (Pure portal): extract same-host /files/*.pdf
    (behind CF challenge) and external open-access repository bitstreams
    (e.g. repository.kaust.edu.sa/server/api/core/bitstreams/.../content).
    """
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    out: list[str] = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                out.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in out:
                    out.append(link)
            for m in re.finditer(r'href=["\']([^"\']+)["\']', resp.text, re.I):
                href = html_unescape(m.group(1).strip())
                low = href.lower()
                if "/server/api/core/bitstreams/" in low or "/bitstreams/" in low or "/bitstream/" in low:
                    full = urljoin(resp.url, href)
                    if full not in out:
                        out.append(full)
    except Exception:
        pass
    return out


def build_candidates_dspace_bitstream(entry: dict) -> list[str]:
    """Legacy DSpace repos (e.g. dspace.uevora.pt) whose navbar contains site /help/*.pdf
    manuals: prefer /bitstream/ links and exclude /help/ when bitstreams exist.
    """
    cands = build_candidates_generic(entry)
    bitstreams = [u for u in cands if "/bitstream/" in u.lower()]
    if bitstreams:
        return bitstreams + [u for u in cands if "/bitstream/" not in u.lower() and "/help/" not in u.lower()]
    non_help = [u for u in cands if "/help/" not in u.lower()]
    return non_help or cands


def build_candidates_crossref_chooser(entry: dict) -> list[str]:
    """chooser.crossref.org/?doi=...: extract external publisher/CLOCKSS targets,
    deprioritize slow triggered.stanford.clockss.org, and unwrap one-hop HTML PDF wrappers (e.g. JBCS)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    targets: list[str] = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=20, allow_redirects=True)
        if resp.status_code != 200:
            return []
        for raw in re.findall(r'href=["\'](https?://[^"\']+)["\']', resp.text, re.I):
            u = html_unescape(raw.strip())
            if "crossref.org" in u.lower() or u.lower().startswith("https://doi.org/"):
                continue
            if u not in targets:
                targets.append(u)
        preferred = [u for u in targets if "stanford.clockss.org" not in u.lower()]
        slow = [u for u in targets if "stanford.clockss.org" in u.lower()]
        ordered: list[str] = []
        for tgt in preferred + slow:
            if tgt not in ordered:
                ordered.append(tgt)
            # Unwrap one-hop HTML interstitials like audiencia_pdf.asp -> Content/pdf/*.pdf
            if "audiencia_pdf" in tgt.lower() or (".pdf" not in tgt.lower() and "clockss.org" not in tgt.lower()):
                try:
                    r2 = session.get(tgt, timeout=15, allow_redirects=True, verify=False)
                    if r2.status_code == 200 and b"%PDF" not in r2.content[:200]:
                        sub_pdfs = list(extract_pdf_hrefs(r2.text, r2.url))
                        for raw_sub in re.findall(r'(?:src|href|url)=["\']([^"\']+\.pdf(?:\?[^"\']*)?)["\']', r2.text, re.I):
                            sub_u = urljoin(r2.url, html_unescape(raw_sub.strip()))
                            if sub_u not in sub_pdfs:
                                sub_pdfs.append(sub_u)
                        for sub in sub_pdfs:
                            if sub not in ordered:
                                ordered.insert(max(0, ordered.index(tgt)), sub)
                except Exception:
                    pass
        return ordered
    except Exception:
        return targets


def build_candidates_lirias_kuleuven(entry: dict) -> list[str]:
    """lirias.kuleuven.be: follow /handle/... redirect into Limo Primo SPA, query
    Primo REST PNX API for electronicServices -> https://lirias.kuleuven.be/retrieve/{uuid}."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    out: list[str] = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=20, allow_redirects=True)
        if resp.status_code == 200 and b"%PDF" in resp.content[:200]:
            return [resp.url]
        final_url = resp.url or url
        if "kuleuven.limo.libis.be" in final_url.lower():
            from urllib.parse import parse_qs, quote_plus
            qs = parse_qs(urlsplit(final_url).query)
            q_raw = (qs.get("query") or [""])[0]
            qval = q_raw.split(",")[-1].strip()
            vid = (qs.get("vid") or ["32KUL_KUL:Lirias"])[0]
            if qval:
                api_url = (
                    f"https://kuleuven.limo.libis.be/primaws/rest/pub/pnxs"
                    f"?q=any,contains,{quote_plus(qval)}&vid={quote_plus(vid)}"
                    f"&tab=Lirias&scope=Lirias&offset=0&limit=5"
                )
                ra = session.get(api_url, timeout=20)
                if ra.status_code == 200:
                    docs = ra.json().get("docs", [])
                    free_urls: list[str] = []
                    other_urls: list[str] = []
                    for doc in docs:
                        for svc in doc.get("delivery", {}).get("electronicServices", []):
                            su = svc.get("serviceUrl") or ""
                            m_u = re.search(r"\$\$U(https?://[^$]+)", su)
                            if not m_u:
                                continue
                            tgt = m_u.group(1).strip()
                            if "freely available" in su.lower():
                                free_urls.append(tgt)
                            else:
                                other_urls.append(tgt)
                    for u in free_urls + other_urls:
                        if u not in out:
                            out.append(u)
                    if out:
                        return out
    except Exception:
        pass
    return build_candidates_generic(entry)


def build_candidates_kisti_society(entry: dict) -> list[str]:
    """society.kisti.re.kr host is offline; map cn1=JAKO... IDs to koreascience.or.kr PDFs."""
    url = (entry.get("resolve_url") or "").strip()
    m = re.search(r"[?&]cn1=(JAKO[A-Za-z0-9]+)", url, re.I)
    if not m:
        return []
    jid = m.group(1)
    out = [f"https://koreascience.or.kr/article/{jid}.pdf"]
    px = entry.get("proxy_url") or FALLBACK_PROXY
    if px:
        entry["proxy_url"] = px
    return out


def build_candidates_sagepub(entry: dict) -> list[str]:
    """journals.sagepub.com / sagepub.com: strip stale CF token and emit /doi/pdf/{doi}?download=true."""
    url = (entry.get("resolve_url") or "").strip()
    doi = (entry.get("doi") or "").strip()
    m = re.search(r"/doi/(?:(?:abs|full|pdf|epdf|reader)/)?(10\.\d+/[^?#\s]+)", url, re.I)
    if m:
        doi = m.group(1).rstrip("/")
    elif doi:
        doi = re.sub(r"^https?://(?:dx\.)?doi\.org/", "", doi, flags=re.I)
    if not doi:
        return []
    return [
        f"https://journals.sagepub.com/doi/pdf/{doi}?download=true",
        f"https://journals.sagepub.com/doi/pdf/{doi}",
    ]


def build_candidates_aps(entry: dict) -> list[str]:
    """link.aps.org / journals.aps.org: strip CF token and normalize to https://.../pdf/{doi}."""
    url = re.sub(r"\?__cf_chl_rt_tk=.*$", "", (entry.get("resolve_url") or "").strip())
    doi = (entry.get("doi") or "").strip()
    m = re.search(r"/(?:pdf|doi|abstract)/?(10\.\d+/[^?#\s]+)", url, re.I)
    if m:
        doi = m.group(1).rstrip("/")
    elif doi:
        doi = re.sub(r"^https?://(?:dx\.)?doi\.org/", "", doi, flags=re.I)
    out = []
    if doi:
        out.append(f"https://link.aps.org/pdf/{doi}")
    if url:
        out.append(re.sub(r"^http://", "https://", url, flags=re.I))
    return list(dict.fromkeys(out))


def build_candidates_optica(entry: dict) -> list[str]:
    """opg.optica.org: normalize viewmedia.cfm?uri=... (strip &html=true)."""
    url = (entry.get("resolve_url") or "").strip()
    m = re.search(r"[?&]uri=([^&#\s]+)", url, re.I)
    if m:
        return [f"https://opg.optica.org/viewmedia.cfm?uri={m.group(1)}&seq=0"]
    return [url] if url else []


def build_candidates_csj(entry: dict) -> list[str]:
    """journal.csj.jp: CSJ migrated to OUP; map 10.1246/... DOI to doi.org resolver."""
    url = (entry.get("resolve_url") or "").strip()
    doi = (entry.get("doi") or "").strip()
    m = re.search(r"(10\.1246/[^?#\s]+)", url, re.I)
    if m:
        doi = m.group(1).rstrip("/")
    return [f"https://doi.org/{doi}"] if doi else ([url] if url else [])


def build_candidates_ndsu_bcheck(entry: dict) -> list[str]:
    """library.ndsu.edu: /ir/handle/... bi interstitial "bcheck" (form checkbox
    'Check box if human' -> POST /bcheck/validate). Submit form roi parse landing
    DSpace 7 -> /bitstreams/{uuid}/download."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    out: list[str] = []
    try:
        session = create_curl_session()
        r = session.get(f"https://library.ndsu.edu/bcheck/?origurl={url}", timeout=45, allow_redirects=True)
        if "humancheck" in (r.text or ""):
            session.post("https://library.ndsu.edu/bcheck/validate",
                         data={"dest": url, "humancheck": "yes"},
                         timeout=90, allow_redirects=True)
            r = session.get(url, timeout=60, allow_redirects=True)
        if r.status_code == 200:
            pdf_url = extract_citation_pdf_url(r.text)
            if pdf_url:
                out.append(urljoin(r.url, pdf_url))
            for m in re.finditer(r'/bitstreams/([0-9a-f-]{36})/download', r.text, re.I):
                out.append(f"https://library.ndsu.edu/bitstreams/{m.group(1)}/download")
            for link in extract_pdf_hrefs(r.text, r.url):
                if link not in out:
                    out.append(link)
    except Exception:
        pass
    return out


def build_candidates_harvard_nrs(entry: dict) -> list[str]:
    """nrs.harvard.edu: URN resolver -> chuyen sang dash.harvard.edu/handle/1/{id}."""
    url = (entry.get("resolve_url") or "").strip()
    m = re.search(r"HUL\.InstRepos:(\d+)", url)
    if m:
        item_id = m.group(1)
        return [f"https://dash.harvard.edu/handle/1/{item_id}", url]
    return [url] if url else []


def build_candidates_direct_pdf(entry: dict) -> list[str]:
    """resolve_url da tro thang toi file PDF -> dung nguyen lam candidate."""
    url = (entry.get("resolve_url") or "").strip()
    return [url] if url else []


def build_candidates_digituma(entry: dict) -> list[str]:
    """digituma.uma.pt: DSpace 7, geo-block IP trc tiep (TCP timeout) -> bat buoc proxy.
    Landing page co citation_pdf_url (/bitstreams/{uuid}/download)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    px = entry.get("proxy_url") or KOREASCIENCE_PROXY
    entry["proxy_url"] = px
    out = []
    try:
        session = create_curl_session_with_proxy(px)
        resp = session.get(url, timeout=45, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                out.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in out:
                    out.append(link)
    except Exception:
        pass
    return out


def build_candidates_dipot_ulb(entry: dict) -> list[str]:
    """dipot.ulb.ac.be: bitstream URL .txt thuc chat la PDF (content-type application/pdf),
    handle page thi redirect CAS login. Dung nguyen bitstream URL lam candidate duy nhat
    (bo https upgrade vi host tra PDF cham, path /dspace/bitstream hop le on ca 2 scheme)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if url.startswith("http://"):
        return [url, "https://" + url[len("http://"):]]
    return [url]


def build_candidates_direct_pdf_proxy(entry: dict) -> list[str]:
    """resolve_url la PDF truc tiep nhung site geo-block IP local -> bat buoc proxy.
    Neu URL la landing (khong .pdf) thi extract PDF link trong trang (Anubis PoW + proxy)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    px = entry.get("proxy_url") or _pick_osti_proxy(url)
    if not px:
        return []
    entry["proxy_url"] = px
    # Landing page (khong .pdf) -> extract PDF link (can Anubis PoW)
    if ".pdf" not in url.lower() and "/download" not in url.lower():
        import hashlib, json as _json
        session = create_curl_session_with_proxy(px)
        try:
            resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
            text = resp.text or ""
            m = re.search(
                r'<script id="anubis_challenge" type="application/json">(.*?)</script>',
                text, re.S,
            )
            if m:
                challenge = _json.loads(m.group(1))
                chal = challenge.get("challenge") or {}
                rules = challenge.get("rules") or {}
                difficulty = rules.get("difficulty", 2)
                chal_id = chal.get("id", "")
                random_data = chal.get("randomData", "")
                base_prefix = ""
                prefix = 0
                while True:
                    h = hashlib.sha256((random_data + base_prefix + str(prefix)).encode()).digest()
                    if all(b == 0 for b in h[:difficulty]):
                        break
                    prefix += 1
                solve_url = f"https://{urlsplit(url).netloc}/xess/api/challenge/solve"
                payload = _json.dumps({
                    "challengeId": chal_id,
                    "basePrefix": base_prefix,
                    "prefix": prefix,
                }).encode()
                s = session.post(solve_url, data=payload, headers={
                    "Content-Type": "application/json",
                }, timeout=30, verify=False)
                print(f"  [anubis] solve status: {s.status_code}")
            # Re-fetch with Anubis cookie
            resp2 = session.get(url, timeout=60, allow_redirects=True, verify=False)
            text2 = resp2.text or ""
            out = []
            pdf_url = extract_citation_pdf_url(text2)
            if pdf_url:
                out.append(urljoin(resp2.url, pdf_url))
            for link in extract_pdf_hrefs(text2, resp2.url):
                if link not in out:
                    out.append(link)
            if out:
                return out
        except Exception as e:
            print(f"  [anubis] error: {str(e)[:80]}")
    return [url]


def build_candidates_anubis_pdf(entry: dict) -> list[str]:
    """Anubis PoW (digital.csic.es): solve PoW, follow 302, extract PDF from landing."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    host = urlsplit(url).netloc.lower()
    px = entry.get("proxy_url") or _pick_osti_proxy(url)
    if not px:
        print("  [anubis] no proxy available")
        return []
    entry["proxy_url"] = px
    import hashlib, json as _json, urllib.parse as _up
    session = create_curl_session_with_proxy(px)
    try:
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        text = resp.text or ""
        m = re.search(
            r'<script id="anubis_challenge" type="application/json">(.*?)</script>',
            text, re.S,
        )
        if m:
            challenge = _json.loads(m.group(1))
            chal = challenge.get("challenge") or {}
            rules = challenge.get("rules") or {}
            difficulty = rules.get("difficulty", 2)
            chal_id = chal.get("id", "")
            random_data = chal.get("randomData", "")
            prefix = 0
            while True:
                h = hashlib.sha256((random_data + str(prefix)).encode()).digest()
                if all(b == 0 for b in h[:difficulty]):
                    break
                prefix += 1
            pass_url = (
                f"https://{host}/.within.website/x/cmd/anubis/api/pass-challenge"
                f"?id={chal_id}"
                f"&response={h.hex()}"
                f"&nonce={prefix}"
                f"&redir={_up.quote(url)}"
                f"&elapsedTime=0"
            )
            s = session.get(pass_url, timeout=30, verify=False, allow_redirects=False)
            print(f"  [anubis] PoW solved, prefix={prefix}, pass-challenge={s.status_code}")
            if s.status_code == 302:
                resp2 = session.get(s.headers.get("Location", url),
                                    timeout=60, allow_redirects=True, verify=False)
                text2 = resp2.text or ""
                out = []
                pdf_url = extract_citation_pdf_url(text2)
                if pdf_url:
                    out.append(urljoin(resp2.url, pdf_url))
                for link in extract_pdf_hrefs(text2, resp2.url):
                    if link not in out:
                        out.append(link)
                if out:
                    return out
        return [url]
    except Exception as e:
        print(f"  [anubis] error: {str(e)[:80]}")
        return []


def build_candidates_avesis(entry: dict) -> list[str]:
    """AVEnSİS academic repositories (e.g. avesis.comu.edu.tr, avesis.yyu.edu.tr):
    Publication URL /details/{uuid}/oai or /details/{uuid} -> /oai/document.pdf or /document.pdf."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if url.endswith(".pdf"):
        return [url]
    out = []
    if "/publication/details/" in url:
        clean = url.rstrip("/")
        if clean.endswith("/oai"):
            clean = clean[:-4]
        out.append(clean + "/oai/document.pdf")
        out.append(clean + "/document.pdf")
    out.append(url)
    return out


def build_candidates_tums(entry: dict) -> list[str]:
    """Tehran University of Medical Sciences journals (tums.ac.ir):
    Forces HTTPS and returns candidate URLs."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    https_url = url.replace("http://", "https://")
    out = [https_url]
    if "/article/view/" in https_url:
        m = re.match(r"(https?://[^/]+(?:/[^/]+)?)/article/view/(\d+)(?:/(\d+))?", https_url)
        if m:
            base, art_id, gal_id = m.group(1), m.group(2), m.group(3)
            if gal_id:
                out.append(f"{base}/article/download/{art_id}/{gal_id}")
            else:
                out.append(f"{base}/article/download/{art_id}")
    return out


def build_candidates_benthamopen(entry: dict) -> list[str]:
    """Bentham Open: landing -> redirect benthamopenarchives.com -> /contents/pdf/{JOURNAL}/{CODE}.pdf"""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if url.endswith(".pdf"):
        return [url]
    out = []
    m = re.search(r"/ABSTRACT/([A-Z0-9]+)-(\d+)-(\d+)", url, re.I)
    if m:
        j_code = m.group(1)
        article_code = f"{j_code}-{m.group(2)}-{m.group(3)}"
        out.append(f"https://benthamopenarchives.com/contents/pdf/{j_code}/{article_code}.pdf")
        out.append(f"https://benthamopen.com/contents/pdf/{j_code}/{article_code}.pdf")
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                out.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in out:
                    out.append(link)
    except Exception:
        pass
    return out


def build_candidates_suo1_cn(entry: dict) -> list[str]:
    """Founder Journal Portal (suo1.cn, e.g. hlyj.suo1.cn):
    Query article by DOI -> getAttachFileId -> getDocumentPath (OSS PDF URL)."""
    url = (entry.get("resolve_url") or "").strip()
    doi = (entry.get("doi") or "").strip()
    if not doi and "#" in url:
        hash_part = url.split("#", 1)[1]
        m = re.search(r"(10\.\d{4,9}/[^\s&]+)", hash_part)
        if m:
            doi = m.group(1)
    if not doi and url:
        m = re.search(r"(10\.\d{4,9}/[^\s&]+)", url)
        if m:
            doi = m.group(1)
    if not doi:
        return [url] if url else []

    parts = urlsplit(url)
    scheme = parts.scheme or "http"
    host = parts.netloc or "hlyj.suo1.cn"
    base = f"{scheme}://{host}"
    session = create_curl_session()
    try:
        r1 = session.get(f"{base}/rc-pub/front/front-article/getArticleByDoi", params={"doi": doi}, timeout=15)
        if r1.status_code != 200:
            return [url]
        data1 = r1.json()
        art_data = data1.get("data") or {}
        art_id = art_data.get("id")
        if not art_id:
            return [url]
        r2 = session.get(f"{base}/rc-pub/front/front-article/getAttachFileId", params={"id": art_id, "attachCode": "lowqualitypdf"}, timeout=15)
        if r2.status_code != 200:
            return [url]
        data2 = r2.json()
        attach_data = data2.get("data") or {}
        file_rec_id = attach_data.get("fileRecordID")
        if not file_rec_id:
            return [url]
        r3 = session.get(f"{base}/rc-pub/api/files/getDocumentPath", params={"recordId": file_rec_id}, timeout=15)
        if r3.status_code == 200:
            pdf_url = r3.text.strip('"').strip()
            if pdf_url.startswith("http"):
                return [pdf_url]
    except Exception as e:
        print(f"  [suo1.cn] error: {str(e)[:80]}")
    return [url]


def build_candidates_europepmc(entry: dict) -> list[str]:
    """europepmc.org: /articles/pmc3615729 (redirect /article/PMC/3615729) -> PDF render.
    Khong co citation_pdf_url; dung endpoint chinh thuc ?pdf=render."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    m = re.search(r"/(?:articles|article)/pmc(\d+)", url, re.I)
    if m:
        pmcid = m.group(1).upper()
        return [f"https://europepmc.org/articles/PMC{pmcid}?pdf=render"]
    m = re.search(r"/article/PMC/(\d+)", url, re.I)
    if m:
        return [f"https://europepmc.org/articles/PMC{m.group(1).upper()}?pdf=render"]
    return [url]


def build_candidates_theses_fr(entry: dict) -> list[str]:
    """theses.fr: /{id} -> API /api/v1/document/{id} (returns PDF directly)."""
    url = (entry.get("resolve_url") or "").strip()
    return [url] if url else []


def build_candidates_tue(entry: dict) -> list[str]:
    """research.tue.nl: CF challenge on /files/ -> goto pdf to clear, then ctx.request."""
    url = (entry.get("resolve_url") or "").strip()
    return [url] if url else []


def build_candidates_iris_unipa(entry: dict) -> list[str]:
    """iris.unipa.it: DSpace legacy (Cineca), CF challenge -> browser.
    /handle/{id}/{h} -> /bitstream/handle/{id}/{h} -> /retrieve/{uuid}/{filename}.pdf"""
    url = (entry.get("resolve_url") or "").strip()
    return [url] if url else []


def build_candidates_pmc(entry: dict) -> list[str]:
    """PMC: landing can cookie challenge, PDF chi co o <url>/pdf/ (can giai PoW)."""
    url = (entry.get("resolve_url") or "").strip().rstrip("/")
    return [url + "/pdf/"] if url else []


def build_candidates_arccjournals(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code != 200:
            return candidates
        m = re.search(r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', resp.text, re.S)
        if not m:
            return candidates
        data = json.loads(m.group(1))

        def collect(obj):
            if isinstance(obj, dict):
                for k, v in obj.items():
                    if isinstance(v, str) and ".pdf" in v.lower() and v.startswith("http"):
                        if v not in candidates:
                            candidates.append(v)
                    else:
                        collect(v)
            elif isinstance(obj, list):
                for v in obj:
                    collect(v)

        collect(data)
    except Exception:
        pass
    return candidates


def build_candidates_wjoud(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=60, context=ctx) as resp:
            data = resp.read(100)
            if b'%PDF' in data:
                candidates.append(url)
    except Exception:
        pass
    return candidates


def build_candidates_indjst(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(pdf_url)
    except Exception:
        pass
    return candidates


def build_candidates_pharmabioscience(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        m = re.search(r'/article/view/(\d+)', url)
        if m:
            article_id = m.group(1)
            base = url.rsplit('/article/view/', 1)[0]
            download_url = f"{base}/article/download/{article_id}"
            resp = session.get(download_url, timeout=30, allow_redirects=True)
            if resp.status_code == 200 and b'%PDF' in resp.content[:50]:
                candidates.append(resp.url)
            elif resp.status_code == 200:
                if 'application/pdf' in resp.headers.get('Content-Type', '').lower():
                    candidates.append(resp.url)
    except Exception:
        pass
    return candidates


def build_candidates_ojs_generic(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    pdfish = ".pdf" in url.lower() or "/download" in url.lower() or "viewcontent" in url.lower() or "viewfile" in url.lower()
    candidates = [url] if pdfish else []
    # CF co the 403 ngay luc builder goi page (vd brazilianjournals: /view/ bi chan,
    # /download/ van 200) -> doan link download tu pattern OJS truoc, khong choi 200
    if re.search(r"/article/view/\d+/\d+", url):
        dlink = re.sub(r"/article/view/", "/article/download/", url)
        if dlink not in candidates:
            candidates.append(dlink)
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
            for m in re.finditer(r'href=["\']([^"\']*/article/(?:view|download)/\d+/\d+[^"\']*)["\']', resp.text, re.IGNORECASE):
                glink = urljoin(resp.url, m.group(1))
                if glink not in candidates:
                    candidates.append(glink)
                dlink = re.sub(r"/article/view/", "/article/download/", glink)
                if dlink not in candidates:
                    candidates.append(dlink)
            if "/article/view/" in resp.url:
                base = resp.url.rstrip("/")
                candidates.append(base + "/download")
                candidates.append(base.replace("/article/view/", "/article/download/"))
    except Exception:
        pass
    return candidates


def build_candidates_ijper(entry: dict) -> list[str]:
    """ijper.org SPA: doi.org redirect -> /article/{v}/{i}/{p}, PDF = url + '.pdf'.
    resolve_url cũ (sites/default/files/...) đã chết -> trỏ SPA shell."""
    doi = (entry.get("doi") or "").strip()
    cands: list[str] = []
    if doi:
        try:
            session = create_curl_session()
            resp = session.get(f"https://doi.org/{doi}", timeout=30, allow_redirects=True)
            if resp.status_code == 200 and "/article/" in resp.url:
                cands.append(resp.url + ".pdf")
                for m in re.finditer(r'https?://[^\s"\'<>]+\.pdf', resp.text):
                    if m.group(0) not in cands:
                        cands.append(m.group(0))
        except Exception:
            pass
    return cands


def build_candidates_doaj(entry: dict) -> list[str]:
    """doaj.org: API /api/articles/{uuid} -> fulltext link -> probe PDF hoặc extract tiếp."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    uuid = url.rstrip("/").split("/")[-1]
    cands: list[str] = []
    try:
        session = create_curl_session()
        resp = session.get(
            f"https://doaj.org/api/articles/{uuid}",
            timeout=30, headers={"Accept": "application/json"},
        )
        links = resp.json().get("bibjson", {}).get("link", [])
        fulltexts = [l["url"] for l in links if l.get("type") == "fulltext" and l.get("url")]
        for ft in fulltexts:
            entry["resolve_url"] = ft
            if ft.lower().endswith(".pdf"):
                if ft not in cands:
                    cands.append(ft)
                continue
            # fulltext là trang HTML -> extract PDF link
            try:
                r2 = session.get(ft, timeout=30, allow_redirects=True,
                                 headers={"Referer": url, "Accept": "text/html,application/xhtml+xml"})
                if is_valid_pdf(r2.content):
                    if r2.url not in cands:
                        cands.insert(0, r2.url)
                    continue
                pdf_url = extract_citation_pdf_url(r2.text)
                if pdf_url:
                    absu = urljoin(r2.url, pdf_url)
                    if absu not in cands:
                        cands.insert(0, absu)
                for link in extract_pdf_hrefs(r2.text, r2.url):
                    if link not in cands:
                        cands.append(link)
            except Exception:
                pass
    except Exception:
        pass
    return cands


def build_candidates_consortium(entry: dict) -> list[str]:
    """consortiumpublisher.com: /Abstract/{journal_id}/{issue_id}/{slug} -> /PDFFile/{journal_id}/{issue_id}.
    Luon dung proxy (direct access tra 404). Tra ve PDF ca issue."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    m = re.search(r'/Abstract/(\d+)/(\d+)', url)
    if not m:
        return []
    journal_id, issue_id = m.group(1), m.group(2)
    pdf_url = f"https://consortiumpublisher.com/PDFFile/{journal_id}/{issue_id}"
    # Set proxy for this domain (direct access returns 404)
    if not entry.get("proxy_url"):
        entry["proxy_url"] = KOREASCIENCE_PROXY
    return [pdf_url]


def build_candidates_https_upgrade(entry: dict) -> list[str]:
    """http:// bi block/mat ket noi (ioh:80, rave.ohiolink) -> upgrade https, roi generic extract.
    etd.ohiolink.edu send_file truc tiep -> giu URL (PDF endpoint)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if "send_file/send" in url:
        return [url]
    if url.startswith("http://"):
        url = "https://" + url[len("http://"):]
    return build_candidates_generic(dict(entry, resolve_url=url))


def build_candidates_escholarship(entry: dict) -> list[str]:
    """escholarship.org/uc/item/{id} -> /content/qt{id}/qt{id}.pdf (direct PDF)."""
    url = (entry.get("resolve_url") or "").strip()
    m = re.search(r"/uc/item/([0-9a-z]+)", url)
    if not m:
        return build_candidates_generic(entry)
    i = m.group(1)
    return [f"https://escholarship.org/content/qt{i}/qt{i}.pdf"]


def build_candidates_dspace7_pidfind(entry: dict) -> list[str]:
    """DSpace 7: /handle/{id} -> pid/find -> bundles?embed=bitstreams -> /content (curl, khong can browser).
    Co the bi block tai IP local -> fallback proxy (analog _pick_osti_proxy)."""
    url = (entry.get("resolve_url") or "").strip()
    m = re.search(r"/handle/([^?#]+)", url)
    if not m:
        return []
    base = f"{urlsplit(url).scheme}://{urlsplit(url).netloc}"
    handle_id = m.group(1).rstrip("/.")
    for use_proxy in (False, True):
        session = create_curl_session() if not use_proxy else None
        if use_proxy:
            px = entry.get("proxy_url") or _pick_osti_proxy(url)
            if not px:
                continue
            entry["proxy_url"] = px
            session = create_curl_session_with_proxy(px)
        try:
            resp = session.get(f"{base}/server/api/pid/find",
                               params={"id": handle_id},
                               timeout=30, verify=False)
            if resp.status_code != 200:
                continue
            uuid = (resp.json() or {}).get("uuid") or ""
            if not uuid:
                continue
            rb = session.get(f"{base}/server/api/core/items/{uuid}/bundles",
                             params={"embed": "bitstreams"},
                             timeout=30, verify=False)
            if rb.status_code != 200:
                continue
            out, seen = [], set()
            for c in re.findall(r'https?://[^"]*bitstreams/[0-9a-f-]{36}/content', rb.text):
                if c not in seen:
                    seen.add(c)
                    out.append(c)
            if out:
                return out
        except Exception:
            continue
    return []


def build_candidates_vinar_rest(entry: dict) -> list[str]:
    """vinar: recaptcha bot-wall tren landing -> DSpace5 REST /rest/handle/{h}?expand=bitstreams -> retrieve."""
    url = (entry.get("resolve_url") or "").strip()
    m = re.search(r"/handle/([^?#]+)", url)
    if not m:
        return []
    base = f"{urlsplit(url).scheme}://{urlsplit(url).netloc}"
    try:
        session = create_curl_session()
        resp = session.get(f"{base}/rest/handle/{m.group(1).rstrip('/')}",
                           params={"expand": "bitstreams"}, timeout=30)
        if resp.status_code != 200:
            return []
        out = []
        for blk in re.findall(r"<bitstreams>.*?</bitstreams>", resp.text, re.S):
            if "<mimeType>application/pdf</mimeType>" not in blk:
                continue
            lm = re.search(r"<retrieveLink>([^<]+)</retrieveLink>", blk)
            if lm:
                u = urljoin(base, lm.group(1))
                if u not in out:
                    out.append(u)
        return out
    except Exception:
        return []


def build_candidates_nva(entry: dict) -> list[str]:
    """nva.sikt.no/registration/{id} -> api /publication/{id} -> OpenFile -> /filelink/{fid} -> presigned S3."""
    url = (entry.get("resolve_url") or "").strip()
    m = re.search(r"/registration/([^?#]+)", url)
    if not m:
        return []
    api = f"https://api.nva.unit.no/publication/{m.group(1)}"
    try:
        session = create_curl_session()
        resp = session.get(api, headers={"Accept": "application/json"}, timeout=30)
        if resp.status_code != 200:
            return []
        out = []
        for a in (resp.json() or {}).get("associatedArtifacts") or []:
            if a.get("type") != "OpenFile" or "pdf" not in (a.get("mimeType") or ""):
                continue
            fid = a.get("identifier") or ""
            if not fid:
                continue
            r2 = session.get(f"{api}/filelink/{fid}",
                             headers={"Accept": "application/json"}, timeout=30)
            if r2.status_code == 200:
                presigned = (r2.json() or {}).get("id") or ""
                if presigned:
                    out.append(presigned)
        return out
    except Exception:
        return []


def build_candidates_duo_uio(entry: dict) -> list[str]:
    """duo.uio.no (migrated to NVA via handle.net) -> extract handle -> resolve to NVA -> build_candidates_nva."""
    url = (entry.get("resolve_url") or "").strip()
    m = re.search(r"(?:handle|bitstream)/(\d+/\d+)", url)
    if not m:
        return [url] if url.lower().endswith(".pdf") else []
    hdl = m.group(1)
    session = create_curl_session()
    try:
        r = session.get(f"https://hdl.handle.net/{hdl}", allow_redirects=False, timeout=15)
        loc = r.headers.get("location") or ""
        if "nva.sikt.no/registration/" in loc:
            return build_candidates_nva({"resolve_url": loc})
    except Exception:
        pass
    return [url] if url else []


def build_candidates_urn(entry: dict) -> list[str]:
    """URN resolvers (urn.kb.se, nbn-resolving.de): resolve URN -> landing page -> extract PDF.
    DiVA (diva-portal.org) bi block IP local -> fallback qua proxy + FULLTEXT0x.pdf."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            if b"%PDF" in resp.content[:200]:
                return [resp.url]
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    if candidates:
        return candidates

    px = entry.get("proxy_url") or _pick_osti_proxy(url)
    if not px:
        print("  [urn] no proxy available")
        return []
    entry["proxy_url"] = px
    try:
        resp = create_curl_session_with_proxy(px).get(
            url, timeout=REQUEST_TIMEOUT, allow_redirects=True, verify=False)
        if b"%PDF" in resp.content[:200]:
            return [resp.url]
        final = resp.url or url
        m = re.search(r"pid=(diva2:\d+)", final)
        if m:
            parts = urlsplit(final)
            base = f"{parts.scheme}://{parts.netloc}/smash/get/{m.group(1)}"
            print(f"  [urn] DiVA record: {base}")
            candidates = [f"{base}/FULLTEXT01.pdf", f"{base}/FULLTEXT02.pdf"]
            return candidates
        pdf_url = extract_citation_pdf_url(resp.text)
        if pdf_url:
            candidates.append(urljoin(final, pdf_url))
        for link in extract_pdf_hrefs(resp.text, final):
            if link not in candidates:
                candidates.append(link)
        if not candidates:
            print(f"  [urn] no PDF on {final[:100]}")
    except Exception as e:
        print(f"  [urn] proxy resolve error: {str(e)[:80]}")
    return candidates


def build_candidates_biomaterials_in(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    url = url.replace("://biomaterials.org.in/", "://www.biomaterials.org.in/")
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(pdf_url)
            for link in extract_pdf_hrefs(resp.text, str(resp.url)):
                if link not in candidates:
                    candidates.append(link)
            for m in re.finditer(r'href=[\'"]([^\'"]*/article/(?:view|download)/\d+/\d+)[\'"]', resp.text, re.IGNORECASE):
                link = urljoin(str(resp.url), m.group(1)).replace("/article/view/", "/article/download/")
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    if url not in candidates:
        candidates.append(url)
    return candidates


def build_candidates_bpos(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    m = re.search(r"/publication/(\d+)", url)
    if not m:
        return [url]
    pub_id = m.group(1)
    api_url = f"https://bpos.bg/api/publication/{pub_id}"
    candidates = []
    try:
        session = create_curl_session()
        r = session.get(api_url, timeout=20)
        if r.status_code == 200:
            data = r.json()
            for loc in data.get("fileLocations") or []:
                u = loc.get("url")
                if u and u not in candidates:
                    candidates.append(u)
            for f in data.get("files") or []:
                key = f.get("key")
                name = f.get("name", "")
                db_id = f.get("dbId")
                if key:
                    u = f"https://bpos.bg/api/FilesStorage?key={key}"
                    if name:
                        u += f"&fileName={quote(name)}"
                    if db_id:
                        u += f"&dbId={db_id}"
                    if u not in candidates:
                        candidates.append(u)
    except Exception:
        pass
    if url not in candidates:
        candidates.append(url)
    return candidates


def build_candidates_biomedcentral(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []
    doi = (entry.get("doi") or "").strip()
    if not doi:
        m = re.search(r"(10\.\d{4,9}/[-._;()/:A-Za-z0-9]+)", url)
        if m:
            doi = m.group(1).rstrip(".pdf")
    if doi:
        try:
            session = create_curl_session()
            r_epmc = session.get(f"https://www.ebi.ac.uk/europepmc/webservices/rest/search?query=DOI:{doi}&format=json", timeout=10)
            if r_epmc.status_code == 200:
                data = r_epmc.json()
                for res in data.get("resultList", {}).get("result", []):
                    pmcid = res.get("pmcid")
                    if pmcid:
                        candidates.append(f"https://europepmc.org/articles/{pmcid}?pdf=render")
        except Exception:
            pass
        candidates.append(f"https://link.springer.com/content/pdf/{doi}.pdf")
    if url not in candidates:
        candidates.append(url)
    return candidates


def build_candidates_ovid(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []
    doi = (entry.get("doi") or "").strip()
    if not doi:
        m = re.search(r"(10\.\d{4,9}/[-._;()/:A-Za-z0-9]+)", url)
        if m:
            doi = m.group(1).rstrip(".pdf")
    if doi and "~" in doi:
        doi = doi.split("~")[0]
    if doi:
        try:
            session = create_curl_session()
            r_epmc = session.get(f"https://www.ebi.ac.uk/europepmc/webservices/rest/search?query=DOI:{doi}&format=json", timeout=10)
            if r_epmc.status_code == 200:
                data = r_epmc.json()
                for res in data.get("resultList", {}).get("result", []):
                    pmcid = res.get("pmcid")
                    if pmcid:
                        candidates.append(f"https://europepmc.org/articles/{pmcid}?pdf=render")
        except Exception:
            pass
        try:
            unp_pdf, _ = query_unpaywall_pmc(doi)
            if unp_pdf and unp_pdf not in candidates:
                candidates.append(unp_pdf)
        except Exception:
            pass
    if "/fulltext/" in url:
        pdf_url = url.replace("/fulltext/", "/pdf/")
        if pdf_url not in candidates:
            candidates.append(pdf_url)
    if url not in candidates:
        candidates.append(url)
    return candidates


def build_candidates_edpsciences(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []
    if "/abs/" in url:
        pdf_url = url.replace("/abs/", "/pdf/")
        pdf_dedup = re.sub(r"/([^/]+)/\1\.(?:html|pdf)$", r"/\1.pdf", pdf_url, flags=re.I)
        if pdf_dedup != pdf_url:
            candidates.append(pdf_dedup)
        if pdf_url.endswith(".html"):
            pdf_url = pdf_url[:-5] + ".pdf"
        if pdf_url not in candidates:
            candidates.append(pdf_url)
    doi = (entry.get("doi") or "").strip()
    if doi:
        try:
            unp_pdf, _ = query_unpaywall_pmc(doi)
            if unp_pdf and unp_pdf not in candidates:
                candidates.append(unp_pdf)
        except Exception:
            pass
    if url not in candidates:
        candidates.append(url)
    return list(dict.fromkeys(candidates))


def build_candidates_iieta(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for m in re.finditer(r'<a[^>]+href=["\']([^"\']*/download/file/fid/\d+[^"\']*)["\']', resp.text, re.I):
                link = urljoin(resp.url, m.group(1))
                if link not in candidates:
                    candidates.append(link)
    except Exception as e:
        print(f"  [iieta] error: {str(e)[:80]}")
    if url not in candidates:
        candidates.append(url)
    return candidates


def build_candidates_dergipark(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    }
    try:
        import requests as std_requests
        s = std_requests.Session()
        resp = s.get(url, headers=headers, timeout=25, allow_redirects=True)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for m in re.finditer(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', resp.text, re.S | re.I):
                href, text = m.group(1), re.sub(r'<[^>]+>', '', m.group(2)).strip()
                if "download/article-file" in href or "pdf" in text.lower() or "tam metin" in text.lower():
                    link = urljoin(resp.url, href)
                    if link not in candidates:
                        candidates.append(link)
    except Exception as e:
        print(f"  [dergipark] error: {str(e)[:80]}")
    if url not in candidates:
        candidates.append(url)
    return candidates


def build_candidates_maxapress(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates: list[str] = []
    if ".pdf" in url.lower():
        candidates.append(url)
    doi = (entry.get("doi") or "").strip()
    m_doi = re.search(r"10\.48130/(([a-z]+)[-_][^/?#]+)", doi or url, re.I)
    if m_doi:
        slug = m_doi.group(1)
        journal = m_doi.group(2).lower()
        for c in (
            f"https://www.maxapress.com/data/article/{journal}/preview/pdf/{slug}.pdf",
            f"https://www.maxapress.com/data/article/opr/preview/pdf/{slug}.pdf",
        ):
            if c not in candidates:
                candidates.append(c)
    return candidates

def build_candidates_alanrevista(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            text = resp.text
            meta_pdf = extract_citation_pdf_url(text)
            if meta_pdf:
                candidates.append(urljoin(str(resp.url), meta_pdf))
            # 1. JS variable: const articlePdfUrl = "https:\/\/..."
            for m in re.finditer(r"const\s+articlePdfUrl\s*=\s*['\"]([^'\"]+)['\"]", text):
                clean_url = m.group(1).replace(r"\/", "/")
                full = urljoin(str(resp.url), clean_url)
                if full not in candidates:
                    candidates.append(full)
            # 2. Modal download link: href="/download/article/2383"
            for m in re.finditer(r'href=["\']([^"\']*/download/article/\d+[^"\']*)["\']', text, re.I):
                full = urljoin(str(resp.url), m.group(1).strip())
                if full not in candidates:
                    candidates.append(full)
            for link in extract_pdf_hrefs(text, resp.url):
                if link not in candidates:
                    candidates.append(link)
    except Exception as e:
        print(f"  [alanrevista] error: {str(e)[:80]}")
    if url not in candidates:
        candidates.append(url)
    return list(dict.fromkeys(candidates))


def build_candidates_cwejournal(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code != 200:
            import requests as std_requests
            resp = std_requests.get(
                url,
                headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"},
                timeout=30,
                allow_redirects=True
            )
        if resp.status_code == 200:
            for m in re.finditer(r'href=["\']([^"\']*/download/download-article/\d+[^"\']*)["\']', resp.text, re.I):
                link = urljoin(str(resp.url), html_unescape(m.group(1).strip()))
                if link not in candidates:
                    candidates.append(link)
    except Exception as e:
        print(f"  [cwejournal] error: {str(e)[:80]}")
    candidates.extend(build_candidates_generic(entry))
    if url not in candidates:
        candidates.append(url)
    return list(dict.fromkeys(candidates))


def build_candidates_espublisher(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        resp = requests.get(
            url,
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"},
            timeout=25,
            verify=False
        )
        if resp.text:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
    except Exception as e:
        print(f"  [espublisher] error: {str(e)[:80]}")
    if url not in candidates:
        candidates.append(url)
    return list(dict.fromkeys(candidates))


def build_candidates_bvbr(entry: dict) -> list[str]:
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []
    if ".pdf" in url.lower():
        candidates.append(url)
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            for m in re.finditer(r'window\.location\s*=\s*[\'"]([^\'"]+\.pdf)[\'"]', resp.text, re.IGNORECASE):
                link = urljoin(str(resp.url), m.group(1))
                if link not in candidates:
                    candidates.append(link)
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url and pdf_url not in candidates:
                candidates.append(pdf_url)
            for link in extract_pdf_hrefs(resp.text, str(resp.url)):
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    if url not in candidates:
        candidates.append(url)
    return candidates


# --------------------------------------------------------------------------- #
# Domain router + dictionary
# --------------------------------------------------------------------------- #

def build_candidates_contentdm(entry: dict) -> list[str]:
    """CONTENTdm (cdm*.contentdm.oclc.org): /cdm/ref|/digital/collection/{col}/id/{id}
    -> /digital/api/singleitem/... -> downloadUri -> /digital/api/collection/.../download.
    Direct TCP tu VN bi timeout -> dung proxy (xem PROXY_DOMAINS)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    m = re.search(r"/collection/([^/]+)/id/(\d+)", url)
    base = f"{urlsplit(url).scheme}://{urlsplit(url).netloc}"
    if not m:
        try:
            px = entry.get("proxy_url") or KOREASCIENCE_PROXY
            session = create_curl_session_with_proxy(px)
            resp = session.get(url, timeout=40, allow_redirects=True)
            m = re.search(r"/collection/([^/]+)/id/(\d+)", str(resp.url))
            if not m:
                return []
            base = f"{urlsplit(resp.url).scheme}://{urlsplit(resp.url).netloc}"
        except Exception:
            return []
    col, iid = m.group(1), m.group(2)
    out = []
    try:
        px = entry.get("proxy_url") or KOREASCIENCE_PROXY
        session = create_curl_session_with_proxy(px)
        r = session.get(f"{base}/digital/api/singleitem/collection/{col}/id/{iid}",
                        timeout=40, allow_redirects=True)
        if r.status_code == 200:
            j = r.json() or {}
            dl = j.get("downloadUri")
            if dl:
                out.append(f"{base}/digital{dl}")
    except Exception:
        pass
    out.append(f"{base}/digital/api/collection/{col}/id/{iid}/download")
    seen, res = set(), []
    for u in out:
        if u not in seen:
            seen.add(u)
            res.append(u)
    return res


def build_candidates_cer_oai(entry: dict) -> list[str]:
    """cer.ihtm.bg.ac.rs (DSpace bi 'amihuman' reCAPTCHA chan): OAI-PMH GetRecord
    tra dc:identifier chua truc tiep bitstream PDF (OAI khong bi chan)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    parts = urlsplit(url)
    m = re.search(r"/handle/([^?#]+)", parts.path)
    if not m:
        return [url]
    oai = (
        f"{parts.scheme}://{parts.netloc}/oai/request?verb=GetRecord"
        f"&metadataPrefix=oai_dc&identifier=oai:{parts.netloc}:{m.group(1)}"
    )
    try:
        session = create_curl_session()
        r = session.get(oai, timeout=40, allow_redirects=True, verify=False)
        if r.status_code == 200:
            pdfs, seen = [], set()
            for p in re.findall(r"https?://[^\s<\"]+\.pdf", r.text or ""):
                if p not in seen:
                    seen.add(p)
                    pdfs.append(p)
            if pdfs:
                return pdfs
    except Exception:
        pass
    return [url]


def build_candidates_bukuloka(entry: dict) -> list[str]:
    """repository.bukuloka.com (OJS): landing -> /publications/{id}/download/{fid}.
    citation_pdf_url tro ve /media/publications/*.pdf nhung URL do tra HTML 200 (khong phai PDF),
    phai dung endpoint /publications/{id}/download/{fileid} moi la file that."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    out: list[str] = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            base = resp.url
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                out.append(urljoin(base, pdf_url))
            for m in re.finditer(r'href="(/publications/\d+/download/\d+)"', resp.text):
                cand = urljoin(base, html_unescape(m.group(1)))
                if cand not in out:
                    out.append(cand)
    except Exception:
        pass
    # Ha noi hai thu tu: download endpoint (PDF that) truoc, citation_pdf_url sau
    dl = [u for u in out if "/download/" in u]
    other = [u for u in out if "/download/" not in u]
    return dl + other


def build_candidates_udhtu(entry: dict) -> list[str]:
    """udhtu.edu.ua: direct PDF files under /public/userfiles/file/ or generic fallback."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if url.lower().endswith(".pdf") or "/file/" in url.lower():
        return [url]
    return build_candidates_generic(entry)


def build_candidates_medrang(entry: dict) -> list[str]:
    """Medrang / XMLArchive journal platform (e.g. e-ksbbj.or.kr)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    if "download_pdf.php" in url.lower() or ".pdf" in url.lower():
        candidates.append(url)

    doi = (entry.get("doi") or "").strip()
    parsed = urlsplit(url)
    if not doi and "doi=" in parsed.query:
        from urllib.parse import parse_qs
        qs = parse_qs(parsed.query)
        doi = qs.get("doi", [""])[0]

    if doi:
        scheme = parsed.scheme or "https"
        netloc = parsed.netloc
        direct_url = f"{scheme}://{netloc}/journal/download_pdf.php?doi={doi}"
        if direct_url not in candidates:
            candidates.append(direct_url)

    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url and pdf_url not in candidates:
                candidates.append(urljoin(resp.url, pdf_url))
            for m in re.finditer(r'''href=["']([^"']*download_pdf\.php[^"']*)["']''', resp.text, re.I):
                full = urljoin(resp.url, m.group(1))
                if full not in candidates:
                    candidates.append(full)
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass

    return _same_host_only(candidates, url)


def build_candidates_ssrn(entry: dict) -> list[str]:
    """papers.ssrn.com / www.ssrn.com: construct Delivery.cfm candidate from abstract_id or doi."""
    url = (entry.get("resolve_url") or "").strip()
    doi = (entry.get("doi") or "").strip()
    candidates = []
    m = re.search(r"abstract_id=(\d+)", url, re.IGNORECASE) or re.search(r"abstractid=(\d+)", url, re.IGNORECASE) or re.search(r"ssrn\.(\d+)", doi or url, re.IGNORECASE)
    if m:
        aid = m.group(1)
        candidates.append(f"https://papers.ssrn.com/sol3/Delivery.cfm?abstractid={aid}")
    return candidates


def build_candidates_ceramics(entry: dict) -> list[str]:
    """ceramics-silikaty.cz: trang detail chi tro toi PDF tren www2.irsm.cas.cz
    (host khac) -> generic builder bi _same_host_only loai het."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for m in re.finditer(r'''href=["']([^"']+\.pdf(?:\?[^"']*)?)["']''', resp.text, re.IGNORECASE):
                link = urljoin(resp.url, html_unescape(m.group(1)))
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    return candidates


def build_candidates_scialert(entry: dict) -> list[str]:
    """scialert.net: abstract page co link qredirect.php -> fulltextpdf.php chua iframe toi docsdrive.com."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            m_iframe = re.search(r'<iframe\s+[^>]*?src=["\']([^"\']*docsdrive\.com/pdfs/[^"\']+)["\']', resp.text, re.I)
            if m_iframe:
                candidates.append(m_iframe.group(1))
            m_q = re.search(r'href=["\']([^"\']*(?:qredirect\.php|\/qredirect)[^"\']*)["\']', resp.text, re.I)
            if m_q:
                q_url = urljoin(resp.url, m_q.group(1))
                r_q = session.get(q_url, timeout=30, allow_redirects=True)
                if r_q.status_code == 200:
                    m2 = re.search(r'<iframe\s+[^>]*?src=["\']([^"\']+)["\']', r_q.text, re.I)
                    if m2:
                        candidates.append(urljoin(r_q.url, m2.group(1)))
                    qs = parse_qs(urlsplit(r_q.url).query)
                    if "pdf" in qs:
                        candidates.append(f"https://docsdrive.com/pdfs/{qs['pdf'][0]}")
    except Exception:
        pass
    return candidates


def build_candidates_istu(entry: dict) -> list[str]:
    """journals.istu.edu: link PDF nam trong attach.php."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            for m in re.finditer(r'href=["\']([^"\']*attach\.php[^"\']*)["\']', resp.text, re.I):
                href = m.group(1)
                full = urljoin(resp.url, href)
                if full not in candidates:
                    candidates.append(full)
    except Exception:
        pass
    return candidates


def build_candidates_xml_journal(entry: dict) -> list[str]:
    """xml-journal.net: article page co citation_id meta hoac onclick downloadpdf('id').
    PDF truc tiep tai: {base}/article/exportPdf?id={citation_id}."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            m_cid = re.search(r'<meta\s+[^>]*?name=["\']citation_id["\'][^>]*?content=["\']([a-f0-9\-]+)["\']', resp.text, re.I)
            if not m_cid:
                m_cid = re.search(r'<meta\s+[^>]*?content=["\']([a-f0-9\-]+)["\'][^>]*?name=["\']citation_id["\']', resp.text, re.I)
            if not m_cid:
                m_cid = re.search(r'''downloadpdf\(['"]([a-f0-9\-]+)['"]\)''', resp.text)
            if m_cid:
                cid = m_cid.group(1)
                parsed = urlsplit(resp.url)
                candidates.append(f"{parsed.scheme}://{parsed.netloc}/en/article/exportPdf?id={cid}")
                candidates.append(f"{parsed.scheme}://{parsed.netloc}/article/exportPdf?id={cid}")
    except Exception:
        pass
    return candidates


def build_candidates_turkishneurosurgery(entry: dict) -> list[str]:
    """turkishneurosurgery.org.tr: Details/{id} -> Download/{id} -> app/uploads/Articles/pdf_JTN_{id}.pdf."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    candidates = []
    m = re.search(r'/Articles/Details/(\d+)', url, re.I)
    if m:
        aid = m.group(1)
        candidates.append(f"https://www.turkishneurosurgery.org.tr/Articles/Download/{aid}")
        candidates.append(f"https://www.turkishneurosurgery.org.tr/app/uploads/Articles/pdf_JTN_{aid}.pdf")
    elif "/Articles/Download/" in url:
        candidates.append(url)
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
            for m2 in re.finditer(r'href=["\']([^"\']*/Articles/Download/\d+[^"\']*)["\']', resp.text, re.I):
                dlink = urljoin(resp.url, m2.group(1))
                if dlink not in candidates:
                    candidates.append(dlink)
    except Exception:
        pass
    return candidates


def build_candidates_bmj(entry: dict) -> list[str]:
    """bmj.com / bmjopen.bmj.com: HighWire Press /content/{path} -> .full.pdf / citation_pdf_url."""
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []
    clean_url = url.split("?")[0].rstrip("/")
    if "/content/" in clean_url:
        if not clean_url.endswith(".full.pdf"):
            sub = urlsplit(clean_url).netloc.split(".")[0]
            if sub and f"/content/{sub}/" not in clean_url:
                with_sub = clean_url.replace("/content/", f"/content/{sub}/") + ".full.pdf"
                candidates.append(with_sub)
            candidates.append(f"{clean_url}.full.pdf")
        else:
            candidates.append(clean_url)
    return candidates


def build_candidates_sciencepublishinggroup(entry: dict) -> list[str]:
    """sciencepublishinggroup.com:
    Tu landing page lay visitId va key, tai captchaImage, dung ddddocr giai captcha
    va sinh download URL truc tiep: https://article.sciencepublishinggroup.com/pdf/{key}/{vid}/{code}.
    Neu resolve_url la /pdf/... thi chuyen sang landing page qua DOI de giai captcha.
    """
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    doi = (entry.get("doi") or "").strip()
    landing_url = url
    if "/article/" not in url:
        if doi:
            landing_url = f"https://www.sciencepublishinggroup.com/article/{doi}"
        else:
            m_doi = re.search(r'/pdf/(10\.\d{4,9})\.(.+?)\.pdf', url)
            if m_doi:
                landing_url = f"https://www.sciencepublishinggroup.com/article/{m_doi.group(1)}/{m_doi.group(2)}"

    try:
        session = create_curl_session()
        resp = session.get(landing_url, timeout=15)
        if resp.status_code != 200 and landing_url != url:
            resp = session.get(url, timeout=15)
        if resp.status_code != 200:
            return []

        m_vid = re.search(r'id=[\'"]downloadValidationVisitId[\'"]\s+value=[\'"]([^\'"]+)[\'"]', resp.text)
        m_key = re.search(r'downLoadArticle\([^)]*?[\'"]pdf/([^\'"]+)[\'"]', resp.text)
        if not m_key:
            m_key = re.search(r'citation_pdf_url[\'"]\s+content=[\'"]https?://[^/]+/pdf/([^\'"]+)[\'"]', resp.text)

        if not m_vid or not m_key:
            return []

        vid = m_vid.group(1)
        key = m_key.group(1)
        captcha_url = f"https://article.sciencepublishinggroup.com/captcha/captchaImage?type=math&visitId={vid}"
        import ddddocr
        ocr = ddddocr.DdddOcr(show_ad=False)
        for _ in range(3):
            r_img = session.get(captcha_url, timeout=10)
            if r_img.status_code == 200:
                raw_code = ocr.classification(r_img.content)
                code = re.sub(r"[^a-zA-Z0-9]", "", raw_code)
                if len(code) == 4:
                    dl_url = f"https://article.sciencepublishinggroup.com/pdf/{key}/{vid}/{code}"
                    return [dl_url]
    except Exception as e:
        print(f"  [SPG] captcha error: {e}")
    return []


def build_candidates_frontiers(entry: dict) -> list[str]:
    """frontiersin.org: /journals/.../articles/{doi}/full -> /pdf, hoặc citation_pdf_url."""
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []
    clean_url = url.split("?")[0].rstrip("/")
    if clean_url.endswith("/full"):
        candidates.append(re.sub(r"/full$", "/pdf", clean_url))
    elif clean_url.endswith("/abstract"):
        candidates.append(re.sub(r"/abstract$", "/pdf", clean_url))
    elif "/articles/" in clean_url and not clean_url.endswith("/pdf"):
        candidates.append(f"{clean_url}/pdf")

    # Neu da co candidates tu pattern URL thi tra ve luon
    if candidates:
        return candidates

    try:
        session = create_curl_session()
        resp = session.get(url, timeout=25, allow_redirects=True)
        if resp.status_code == 200:
            meta_pdf = extract_citation_pdf_url(resp.text)
            if meta_pdf and meta_pdf not in candidates:
                candidates.insert(0, meta_pdf)
            for h in extract_pdf_hrefs(resp.text, resp.url):
                if h not in candidates:
                    candidates.append(h)
    except Exception:
        pass
    return candidates


def build_candidates_sciendo(entry: dict) -> list[str]:
    """sciendo.com / reference-global.com:
    DOI pattern: /article/{doi} -> https://reference-global.com/download/article/{doi}.pdf (curl Phase 1 200 OK).
    """
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    doi = (entry.get("doi") or "").strip()
    candidates = []

    if not doi and url:
        m = re.search(r"/article/([^?#]+)", url)
        if m:
            doi = m.group(1).strip()
        else:
            m2 = re.search(r"(10\.\d{4,9}/[-._;()/:A-Za-z0-9]+)", url)
            if m2:
                doi = m2.group(1).strip()

    if doi:
        doi_clean = doi.strip("/.")
        candidates.append(f"https://reference-global.com/download/article/{doi_clean}.pdf")
        candidates.append(f"https://www.sciendo.com/download/article/{doi_clean}.pdf")

    return candidates


def build_candidates_plos(entry: dict) -> list[str]:
    """journals.plos.org:
    Article/figure URL -> https://journals.plos.org/{journal}/article/file?id={doi}&type=printable.
    """
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    doi = (entry.get("doi") or "").strip()
    candidates = []

    m = re.search(r"id=(10\.1371/[^&#]+)", url)
    if m:
        extracted = m.group(1)
        article_doi = re.sub(r"\.[gst]\d+$", "", extracted)
        doi = doi or article_doi

    if not doi:
        m2 = re.search(r"(10\.1371/journal\.[a-z]+\.\d+)", url)
        if m2:
            doi = m2.group(1)

    m_j = re.search(r"journals\.plos\.org/([^/?#]+)", url)
    j_slug = m_j.group(1) if m_j else "plosone"

    if doi:
        clean_doi = re.sub(r"\.[gst]\d+$", "", doi)
        candidates.append(f"https://journals.plos.org/{j_slug}/article/file?id={clean_doi}&type=printable")

    return candidates


def build_candidates_digiverse(entry: dict) -> list[str]:
    """digiverse.chula.ac.th:
    URL /Info/item/dc:{bibid} -> API /digital/api/Biblio/detailData/{bibid}
    -> /digital/api/DownloadDigitalFile/dowload/{doc_id} -> PDF.
    """
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []

    m = re.search(r"/item/(?:dc:)?(\d+)", url, re.I)
    bibid = m.group(1) if m else None

    session = create_curl_session()
    if not bibid:
        try:
            r = session.get(url, timeout=20)
            if r.status_code == 200:
                m2 = re.search(r'["\']bibid["\']\s*:\s*(\d+)', r.text)
                if m2:
                    bibid = m2.group(1)
        except Exception:
            pass

    if not bibid:
        return candidates

    api_url = f"https://digiverse.chula.ac.th/digital/api/Biblio/detailData/{bibid}"
    try:
        r_api = session.get(api_url, timeout=25)
        if r_api.status_code == 200:
            data = r_api.json()
            digital = data.get("digital") or {}
            files = digital.get("file") or []
            for f in files:
                doc_id = f.get("doc_id")
                ext = (f.get("ext") or "").lower()
                if doc_id and (ext == "pdf" or "pdf" in (f.get("file_name") or "").lower()):
                    cand = f"https://digiverse.chula.ac.th/digital/api/DownloadDigitalFile/dowload/{doc_id}"
                    if cand not in candidates:
                        candidates.append(cand)
    except Exception as e:
        print(f"  [digiverse] api detailData error: {e}")

    return candidates


def build_candidates_wjgnet(entry: dict) -> list[str]:
    """wjgnet.com: Baishideng Publishing Group (Azure WAF, skip phase 1)."""
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if "f6publishing.com" in url.lower():
        return [url]
    return []


def build_candidates_riunet(entry: dict) -> list[str]:
    """riunet.upv.es: DSpace 7 + Anubis PoW (skip phase 1, browser solves PoW)."""
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    return [url] if url else []


def build_candidates_cmfri(entry: dict) -> list[str]:
    """eprints.cmfri.org.in:
    - Neu URL ket thuc bang .pdf -> tra ve truc tiep (tranh probe GET tai file 50MB+ lam timeout).
    - Neu URL la landing page (vd /7100/) -> crawl trang HTML, trich xuat eprints.document_url hoac link .pdf.
    """
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    if url.lower().endswith(".pdf") or ".pdf?" in url.lower():
        if url.startswith("http://"):
            return [url, "https://" + url[len("http://"):]]
        return [url]

    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            if b"%PDF" in resp.content[:200]:
                return [resp.url]
            m = re.search(r'<meta\s+[^>]*?name=["\']eprints\.document_url["\'][^>]*?content=["\']([^"\']+)["\']', resp.text, re.I)
            if not m:
                m = re.search(r'<meta\s+[^>]*?content=["\']([^"\']+)["\'][^>]*?name=["\']eprints\.document_url["\']', resp.text, re.I)
            if m:
                candidates.append(urljoin(resp.url, html_unescape(m.group(1).strip())))
            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url and pdf_url not in candidates:
                candidates.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
    except Exception:
        pass
    return candidates


def build_candidates_icar(entry: dict) -> list[str]:
    """epubs.icar.org.in:
    - OJS platform (Indian Council of Agricultural Research).
    - Goi build_candidates_ojs_generic truoc de tim link download tren site.
    - Neu site thieu file (nhieu so bao cu bi mat file PDF tren server ICAR nhu issue 179),
      fallback tim location OpenAlex theo landing_page_url (vd repo CMFRI).
    """
    candidates = build_candidates_ojs_generic(entry)
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return candidates

    try:
        q = quote(url)
        api_url = f"https://api.openalex.org/works?filter=locations.landing_page_url:{q}"
        req = urllib.request.Request(
            api_url,
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (doi-finder)"}
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            for work in data.get("results", []):
                for loc in work.get("locations", []):
                    pdf_u = loc.get("pdf_url")
                    lp = loc.get("landing_page_url")
                    if pdf_u and pdf_u not in candidates:
                        candidates.append(pdf_u)
                    if lp and lp != url and (lp.lower().endswith(".pdf") or ".pdf?" in lp.lower()) and lp not in candidates:
                        candidates.append(lp)
    except Exception:
        pass
    return candidates


def build_candidates_ypir_yamaguchi(entry: dict) -> list[str]:
    """ypir.lib.yamaguchi-u.ac.jp:
    - Yamaguchi University Institutional Repository.
    - Neu URL da tro den file (/files/<id> hoac .pdf) -> tra ve truc tiep.
    - Neu la landing page -> crawl trang HTML, trich xuat citation_pdf_url, link download (/files/<id>) hoac link .pdf.
    """
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    if url.lower().endswith(".pdf") or ".pdf?" in url.lower() or "/files/" in url:
        return [url]

    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            if b"%PDF" in resp.content[:200]:
                return [resp.url]

            # 1. citation_pdf_url / eprints meta
            meta_pdf = extract_citation_pdf_url(resp.text)
            if meta_pdf:
                candidates.append(urljoin(resp.url, meta_pdf))

            # 2. Link file download: /files/<id> (vd: /fu/248/files/138330)
            file_links = re.findall(r'href=["\']([^"\']*/files/\d+[^"\']*)["\']', resp.text, re.I)
            for fl in file_links:
                full = urljoin(resp.url, fl)
                if full not in candidates:
                    candidates.append(full)

            # 3. Download button class
            btn_links = re.findall(r'<a[^>]*class=["\'][^"\']*document-file-download-btn[^"\']*["\'][^>]*href=["\']([^"\']+)["\']', resp.text, re.I)
            for bl in btn_links:
                full = urljoin(resp.url, bl)
                if full not in candidates:
                    candidates.append(full)

            # 4. Generic PDF links
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)
    except Exception as exc:
        print(f"  [ypir_yamaguchi] fetch landing page error: {exc}")

    return candidates


def build_candidates_academicjournals(entry: dict) -> list[str]:
    """academicjournals.org: Cloudflare Turnstile protected.
    Neu URL da la .pdf -> giu nguyen de cloakbrowser tai truc tiep.
    Neu URL co /article-abstract/ -> sinh them URL /article-full-text-pdf/.
    """
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    cands = [url]
    if "/article-abstract/" in url:
        pdf_url = url.replace("/article-abstract/", "/article-full-text-pdf/")
        cands.insert(0, pdf_url)
    return cands


def build_candidates_embrapa(entry: dict) -> list[str]:
    """alice.cnptia.embrapa.br:
    Neu URL da la file PDF (/bitstream/.../*.pdf hoac .pdf), return truc tiep de tranh probe timeout tren host cham.
    """
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if url.lower().endswith(".pdf") or ".pdf?" in url.lower():
        return [url]
    return build_candidates_generic(entry)


def build_candidates_lup(entry: dict) -> list[str]:
    """lup.lub.lu.se: Lund University Publications.
    PDF thuong duoc host tren Azure blob (nrs.blob.core.windows.net) hoac lu.se.
    """
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    if url.lower().endswith(".pdf") or ".pdf?" in url.lower():
        return [url]
    candidates = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True)
        if resp.status_code == 200:
            if b"%PDF" in resp.content[:200]:
                return [resp.url]
            meta_pdf = extract_citation_pdf_url(resp.text)
            if meta_pdf:
                candidates.append(urljoin(resp.url, meta_pdf))
            for m in re.finditer(r'href=["\']([^"\']+\.pdf(?:\?[^"\']*)?)["\']', resp.text, re.I):
                cand = urljoin(resp.url, html_unescape(m.group(1).strip()))
                if cand not in candidates:
                    candidates.append(cand)
    except Exception as exc:
        print(f"  [lup] fetch landing page error: {exc}")
    return candidates


def build_candidates_innovareacademics(entry: dict) -> list[str]:
    """Trích xuất candidate PDF URLs cho journals.innovareacademics.in (OJS)."""
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return []
    candidates = []

    m = re.search(r"/article/(?:view|download)/(\d+)(?:/(\d+))?", url)
    article_id = m.group(1) if m else None
    galley_id = m.group(2) if m else None

    # Landing page luôn là /article/view/<article_id>
    pages_to_check = []
    if article_id:
        landing_url = re.sub(r"/article/(?:view|download)/\d+(?:/\d+)?", f"/article/view/{article_id}", url)
        pages_to_check.append(landing_url)
    if url not in pages_to_check:
        pages_to_check.append(url)

    # Nếu có galley_id, thêm link download của galley này làm candidate dự phòng
    if article_id and galley_id:
        dlink = re.sub(r"/article/view/(\d+)/(\d+)", r"/article/download/\1/\2", url)
        if dlink != url:
            candidates.append(dlink)

    try:
        session = create_curl_session()
        for page in pages_to_check:
            resp = session.get(page, timeout=30, allow_redirects=True)
            if resp.status_code != 200:
                continue

            pdf_url = extract_citation_pdf_url(resp.text)
            if pdf_url:
                full_pdf = urljoin(resp.url, pdf_url)
                if full_pdf not in candidates:
                    candidates.insert(0, full_pdf)

            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in candidates:
                    candidates.append(link)

            for m_link in re.finditer(r'href=["\']([^"\']*/article/(?:view|download)/\d+/\d+[^"\']*)["\']', resp.text, re.IGNORECASE):
                glink = urljoin(resp.url, m_link.group(1))
                dlink = re.sub(r"/article/view/", "/article/download/", glink)
                if dlink not in candidates:
                    candidates.append(dlink)
                if glink not in candidates:
                    candidates.append(glink)

            if any("download" in c and "pdf" in c.lower() for c in candidates):
                break
    except Exception as exc:
        print(f"  [innovareacademics] builder error: {exc}")

    return candidates


def build_candidates_akjournals(entry: dict) -> list[str]:
    """AK Journals (AWS WAF JS challenge): /previewpdf/view/<path>.xml tra PDF that;
    /downloadpdf/<path>.pdf chi tra HTML viewer."""
    url = (entry.get("resolve_url") or "").strip()
    m = re.match(
        r"(https?://(?:www\.)?akjournals\.com)/(?:downloadpdf/|previewpdf/)?(?:view/)?"
        r"(journals/[^/]+/[^/]+/[^/]+/article-[^/.?#]+)",
        url,
    )
    if not m:
        return build_candidates_generic(entry)
    base, path = m.group(1), m.group(2)
    return [
        f"{base}/previewpdf/view/{path}.xml",
        f"{base}/downloadpdf/{path}.pdf",
    ]


def _avma_to_view_url(url: str) -> str:
    """Convert avmajournals /downloadpdf/.../*.pdf URL to /view/.../*.xml."""
    u = re.sub(r"/downloadpdf(?:/view)?/", "/view/", url.strip(), count=1)
    u = re.sub(r"\.pdf(\?.*)?$", r".xml\1", u, flags=re.IGNORECASE)
    return u


def build_candidates_avmajournals(entry: dict) -> list[str]:
    """AVMA Journals (PubFactory React SPA): rewrite /downloadpdf/.../*.pdf -> /view/.../*.xml."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    view_url = _avma_to_view_url(url)
    return [view_url] if view_url == url else [view_url, url]


def build_candidates_copernicus_meeting(entry: dict) -> list[str]:
    """meetingorganizer.copernicus.org: landing .html co nut a.abstractPDF (?pdf).
    Tranh lay nham link .pdf tren header/navbar (vd egu26-floor-plans.pdf)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return []
    low = url.lower()
    if low.endswith(".pdf") or "?pdf" in low or "&pdf" in low:
        return [url]

    candidates: list[str] = []
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=REQUEST_TIMEOUT, allow_redirects=True, verify=False)
        if resp.status_code == 200:
            if b"%PDF" in resp.content[:200]:
                return [resp.url]
            soup = BeautifulSoup(resp.text, "html.parser")
            for a in soup.select("a.abstractPDF[href]"):
                href = urljoin(resp.url, a["href"].strip())
                if href not in candidates:
                    candidates.append(href)
            for a in soup.find_all("a", href=True):
                raw_href = a["href"].strip()
                if "?pdf" in raw_href.lower() or "&pdf" in raw_href.lower():
                    href = urljoin(resp.url, raw_href)
                    if href not in candidates:
                        candidates.append(href)
            if candidates:
                return _same_host_only(candidates, resp.url)
            # 200 HTML nhung khong co a.abstractPDF / ?pdf -> abstract khong co PDF
            return []
    except Exception:
        pass

    sep = "&" if "?" in url else "?"
    return [f"{url}{sep}pdf"]


DOMAIN_BUILDERS = {
    # domain_key: (log_name, builder, skip_phase1)
    "avmajournals.avma.org":         ("avmajournals", build_candidates_avmajournals, True),
    "journals.innovareacademics.in": ("innovareacademics", build_candidates_innovareacademics, False),
    "innovareacademics.in":          ("innovareacademics", build_candidates_innovareacademics, False),
    "journal.hibiscuspublisher.com": ("hibiscus", build_candidates_ojs_generic, False),
    "hibiscuspublisher.com":         ("hibiscus", build_candidates_ojs_generic, False),
    "ypir.lib.yamaguchi-u.ac.jp": ("ypir_yamaguchi", build_candidates_ypir_yamaguchi, False),
    "jtgga.org":               ("jtgga", build_candidates_generic, False),
    "www.jtgga.org":           ("jtgga", build_candidates_generic, False),

    "riunet.upv.es":            ("riunet", build_candidates_riunet, True),
    "wjgnet.com":               ("wjgnet", build_candidates_wjgnet, True),
    "www.wjgnet.com":           ("wjgnet", build_candidates_wjgnet, True),
    "f6publishing.com":         ("f6publishing", build_candidates_direct_pdf, False),
    "www.f6publishing.com":     ("f6publishing", build_candidates_direct_pdf, False),
    "sciendo.com":              ("sciendo", build_candidates_sciendo, False),
    "www.sciendo.com":          ("sciendo", build_candidates_sciendo, False),
    "reference-global.com":     ("reference_global", build_candidates_sciendo, False),
    "www.reference-global.com": ("reference_global", build_candidates_sciendo, False),
    "frontiersin.org":         ("frontiers", build_candidates_frontiers, False),
    "www.frontiersin.org":     ("frontiers", build_candidates_frontiers, False),
    "bmjopen.bmj.com":         ("bmj", build_candidates_bmj, False),
    "bmj.com":                 ("bmj", build_candidates_bmj, False),
    "afjbs.com":               ("afjbs", build_candidates_generic, False),
    "www.afjbs.com":           ("afjbs", build_candidates_generic, False),
    "e-ksbbj.or.kr":           ("e_ksbbj", build_candidates_medrang, False),
    "www.e-ksbbj.or.kr":       ("e_ksbbj", build_candidates_medrang, False),
    "jcosmetmed.org":          ("jcosmetmed", build_candidates_medrang, False),
    "www.jcosmetmed.org":      ("jcosmetmed", build_candidates_medrang, False),
    "udhtu.edu.ua":           ("udhtu", build_candidates_udhtu, False),
    "www.udhtu.edu.ua":       ("udhtu", build_candidates_udhtu, False),
    "chimie-biologie.ubm.ro": ("chimie", build_candidates_chimie, False),
    "journaljalsi.com":       ("journaljalsi", build_candidates_ojs, True),
    "jopir.in":               ("jopir", build_candidates_ojs, False),
    "revista-agroproductividad.org": ("agroproductividad", build_candidates_ojs, False),
    "theamericanjournals.com": ("theamericanjournals", build_candidates_generic, True),
    "ojs.kmutnb.ac.th":       ("kmutnb", build_candidates_kmutnb, False),
    "koreascience.or.kr":     ("koreascience", build_candidates_koreascience, False),
    "notulaebotanicae.ro":    ("notulaebotanicae", build_candidates_notulaebotanicae, False),
    "onlinelibrary.wiley.com": ("wiley", build_candidates_wiley, True),
    "advanced.onlinelibrary.wiley.com": ("wiley_advanced", build_candidates_wiley_advanced, True),
    "tandfonline.com":        ("tandfonline", build_candidates_tandf, True),
    "pubs.acs.org":           ("acs", build_candidates_acs, True),
    "bjbas.springeropen.com": ("bjbas", build_candidates_bjbas, True),
    "arabjchem.org":          ("arabjchem", build_candidates_arabjchem, False),
    "eurekaselect.com":       ("eurekaselect", build_candidates_eurekaselect, True),
    "link.springer.com":      ("springer", build_candidates_springer, True),
    "springer.com":           ("springer", build_candidates_springer, True),
    "jksus.org":              ("jksus", build_candidates_generic, False),
    "mdpi.com":               ("mdpi", build_candidates_mdpi, False),
    "sagepub.com":            ("sage", build_candidates_sagepub, True),
    "academic.oup.com":       ("oup", build_candidates_eurekaselect, True),
    "pjps.pk":                ("pjps", build_candidates_eurekaselect, True),
    "spgykj.com":             ("spgykj", build_candidates_eurekaselect, True),
    "chndoi.org":             ("spgykj", build_candidates_eurekaselect, True),
    "spkx.net.cn":            ("spkx", build_candidates_spkx, False),
    "www.spkx.net.cn":        ("spkx", build_candidates_spkx, False),
    "omicsonline.org":        ("omics", build_candidates_eurekaselect, True),
    "plamic.ru":              ("plamic", build_candidates_pdf_direct, False),
    "ijee.net":               ("ijee", build_candidates_pdf_direct, False),
    "jgiass.com":             ("jgiass", build_candidates_pdf_direct, False),
    "doi.org":                ("doi", build_candidates_generic, False),
    "iopscience.iop.org":    ("iop", build_candidates_iop, False),
    "preprints.org":         ("preprints", build_candidates_preprints, False),
    "journals.sagepub.com":   ("sagepub", build_candidates_sagepub, True),
    "journals.asm.org":       ("asm", build_candidates_generic, True),
    "whxb.pku.edu.cn":        ("whxb", build_candidates_generic, True),
    "sciengine.com":          ("sciengine", build_candidates_generic, True),
    "sciopen.com":            ("sciopen", build_candidates_generic, True),
    "ovid.com":               ("ovid", build_candidates_ovid, False),
    "www.ovid.com":           ("ovid", build_candidates_ovid, False),
    "bio-conferences.org":     ("bioconf", build_candidates_edpsciences, False),
    "www.bio-conferences.org": ("bioconf", build_candidates_edpsciences, False),
    "epj-conferences.org":     ("epjconf", build_candidates_edpsciences, False),
    "www.epj-conferences.org": ("epjconf", build_candidates_edpsciences, False),
    "e3s-conferences.org":     ("e3sconf", build_candidates_edpsciences, False),
    "www.e3s-conferences.org": ("e3sconf", build_candidates_edpsciences, False),
    "matec-conferences.org":   ("matecconf", build_candidates_edpsciences, False),
    "www.matec-conferences.org": ("matecconf", build_candidates_edpsciences, False),
    "itm-conferences.org":     ("itmconf", build_candidates_edpsciences, False),
    "www.itm-conferences.org": ("itmconf", build_candidates_edpsciences, False),
    "shs-conferences.org":     ("shsconf", build_candidates_edpsciences, False),
    "www.shs-conferences.org": ("shsconf", build_candidates_edpsciences, False),
    "arccjournals.com":       ("arccjournals", build_candidates_arccjournals, False),
    "chemjournal.kz":         ("chemjournal", build_candidates_ojs, False),
    "tjnpr.org":              ("tjnpr", build_candidates_ojs, False),
    "www.tjnpr.org":          ("tjnpr", build_candidates_ojs, False),
    "archrazi.areeo.ac.ir":   ("archrazi", build_candidates_generic, False),
    "isfj.areeo.ac.ir":       ("isfj", build_candidates_generic, False),
    "areeo.ac.ir":            ("areeo", build_candidates_generic, False),
    "discovmed.com":          ("discovmed", build_candidates_generic, False),
    "www.discovmed.com":      ("discovmed", build_candidates_generic, False),
    "iieta.org":              ("iieta", build_candidates_iieta, False),
    "www.iieta.org":          ("iieta", build_candidates_iieta, False),
    "ojs3.unpatti.ac.id":     ("unpatti", build_candidates_ojs, False),
    "unpatti.ac.id":          ("unpatti", build_candidates_ojs, False),
    "wjoud.com":              ("wjoud", build_candidates_wjoud, False),
    "indjst.org":             ("indjst", build_candidates_indjst, False),
    "pharmabiosciencejournal.com": ("pharmabioscience", build_candidates_pharmabioscience, False),
    "researcherslinks.com":   ("researcherslinks", build_candidates_generic, True),
    "journalajfar.com":       ("ajfar", build_candidates_ojs_generic, False),
    "journalajaar.com":       ("ajaar", build_candidates_ojs_generic, False),
    "journalcjast.com":       ("cjast", build_candidates_ojs_generic, False),
    "journalijpss.com":       ("ijpss", build_candidates_ojs_generic, False),
    "journaljabb.com":        ("jabb", build_candidates_ojs_generic, False),
    "journalarja.com":        ("arja", build_candidates_ojs_generic, False),
    "journaljalsi.com":       ("jalsi", build_candidates_ojs, True),
    "journaljaeri.com":       ("jaeri", build_candidates_ojs, True),
    "www.journaljaeri.com":   ("jaeri", build_candidates_ojs, True),
    "dergipark.org.tr":       ("dergipark", build_candidates_dergipark, False),
    "dergipark.gov.tr":       ("dergipark", build_candidates_dergipark, False),
    "ejfa.me":                ("ejfa", build_candidates_ojs_generic, False),
    "bioresources.cnr.ncsu.edu": ("bioresources", build_candidates_ojs_generic, False),
    "fstjournal.com.br":      ("fstjournal", build_candidates_ojs_generic, False),
    "office2.jmbfs.org":      ("jmbfs", build_candidates_ojs_generic, False),
    "ojs.pphouse.org":        ("pphouse", build_candidates_ojs_generic, False),
    "journals.usamvcluj.ro":  ("usamvcluj", build_candidates_ojs_generic, False),
    "periodicos.unicesumar.edu.br": ("unicesumar", build_candidates_ojs_generic, False),
    "journal.unilak.ac.id":   ("unilak", build_candidates_ojs_generic, False),
    "journal.ugm.ac.id":      ("ugm", build_candidates_ojs_generic, False),
    "jurnal.ugm.ac.id":       ("jurnalugm", build_candidates_ojs_generic, False),
    "journal.sgu.ac.id":      ("sgu", build_candidates_ojs_generic, False),
    "journal.uinjkt.ac.id":   ("uinjkt", build_candidates_ojs, False),
    "uinjkt.ac.id":           ("uinjkt", build_candidates_ojs, False),
    "jurnal.fp.unila.ac.id":  ("unila", build_candidates_ojs_generic, False),
    "jurnalfkip.unram.ac.id": ("unram_jpm", build_candidates_ojs_generic, False),
    "journal.univetbantara.ac.id": ("univetbantara", build_candidates_ojs_generic, False),
    "online-journal.unja.ac.id": ("unja", build_candidates_ojs_generic, False),
    "polimery.ichp.vot.pl":   ("polimery", build_candidates_ojs_generic, False),
    "mbimph.com":             ("mbimph", build_candidates_ojs_generic, False),
    "ajoas.ejournal.unri.ac.id": ("unri", build_candidates_ojs_generic, False),
    "heca-analitika.com":     ("heca", build_candidates_ojs_generic, False),
    "archive.conscientiabeam.com": ("conscientiabeam", build_candidates_ojs_generic, False),
    "atr.vsu.edu.ph":         ("vsu", build_candidates_ojs_generic, False),
    "balimedicaljournal.org": ("balimedicaljournal", build_candidates_ojs_generic, False),
    "basjsci.net":            ("basjsci", build_candidates_ojs_generic, False),
    "bombaytechnologist.in":  ("bombaytechnologist", build_candidates_ojs_generic, False),
    "e-journal.my.id":        ("myid", build_candidates_ojs_generic, False),
    "ekonomiaisrodowisko.pl": ("ekonomiai", build_candidates_ojs_generic, False),
    "journals.uplb.edu.ph":   ("uplb", build_candidates_ojs_generic, False),
    "jpacr.ub.ac.id":         ("jpacr", build_candidates_ojs_generic, False),
    "ojs.unida.info":         ("unida", build_candidates_ojs_generic, False),
    "ppjp.ulm.ac.id":         ("ulm", build_candidates_ojs_generic, False),
    "vjs.ac.vn":              ("vjs", build_candidates_ojs_generic, False),
    "www.notulaebotanicae.ro": ("nbha", build_candidates_ojs_generic, False),
    "www.cellmolbiol.org":    ("cellmolbiol", build_candidates_ojs_generic, False),
    "journals.plos.org":      ("plos", build_candidates_plos, False),
    "plos.org":               ("plos", build_candidates_plos, False),
    "www.techscience.com":    ("techscience", build_candidates_generic, True),
    "www.sciendo.com":        ("sciendo", build_candidates_sciendo, False),
    "www.dovepress.com":      ("dovepress", build_candidates_dovepress, False),
    "www.sciencepublishinggroup.com": ("sciencepublishinggroup", build_candidates_sciencepublishinggroup, False),
    "sciencepublishinggroup.com":     ("sciencepublishinggroup", build_candidates_sciencepublishinggroup, False),
    "figshare.com":           ("figshare", build_candidates_generic, True),
    "tandf.figshare.com":     ("tandffigshare", build_candidates_generic, True),
    "springernature.figshare.com": ("springernaturefigshare", build_candidates_generic, True),
    "chooser.crossref.org":   ("crossref", build_candidates_crossref_chooser, False),
    "jbb.xml-journal.net":    ("xmljournal", build_candidates_generic, True),
    "www.omicsonline.com":    ("omicsonline_com", build_candidates_eurekaselect, True),
    "www.akjournals.com":     ("akjournals", build_candidates_akjournals, True),
    "books.rsc.org":          ("rsc_books", build_candidates_generic, True),
    "pubs.aip.org":           ("aip", build_candidates_generic, True),
    "www.ssrn.com":           ("ssrn", build_candidates_ssrn, True),
    "www.mrforum.com":        ("mrforum", build_candidates_generic, True),
    "www.davidpublisher.com": ("davidpublisher", build_candidates_generic, True),
    "www.ijcea.org":          ("ijcea", build_candidates_generic, True),
    "www.foodandnutritionjournal.org": ("foodnutrition", build_candidates_generic, True),
    "pas.uplb.edu.ph":        ("pas_uplb", build_candidates_generic, True),
    "research.wur.nl":        ("wur", build_candidates_generic, True),
    "osf.io":                 ("osf", build_candidates_osf, True),
    # direct PDF host
    "www.afs-journal.org":    ("afs", build_candidates_pdf_no_probe, False),
    # abstract page -> /download/{id}
    "www.materialsciencejournal.org": ("materialscience", build_candidates_materialscience, False),
    # hal.science: Anubis PoW -> skip phase1, cloakbrowser -> /document
    "univ-angers.hal.science": ("hal", build_candidates_hal, True),
    "theses.hal.science":      ("hal", build_candidates_theses_hal, True),
    "hal.science":             ("hal", build_candidates_hal, True),
    "hal.univ-lorraine.fr":    ("hal", build_candidates_hal, True),
    "digiverse.chula.ac.th":  ("digiverse", build_candidates_digiverse, False),
    "eprajournals.com":       ("eprajournals", build_candidates_generic, True),
    "iiste.org":              ("iiste", build_candidates_generic, True),
    "ikm.mk":                 ("ikm", build_candidates_generic, True),
    "indianjournals.com":     ("indianjournals", build_candidates_generic, True),
    "jchr.damghan.iau.ir":    ("jchr", build_candidates_generic, True),
    "revistas.uptc.edu.co":   ("uptc", build_candidates_generic, True),
    "rvq.sbq.org.br":         ("rvq", build_candidates_generic, True),
    "ualberta.scholaris.ca":  ("ualberta", build_candidates_generic, True),
    "vtechworks.lib.vt.edu": ("vtechworks", build_candidates_generic, True),
    # Institutional repositories (generic: landing HTML -> extract PDF href)
    "arxiv.org":               ("arxiv", build_candidates_generic, False),
    "doras.dcu.ie":            ("doras", build_candidates_generic, False),
    "ir.lib.uwo.ca":           ("uwo_etd", build_candidates_generic, False),
    "digital.lib.washington.edu": ("uwa", build_candidates_generic, False),
    "lup.lub.lu.se":           ("lup", build_candidates_lup, False),
    "eprints.lib.hokudai.ac.jp": ("hokudai", build_candidates_generic, False),
    "docs.lib.purdue.edu":     ("purdue_docs", build_candidates_generic, False),
    # RWTH: landing HTML -> /record/{id}/files/*.pdf (curl được, không cần browser)
    "publications.rwth-aachen.de": ("rwth", build_candidates_publications_rwth, False),
    # BePress: landing -> viewcontent.cgi (curl tai truc tiec PDF)
    "digitalcommons.wayne.edu": ("wayne", build_candidates_ojs_bepress, False),
    "scholarcommons.sc.edu":   ("sc_etd", build_candidates_ojs_bepress, False),
    "epublications.marquette.edu": ("marquette", build_candidates_ojs_bepress, False),
    # PDF trực tiếp (không cần probe landing)
    "aphasiology.pitt.edu":    ("pitt", build_candidates_pdf_no_probe, False),
    "uwo.scholaris.ca":        ("uwo_scholaris", build_candidates_pdf_no_probe, False),
    # Batch 2: generic builder (test OK/FAIL qua crawler --one)
    "repository.gatech.edu":   ("gatech", build_candidates_dspace7_api, False),
    "digitalrepository.unm.edu": ("unm", build_candidates_ojs_bepress, False),
    "enpuir.npu.edu.ua":        ("enpuir", build_candidates_enpuir, False),
    "rex.libraries.wsu.edu":   ("wsu", build_candidates_generic, True),
    "vb.ktu.edu":              ("ktu_vb", build_candidates_ktu, False),
    "virtualibiblioteka.ktu.edu": ("ktu_discovery", build_candidates_ktu, False),
    "revue.ummto.dz":          ("ummto", build_candidates_generic, True),
    "repositorium.uminho.pt":  ("uminho", build_candidates_dspace7_api, False),
    "www.ujecology.com":       ("ujecology", build_candidates_generic, True),
    "helda.helsinki.fi":       ("helda", build_candidates_dspace7_api, False),
    "zenodo.org":              ("zenodo", build_candidates_zenodo, True),
    "gupea.ub.gu.se":          ("gupea", build_candidates_gupea, False),
    "curate.curtin.edu.au":    ("curate_curtin", build_candidates_figshare, False),
    "corpus.ulaval.ca":        ("corpus_ulaval", build_candidates_generic, False),
    "doria.fi":                ("doria", build_candidates_gupea, True),
    "duo.uio.no":              ("duo_uio", build_candidates_duo_uio, False),
    "mediatum.ub.tum.de":      ("mediatum", build_candidates_mediatum, True),
    "theses.fr":               ("theses_fr", build_candidates_theses_fr, False),
    "uwspace.uwaterloo.ca":    ("uwspace", build_candidates_uwspace, False),
    "research.tue.nl":         ("tue", build_candidates_generic, False),
    "iris.unipa.it":           ("iris_unipa", build_candidates_iris_unipa, True),
    "repository.lsu.edu":     ("lsu", build_candidates_generic, True),
    "researchdiscovery.drexel.edu": ("drexel", build_candidates_generic, True),
    "scholarsjunction.msstate.edu": ("msstate", build_candidates_generic, True),
    "www.degruyterbrill.com": ("degruyterbrill", build_candidates_generic, True),
    # consortium publisher: /Abstract/{j}/{i}/{slug} -> /PDFFile/{j}/{i} (whole issue PDF, needs proxy)
    "consortiumpublisher.com": ("consortium", build_candidates_consortium, False),
    # OJS: article/download/{id}/{galley}
    "journal.uthm.edu.my": ("uthm", build_candidates_ojs_generic, False),
    # EKB (Egyptian Knowledge Bank) journals
    "ajdsm.journals.ekb.eg": ("ajdsm_ekb", build_candidates_ojs_generic, False),
    "ejabf.journals.ekb.eg": ("ejabf", build_candidates_ojs_generic, False),
    "journals.ekb.eg": ("ekb_journals", build_candidates_ojs_generic, False),
    # direct PDF host
    "openaccessjournals.siftdesk.org": ("siftdesk", build_candidates_pdf_direct, False),
    "digital.car.chula.ac.th": ("chula_tjps", build_candidates_pdf_no_probe, False),
    # eprints.bice.rm.cnr.it: direct PDF via .php.pdf endpoint
    "eprints.bice.rm.cnr.it": ("bice", build_candidates_pdf_direct, False),
    # eprints.bournemouth.ac.uk: direct PDF
    "eprints.bournemouth.ac.uk": ("bournemouth", build_candidates_pdf_direct, False),
    # eprints.cmfri.org.in: direct PDF & landing page
    "eprints.cmfri.org.in": ("cmfri", build_candidates_cmfri, False),
    # eprints.hud.ac.uk: direct PDF
    "eprints.hud.ac.uk": ("hud", build_candidates_pdf_direct, False),
    # eprints.lancs.ac.uk: direct PDF
    "eprints.lancs.ac.uk": ("lancs", build_candidates_pdf_direct, False),
    # eprints.leedsbeckett.ac.uk: direct PDF
    "eprints.leedsbeckett.ac.uk": ("leedsbeckett", build_candidates_pdf_direct, False),
    # eprints.lmu.edu.ng: direct PDF
    "eprints.lmu.edu.ng": ("lmu", build_candidates_pdf_direct, False),
    # eprints.qut.edu.au: EPrints landing / direct PDF
    "eprints.qut.edu.au": ("qut", build_candidates_qut, False),
    # eprints.rclis.org: direct PDF
    "eprints.rclis.org": ("rclis", build_candidates_pdf_direct, False),
    # eprints.uanl.mx: direct PDF
    "eprints.uanl.mx": ("uanl", build_candidates_pdf_direct, False),
    # eprints.ugd.edu.mk: direct PDF
    "eprints.ugd.edu.mk": ("ugd", build_candidates_pdf_direct, False),
    # eprints.ukmc.ac.id: direct PDF
    "eprints.ukmc.ac.id": ("ukmc", build_candidates_pdf_direct, False),
    # eprints.ums.ac.id: direct PDF
    "eprints.ums.ac.id": ("ums", build_candidates_pdf_direct, False),
    # eprints.undip.ac.id: direct PDF (HTTPS only, HTTP empty reply)
    "eprints.undip.ac.id": ("undip", build_candidates_pdf_direct, False),
    # eprints.uny.ac.id: direct PDF
    "eprints.uny.ac.id": ("uny", build_candidates_pdf_direct, False),
    # eprints.usm.my: direct PDF
    "eprints.usm.my": ("usm", build_candidates_pdf_direct, False),
    # eprints.whiterose.ac.uk: direct PDF
    "eprints.whiterose.ac.uk": ("whiterose", build_candidates_pdf_direct, False),
    # eprints.worc.ac.uk: direct PDF
    "eprints.worc.ac.uk": ("worc", build_candidates_pdf_direct, False),
    # eprints.lse.ac.uk redirect sang researchonline.lse.ac.uk
    "eprints.lse.ac.uk": ("lse", build_candidates_eprints_lse, False),
    # eprints.maynoothuniversity.ie redirect sang mural.maynoothuniversity.ie
    "eprints.maynoothuniversity.ie": ("maynooth", build_candidates_eprints_maynooth, False),
    # era.daf.qld.gov.au redirect sang era.dpi.qld.gov.au
    "era.daf.qld.gov.au": ("era_daf", build_candidates_era_daf, False),
    # eteze.bg.ac.rs: landing -> fedorabg.bg.ac.rs download
    "eteze.bg.ac.rs": ("eteze", build_candidates_eteze, False),
    # etheses.dur.ac.uk redirect sang etheses.durham.ac.uk
    "etheses.dur.ac.uk": ("durham", build_candidates_etheses_dur, False),
    # etheses.durham.ac.uk: EPrints landing / direct PDF
    "etheses.durham.ac.uk": ("durham2", build_candidates_etheses_durham, False),
    # etheses.lse.ac.uk redirect sang researchonline.lse.ac.uk
    "etheses.lse.ac.uk": ("lse_etheses", build_candidates_etheses_lse, False),
    # oceanrep.geomar.de: EPrints landing / direct PDF
    "oceanrep.geomar.de": ("oceanrep", build_candidates_oceanrep, False),
    # etheses.uin-malang.ac.id: direct PDF
    "etheses.uin-malang.ac.id": ("uinmalang", build_candidates_pdf_direct, False),
    # etheses.whiterose.ac.uk: direct PDF
    "etheses.whiterose.ac.uk": ("whiterose_etheses", build_candidates_pdf_direct, False),
    # etheses.bham.ac.uk: direct PDF (curl timeout, cloakbrowser fallback)
    "etheses.bham.ac.uk": ("bham", build_candidates_pdf_direct, False),
    # era.dpi.qld.gov.au: direct PDF
    "era.dpi.qld.gov.au": ("era_dpi", build_candidates_pdf_direct, False),
    # engagedscholarship: direct PDF via viewcontent.cgi
    "engagedscholarship.csuohio.edu": ("engagedscholarship", build_candidates_pdf_direct, False),
    # cureus assets: Cloudflare challenge -> curl always 403, go straight to cloakbrowser
    "assets.cureus.com":       ("cureus", build_candidates_pdf_no_probe, True),
    # ijper SPA: doi.org -> /article/v/i/p + '.pdf'
    "ijper.org":               ("ijper", build_candidates_ijper, False),
    # SSL cert hỏng (missing intermediate) -> curl_fetch dùng urllib verify=False
    "pbmc.ibmc.msk.ru":        ("pbmc", build_candidates_pdf_no_probe, False),
    # server 403 curl fingerprint -> browser path
    "jdmfs.org":               ("jdmfs", build_candidates_pdf_no_probe, True),
    # direct timeout -> cần proxy (xem PROXY_DOMAINS trong workers)
    "transmed.almazovcentre.ru": ("transmed", build_candidates_pdf_no_probe, False),
    # SSL cert hỏng -> curl_fetch urllib verify=False
    "journal.uad.ac.id":       ("uad", build_candidates_pdf_no_probe, False),
    # OJS
    "ojs.ukscip.com":          ("ukscip", build_candidates_ojs_generic, False),
    "epubs.icar.org.in":       ("icar", build_candidates_icar, False),
    "eujournal.org":           ("eujournal", build_candidates_ojs_generic, False),
    # er.knutd.edu.ua: DSpace generic
    "er.knutd.edu.ua":         ("knutd", build_candidates_generic, False),
    # erepo.uef.fi: DSpace generic
    "erepo.uef.fi":            ("uef", build_candidates_generic, False),
    "engineeringjournals.stmjournals.in": ("stmjournals", build_candidates_ojs_generic, False),
    # CF chặn curl, abstract page -> phase2 browser extract
    "journaljpri.com":         ("jpri", build_candidates_ojs_generic, True),
    # OJS
    "biota.ac.id":             ("biota", build_candidates_ojs_generic, False),
    "periodicos.ufms.br":      ("ufms", build_candidates_ojs_generic, False),
    "journal.uin-alauddin.ac.id": ("ualauddin", build_candidates_ojs_generic, False),
    "erevistas.saber.ula.ve":  ("saberula", build_candidates_ojs_generic, False),
    "jbcd.uobaghdad.edu.iq":   ("jbcd", build_candidates_ojs_generic, False),
    "bsj.uobaghdad.edu.iq":    ("bsj", build_candidates_ojs_bepress, False),
    "journal.uii.ac.id":       ("uii", build_candidates_ojs_generic, False),
    "academicjournals.org":    ("academicjournals", build_candidates_academicjournals, True),
    "www.academicjournals.org": ("academicjournals", build_candidates_academicjournals, True),
    # jfda: abstract page -> citation_pdf_url -> viewcontent.cgi (direct curl OK)
    "www.jfda-online.com":     ("jfda", build_candidates_jfda, False),
    # thieme: CF challenge -> skip phase1, cloakbrowser fetch
    "www.thieme-connect.de":   ("thieme", build_candidates_thieme, True),
    # DOAJ: API -> fulltext link (28/40 trỏ ScienceDirect = paywall)
    "doaj.org":                ("doaj", build_candidates_doaj, False),
    # OJS JIMDP: CF challenge -> skip phase1, phase2 extract citation_pdf_url, ctx.request 403 -> curl+ck
    "ejournal.agribisnis.uho.ac.id": ("uho", build_candidates_ojs_generic, True),
    # OJS BRJD: CF challenge -> skip phase1, phase2 extract citation_pdf_url, ctx.request OK
    "brazilianjournals.com":   ("bj", build_candidates_ojs_generic, True),
    # IAU joavm: 403 bot/geo -> proxy (xem PROXY_DOMAINS), resolve_url da la PDF
    "joavm.kazerun.iau.ir":    ("joavm", build_candidates_pdf_no_probe, False),
    # PMC: cookie challenge (landing) + PoW (/pdf/) -> phase2 browser giai PoW
    "pmc.ncbi.nlm.nih.gov":    ("pmc", build_candidates_pmc, True),
    # OJS /article/view/{id} -> /article/download/{id}/{galley}
    "journals.itb.ac.id":       ("itb_jmfs", build_candidates_ithb, False),
    "tis.wu.ac.th":             ("tis_wu", build_candidates_tis_wu, False),
    "medicopublication.com":    ("ijphrd", build_candidates_ijphrd, False),
    # CMS entry, link PDF trong HTML
    "mjm.usm.my":               ("mjm_usm", build_candidates_mjm_usm, False),
    # DSpace legacy (Cineca): /handle/{id}/{h} -> /bitstream/handle/{id}/{h} -> /retrieve/{uuid}/{file}.pdf
    "art.torvergata.it":        ("torvergata", build_candidates_iris_unipa, True),
    "arts.units.it":            ("units", build_candidates_iris_unipa, True),
    # Anubis PoW + DSpace 7
    # MCR (Munich): /receive/{id} -> /servlets/MCRFileNodeServlet/...
    "macau.uni-kiel.de":        ("macau", build_candidates_macau_kiel, True),
    # OJS
    "jeasd.uomustansiriyah.edu.iq": ("jeasd", build_candidates_ojs_generic, False),
    # DSpace
    "run.unl.pt":              ("run_unl", build_candidates_generic, False),
    "s-space.snu.ac.kr":        ("snu", build_candidates_ds_js, False),
    "scholarsbank.uoregon.edu": ("uoregon", build_candidates_ds7_landing, True),
    "ecommons.cornell.edu":     ("cornell", build_candidates_dspace7_api, False),
    "henry.baw.de":             ("henry_baw", build_candidates_ds7_landing, True),
    "huveta.hu":                ("huveta", build_candidates_pdf_no_probe, False),
    "repositorio.grupoautonoma.pt": ("grupoautonoma", build_candidates_ds7_landing, True),
    "utoronto.scholaris.ca":    ("utoronto", build_candidates_dspace7_api, False),
    "memorial.scholaris.ca":    ("memorial_scholaris", build_candidates_dspace7_api, False),
    "arca.fiocruz.br":          ("fiocruz", build_candidates_ds7_landing, True),
    "www.tci-thaijo.org":       ("thaijo", build_candidates_ojs, False),
    "iaps.org.in":              ("iaps_org_in", build_candidates_ojs, False),
    "he02.tci-thaijo.org":      ("he02_thaijo", build_candidates_ojs, False),
    "mmmm.by":                  ("mmmm", build_candidates_generic, False),
    "repositorio.uam.es":       ("uam", build_candidates_ds7_landing, True),
    "research.chalmers.se":     ("chalmers", build_candidates_ojs, False),
    "portal.findresearcher.sdu.dk": ("sdu", build_candidates_ojs, False),
    "mospace.umsystem.edu":     ("mospace", build_candidates_dspace7_api, False),
    "scholarworks.bridgeport.edu": ("bridgeport", build_candidates_bridgeport, True),
    "arpi.unipi.it":            ("unipi", build_candidates_iris_unipa, True),
    "dukespace.lib.duke.edu":   ("duke", build_candidates_gupea, False),
    "repository.rice.edu":      ("rice", build_candidates_repository_rice, False),
    "scholarsarchive.byu.edu":  ("byu", build_candidates_scholarsarchive_byu, True),
    "ijcjournal.org":           ("ijcjournal", build_candidates_ojs, False),
    "ijhe.tums.ac.ir":          ("ijhe_tums", build_candidates_ojs, False),
    "ijhoscr.tums.ac.ir":       ("ijhoscr_tums", build_candidates_ojs, False),
    "ijism.ricest.ac.ir":       ("ijism_ricest", build_candidates_ojs, False),
    "ijms.sums.ac.ir":         ("ijms_sums", build_candidates_pdf_no_probe, False),
    "ijmse.iust.ac.ir":        ("ijmse_iust", build_candidates_ojs, False),
    "ijn.iums.ac.ir":          ("ijn_iums", build_candidates_ojs, False),
    "ijns.sums.ac.ir":         ("ijns_sums", build_candidates_ojs, False),
    "ijph.tums.ac.ir":         ("ijph_tums", build_candidates_ojs, False),
    "ijrer.com":               ("ijrer", build_candidates_ojs, False),
    # static .shtml -> .pdf
    "www.egms.de":              ("egms", build_candidates_egms, False),
    "egms.de":                  ("egms", build_candidates_egms, False),
    # /articles/{ID}.php -> /download/{ID}
    "www.agriscigroup.us":      ("agrisci", build_candidates_agrisci, False),
    # AWS WAF 202 -> API v2 lay download_url (nhanh hon browser)
    "figshare.com":             ("figshare", build_candidates_figshare, False),
    # AWS WAF 202 -> browser extract citation_pdf_url = /download/article/{doi}.pdf
    "reference-global.com":     ("refglobal", build_candidates_reference_global, True),
    # biomedpharmajournal.org: /download/{id}, curl truc tiep OK
    "biomedpharmajournal.org": ("biomedpharma", build_candidates_biomedpharma, False),
    # pubs.rsna.org: CF challenge 403 -> skip phase1, phase2 extract citation_pdf_url
    "pubs.rsna.org":           ("rsna", build_candidates_ojs_generic, True),
    # ---- Batch Test_URL (1) + kyoto/ioh/tara ---------------------------------
    # OJS: /article/download/{id}/{galley}
    "ojs.uni-miskolc.hu":      ("miskolc", build_candidates_ojs_generic, False),
    "www.gruppofrattura.it":   ("gruppofrattura", build_candidates_ojs_generic, False),
    # BePress: landing -> viewcontent.cgi (curl tai truc tiec PDF)
    "digitalcommons.wku.edu":  ("wku", build_candidates_ojs_bepress, False),
    "scholarworks.boisestate.edu": ("boisestate", build_candidates_ojs_bepress, False),
    "stars.library.ucf.edu":   ("ucf_stars", build_candidates_ojs_bepress, False),
    "scholarworks.uno.edu":    ("uno", build_candidates_ojs_bepress, False),
    "surface.syr.edu":         ("syr", build_candidates_ojs_bepress, False),
    "open.clemson.edu":        ("clemson", build_candidates_ojs_bepress, False),
    "tigerprints.clemson.edu": ("tigerprints", build_candidates_ojs_bepress, False),
    "bearworks.missouristate.edu": ("bearworks", build_candidates_ojs_bepress, False),
    "scholars.unh.edu":          ("unh", build_candidates_ojs_bepress, False),
    "scholarcommons.usf.edu":    ("usf", build_candidates_ojs_bepress, False),
    "scholarworks.uark.edu":     ("uark", build_candidates_ojs_bepress, False),
    "journals.tubitak.gov.tr":   ("tubitak", build_candidates_ojs_bepress, False),
    "research.rug.nl":           ("rug", build_candidates_ojs, False),
    "www.rivm.nl":              ("rivm", build_candidates_generic, False),
    "digitalcommons.usf.edu":    ("usf_dc", build_candidates_ojs_bepress, False),
    # ---- task_03 batch: bepress Digital Commons ----
    "digitalcommons.usu.edu":    ("usu_dc", build_candidates_ojs_bepress, False),
    "digitalcommons.utep.edu":   ("utep", build_candidates_ojs_bepress, False),
    "digitalcommons.wcl.american.edu": ("wcl_american", build_candidates_ojs_bepress, False),
    "digitalrepository.trincoll.edu": ("trincoll", build_candidates_ojs_bepress, False),
    "digitalscholarship.unlv.edu": ("unlv", build_candidates_ojs_bepress, False),
    # ---- task_03: direct PDF URL ----
    "digitale-objekte.hbz-nrw.de": ("hbz_nrw", build_candidates_pdf_no_probe, False),
    # digitum.um.es: nginx 403 TLS fingerprint block tren curl -> skip phase1, browser extract
    "digitum.um.es":           ("digitum", build_candidates_ds7_landing, True),
    # ---- task_03: DSpace co proxy (geo-block IP truc tiep) ----
    "digituma.uma.pt":         ("digituma", build_candidates_digituma, False),
    # ---- task_03: bitstream URL (.txt) thuc chat la PDF, handle page thi CAS login ----
    "dipot.ulb.ac.be":         ("dipot_ulb", build_candidates_dipot_ulb, False),
    # directory.doabooks.org: Anubis PoW 403 (khong phai DNS) -> xu ly o anubis branch
    "directory.doabooks.org":  ("doab", build_candidates_ds7_landing, True),
    # discovery.ucl.ac.uk: EPrints, curl OK, PDF href trong landing
    "discovery.ucl.ac.uk":     ("ucl_discovery", build_candidates_generic, False),
    # dk.um.si: COBISS IzpisGradiva.php -> citation_pdf_url = Dokument.php?id=...
    "dk.um.si":                ("dk_um_si", build_candidates_generic, False),
    "macsphere.mcmaster.ca":     ("macsphere", build_candidates_ds7_landing, True),
    "mspace.lib.umanitoba.ca":   ("umanitoba", build_candidates_pdf_no_probe, False),
    # AWS WAF 202 -> phase2 browser extract bepress meta
    "ro.uow.edu.au":           ("uow", build_candidates_ds7_landing, True),
    # DSpace 7 (SPA shell -> phase2 browser extract /bitstreams download)
    "repositorio.unesp.br":    ("unesp", build_candidates_dspace7_api, False),
    "upcommons.upc.edu":       ("upcommons", build_candidates_dspace7_api, False),
    "researchspace.ukzn.ac.za": ("ukzn", build_candidates_dspace7_api, False),
    "ttu-ir.tdl.org":          ("ttu_ir", build_candidates_dspace7_api, False),
    "repositorio.ufscar.br":   ("ufscar", build_candidates_dspace7_pidfind, False),
    "research.dial.uclouvain.be": ("uclouvain", build_candidates_dspace7_api, False),
    "repository.kulib.kyoto-u.ac.jp": ("kyoto", build_candidates_dspace7_api, False),
    "krex.k-state.edu":        ("krex", build_candidates_dspace7_api, False),
    # http:// bi block -> https upgrade + generic extract
    "rave.ohiolink.edu":       ("ohiolink", build_candidates_https_upgrade, False),
    "etd.ohiolink.edu":        ("ohiolink", build_candidates_https_upgrade, False),
    "ioh.iums.ac.ir":          ("ioh", build_candidates_https_upgrade, False),
    # generic: landing HTML -> citation_pdf_url / .pdf href
    "tedebc.ufma.br":          ("tedebc", build_candidates_generic, False),
    "teses.usp.br":            ("usp", build_candidates_generic, False),
    "article.sapub.org":       ("sapub", build_candidates_generic, False),
    # CF / JS challenge -> skip phase1, phase2 browser extract
    "www.vdu.lt":              ("vdu", build_candidates_generic, True),
    "www.tara.tcd.ie":         ("tara", build_candidates_generic, True),
    "helvia.uco.es":           ("helvia", build_candidates_generic, True),
    # Anubis: .pdf truc tiep -> [url] (browser giai PoW); landing -> generic (curl bi challenge -> phase2)
    "opus.bibliothek.uni-wuerzburg.de": ("opus", build_candidates_dovepress, True),
    # recaptcha bot-wall -> DSpace5 REST (curl)
    "vinar.vin.bg.ac.rs":      ("vinar", build_candidates_vinar_rest, False),
    # Anubis PoW -> /document (browser giai PoW, giong theses.hal.science)
    "tel.archives-ouvertes.fr": ("hal_tel", build_candidates_theses_hal, True),
    # NTRS (NASA): /citations/{id} -> citation_pdf_url /api/citations/{id}/downloads/{id}.pdf
    "ntrs.nasa.gov":           ("ntrs", build_candidates_generic, False),
    # Europe PMC: /articles/pmc{id} -> Cloudflare challenge -> skip phase1, browser in-page blob download
    "europepmc.org":            ("europepmc", build_candidates_europepmc, False),
    # NBN resolver: Anubis PoW -> phai browser giai de lay URL dich (worker: nbn_download_fetch)
    "nbn-resolving.org":        ("nbn", build_candidates_direct_pdf, True),
    # Deep Blue (UMich): Cloudflare chan ca landing + /bitstreams/ -> browser lay uuid,
    # tai qua backend host (worker: deepblue_download_fetch)
    "deepblue.lib.umich.edu":   ("deepblue", build_candidates_direct_pdf, True),
    # HAL: landing + PDF deu bi Anubis PoW -> worker: hal_download_fetch
    # (dung api.archives-ouvertes.fr de tim file that, browser giai Anubis roi tai)
    "hal.archives-ouvertes.fr": ("hal", build_candidates_direct_pdf, True),
    "hal.science":              ("hal_science", build_candidates_direct_pdf, True),
    "hal-amu.archives-ouvertes.fr": ("hal_amu", build_candidates_direct_pdf, True),
    "hal.inrae.fr":             ("hal_inrae", build_candidates_direct_pdf, True),
    "hal.univ-antilles.fr":     ("hal_univ_antilles", build_candidates_direct_pdf, True),
    "hal.utc.fr":               ("hal_utc", build_candidates_direct_pdf, True),
    # Cloudflare "Just a moment" + DSpace legacy -> worker: cf_clear_then_fetch
    "ricerca.uniba.it":         ("uniba", build_candidates_direct_pdf, True),
    # NDSU: interstitial bcheck (form checkbox) -> DSpace 7 bitstreams
    # worker: ndsu_download_fetch (phai giu cookie cua session da validate)
    "library.ndsu.edu":         ("ndsu", build_candidates_direct_pdf, True),
    # Brunel BURA: DSpace cu, landing -> citation_pdf_url /bitstream/2438/19037/1/*.pdf
    "bura.brunel.ac.uk":       ("bura", build_candidates_generic, False),
    # Leiden Scholarly Publications: /handle/1887/{id} -> citation_pdf_url
    # /access/item%3A{n}/view (tra thang PDF)
    "scholarlypublications.universiteitleiden.nl": ("leiden_sp", build_candidates_generic, False),
    # Concordia Spectrum (EPrints): resolve_url la PDF truc tiep -> [url].
    # Cert SSL thieu intermediate -> NO_VERIFY_HOSTS trong workers.py.
    "spectrum.library.concordia.ca": ("concordia", build_candidates_direct_pdf, False),
    # Pure (Elsevier) portal: /en/publications/{uuid} -> redirect slug -> citation_pdf_url /files/{id}/*.pdf
    "pure.qub.ac.uk":          ("pure_qub", build_candidates_pure_qub, False),
    "research.manchester.ac.uk": ("pure_manchester", build_candidates_pure_manchester, False),
    # DSpace legacy: landing -> citation_pdf_url / bitstream .pdf href
    "opus.lib.uts.edu.au":     ("uts_opus", build_candidates_generic, False),
    # CF 403 / SPA shell -> phase2 browser extract
    "www.research.unipd.it":   ("unipd", build_candidates_generic, True),
    # BePress
    "uknowledge.uky.edu":      ("uky", build_candidates_ojs_bepress, False),
    "scholars.wlu.ca":         ("wlu", build_candidates_ojs_bepress, False),
    "commons.erau.edu":        ("erau", build_candidates_ojs_bepress, False),
    "openprairie.sdstate.edu": ("sdstate", build_candidates_ojs_bepress, False),
    "scholar.smu.edu":         ("smu", build_candidates_ojs_bepress, False),
    "lawdigitalcommons.bc.edu": ("bc", build_candidates_ojs_bepress, False),
    "mavmatrix.uta.edu":        ("uta", build_candidates_ojs_bepress, False),
    "repository.rit.edu":       ("rit2", build_candidates_ojs_bepress, False),
    # Generic (OJS / Pure / DSpace jspui / landing page -> citation_pdf_url)
    "research.utwente.nl":      ("utwente", build_candidates_generic, False),
    "ierj.in":                  ("ierj", build_candidates_generic, False),
    "escholarship.mcgill.ca":   ("mcgill_hyrax", build_candidates_generic, False),
    "wiredspace.wits.ac.za":    ("wits", build_candidates_generic, False),
    "publications.lib.chalmers.se": ("chalmers", build_candidates_generic, False),
    "innovareacademics.in":     ("innovare", build_candidates_generic, False),
    "www.neliti.com":           ("neliti", build_candidates_generic, False),
    "updatepublishing.com":     ("updatepub", build_candidates_generic, False),
    "rima.ufrrj.br":            ("ufrrj", build_candidates_generic, False),
    "www.alleducationjournal.com": ("alledu", build_candidates_generic, False),
    "lsmu.lt":                  ("lsmu", build_candidates_generic, False),
    "www.kci.go.kr":            ("kci", build_candidates_generic, False),
    # /uc/item/{id} -> /content/qt{id}/qt{id}.pdf (direct PDF)
    "escholarship.org":        ("escholarship", build_candidates_escholarship, False),
    # CF 403 -> phase2 browser
    "cris.unibo.it":           ("unibo", build_candidates_generic, True),
    # DSpace 7 SPA shell -> phase2 browser extract (giong unesp)
    "dspace.library.uu.nl":    ("uu", build_candidates_dspace7_api, False),
    "minerva-access.unimelb.edu.au": ("unimelb", build_candidates_dspace7_api, False),
    "scholaris.ca":            ("mcgill", build_candidates_dspace7_api, False),
    "orbi.uliege.be":          ("uliege", build_candidates_generic, False),
    "scholar.sun.ac.za":       ("sun", build_candidates_dspace7_api, False),
    "yorkspace.library.yorku.ca": ("yorku", build_candidates_dspace7_api, False),
    # OJS / record page -> citation_pdf_url ( cung hoat dong voi URL relative sau fix )
    "ddd.uab.cat":             ("ddd", build_candidates_generic, False),
    "mmj.nmuofficial.com":     ("mmj", build_candidates_generic, False),
    "www.jstage.jst.go.jp":    ("jstage", build_candidates_generic, False),
    "ejlt.org":                ("ejlt", build_candidates_generic, False),
    # NVA API -> presigned S3 (curl)
    "nva.sikt.no":             ("nva", build_candidates_nva, False),
    # SSL cert thieu intermediate -> generic verify=False + NO_VERIFY_HOSTS (workers)
    "repositorio.unican.es":   ("unican", build_candidates_generic, False),
    # OSTI: geo-block IP VN -> proxy; /servlets/purl/{id} = PDF, /biblio/{id} = landing
    "osti.gov":                ("osti", build_candidates_osti, False),
    # UNIST: DSpace 6 + cookie js-challenge; handle cu bi re-index -> search title
    "scholarworks.unist.ac.kr": ("unist", build_candidates_unist, False),
    # DTU Orbit: /files/*.pdf curl 403 bot -> skip phase1, phase2 browser
    "orbit.dtu.dk":             ("orbit", build_candidates_generic, True),
    # urn.kb.se -> DiVA record (diva-portal.org geo-block) -> proxy fallback
    "urn.kb.se":               ("urn_kb", build_candidates_urn, False),
    "nbn-resolving.de":        ("nbn_resolving", build_candidates_urn, False),
    # ---- Batch OA verified in test/ (Stage A curl + CF browser) ----
    "ajas.info":                 ("ajas", build_candidates_cffi_meta_pdf, False),
    "www.animbiosci.org":        ("ajas", build_candidates_cffi_meta_pdf, False),
    "www.int-res.com":           ("int_res", build_candidates_cffi_meta_pdf, False),
    "int-res.com":               ("int_res", build_candidates_cffi_meta_pdf, False),
    "www.efsa.europa.eu":        ("efsa", build_candidates_direct_pdf, True),
    "efsa.europa.eu":            ("efsa", build_candidates_direct_pdf, True),
    "efsa.onlinelibrary.wiley.com": ("efsa", build_candidates_direct_pdf, True),
    "chemrxiv.org":              ("chemrxiv", build_candidates_direct_pdf, True),
    "www.chemrxiv.org":          ("chemrxiv", build_candidates_direct_pdf, True),
    "www.scielo.cl":             ("scielo_cl", build_candidates_direct_pdf, True),
    "scielo.cl":                 ("scielo_cl", build_candidates_direct_pdf, True),
    "smujo.id":                  ("smujo", build_candidates_direct_pdf, True),
    "www.smujo.id":              ("smujo", build_candidates_direct_pdf, True),
    "ejournals.epublishing.ekt.gr": ("ekt_gr", build_candidates_direct_pdf, True),
    "nvlvet.com.ua":             ("nvlvet", build_candidates_direct_pdf, True),
    "www.nvlvet.com.ua":         ("nvlvet", build_candidates_direct_pdf, True),
    # ---- Batch sheet_5: DSpace 7 repositories ----
    "aaltodoc.aalto.fi":       ("aalto", build_candidates_dspace7_api, False),
    "digital.library.adelaide.edu.au": ("adelaide", build_candidates_dspace7_api, False),
    "diposit.ub.edu":          ("ub", build_candidates_dspace7_api, False),
    "dsp.tecnalia.com":        ("tecnalia", build_candidates_dspace7_api, False),
    "flore.unifi.it":          ("unifi", build_candidates_dspace7_api, False),
    "hub.hku.hk":              ("hku", build_candidates_hku, True),
    "kanazawa-u.repo.nii.ac.jp": ("kanazawa", build_candidates_dspace7_api, False),
    "oaktrust.library.tamu.edu": ("tamu", build_candidates_dspace7_api, False),
    "openrepository.aut.ac.nz": ("aut", build_candidates_dspace7_api, False),
    "paduaresearch.cab.unipd.it": ("unipd", build_candidates_dspace7_api, False),
    "purl.lib.ua.edu":         ("ua_edu", build_candidates_dspace7_api, False),
    "repository.bilkent.edu.tr": ("bilkent", build_candidates_bilkent, False),
    "repository.mines.edu":    ("mines", build_candidates_dspace7_api, False),
    "repository.upenn.edu":    ("upenn", build_candidates_dspace7_pidfind, False),
    "research-repository.uwa.edu.au": ("uwa", build_candidates_dspace7_api, False),
    "rlib.uctm.edu":           ("uctm", build_candidates_dspace7_api, False),
    "scholarworks.rit.edu":    ("rit", build_candidates_dspace7_api, False),
    "scholarworks.uvm.edu":    ("uvm", build_candidates_dspace7_api, False),
    "shareok.org":             ("shareok", build_candidates_dspace7_api, False),
    "www.db-thueringen.de":    ("dbt", build_candidates_dspace7_api, False),
    "www.ideals.illinois.edu": ("illinois", build_candidates_dspace7_api, False),
    "www.lib.ncsu.edu":        ("ncsu", build_candidates_dspace7_api, False),
    "www.tdx.cat":             ("tdx", build_candidates_dspace7_api, False),
    # ---- Batch sheet_4: DSpace 7 repositories ----
    "researchrepository.ucd.ie": ("ucd", build_candidates_dspace7_pidfind, False),
    "atrium.lib.uoguelph.ca":  ("uoguelph", build_candidates_direct_pdf_proxy, False),
    "digital.csic.es":         ("csic", build_candidates_anubis_pdf, False),
    "repositorio.anid.cl":     ("anid", build_candidates_anid, False),
    "addi.ehu.eus":            ("ehu", build_candidates_generic, False),
    "scholarworks.montana.edu": ("montana", build_candidates_generic, False),
    "dspace.imech.ac.cn":      ("imech", build_candidates_generic, False),
    "repositorio.unicamp.br":  ("unicamp", build_candidates_generic, True),
    "dspace.library.uvic.ca":  ("uvic", build_candidates_generic, False),
    "dspace.lboro.ac.uk":      ("lboro", build_candidates_generic, False),
    "repositories.lib.utexas.edu": ("utexas", build_candidates_generic, False),
    "ubibliorum.ubi.pt":       ("ubi", build_candidates_generic, False),
    "repository.up.ac.za":     ("up_ac_za", build_candidates_direct_pdf, False),
    "estudogeral.uc.pt":       ("ucpt", build_candidates_generic, False),
    "dspace.lu.lv":            ("lu_lv", build_candidates_generic, False),
    "journalarticle.ukm.my":   ("ukm", build_candidates_generic, False),
    "chuo-u.repo.nii.ac.jp":   ("chuo_u", build_candidates_generic, False),
    "nagoya.repo.nii.ac.jp":   ("nagoya", build_candidates_direct_pdf, False),
    "hlyj.suo1.cn":            ("suo1_cn", build_candidates_suo1_cn, False),
    "suo1.cn":                 ("suo1_cn", build_candidates_suo1_cn, False),
    "rgu-repository.worktribe.com": ("worktribe", build_candidates_generic, True),
    "corescholar.libraries.wright.edu": ("corescholar", build_candidates_ojs_bepress, True),
    "www.locus.ufv.br":        ("locus_ufv", build_candidates_generic, False),
    "locus.ufv.br":            ("locus_ufv", build_candidates_generic, False),
    # ---- Batch sheet_4: OJS repositories ----
    "scienceflora.org":        ("scienceflora", build_candidates_ojs_generic, False),
    "digitalcommons.wpi.edu":  ("wpi", build_candidates_ojs_generic, False),
    # ---- Batch sheet_4: Direct PDF / other ----
    "umpir.ump.edu.my":        ("umpir", build_candidates_direct_pdf, False),
    # ---- Batch sheet_5: OJS repositories ----
    "revistas.unal.edu.co":    ("unal", build_candidates_ojs_generic, False),
    "revue.umc.edu.dz":        ("umc", build_candidates_ojs_generic, False),
    "digitalcommons.unl.edu":  ("unl", build_candidates_ojs_generic, False),
    "dc.uwm.edu":              ("uwm", build_candidates_ojs_generic, False),
    "espace.inrs.ca":          ("inrs", build_candidates_ojs_generic, False),
    "essuir.sumdu.edu.ua":     ("sumdu", build_candidates_ojs_generic, False),
    "ena.lp.edu.ua":           ("lp_edu", build_candidates_ojs_generic, False),
    "utpedia.utp.edu.my":      ("utp", build_candidates_ojs_generic, False),
    # ---- Batch sheet_5: Direct PDF URLs ----
    "eprints.internano.org":   ("internano", build_candidates_pdf_no_probe, False),
    "eprints.nottingham.ac.uk": ("nottingham", build_candidates_pdf_no_probe, False),
    "nrl.northumbria.ac.uk":   ("northumbria", build_candidates_pdf_no_probe, False),
    "www.chemicke-listy.cz":   ("chemicke", build_candidates_pdf_no_probe, False),
    # ---- Batch sheet_5: Other repositories ----
    "asep.lib.cas.cz":         ("cas", build_candidates_generic, False),
    "citeseerx.ist.psu.edu":   ("citeseerx", build_candidates_generic, False),
    "d-scholarship.pitt.edu":  ("pitt", build_candidates_generic, False),
    "dspace.vsb.cz":           ("vsb", build_candidates_generic, False),
    "en.cnki.com.cn":          ("cnki", build_candidates_generic, False),
    "infoscience.epfl.ch":     ("epfl", build_candidates_generic, True),
    "knowledgecommons.lakeheadu.ca": ("lakehead", build_candidates_dspace7_api, False),
    "opencommons.uconn.edu":   ("uconn", build_candidates_generic, False),
    "papers.ssrn.com":         ("ssrn", build_candidates_ssrn, True),
    "repositorio.imdeananociencia.org": ("imdea", build_candidates_generic, False),
    "repositorio.insa.pt":     ("insa", build_candidates_insa, False),
    "repositorio.ufmg.br":     ("ufmg", build_candidates_generic, False),
    "repositorio.ufsc.br":     ("ufsc", build_candidates_generic, False),
    "ria.ua.pt":               ("ua_pt", build_candidates_generic, False),
    "tud.qucosa.de":           ("qucosa", build_candidates_generic, False),
    "www.sciencedirect.com":   ("sciencedirect", build_candidates_generic, True),
    "sciencedirect.com":       ("sciencedirect", build_candidates_generic, True),
    "link.aps.org":            ("aps", build_candidates_aps, True),
    "journals.aps.org":        ("aps", build_candidates_aps, True),
    "jamanetwork.com":         ("jamanetwork", build_candidates_generic, True),
    "opg.optica.org":          ("optica", build_candidates_optica, True),
    # ---- Batch sheet_1 ----
    "periodicals.karazin.ua":  ("karazin", build_candidates_ojs_generic, False),
    "ruj.uj.edu.pl":           ("ruj_uj", build_candidates_generic, False),
    "yamagata.repo.nii.ac.jp": ("yamagata", build_candidates_generic, False),
    "research.aalto.fi":       ("aalto", build_candidates_generic, True),
    "tudelft.nl":              ("tudelft", build_candidates_generic, False),
    "repositorio.ipl.pt":      ("ipl_pt", build_candidates_generic, False),
    "bibliotecadigital.unipb.pt": ("unipb", build_candidates_generic, False),
    "abacus.universidadeuropea.com": ("universidadeuropea", build_candidates_generic, False),
    "academicworks.cuny.edu":  ("cuny", build_candidates_generic, False),
    "accedacris.ulpgc.es":     ("ulpgc", build_candidates_generic, False),
    "acikerisim.atlas.edu.tr": ("atlas", build_candidates_generic, False),
    "acikerisim.bartin.edu.tr": ("bartin", build_candidates_generic, False),
    "acikerisim.fsm.edu.tr":   ("fsm", build_candidates_generic, False),
    "acta.tums.ac.ir":         ("tums", build_candidates_generic, False),
    "tums.ac.ir":              ("tums", build_candidates_generic, False),

    "actanaturae.ru":          ("actanaturae", build_candidates_pdf_no_probe, False),
    "advetresearch.com":       ("advetresearch", build_candidates_generic, False),
    "aei.pitt.edu":            ("aei_pitt", build_candidates_pdf_no_probe, False),
    "ageconsearch.umn.edu":    ("ageconsearch", build_candidates_pdf_no_probe, False),
    "agriacad.eu":             ("agriacad", build_candidates_pdf_no_probe, False),
    "agritrop.cirad.fr":       ("agritrop", build_candidates_generic, False),
    "agrolifejournal.usamv.ro": ("agrolife", build_candidates_pdf_no_probe, False),
    "agronomy.emu.ee":         ("agronomy_emu", build_candidates_pdf_no_probe, False),
    "air.unimi.it":            ("unimi", build_candidates_generic, False),
    "air.unipr.it":            ("unipr", build_candidates_generic, False),
    "aisberg.unibg.it":        ("unibg", build_candidates_generic, False),
    "aisel.aisnet.org":        ("aisnet", build_candidates_generic, False),
    "ajecr.org":               ("ajecr", build_candidates_generic, False),
    "akademikarsiv.alparslan.edu.tr": ("alparslan", build_candidates_dspace7_api, False),
    "akita-pu.repo.nii.ac.jp": ("akita_pu", build_candidates_direct_pdf, False),
    "alejandria.poligran.edu.co": ("poligran", build_candidates_pdf_no_probe, False),
    "anale.steconomiceuoradea.ro": ("oradea", build_candidates_pdf_no_probe, False),
    "animalstudiesrepository.org": ("animalstudies", build_candidates_generic, False),
    "anjs.edu.iq":             ("anjs", build_candidates_pdf_no_probe, False),
    "annals.seap.usv.ro":      ("annals_usv", build_candidates_ojs2_frameset, False),
    "aos.ro":                  ("aos", build_candidates_pdf_no_probe, False),
    "api.lib.kyushu-u.ac.jp":  ("kyushu_u", build_candidates_pdf_no_probe, False),
    "applications.emro.who.int": ("emro_who", build_candidates_pdf_no_probe, False),
    "aquila.usm.edu":          ("usm", build_candidates_ojs_bepress, False),
    "archimer.ifremer.fr":     ("ifremer", build_candidates_generic, False),
    "archive-ouverte.unige.ch": ("unige", build_candidates_generic, False),
    "ariasmontano.uhu.es":     ("uhu", build_candidates_anubis_pdf, False),
    "arrow.dit.ie":            ("tudublin", build_candidates_ojs_bepress, False),
    "arrow.tudublin.ie":       ("tudublin", build_candidates_ojs_bepress, False),
    "avesis.comu.edu.tr":      ("avesis_comu", build_candidates_avesis, False),
    "avesis.yyu.edu.tr":       ("avesis_yyu", build_candidates_avesis, False),
    "az.repo.nii.ac.jp":       ("az_nii", build_candidates_direct_pdf, False),
    "azojete.com.ng":          ("azojete", build_candidates_ojs_generic, False),
    "balitourismjournal.org":  ("balitourismjournal", build_candidates_ojs_generic, False),
    "bccr.tums.ac.ir":         ("tums_bccr", build_candidates_tums, False),
    "benthamopen.com":         ("benthamopen", build_candidates_benthamopen, False),
    "benthamopenarchives.com": ("benthamopen", build_candidates_benthamopen, False),
    "biomaterials.org.in":     ("biomaterials_in", build_candidates_biomaterials_in, False),
    "www.biomaterials.org.in": ("biomaterials_in", build_candidates_biomaterials_in, False),
    "biomedcentral.com":       ("biomedcentral", build_candidates_biomedcentral, True),
    "biomedres.us":            ("biomedres", build_candidates_pdf_no_probe, False),
    "bioscientistjournal.com": ("bioscientistjournal", build_candidates_ojs_generic, False),
    "bjm.ui.ac.ir":            ("ui_ac_ir", build_candidates_https_upgrade, False),
    "bjvm.org.br":             ("bjvm", build_candidates_ojs_generic, False),
    "boa.unimib.it":           ("boa_unimib", build_candidates_generic, True),
    "bonndoc.ulb.uni-bonn.de": ("bonndoc", build_candidates_generic, False),
    "bpos.bg":                 ("bpos", build_candidates_bpos, False),
    "bradscholars.brad.ac.uk": ("bradscholars", build_candidates_generic, False),
    "brooklynworks.brooklaw.edu": ("brooklaw", build_candidates_ojs_bepress, False),
    "bvbr.bib-bvb.de":         ("bvbr", build_candidates_bvbr, False),
    "diva-portal.org":         ("diva_portal", build_candidates_urn, False),
    "kops.uni-konstanz.de":    ("konstanz", build_candidates_dspace7_api, False),
    "repo.nii.ac.jp":          ("repo_nii", build_candidates_direct_pdf, False),
    "ui.ac.ir":                ("ui_ac_ir", build_candidates_https_upgrade, False),
    "gsconlinepress.com":       ("gsconlinepress", build_candidates_pdf_no_probe, False),
    "handle.uba.uva.nl":        ("handle_uba", build_candidates_generic, True),
    # DSpace 7 SPA chan chrome131 TLS fp -> session impersonate='chrome'
    "cadmus.eui.eu":           ("cadmus", build_candidates_ds7_api_chrome, False),
    # WordPress article: citation_pdf_url -> /article/{id}.pdf
    "californiaagriculture.org": ("californiaag", build_candidates_generic, False),
    # CF "Just a moment" 403 curl -> skip phase1, phase2 browser extract
    "caod.oriprobe.com":       ("caod", build_candidates_generic, True),
    # OPAC direct PDF, TCP timeout tu VN -> can proxy (xem PROXY_DOMAINS)
    "catalog.lib.kyushu-u.ac.jp": ("kyushu_catalog", build_candidates_pdf_no_probe, False),
    # CONTENTdm: singleitem API -> downloadUri (proxy bo qua TCP timeout)
    "contentdm.oclc.org":     ("contentdm", build_candidates_contentdm, False),
    # Cedar/MABEL: Anubis v1.18 PoW + Wayback fallback (worker: cedar_download_fetch)
    "cedar.wwu.edu":          ("cedar", build_candidates_pdf_no_probe, True),
    # CEJSH: Anubis PoW (id/randomData) truc tiep tren PDF URL (worker: anubis_pdf_fetch)
    "cejsh.icm.edu.pl":       ("cejsh", build_candidates_pdf_no_probe, False),
    # Agro ICM: Anubis PoW landing -> citation_pdf_url (worker: csic_download_fetch)
    "agro.icm.edu.pl":        ("agro_icm", build_candidates_pdf_no_probe, False),
    # CellJournal: legacy upload path da go -> live then Wayback fallback
    "celljournal.org":        ("celljournal", build_candidates_pdf_no_probe, False),
    # cer.ihtm.bg.ac.rs: amihuman reCAPTCHA -> OAI-PMH lay bitstream PDF (worker: amihuman_dspace_download_fetch)
    "cer.ihtm.bg.ac.rs":      ("cer", build_candidates_cer_oai, True),
    # vet-erinar.vet.bg.ac.rs: DSpace 5 amihuman reCAPTCHA (worker: amihuman_dspace_download_fetch)
    "vet-erinar.vet.bg.ac.rs": ("veterinar_bg", build_candidates_cer_oai, True),
    "aspace.agrif.bg.ac.rs":   ("agrif_bg", build_candidates_cer_oai, True),
    "farfar.pharmacy.bg.ac.rs": ("farfar", build_candidates_cer_oai, True),
    "fiver.ifvcns.rs":         ("fiver", build_candidates_cer_oai, True),


    # CGSpace: DSpace 7 SPA (/items/{uuid}) -> REST API bitstream content;
    # metadata-only item -> cg.identifier.url (OJS external)
    "cgspace.cgiar.org":      ("cgspace", build_candidates_cgspace, False),
    # ChesterRep: DSpace Angular SPA, TCP timeout tu VN -> proxy (xem PROXY_DOMAINS)
    "chesterrep.openrepository.com": ("chesterrep", build_candidates_ds7_api_proxy, False),
    # CiNii: AWS WAF JS challenge -> browser clear -> doi/JaLC -> repo PDF (worker fetch)
    "ci.nii.ac.jp":            ("cinii", build_candidates_pdf_no_probe, False),
    "cir.nii.ac.jp":           ("cinii", build_candidates_pdf_no_probe, False),
    # CJDR (Magiran): browse.php -> citation_pdf_url
    "cjdr.ir":                 ("cjdr", build_candidates_generic, False),
    # JIFRO (Iranian Journal of Fisheries Sciences): browse.php -> citation_pdf_url
    "jifro.ir":                ("jifro", build_candidates_generic, False),
    "www.jifro.ir":            ("jifro", build_candidates_generic, False),
    # ISFJ (Iranian Scientific Fisheries Journal): browse.php -> citation_pdf_url
    "isfj.ir":                 ("isfj_ir", build_candidates_generic, False),
    "www.isfj.ir":             ("isfj_ir", build_candidates_generic, False),
    # cogprints: Anubis PoW (v1.26, id/randomData) tren truc tiep PDF -> worker fetch
    "cogprints.org":           ("cogprints", build_candidates_pdf_no_probe, False),
    # UNU Collections: AWS WAF -> worker fetch (OpenAlex fallback theo title)
    "collections.unu.edu":     ("unu", build_candidates_pdf_no_probe, False),
    # COMUM RCAAP: Anubis v1.27 PoW -> landing -> DSpace bitstream (worker fetch)
    "comum.rcaap.pt":          ("comum", build_candidates_pdf_no_probe, False),
    # UMN Conservancy: Azure WAF 403 curl -> browser clear -> bitstream (worker fetch)
    "conservancy.umn.edu":     ("umn", build_candidates_pdf_no_probe, False),
    # CORA (DSpace 7 Angular SPA): /server/api/pid/find -> ORIGINAL bitstream
    "cora.ucc.ie":             ("cora", build_candidates_dspace7_api, False),
    "repository.library.noaa.gov": ("noaa", build_candidates_generic, False),

    # ---------------------------------------------------------------- #
    # task_10 (STT 901-1000)
    # ---------------------------------------------------------------- #
    # DSpace 7 landing co citation_pdf_url / REST API
    "digital.cic.gba.gob.ar":  ("digital_cic", build_candidates_dspace7_api, False),
    "uwcscholar.uwc.ac.za":    ("uwc", build_candidates_dspace7_api, False),
    "elibrary.gbrmpa.gov.au":  ("gbrmpa", build_candidates_dspace7_api, False),
    "repositorio.unifesp.br":  ("unifesp", build_candidates_dspace7_api, False),
    "repositorio.upct.es":     ("upct", build_candidates_dspace7_api, False),
    "repositorium.sdum.uminho.pt": ("sdum", build_candidates_dspace7_api, False),
    "repository.universidadean.edu.co": ("unian", build_candidates_dspace7_api, False),
    "researchcommons.waikato.ac.nz": ("waikato", build_candidates_dspace7_api, False),
    "repozytorium.p.lodz.pl":  ("lodz", build_candidates_dspace7_api, False),
    "repository.royalholloway.ac.uk": ("rhul", build_candidates_dspace7_api, False),
    "repository.ubn.ru.nl":    ("ubn_ru", build_candidates_dspace7_api, False),
    "repository.lboro.ac.uk":  ("lboro", build_candidates_dspace7_api, True),
    "researchspace.auckland.ac.nz": ("auckland", build_candidates_generic, False),
    "repositum.tuwien.at":     ("tuwien", build_candidates_generic, False),
    "repub.eur.nl":            ("eur", build_candidates_generic, False),
    "research.ou.nl":          ("ounl", build_candidates_generic, False),
    "research.vu.nl":          ("vu", build_candidates_generic, False),
    "research.abo.fi":         ("abo", build_candidates_generic, False),
    "researchoutput.csu.edu.au": ("csu", build_candidates_generic, True),
    "researchportal.beds.ac.uk": ("beds", build_candidates_generic, False),
    "researchportal.tuni.fi":  ("tuni", build_candidates_generic, False),
    "repository.bukuloka.com": ("bukuloka", build_candidates_bukuloka, False),
    "repozitorij.upr.si":      ("upr", build_candidates_generic, False),
    "repository.uchastings.edu": ("uchastings", build_candidates_ojs_bepress, False),
    "repository.wellesley.edu": ("wellesley", build_candidates_generic, False),
    "repozitorij.gfos.hr":     ("gfos", build_candidates_generic, False),
    "repository.upb.edu.co":   ("upb", build_candidates_generic, False),
    "research.thea.ie":        ("thea", build_candidates_generic, False),
    "repository.dl.itc.u-tokyo.ac.jp": ("tokyo_itc", build_candidates_pdf_no_probe, False),
    "repository.hkbu.edu.hk":  ("hkbu", build_candidates_pdf_no_probe, False),
    "researchrepository.murdoch.edu.au": ("murdoch", build_candidates_generic, False),
    "researchonline.rvc.ac.uk": ("rvc", build_candidates_generic, False),
    # CF 403 curl -> phase2 browser
    "repositorio.unbosque.edu.co": ("unbosque", build_candidates_generic, True),
    "repository.uamerica.edu.co": ("uamerica", build_candidates_generic, True),
    # Anubis / challenge wall
    "repository.utad.pt":      ("utad", build_candidates_generic, True),
    "repository.ucc.edu.co":   ("ucc", build_candidates_generic, True),
    "research.vumc.nl":        ("vumc", build_candidates_generic, True),
    # host chet / ban (xac nhan o Buoc 4)
    "research.caluniv.ac.in":  ("caluniv", build_candidates_generic, True),
    "repozytorium.amu.edu.pl": ("amu", build_candidates_generic, True),
    "repozitorij.uni-lj.si":   ("unilj", build_candidates_generic, True),
    # TCP timeout tu VN -> proxy (PROXY_DOMAINS trong workers gan proxy_url truoc)
    "repositorio.ufsm.br":     ("ufsm", build_candidates_ds7_api_proxy, False),
    "repositorio.ulisboa.pt":  ("ulisboa", build_candidates_ds7_api_proxy, False),
    "repositorio.usp.br":      ("usp", build_candidates_ds7_api_proxy, False),
    "repositorio.ute.edu.ec":  ("ute_ec", build_candidates_ds7_api_proxy, False),
    "repositorio.utfpr.edu.br": ("utfpr", build_candidates_ds7_api_proxy, False),
    "repository.arizona.edu":  ("arizona", build_candidates_ds7_api_proxy, False),
    "repository.aus.edu":      ("aus", build_candidates_ds7_api_proxy, False),
    "repository.nwu.ac.za":    ("nwu", build_candidates_ds7_api_proxy, False),
    "research-repository.griffith.edu.au": ("griffith", build_candidates_ds7_api_proxy, False),
    "research-repository.st-andrews.ac.uk": ("standrews", build_candidates_ds7_api_proxy, False),
    "researcharchive.lincoln.ac.nz": ("lincoln", build_candidates_ds7_api_proxy, False),
    "researchrepository.ul.ie": ("ul_ie", build_candidates_ds7_api_proxy, False),
    "repository.udistrital.edu.co": ("udistrital", build_candidates_ds7_api_proxy, False),
    "repository.uniagraria.edu.co": ("uniagraria", build_candidates_ds7_api_proxy, False),
    "repository.upi.edu":      ("upi", build_candidates_ds7_api_proxy, False),
    "repository.wima.ac.id":   ("wima", build_candidates_ds7_api_proxy, False),

    # task_10 — direct PDF endpoints (generic curl da tai duoc, them router de chay dung nhanh)
    "repositorio.utad.pt":      ("utad", build_candidates_pdf_no_probe, True),
    "repozitorij.ung.si":       ("ung_si", build_candidates_pdf_no_probe, False),
    "repozytorium.biblos.pk.edu.pl": ("biblos", build_candidates_pdf_no_probe, False),
    "research-information.bris.ac.uk": ("bris_info", build_candidates_pdf_no_probe, True),
    "research-information.bristol.ac.uk": ("bristol_info", build_candidates_pdf_no_probe, False),
    "research.bfu.bg":          ("bfu", build_candidates_pdf_no_probe, False),
    "researchmgt.monash.edu":  ("monash_mgt", build_candidates_pdf_no_probe, False),
    "researchonline.gcu.ac.uk": ("gcu", build_candidates_pdf_no_probe, False),
    "researchonline.jcu.edu.au": ("jcu", build_candidates_pdf_no_probe, False),
    "researchonline.lse.ac.uk": ("lse", build_candidates_pdf_no_probe, False),
    "researchrepository.wvu.edu": ("wvu", build_candidates_ojs_bepress, False),

    # ---------------------------------------------------------------- #
    # task_12 (STT 1101-1200)
    # ---------------------------------------------------------------- #
    # Direct PDF endpoints
    "scidar.kg.ac.rs":        ("scidar", build_candidates_pdf_no_probe, False),
    "scielo.isciii.es":       ("scielo_isciii", build_candidates_pdf_no_probe, False),
    "scielo.sld.cu":          ("scielo_cu", build_candidates_pdf_no_probe, False),
    "scientiairanica.sharif.edu": ("sharif", build_candidates_pdf_no_probe, False),
    "scindeks-clanci.ceon.rs": ("scindeks_clanci", build_candidates_pdf_no_probe, False),
    "sedici.unlp.edu.ar":     ("sedici", build_candidates_pdf_no_probe, False),
    "sigma.yildiz.edu.tr":    ("yildiz", build_candidates_pdf_no_probe, False),
    "spaceatsea-project.eu":  ("spaceatsea", build_candidates_pdf_no_probe, False),
    "stec.univ-ovidius.ro":   ("stec", build_candidates_pdf_no_probe, False),
    "storage.googleapis.com": ("gcs_julr", build_candidates_pdf_no_probe, False),
    "strathprints.strath.ac.uk": ("strathprints", build_candidates_pdf_no_probe, False),
    "sure.sunderland.ac.uk":  ("sure", build_candidates_pdf_no_probe, False),
    "t2r2.star.titech.ac.jp": ("t2r2", build_candidates_pdf_no_probe, False),
    "teapot.lib.ocha.ac.jp":  ("teapot", build_candidates_pdf_no_probe, False),
    "tesi.cab.unipd.it":      ("tesi_cab", build_candidates_pdf_no_probe, False),
    "textile.webhost.uoradea.ro": ("textile_uoradea", build_candidates_pdf_no_probe, False),
    "thescipub.com":          ("thescipub", build_candidates_pdf_no_probe, False),
    "theses.gla.ac.uk":       ("gla", build_candidates_pdf_no_probe, False),
    "theses.lib.polyu.edu.hk": ("polyu", build_candidates_pdf_no_probe, False),
    "thesis.unipd.it":        ("unipd_thesis", build_candidates_pdf_no_probe, False),
    "trap.ncirl.ie":          ("ncirl", build_candidates_pdf_no_probe, False),
    "tspace.library.utoronto.ca": ("tspace", build_candidates_pdf_no_probe, False),
    "ualresearchonline.arts.ac.uk": ("ual_arts", build_candidates_pdf_no_probe, False),
    "ueaeprints.uea.ac.uk":   ("uea", build_candidates_pdf_no_probe, False),
    "uhra.herts.ac.uk":       ("herts", build_candidates_pdf_no_probe, False),
    "umkeprints.umk.edu.my":  ("umk", build_candidates_pdf_no_probe, False),
    "studentsrepo.um.edu.my": ("studentsrepo_um", build_candidates_pdf_no_probe, False),
    "spasb.ro":               ("spasb", build_candidates_ojs_generic, False),
    "tesidottorato.depositolegale.it": ("depositolegale", build_candidates_generic, True),

    "fimek.edu.rs":           ("fimek", build_candidates_pdf_no_probe, False),
    "www.fimek.edu.rs":       ("fimek", build_candidates_pdf_no_probe, False),
    "sumathipublications.com": ("sumathi", build_candidates_pdf_no_probe, False),
    "ssjournals.com":         ("ssjournals", build_candidates_pdf_no_probe, False),
    "sor.scitation.org":      ("sor", build_candidates_pdf_no_probe, False),
    # SciELO article page (sci_arttext) / generic landing pages
    "scielo.pt":              ("scielo_pt", build_candidates_generic, False),
    "serv-bib.fcfar.unesp.br": ("serv_bib", build_candidates_ojs_generic, False),
    "store.extension.iastate.edu": ("iastate_store", build_candidates_generic, False),
    "soar.wichita.edu":       ("soar_wichita", build_candidates_generic, False),
    # OJS journals
    "seap.usv.ro":            ("seap", build_candidates_ojs_generic, False),
    "seer.sct.embrapa.br":    ("embrapa_seer", build_candidates_ojs_generic, False),
    "seer.ufu.br":            ("ufu_seer", build_candidates_ojs_generic, False),
    "smctsm.org.mx":          ("smctsm", build_candidates_ojs_generic, False),
    "techjournals.stmjournals.in": ("techjournals", build_candidates_ojs_generic, False),
    "thescholedge.org":       ("scholedge", build_candidates_ojs_generic, False),
    "tojqi.net":              ("tojqi", build_candidates_ojs_generic, False),
    "transylvanianreviewjournal.org": ("trj", build_candidates_ojs_generic, False),
    "txjanr.agintexas.org":   ("txjanr", build_candidates_ojs_generic, False),
    "mail.spasb.ro":          ("spasb_mail", build_candidates_ojs_generic, False),
    "journal.pan.olsztyn.pl": ("pan_olsztyn", build_candidates_generic, False),
    # bepress
    "spark.parkland.edu":     ("parkland", build_candidates_ojs_bepress, False),
    "thekeep.eiu.edu":          ("thekeep_eiu", build_candidates_ojs_bepress, False),

    # ---------------------------------------------------------------- #
    # task_15 (STT 1401-1500)
    # ---------------------------------------------------------------- #
    # Direct PDF endpoints
    "www.jumdc.com":           ("jumdc", build_candidates_ojs_generic, False),
    "www.kme.zcu.cz":          ("kme_zcu", build_candidates_ojs_generic, False),
    "www.kup.at":              ("kup", build_candidates_pdf_no_probe, False),
    "www.latamjpharm.org":     ("latamjpharm", build_candidates_pdf_no_probe, False),
    "www.longdom.org":         ("longdom", build_candidates_pdf_no_probe, False),
    "www.mijst.mju.ac.th":     ("mijst", build_candidates_pdf_no_probe, False),
    "www.nepjol.info":         ("nepjol", build_candidates_ojs_generic, False),
    "www.phytojournal.com":    ("phytojournal", build_candidates_pdf_no_probe, False),
    "www.plantsjournal.com":   ("plantsjournal", build_candidates_pdf_no_probe, False),
    "www.pubs.ext.vt.edu":     ("ext_vt", build_candidates_pdf_no_probe, False),
    "www.rand.org":            ("rand", build_candidates_pdf_no_probe, False),
    "www.rericjournal.ait.ac.th": ("reric", build_candidates_ojs_generic, False),
    "www.revistargo.com.br":   ("revistargo", build_candidates_pdf_no_probe, False),
    "www.rilem.net":           ("rilem", build_candidates_pdf_no_probe, False),
    "www.rivistadirittoalimentare.it": ("rivista_diritt", build_candidates_pdf_no_probe, False),
    "www.rlmm.org":            ("rlmm", build_candidates_ojs_generic, False),
    "www.scielo.br":           ("scielo_br", build_candidates_generic, False),
    "scielo.br":               ("scielo_br", build_candidates_generic, False),
    "www.scielo.org.pe":       ("scielo_pe", build_candidates_pdf_no_probe, False),
    "www.setcor.org":          ("setcor", build_candidates_pdf_no_probe, False),
    "www.strategiimanageriale.ro": ("strategii", build_candidates_pdf_no_probe, False),
    "www.termedia.pl":         ("termedia", build_candidates_pdf_no_probe, False),
    "www.thno.org":            ("thno", build_candidates_pdf_no_probe, False),
    "www.uni-goettingen.de":   ("goettingen", build_candidates_pdf_no_probe, False),
    "www.koreascience.kr":     ("koreascience_kr", build_candidates_pdf_no_probe, False),
    "www.redalyc.org":         ("redalyc", build_candidates_pdf_no_probe, False),
    "www.scielo.org.za":       ("scielo_za", build_candidates_pdf_no_probe, False),
    "www.scielo.org.co":       ("scielo_co", build_candidates_generic, False),
    "www.theses.ulaval.ca":    ("ulaval_theses", build_candidates_pdf_no_probe, False),
    "kb.psu.ac.th":            ("kb_psu", build_candidates_dspace7_api, False),
    "www.rdoapp.psu.ac.th":    ("rdoapp", build_candidates_pdf_no_probe, False),
    "www.pnas.org":            ("pnas", build_candidates_pdf_no_probe, False),
    "www.pressesagro.be":      ("pressesagro", build_candidates_pdf_no_probe, False),
    "www.taa.org.uk":          ("taa", build_candidates_pdf_no_probe, False),
    "www.theseus.fi":          ("theseus", build_candidates_pdf_no_probe, False),
    "www.sjst.psu.ac.th":      ("sjst", build_candidates_pdf_no_probe, False),
    "www.ssmj.ru":             ("ssmj", build_candidates_pdf_no_probe, False),
    "www.sid.ir":              ("sid_ir", build_candidates_pdf_no_probe, False),
    "www.pubs.iscience.in":    ("iscience_in", build_candidates_ojs_generic, False),
    "www.udla.edu.co":         ("udla", build_candidates_ojs_generic, False),
    "www.tropicultura.org":    ("tropicultura", build_candidates_pdf_no_probe, False),
    "www.sv-jme.eu":           ("sv_jme", build_candidates_pdf_no_probe, False),
    # OJS journals
    "www.kmuj.kmu.edu.pk":     ("kmuj", build_candidates_ojs_generic, False),
    "www.pharmacyjournal.in":  ("pharmacyjournal", build_candidates_generic, False),
    "www.pharmatutorjournal.com": ("pharmatutorj", build_candidates_ojs_generic, False),
    "www.pharmjournal.ru":     ("pharmjournal", build_candidates_ojs_generic, False),
    "www.pjoes.com":           ("pjoes", build_candidates_generic, False),
    "www.pjpr.net":            ("pjpr", build_candidates_ojs_generic, False),
    "www.rasbran.com.br":      ("rasbran", build_candidates_ojs_generic, False),
    "www.revista.ccba.uady.mx": ("uady", build_candidates_ojs_generic, False),
    "www.rroij.com":           ("rroij", build_candidates_ojs_generic, False),
    "www.sajcn.co.za":         ("sajcn", build_candidates_ojs_generic, False),
    "www.sechenovmedj.com":    ("sechenov", build_candidates_ojs_generic, False),
    "www.seer.unirio.br":      ("unirio", build_candidates_ojs_generic, False),
    "www.ucs.br":              ("ucs", build_candidates_ojs_generic, False),
    "www.nast.org.np":         ("nast", build_candidates_ojs_generic, False),
    "www.tojqi.net":           ("tojqi15", build_candidates_ojs_generic, False),
    "www.tsijournals.com":     ("tsijournals", build_candidates_generic, False),
    "www.proquest.com":        ("proquest_docview", build_candidates_generic, True),
    # DSpace / generic landing
    "www.lenus.ie":            ("lenus", build_candidates_generic, False),
    "www.molvis.org":          ("molvis", build_candidates_generic, False),
    "www.research-collection.ethz.ch": ("ethz", build_candidates_dspace7_api, False),
    "www.research.ed.ac.uk":   ("research.ed.ac.uk", build_candidates_generic, False),
    "research.ed.ac.uk":       ("research.ed.ac.uk", build_candidates_generic, False),
    "www.um.edu.mt":           ("um_edu_mt", build_candidates_generic, False),
    "www.rcaap.pt":            ("rcaap", build_candidates_generic, False),
    "www.repositorio.ufc.br":  ("ufc", build_candidates_generic, False),
    "www.nusl.cz":             ("nusl", build_candidates_generic, False),
    "www.med.cmu.ac.th":       ("cmu_med", build_candidates_generic, False),
    "www.mazums.ac.ir":       ("mazums", build_candidates_generic, False),
    "www.openagrar.de":        ("openagrar", build_candidates_generic, True),
    "www.olfactionsociety.org": ("olfaction", build_candidates_generic, False),
    "www.pharmatutor.org":     ("pharmatutor", build_candidates_generic, False),
    "www.pubstemcell.com":     ("pubstemcell", build_candidates_generic, False),
    "www.rti.org":             ("rti", build_candidates_generic, False),
    "www.scopus.com":          ("scopus", build_candidates_generic, True),
    "www.sferapoliticii.ro":   ("sferapoliticii", build_candidates_generic, False),
    "www.researchgate.net":    ("researchgate", build_candidates_generic, True),
    "nature.com":              ("nature_com", build_candidates_nature, True),
    "www.nature.com":          ("nature_com", build_candidates_nature, True),
    "www.pvj.com.pk":          ("pvj", build_candidates_pdf_no_probe, False),
    "www.ncbi.nlm.nih.gov":    ("ncbi_www", build_candidates_generic, True),
    "www.oecd.org":            ("oecd", build_candidates_generic, False),

    # ---------------------------------------------------------------- #
    # task_04 (STT 301-400) - phan con lai
    # ---------------------------------------------------------------- #
    # Direct PDF
    "etd.lib.metu.edu.tr":    ("metu_etd", build_candidates_pdf_no_probe, False),
    "fedorabg.bg.ac.rs":      ("fedorabg", build_candidates_pdf_no_probe, False),
    "files.eric.ed.gov":      ("eric_files", build_candidates_pdf_no_probe, False),
    "findresearcher.sdu.dk":  ("sdu_fr", build_candidates_pdf_no_probe, False),
    "gala.gre.ac.uk":         ("gala_gre", build_candidates_pdf_no_probe, False),
    "globaljournals.org":     ("globaljournals", build_candidates_pdf_no_probe, False),
    # OJS / BePress
    "european-science.com":   ("euro_science", build_candidates_generic, False),
    "fisherpub.sjfc.edu":     ("fisherpub", build_candidates_ojs_bepress, False),
    "gjms.com.pk":            ("gjms_pk", build_candidates_ojs_generic, False),
    "goums.ac.ir":            ("goums", build_candidates_generic, False),
    # Repository / DSpace
    "gcris.iyte.edu.tr":      ("gcris", build_candidates_dspace7_api, False),

    "fukuyama-u.repo.nii.ac.jp": ("nii_fukuyama", build_candidates_dspace7_api, False),
    "fut.repo.nii.ac.jp":     ("nii_fut", build_candidates_dspace7_api, False),
    "fwu.repo.nii.ac.jp":     ("nii_fwu", build_candidates_dspace7_api, False),
    # Timeout truc tiep -> can proxy
    "fedorakg.kg.ac.rs":      ("fedorakg", build_candidates_pdf_no_probe, False),
    "fia-old.usv.ro":         ("fia_old", build_candidates_ojs_generic, False),
    "fens.usv.ro":            ("fens_usv", build_candidates_ojs, False),
    "fptt.ru":                ("fptt", build_candidates_pdf_no_probe, False),
    # Host dead / khong lay duoc

    "gq.pgi.gov.pl":          ("gq_pgi", build_candidates_generic, False),
    "galileo-mum.primo.exlibrisgroup.com": ("primo_mum", build_candidates_generic, True),
    "gateway.proquest.com":   ("gateway_proquest", build_candidates_generic, True),

    # ---------------------------------------------------------------- #
    # task_14 (STT 1301-1400)
    # ---------------------------------------------------------------- #
    # Direct PDF
    "www.europarl.europa.eu": ("europarl", build_candidates_pdf_no_probe, False),
    "www.entomoljournal.com": ("entomoljournal", build_candidates_pdf_no_probe, False),
    "www.fisheriesjournal.com": ("fisheriesjournal", build_candidates_pdf_no_probe, False),
    "www.florajournal.com":   ("florajournal", build_candidates_pdf_no_probe, False),
    "www.frontiersin.org":    ("frontiers", build_candidates_frontiers, False),
    "www.ftb.com.hr":         ("ftb_hr", build_candidates_pdf_no_probe, False),
    "www.hilarispublisher.com": ("hilaris", build_candidates_pdf_no_probe, False),
    "www.iaees.org":          ("iaees", build_candidates_pdf_no_probe, False),
    "www.icommercecentral.com": ("icommercecentral", build_candidates_pdf_no_probe, False),
    "www.ijbs.com":           ("ijbs", build_candidates_pdf_no_probe, False),
    "www.ijcce.ac.ir":        ("ijcce", build_candidates_pdf_no_probe, False),
    "www.ijcem.com":          ("ijcem", build_candidates_pdf_no_probe, False),
    "www.ijesd.org":          ("ijesd", build_candidates_pdf_no_probe, False),
    "www.ijppp.org":          ("ijppp", build_candidates_pdf_no_probe, False),
    "www.ijppsjournal.com":   ("ijpps", build_candidates_pdf_no_probe, False),
    "www.imedpub.com":        ("imedpub", build_candidates_pdf_no_probe, False),
    "www.issbs.si":           ("issbs", build_candidates_pdf_no_probe, False),
    "www.japtronline.com":    ("japtronline", build_candidates_pdf_no_probe, False),
    "www.jddt.in":            ("jddt", build_candidates_ojs_generic, False),
    "www.jddtonline.info":    ("jddtonline", build_candidates_ojs_generic, False),
    "www.jduhs.com":          ("jduhs", build_candidates_ojs_generic, False),
    "www.jetlaw.org":         ("jetlaw", build_candidates_generic, False),
    "www.jidonline.org":      ("jidonline", build_candidates_pdf_no_probe, False),
    "www.jkinagri.com":       ("jinagri", build_candidates_ojs_generic, False),
    "www.jkimsu.com":         ("jkimsu", build_candidates_pdf_no_probe, False),
    "www.jmbfs.org":          ("jmbfs", build_candidates_pdf_no_probe, False),
    "www.jmcc-online.com":    ("jmcc", build_candidates_pdf_no_probe, False),
    "www.jmedpharm.com":      ("jmedpharm", build_candidates_pdf_no_probe, False),
    "www.jnsbm.org":          ("jnsbm", build_candidates_generic, False),
    "www.jodrm.eu":           ("jodrm", build_candidates_pdf_no_probe, False),
    "www.journalofsports.com": ("journalofsports", build_candidates_pdf_no_probe, False),
    "www.jpmi.org.pk":        ("jpmi", build_candidates_pdf_no_probe, False),
    "www.jotmi.org":          ("jotmi", build_candidates_ojs_generic, False),
    "www.journalrmc.com":     ("journalrmc", build_candidates_ojs_generic, False),
    "www.journals.ke-i.org":  ("ke_i", build_candidates_ojs_generic, False),
    "www.iraqijms.net":      ("iraqijms", build_candidates_ojs_generic, False),
    "www.isrc.in":            ("isrc", build_candidates_ojs_generic, False),
    "www.ivt.coppe.ufrj.br":  ("ivt_coppe", build_candidates_ojs_generic, False),
    "www.ijfrcsce.org":       ("ijfrcsce", build_candidates_ojs_generic, False),
    "www.ijtsrd.com":         ("ijtsrd", build_candidates_generic, False),
    "www.ikppress.org":       ("ikppress", build_candidates_ojs_generic, False),
    "www.i-scholar.in":       ("ischolar", build_candidates_ojs_generic, False),
    "www.iapsmupuk.org":      ("iapsmupuk", build_candidates_ojs_generic, False),
    "www.ingi.api.org.br":    ("ingi", build_candidates_ojs_generic, False),
    "www.ijbpr.net":          ("ijbpr", build_candidates_ojs_generic, False),
    "www.jbpr.in":            ("jbpr", build_candidates_ojs_generic, False),
    "jbpr.in":                ("jbpr", build_candidates_ojs_generic, False),

    "www.gvaa.com.br":        ("gvaa", build_candidates_ojs_generic, False),
    "www.e-journal.uac.ac.id": ("uac_journal", build_candidates_ojs_generic, False),
    "www.ejbiotechnology.info": ("ejbiotech", build_candidates_ojs_generic, False),
    "www.ijichthyol.org":     ("ijichthyol", build_candidates_ojs_generic, False),
    "www.jinagri.com":        ("jinagri", build_candidates_ojs_generic, False),
    "www.ijcls.com":          ("ijcls", build_candidates_ojs_generic, False),
    "www.ijpba.in":           ("ijpba", build_candidates_ojs_generic, False),
    "www.ijpbs.net":          ("ijpbs", build_candidates_ojs_generic, False),
    "www.fia.usv.ro":         ("fia_usv", build_candidates_ojs_generic, False),
    "www.finechem-mirea.ru":  ("finechem", build_candidates_ojs_generic, False),
    "www.julkari.fi":         ("julkari", build_candidates_ojs_generic, False),
    "www.econstor.eu":        ("econstor", build_candidates_generic, False),
    "www.emjreviews.com":     ("emjreviews", build_candidates_generic, False),
    "www.immunology.ox.ac.uk": ("immunology_ox", build_candidates_generic, False),
    "www.ifpri.org":          ("ifpri", build_candidates_generic, True),
    "www.intechopen.com":     ("intechopen", build_candidates_pdf_no_probe, False),
    "www.iop.org":            ("iop_org", build_candidates_generic, True),
    "www.iopan.gda.pl":       ("iopan", build_candidates_generic, False),
    "www.journal.csj.jp":     ("journal_csj", build_candidates_csj, True),
    "journal.csj.jp":         ("journal_csj", build_candidates_csj, True),
    "www.escholar.manchester.ac.uk": ("escholar_man", build_candidates_generic, False),
    "www.exhibit.xavier.edu": ("exhibit_xavier", build_candidates_generic, False),
    "www.icmconference.org.uk": ("icmconf_uk", build_candidates_pdf_no_probe, False),
    "www.interesjournals.org": ("interesjournals", build_candidates_generic, False),
    "www.ipinnovative.com":   ("ipinnovative", build_candidates_pdf_no_probe, False),
    "www.earticle.net":       ("earticle", build_candidates_generic, True),
    "www.ecmjournal.org":     ("ecmjournal", build_candidates_pdf_no_probe, False),
    "www.ecronicon.com":      ("ecronicon", build_candidates_pdf_no_probe, False),
    "www.iamb.it":            ("iamb", build_candidates_pdf_no_probe, False),
    "www.ijps.ir":            ("ijps_ir", build_candidates_pdf_no_probe, False),
    "www.izs.it":             ("izs_it", build_candidates_pdf_no_probe, False),
    # Cert loi / WAF -> NO_VERIFY
    "www.ecmconferences.org": ("ecmconf", build_candidates_pdf_no_probe, False),
    "www.exeley.com":         ("exeley", build_candidates_pdf_no_probe, False),
    "www.iasj.net":           ("iasj", build_candidates_generic, False),
    "www.jard.edu.pl":        ("jard", build_candidates_pdf_no_probe, False),
    "www.efos.unios.hr":      ("efos", build_candidates_pdf_no_probe, False),
    "www.jbscience.org":      ("jbscience", build_candidates_generic, False),
    "www.journals.co.za":     ("journals_coza", build_candidates_generic, True),
    "www.elgaronline.com":    ("elgaronline", build_candidates_pdf_no_probe, False),
    "www.gbv.de":             ("gbv", build_candidates_pdf_no_probe, False),

    # ---------------------------------------------------------------- #
    # task_13 (STT 1201-1300)
    # ---------------------------------------------------------------- #
    # Direct PDF
    "www.aidic.it":          ("aidic", build_candidates_pdf_no_probe, False),
    "www.ajhtl.com":         ("ajhtl", build_candidates_pdf_no_probe, False),
    "www.biomat.krakow.pl":  ("biomat", build_candidates_pdf_no_probe, False),
    "www.biotaxa.org":       ("biotaxa", build_candidates_ojs_generic, False),
    "www.ccsenet.org":       ("ccsenet", build_candidates_ojs_generic, False),
    "www.cetjournal.it":     ("cetjournal", build_candidates_pdf_no_probe, False),
    "www.chalcogen.ro":      ("chalcogen", build_candidates_pdf_no_probe, False),
    "www.chemijournal.com":  ("chemijournal", build_candidates_pdf_no_probe, False),
    "www.chimia.ch":         ("chimia", build_candidates_ojs_generic, False),
    "www.chemistryjournal.in": ("chemistryjournal", build_candidates_pdf_no_probe, False),
    "www.aessweb.com":       ("aessweb", build_candidates_pdf_no_probe, False),
    # OJS / landing
    "www.africaneditors.org": ("africaneditors", build_candidates_generic, False),
    "www.aihbonline.com":    ("aihbonline", build_candidates_generic, False),
    "www.ajes.ro":           ("ajes", build_candidates_pdf_no_probe, False),
    "www.ajol.info":         ("ajol", build_candidates_ojs_generic, False),
    "www.ajprd.com":         ("ajprd", build_candidates_ojs_generic, False),
    "alice.cnptia.embrapa.br": ("alice_embrapa", build_candidates_embrapa, False),
    "www.alice.cnptia.embrapa.br": ("alice_embrapa", build_candidates_embrapa, False),
    "www.allsciencejournal.com": ("allscience", build_candidates_generic, False),
    "www.allsubjectjournal.com": ("allsubject", build_candidates_generic, False),
    "www.animalmedicalresearch.org": ("animalmedres", build_candidates_pdf_no_probe, False),
    "www.aqa.org.ar":        ("aqa_org_ar", build_candidates_ojs_generic, False),
    "www.archivepp.com":     ("archivepp", build_candidates_generic, False),
    "www.bdtd.uerj.br":      ("bdtd_uerj", build_candidates_generic, False),
    "www.bib.irb.hr":        ("bib_irb", build_candidates_generic, False),
    "www.bibliomed.org":     ("bibliomed", build_candidates_generic, False),
    "www.biodiversitylibrary.org": ("bhl", build_candidates_generic, True),
    "www.bioline.org.br":    ("bioline", build_candidates_generic, False),
    "www.biomaterials.org.in": ("biomaterials_ind", build_candidates_ojs_generic, False),
    "www.cabdirect.org":     ("cabdirect", build_candidates_generic, True),
    "cambridge.org":         ("cambridge", build_candidates_cambridge, False),
    "www.cambridge.org":     ("cambridge", build_candidates_cambridge, False),
    "www.cheric.org":        ("cheric", build_candidates_pdf_no_probe, False),
    "www.cmj.bxb.ro":        ("cmj_bxb", build_candidates_pdf_no_probe, False),
    "www.collectionscanada.ca": ("collectionscanada", build_candidates_pdf_no_probe, False),
    "www.cqvip.com":         ("cqvip", build_candidates_generic, True),
    "www.crimeandjustice.org.uk": ("crimeandjustice", build_candidates_generic, False),
    # Host dead
    "www.angelfire.com":     ("angelfire", build_candidates_pdf_no_probe, False),
    "www.ann.ugal.ro":       ("ann_ugal", build_candidates_pdf_no_probe, False),
    "www.asd-cr.com":        ("asd_cr", build_candidates_generic, False),
    "www.amrita.edu":        ("amrita", build_candidates_generic, False),
    "www.amazon.com":        ("amazon_dp", build_candidates_generic, True),

    # ---------------------------------------------------------------- #
    # task_02 (STT 101-200) - phan con lai
    # BePress Digital Commons
    # ---------------------------------------------------------------- #
    "digitalcommons.acu.edu": ("dc_acu", build_candidates_ojs_bepress, False),
    "digitalcommons.auctr.edu": ("dc_auctr", build_candidates_ojs_bepress, False),
    "digitalcommons.bryant.edu": ("dc_bryant", build_candidates_ojs_bepress, False),
    "digitalcommons.bucknell.edu": ("dc_bucknell", build_candidates_pdf_no_probe, False),
    "digitalcommons.butler.edu": ("dc_butler", build_candidates_ojs_bepress, False),
    "digitalcommons.calpoly.edu": ("dc_calpoly", build_candidates_ojs_bepress, False),
    "digitalcommons.cedarville.edu": ("dc_cedarville", build_candidates_ojs_bepress, False),
    "digitalcommons.chapman.edu": ("dc_chapman", build_candidates_ojs_bepress, False),
    "digitalcommons.csp.edu": ("dc_csp", build_candidates_ojs_bepress, False),
    "digitalcommons.du.edu": ("dc_du", build_candidates_ojs_bepress, False),
    "digitalcommons.fairfield.edu": ("dc_fairfield", build_candidates_ojs_bepress, False),
    "digitalcommons.fiu.edu": ("dc_fiu", build_candidates_ojs_bepress, False),
    "digitalcommons.law.scu.edu": ("dc_law_scu", build_candidates_ojs_bepress, False),
    "digitalcommons.law.seattleu.edu": ("dc_law_seattleu", build_candidates_ojs_bepress, False),
    "digitalcommons.law.umaryland.edu": ("dc_law_umaryland", build_candidates_ojs_bepress, False),
    "digitalcommons.law.villanova.edu": ("dc_law_villanova", build_candidates_ojs_bepress, False),
    "digitalcommons.law.yale.edu": ("dc_law_yale", build_candidates_ojs_bepress, False),
    "digitalcommons.lib.uconn.edu": ("dc_lib_uconn", build_candidates_ojs_bepress, False),
    "digitalcommons.library.umaine.edu": ("dc_lib_umaine", build_candidates_dspace7_api, False),
    "digitalcommons.linfield.edu": ("dc_linfield", build_candidates_pdf_no_probe, False),
    "digitalcommons.mainelaw.maine.edu": ("dc_mainelaw_maine", build_candidates_ojs_bepress, False),
    "digitalcommons.mtech.edu": ("dc_mtech", build_candidates_pdf_no_probe, False),
    "digitalcommons.mtu.edu": ("dc_mtu", build_candidates_ojs_bepress, False),
    "digitalcommons.murraystate.edu": ("dc_murraystate", build_candidates_ojs_bepress, False),
    "digitalcommons.pace.edu": ("dc_pace", build_candidates_ojs_bepress, False),
    "digitalcommons.trinity.edu": ("dc_trinity", build_candidates_ojs_bepress, False),
    "digitalcommons.unf.edu": ("dc_unf", build_candidates_pdf_no_probe, False),
    "digitalcommons.unmc.edu": ("dc_unmc", build_candidates_ojs_bepress, False),
    "digitalcommons.uri.edu": ("dc_uri", build_candidates_ojs_bepress, False),
    "digitalcollections.sit.edu": ("dc_sit", build_candidates_pdf_no_probe, False),
    # Repository / khac
    "difusion.ulb.ac.be":   ("ulb_difusion", build_candidates_generic, False),
    "digi.lib.ttu.ee":      ("digi_ttu", build_candidates_generic, False),
    "digibug.ugr.es":       ("digibug_ugr", build_candidates_generic, False),
    "digilib.isi.ac.id":    ("digilib_isi", build_candidates_pdf_no_probe, False),
    "digilib.uinsby.ac.id": ("digilib_uinsby", build_candidates_pdf_no_probe, False),
    "digilib.unimed.ac.id": ("digilib_unimed", build_candidates_pdf_no_probe, False),
    "digital.wpi.edu":      ("wpi_digital", build_candidates_pdf_no_probe, False),
    "digitalcollection.zhaw.ch": ("zhaw_dc", build_candidates_generic, False),

    # ---------------------------------------------------------------- #
    # Audit: 50 domain FAIL duoc ghi nhung thieu trong domain_failed.md
    # ---------------------------------------------------------------- #
    # DSpace / repository
    "dspace.stir.ac.uk":     ("dspace_stir", build_candidates_dspace7_api, False),
    "dspace.nbuv.gov.ua":    ("dspace_nbuv", build_candidates_generic, False),
    "dspace.trakya.edu.tr":  ("dspace_trakya", build_candidates_generic, False),
    "dspace.vut.cz":         ("dspace_vut", build_candidates_dspace7_api, False),
    "bdigital.ufp.pt":       ("bdigital_ufp", build_candidates_generic, False),
    "kuscholarworks.ku.edu": ("ku_scholarworks", build_candidates_dspace7_api, False),
    "kumel.medlib.dsmc.or.kr": ("kumel", build_candidates_generic, False),
    "lib.dr.iastate.edu":    ("iastate_lib", build_candidates_generic, False),
    "lirias.kuleuven.be":    ("lirias_kuleuven", build_candidates_lirias_kuleuven, False),
    "lume.ufrgs.br":         ("lume_ufrgs", build_candidates_generic, False),
    "machinery.mas.bg.ac.rs": ("machinery_mas", build_candidates_generic, False),
    "nardus.mpn.gov.rs":     ("nardus_mpn", build_candidates_generic, False),
    "nectar.northampton.ac.uk": ("nectar_northampton", build_candidates_generic, False),
    "nopr.niscair.res.in":   ("nopr_niscair", build_candidates_pdf_no_probe, False),
    "t-stor.teagasc.ie":     ("tstor_teagasc", build_candidates_generic, False),
    "library.oapen.org":     ("oapen", build_candidates_pdf_no_probe, False),
    "library.wur.nl":        ("wur_lib", build_candidates_generic, False),
    "kutarr.kochi-tech.ac.jp": ("kutarr", build_candidates_generic, False),
    "krishi.icar.gov.in":    ("krishi_icar", build_candidates_generic, False),
    "minds.wisc.edu":        ("minds_wisc", build_candidates_dspace7_api, False),
    "repositorio.utfpr.edu.br:8080": ("utfpr_8080", build_candidates_generic, False),
    "duepublico.uni-duisburg-essen.de": ("duepublico", build_candidates_pdf_no_probe, False),
    # Portal / landing
    "biblat.unam.mx":        ("biblat", build_candidates_generic, False),
    "biovibes.ca":           ("biovibes", build_candidates_pdf_no_probe, False),
    "nsuworks.nova.edu":     ("nsuworks", build_candidates_generic, False),
    "researchportal.bath.ac.uk": ("bath_portal", build_candidates_generic, False),
    "nanobiomat.eu":         ("nanobiomat", build_candidates_generic, False),
    "suw.biblos.pk.edu.pl":  ("biblos_pk", build_candidates_generic, False),
    "manipal.pure.elsevier.com": ("pure_manipal", build_candidates_generic, True),
    "miami.pure.elsevier.com": ("pure_miami", build_candidates_generic, True),
    "mix.mercubuana.ac.id":  ("mix_mercubuana", build_candidates_pdf_no_probe, False),
    "media.neliti.com":      ("neliti_media", build_candidates_pdf_no_probe, False),
    "docsdrive.com":         ("docsdrive", build_candidates_pdf_no_probe, False),
    "downloads.hindawi.com": ("hindawi_dl", build_candidates_pdf_no_probe, False),
    "mjps.nanotech.md":      ("mjps_nanotech", build_candidates_pdf_no_probe, False),
    "natureus.org.ua":       ("natureus", build_candidates_pdf_no_probe, False),
    "mts.asu.lt":            ("mts_asu", build_candidates_ojs_generic, False),
    "mjz.co.zm":             ("mjz", build_candidates_ojs_generic, False),
    "niss-panorama.com":     ("niss_panorama", build_candidates_ojs_generic, False),
    "newprairiepress.org":   ("newprairiepress", build_candidates_pdf_no_probe, False),
    "nottingham-repository.worktribe.com": ("worktribe", build_candidates_generic, False),
    "nrc-publications.canada.ca": ("nrc_canada", build_candidates_generic, False),
    "library.hku.hk:4550":   ("hku_lib", build_candidates_generic, False),
    "lattes.cnpq.br":        ("lattes_cnpq", build_candidates_generic, True),
    "lim.bntu.by":           ("lim_bntu", build_candidates_ojs_generic, False),
    # DSpace 7
    "t-stor.teagasc.ie":      ("teagasc", build_candidates_dspace7_api, False),
    "udspace.udel.edu":       ("udel", build_candidates_dspace7_api, False),
    "spiral.imperial.ac.uk":  ("imperial", build_candidates_dspace7_api, False),
    "studentarbeten.chalmers.se": ("chalmers", build_candidates_dspace7_api, False),
    "tede.unioeste.br":       ("tede_unioeste", build_candidates_dspace7_api, False),
    # DSpace / generic landing
    "spire.sciencespo.fr":    ("sciencespo", build_candidates_generic, False),
    "sro.sussex.ac.uk":       ("sussex_sro", build_candidates_generic, False),
    "sciforum.net":           ("sciforum", build_candidates_generic, False),
    "scindeks.ceon.rs":       ("scindeks", build_candidates_generic, False),
    "scopeindex.org":         ("scopeindex", build_candidates_generic, False),
    "stud.epsilon.slu.se":    ("stud_epsilon", build_candidates_generic, False),
    "summit.sfu.ca":          ("summit_sfu", build_candidates_generic, False),
    "suw.biblos.pk.edu.pl":   ("suw_biblos", build_candidates_generic, False),
    "tampub.uta.fi":          ("tampub", build_candidates_generic, False),
    "technorep.tmf.bg.ac.rs": ("technorep", build_candidates_cer_oai, True),
    "texashistory.unt.edu":   ("texashistory", build_candidates_generic, False),
    "tez.yok.gov.tr":         ("tez_yok", build_candidates_generic, False),
    "trepo.tuni.fi":          ("trepo_tuni", build_candidates_generic, False),
    "uilis.unsyiah.ac.id":    ("unsyiah", build_candidates_generic, False),
    "uir.unisa.ac.za":        ("unisa", build_candidates_generic, False),
    "ul.qucosa.de":           ("ul_qucosa", build_candidates_generic, False),
    "sjh.umsha.ac.ir":        ("sjh_umsha", build_candidates_generic, False),
    "sjnmp.muk.ac.ir":        ("sjnmp", build_candidates_generic, False),
    "uijs.ui.ac.ir":          ("uijs_ui", build_candidates_generic, False),
    "umj.umsu.ac.ir":         ("umj_umsu", build_candidates_generic, False),
    # bot-wall / WAF -> phase 2 browser
    "ses.library.usyd.edu.au": ("ses_usyd", build_candidates_generic, True),
    "skemman.is":             ("skemman", build_candidates_generic, True),
    "tede2.pucrs.br":         ("tede2", build_candidates_generic, True),
    # Direct PDF / DSpace / OJS / Repositories
    "d1wqtxts1xzle7.cloudfront.net": ("cloudfront_academia", build_candidates_pdf_no_probe, False),
    "repository.seafdec.org.ph":     ("seafdec", build_candidates_seafdec, False),
    "asjp.cerist.dz":                ("asjp", build_candidates_generic, False),
    "aquadocs.org":                  ("aquadocs", build_candidates_dspace7_api, False),
    "hrcak.srce.hr":                 ("hrcak", build_candidates_hrcak, False),
    "proquest.com":                  ("proquest", build_candidates_proquest, False),
    "www.proquest.com":              ("proquest", build_candidates_proquest, False),
    "storre.stir.ac.uk":             ("storre_stir", build_candidates_generic, False),
    "www.storre.stir.ac.uk":         ("storre_stir", build_candidates_generic, False),
    "ojs.unemi.edu.ec":              ("unemi", build_candidates_ojs, False),


    # ---------------------------------------------------------------- #
    # task_08 (STT 701-800)
    # ---------------------------------------------------------------- #
    # OJS abstract/download pages
    "nucleus.cubaenergia.cu": ("nucleus", build_candidates_ojs_generic, False),
    "ojs.ehu.eus":           ("ojs_ehu", build_candidates_ojs_generic, False),
    "ojs.imeti.org":         ("ojs_imeti", build_candidates_ojs_generic, False),
    "ojs.library.okstate.edu": ("ojs_okstate", build_candidates_ojs_generic, False),
    "ojs.openagrar.de":      ("openagrar", build_candidates_ojs_generic, False),
    "ojs.unud.ac.id":        ("ojs_unud", build_candidates_ojs_generic, False),
    "ojs.abo.fi":            ("ojs_abo", build_candidates_ojs_generic, False),
    "pjbt.org":              ("pjbt", build_candidates_ojs_generic, False),
    "pjmr.org.pk":           ("pjmr", build_candidates_ojs_generic, False),
    "penerbit.uthm.edu.my":  ("uthm_pen", build_candidates_ojs_generic, False),
    "pharmacyeducation.fip.org": ("fip_pharmed", build_candidates_ojs_generic, False),
    "ntu.edu.pk":            ("ntu_pk", build_candidates_ojs_generic, False),
    "onlinejournal.org.uk":  ("onlinejournal", build_candidates_ojs_generic, False),
    "openjournals.library.usyd.edu.au": ("usyd_ojs", build_candidates_ojs_generic, False),
    "pharmascope.org":       ("pharmascope", build_candidates_ojs_generic, False),
    # Direct PDF endpoints
    "oar.icrisat.org":       ("icrisat", build_candidates_pdf_no_probe, False),
    "oatao.univ-toulouse.fr": ("oatao", build_candidates_pdf_no_probe, False),
    "ojs.novus.no":          ("novus", build_candidates_pdf_no_probe, False),
    "open.metu.edu.tr":      ("metu", build_candidates_pdf_no_probe, False),
    "open.mitchellhamline.edu": ("mitchell", build_candidates_pdf_no_probe, False),
    "openaccess.city.ac.uk": ("city_oa", build_candidates_pdf_no_probe, False),
    "openresearch-repository.anu.edu.au": ("anu", build_candidates_pdf_no_probe, False),
    "openresearchlibrary.org": ("orl", build_candidates_pdf_no_probe, False),
    "openscholarship.wustl.edu": ("wustl", build_candidates_pdf_no_probe, False),
    "orbi.umons.ac.be":      ("umons", build_candidates_pdf_no_probe, False),
    "orgprints.org":         ("orgprints", build_candidates_pdf_no_probe, False),
    "oro.open.ac.uk":        ("oro", build_candidates_pdf_no_probe, False),
    "ourarchive.otago.ac.nz": ("otago", build_candidates_pdf_no_probe, False),
    "ousar.lib.okayama-u.ac.jp": ("ousar", build_candidates_pdf_no_probe, False),
    "pbp.medilam.ac.ir":     ("medilam", build_candidates_pdf_no_probe, False),
    "periodicos.ufes.br":    ("ufes", build_candidates_pdf_no_probe, False),
    "polen.itu.edu.tr":      ("polen", build_candidates_pdf_no_probe, False),
    "protmed.uoradea.ro":    ("uoradea", build_candidates_pdf_no_probe, False),
    "pefprints.pef.uni-lj.si": ("pefprints", build_candidates_pdf_no_probe, False),
    "petrieflom.law.harvard.edu": ("petrieflom", build_candidates_pdf_no_probe, False),
    "philjournalsci.dost.gov.ph": ("pjs_dost", build_candidates_pdf_no_probe, False),
    "opac.ll.chiba-u.jp":    ("chiba_opac", build_candidates_pdf_no_probe, False),
    "profdoc.um.ac.ir":      ("profdoc", build_candidates_pdf_no_probe, False),
    # DSpace 7 REST API
    "repositorio.ufes.br":   ("ufes_repo", build_candidates_dspace7_api, False),
    "openscholar.dut.ac.za": ("dut", build_candidates_dspace7_api, False),
    "opinvisindi.is":        ("invisindi", build_candidates_dspace7_api, False),
    "pantheon.ufrj.br":      ("ufrj", build_candidates_dspace7_api, False),
    "orbi.ulg.ac.be":        ("uliege", build_candidates_generic, False),
    "openknowledge.worldbank.org": ("worldbank", build_candidates_dspace7_api, False),
    "opendocs.ids.ac.uk":    ("ids_opendocs", build_candidates_dspace7_api, False),
    "openpub.fmach.it":      ("fmach", build_candidates_generic, True),
    # DSpace legacy / generic landing pages
    "open.bu.edu":           ("bu_open", build_candidates_generic, False),
    "open.uct.ac.za":        ("uct", build_candidates_generic, False),
    "digitalknowledge.cput.ac.za": ("cput", build_candidates_generic, False),
    "cput.ac.za":            ("cput", build_candidates_generic, False),
    "openresearch.okstate.edu": ("okstate", build_candidates_generic, False),

    "oar.marine.ie":         ("marine_oar", build_candidates_generic, False),
    "orbilu.uni.lu":         ("orbilu", build_candidates_generic, False),
    "ortus.rtu.lv":          ("ortus", build_candidates_generic, False),
    "payavard.tums.ac.ir":   ("payavard", build_candidates_generic, False),
    "ntnuopen.ntnu.no":      ("ntnuopen", build_candidates_generic, False),
    # BePress (CF Turnstile -> skip phase1 to browser)
    "opensiuc.lib.siu.edu":  ("siu", build_candidates_ojs_bepress, True),
    "opus.govst.edu":        ("govst", build_candidates_ojs_bepress, False),
    "orb.binghamton.edu":    ("binghamton", build_candidates_ojs_bepress, False),
    "pdxscholar.library.pdx.edu": ("pdx", build_candidates_ojs_bepress, False),
    "preserve.lehigh.edu":   ("lehigh", build_candidates_ojs_bepress, False),
    # CF 403 curl -> skip phase1, phase2 browser extract
    "ora.ox.ac.uk":          ("ora_ox", build_candidates_generic, True),
    "paperity.org":          ("paperity", build_candidates_generic, True),
    # Redirect -> nbn-resolving.org (Anubis PoW): worker nbn_download_fetch
    "opus.uni-hohenheim.de": ("hohenheim", build_candidates_direct_pdf, True),
    # Missing entries for task_08
    # http:// khong ket noi duoc (curl err 6 host khong resolve) -> ep HTTPS roi DSpace 7 API
    "nur.nu.edu.kz":         ("nur_kz", build_candidates_https_upgrade, False),
    "ojs.unesp.br":          ("unesp", build_candidates_pdf_no_probe, False),
    "opus.bath.ac.uk":       ("bath_pure", build_candidates_generic, False),
    "opus.bsz-bw.de":        ("bsz_bw", build_candidates_pdf_no_probe, False),
    "opus4.kobv.de":         ("kobv", build_candidates_generic, False),
    "orca.cf.ac.uk":         ("orca_cf", build_candidates_generic, False),
    "pascal-francis.inist.fr": ("pascal", build_candidates_generic, False),
    "profiles.uonbi.ac.ke":  ("uonbi", build_candidates_generic, False),
    "orca.cardiff.ac.uk":    ("orca", build_candidates_pdf_no_probe, False),
    "orcid.org":             ("orcid", build_candidates_generic, False),
    "pqdtopen.proquest.com": ("pqdt", build_candidates_generic, False),
    # Task 07 verified domains
    "kyivtoulouse.univ.kiev.ua": ("kyivtoulouse", build_candidates_ojs, False),
    "lawcommons.lclark.edu": ("lclark", build_candidates_ojs_bepress, False),
    "lawecommons.luc.edu": ("luc", build_candidates_ojs_bepress, False),
    "lawrepository.ualr.edu": ("ualr", build_candidates_ojs_bepress, False),
    "libir.josai.ac.jp": ("josai", build_candidates_direct_pdf, False),
    "lifescienceglobal.com": ("lifescienceglobal", build_candidates_ojs_generic, True),
    "lutpub.lut.fi": ("lutpub", build_candidates_generic, False),
    "managementjournal.usamv.ro": ("usamv", build_candidates_direct_pdf, False),
    "mds.marshall.edu": ("marshall", build_candidates_ojs_bepress, False),
    "meetingorganizer.copernicus.org": ("copernicus_meeting", build_candidates_copernicus_meeting, False),
    "mehdijournal.com": ("mehdijournal", build_candidates_ojs, False),
    "mfi.stifar.ac.id": ("stifar", build_candidates_direct_pdf, False),
    "mpra.ub.uni-muenchen.de": ("mpra", build_candidates_direct_pdf, False),
    "mro.massey.ac.nz": ("massey", build_candidates_generic, False),
    "mrsej.kpfu.ru": ("mrsej", build_candidates_direct_pdf, False),
    "mss.academiaromana-is.ro": ("academiaromana", build_candidates_direct_pdf, False),
    "myukk-org.ssl-xserver.jp": ("myukk", build_candidates_direct_pdf, False),
    "nanobuild.ru": ("nanobuild", build_candidates_direct_pdf, False),
    "nemertes.library.upatras.gr": ("nemertes", build_candidates_dspace7_pidfind, False),
    "neptjournal.com": ("neptjournal", build_candidates_direct_pdf, False),
    "nfsr.sbmu.ac.ir": ("nfsr", build_candidates_direct_pdf, False),
    "nieindia.org": ("nieindia", build_candidates_ojs, False),
    "njmr.in": ("njmr", build_candidates_ojs, False),
    "nmj.mums.ac.ir": ("nmj", build_candidates_direct_pdf, False),
    "noesis.uis.edu.co": ("noesis", build_candidates_generic, False),
    "nora.nerc.ac.uk": ("nora", build_candidates_generic, False),
    "norma.ncirl.ie": ("norma", build_candidates_generic, False),
    "nrs.harvard.edu": ("harvard_nrs", build_candidates_harvard_nrs, False),
    "iris.unil.ch":          ("iris_unil", build_candidates_pdf_no_probe, False),
    "ir.mksu.ac.ke":       ("ir_mksu", build_candidates_pdf_no_probe, False),
    "isdsnet.com":         ("isdsnet", build_candidates_pdf_no_probe, False),
    "ismj.bpums.ac.ir":    ("ismj_bpums", build_candidates_ojs, False),
    "itit58.ru":           ("itit58", build_candidates_ojs, False),
    "isrc.in":             ("isrc", build_candidates_ojs_generic, False),
    "jabs.fums.ac.ir":     ("jabs_fums", build_candidates_pdf_no_probe, False),
    "jae.hormozgan.ac.ir": ("jae_hormozgan", build_candidates_pdf_no_probe, False),
    # task_09
    "publications.aston.ac.uk": ("aston", build_candidates_pdf_no_probe, False),
    "publications.polymtl.ca": ("polymtl", build_candidates_pdf_no_probe, False),
    "publications.tno.nl":     ("tno", build_candidates_pdf_no_probe, False),
    # task_09 batch 2
    "publikace.k.utb.cz": ("publikace_utb", build_candidates_pdf_no_probe, False),
    "publikacio.uni-eszterhazy.hu": ("publikacio_eszterhazy", build_candidates_pdf_no_probe, False),
    "publisher.uthm.edu.my": ("publisher_uthm", build_candidates_pdf_no_probe, False),
    # task_09 batch 3 — pure.* direct PDFs
    "pure.hud.ac.uk":         ("pure_hud", build_candidates_pdf_no_probe, False),
    "pure.iiasa.ac.at":       ("pure_iiasa", build_candidates_pdf_no_probe, False),
    "pure.kb.dk":             ("pure_kb", build_candidates_pdf_no_probe, False),
    "pure.manchester.ac.uk":  ("pure_manchester", build_candidates_pdf_no_probe, False),
    "pure.rug.nl":            ("pure_rug", build_candidates_pdf_no_probe, False),
    "pure.tue.nl":            ("pure_tue", build_candidates_pdf_no_probe, False),
    "pure.ulster.ac.uk":      ("pure_ulster", build_candidates_pdf_no_probe, False),
    "pure.uva.nl":            ("pure_uva", build_candidates_pdf_no_probe, False),
    "pureadmin.qub.ac.uk":    ("pureadmin_qub", build_candidates_pdf_no_probe, False),
    # task_09 batch 4 — direct PDFs found in 842-900 range
    "pvj.com.pk":             ("pvj", build_candidates_pdf_no_probe, False),
    "d-nb.info":              ("d_nb_info", build_candidates_pdf_no_probe, False),
    "cyberleninka.ru":        ("cyberleninka", build_candidates_pdf_no_probe, False),
    "curis.ku.dk":            ("curis_ku", build_candidates_pdf_no_probe, False),
    "cronfa.swan.ac.uk":      ("cronfa", build_candidates_pdf_no_probe, False),
    "cris.brighton.ac.uk":    ("brighton", build_candidates_pdf_no_probe, False),
    "crimsonpublishers.com":  ("crimsonpublishers", build_candidates_pdf_no_probe, False),
    "drugsandalcohol.ie":     ("drugsandalcohol", build_candidates_pdf_no_probe, False),
    "rau.repository.guildhe.ac.uk": ("guildhe_rau", build_candidates_pdf_no_probe, False),
    "real.mtak.hu":           ("mtak_real", build_candidates_pdf_no_probe, False),
    "rei.iteso.mx":          ("iteso", build_candidates_pdf_no_probe, False),
    "repo.isi-dps.ac.id":    ("isi_dps", build_candidates_pdf_no_probe, False),
    "repositori.irta.cat":    ("irta", build_candidates_pdf_no_probe, False),
    "repositorio.uel.br":     ("uel", build_candidates_pdf_no_probe, False),
    "ir.tdc.ac.jp":        ("ir_tdc", build_candidates_pdf_no_probe, False),
    "ira.lib.polyu.edu.hk": ("polyu", build_candidates_pdf_no_probe, False),
    # DSpace 7 SPA landing -> cloakbrowser
    "iovs.arvojournals.org":  ("iovs_arvo", build_candidates_generic, True),
    "ir-library.ku.ac.ke":    ("ir_ku", build_candidates_ds7_landing, True),
    "ir.canterbury.ac.nz":    ("ir_canterbury", build_candidates_pdf_no_probe, False),
    "ir.ipe.ac.cn":           ("ir_ipe", build_candidates_ds7_landing, True),
    "ir.jikei.ac.jp":         ("ir_jikei", build_candidates_generic, True),
    "ir.kagoshima-u.ac.jp":   ("ir_kagoshima", build_candidates_generic, True),
    "ir.lib.hiroshima-u.ac.jp": ("ir_hiroshima", build_candidates_generic, True),
    "ir.lib.uth.gr":          ("ir_uth", build_candidates_pdf_no_probe, False),
    "dash.harvard.edu":       ("dash_harvard", build_candidates_dspace7_api, False),
    "dc.etsu.edu":            ("dc_etsu", build_candidates_ojs_bepress, False),
    "dea.lib.unideb.hu":      ("dea_unideb", build_candidates_generic, False),
    "dental-almanac.org":     ("dental_almanac", build_candidates_ojs_generic, True),
    "depot.ceon.pl":          ("ceon", build_candidates_pdf_no_probe, True),
    "dialnet.unirioja.es":    ("dialnet", build_candidates_pdf_no_probe, False),
    "bionaturajournal.com":   ("bionatura", build_candidates_ojs, False),
    "www.bionaturajournal.com": ("bionatura", build_candidates_ojs, False),
    "revmaterialeplastice.ro": ("revmaterialeplastice", build_candidates_generic, False),
    "www.revmaterialeplastice.ro": ("revmaterialeplastice", build_candidates_generic, False),
    "jurnal.ar-raniry.ac.id": ("ar_raniry", build_candidates_generic, False),
    "ar-raniry.ac.id":        ("ar_raniry", build_candidates_generic, False),
    "maxapress.com":          ("maxapress", build_candidates_maxapress, True),
    "www.maxapress.com":      ("maxapress", build_candidates_maxapress, True),
    "cwejournal.org":         ("cwejournal", build_candidates_cwejournal, False),
    "www.cwejournal.org":     ("cwejournal", build_candidates_cwejournal, False),
    "ace.as-pub.com":         ("as_pub", build_candidates_generic, False),
    "as-pub.com":             ("as_pub", build_candidates_generic, False),
    "espublisher.com":        ("espublisher", build_candidates_generic, True),
    "www.espublisher.com":    ("espublisher", build_candidates_generic, True),
    "vestnik-vsuet.ru":       ("vestnik_vsuet", build_candidates_ojs_generic, False),
    "www.vestnik-vsuet.ru":   ("vestnik_vsuet", build_candidates_ojs_generic, False),
    "ceramics-silikaty.cz":   ("ceramics", build_candidates_ceramics, False),
    "depositonce.tu-berlin.de": ("depositonce", build_candidates_generic, False),
    "vujs.vn":                ("vujs", build_candidates_generic, False),
    "scialert.net":           ("scialert", build_candidates_scialert, False),
    "www.scialert.net":       ("scialert", build_candidates_scialert, False),
    "ejmanager.com":          ("ejmanager", build_candidates_direct_pdf, False),
    "www.ejmanager.com":      ("ejmanager", build_candidates_direct_pdf, False),
    "journals.istu.edu":      ("istu", build_candidates_istu, False),
    "journal.ump.edu.my":     ("journal_ump", build_candidates_ojs, False),
    "jbb.xml-journal.net":    ("xml_journal", build_candidates_xml_journal, False),
    "xml-journal.net":        ("xml_journal", build_candidates_xml_journal, False),
    "jurnal.unimed.ac.id":    ("unimed", build_candidates_ojs, False),
    "journals.utm.my":        ("utm", build_candidates_ojs, False),
    "turkishneurosurgery.org.tr": ("turkishneurosurgery", build_candidates_turkishneurosurgery, False),
    "www.turkishneurosurgery.org.tr": ("turkishneurosurgery", build_candidates_turkishneurosurgery, False),
    "ibn.idsi.md":             ("ibn_idsi", build_candidates_generic, False),
    "idsi.md":                 ("ibn_idsi", build_candidates_generic, False),
    "ijournals.cn":            ("ijournals", build_candidates_generic, False),
    "patents.google.com":      ("google_patents", build_candidates_google_patents, False),
    "alanrevista.org":         ("alanrevista", build_candidates_alanrevista, False),
    "www.alanrevista.org":     ("alanrevista", build_candidates_alanrevista, False),
    "scholars.cityu.edu.hk":   ("cityu", build_candidates_generic, False),
    "digibuo.uniovi.es":       ("digibuo", build_candidates_generic, False),
    "society.kisti.re.kr":     ("kisti_society", build_candidates_kisti_society, False),
    "dspace.uevora.pt":        ("uevora", build_candidates_dspace_bitstream, False),
    "riuma.uma.es":            ("riuma", build_candidates_generic, False),
    "ri.conicet.gov.ar":       ("ri_conicet", build_candidates_dspace7_api, False),
}


def route_domain(netloc: str) -> tuple[str, str, bool] | tuple[None, None, None]:
    """Return (domain_key, log_name, skip_phase1) or (None, None, None)."""
    for domain_key, (log_name, _, skip_p1) in DOMAIN_BUILDERS.items():
        if domain_key in netloc:
            return domain_key, log_name, skip_p1
    return None, None, None


_PMC_OLD = re.compile(
    r"^(?:https?://)?(?:www\.)?ncbi\.nlm\.nih\.gov/pmc/articles/(?:PMC)?(\d+)/?(?:[?#].*)?$",
    re.IGNORECASE,
)


def canonicalize_pmc(url: str) -> str:
    """URL cu www.ncbi.nlm.nih.gov/pmc/articles/<id> -> https://pmc.ncbi.nlm.nih.gov/articles/PMC<id>/
    De route_domain dung PMC tier. Khong doi URL khac."""
    m = _PMC_OLD.match(url.strip())
    if m:
        return f"https://pmc.ncbi.nlm.nih.gov/articles/PMC{m.group(1)}/"
    return url.strip()


# ===========================================================================
# 2. WORKERS
# ===========================================================================

BROWSER_WAIT_S = 2
SEARCH_ONLY_DOMAINS = {
    "linkinghub.elsevier.com",
    "ars.els-cdn.com",
}
PROXY_DOMAINS = {"koreascience.or.kr", "transmed.almazovcentre.ru", "preprints.org", "joavm.kazerun.iau.ir", "repo.nii.ac.jp", "ria.ua.pt", "bibliotecadigital.unipb.pt", "repositorio.insa.pt", "poligran.edu.co", "api.lib.kyushu-u.ac.jp", "etheses.durham.ac.uk", "scholars.cityu.edu.hk", "digibuo.uniovi.es", "research.ed.ac.uk", "society.kisti.re.kr", "papers.ssrn.com", "www.ssrn.com", "journals.sagepub.com", "sagepub.com"}
NO_VERIFY_HOSTS = ("wjoud.com", "pbmc.ibmc.msk.ru", "journal.uad.ac.id", "repositorio.unican.es", "spectrum.library.concordia.ca", "mmmm.by", "asjp.cerist.dz")
# Host 403 voi chrome131 TLS fingerprint -> can impersonate='chrome'
CHROME131_BLOCKED_HOSTS = ("cadmus.eui.eu",)


BROWSER_BACKEND = "cloakbrowser"


def set_browser_backend(backend: str) -> None:
    global BROWSER_BACKEND
    BROWSER_BACKEND = backend.lower().strip()


def safe_launch(**launch_kwargs):
    """Launch browser backend (cloakbrowser mac dinh, hoac camoufox neu --camoufox)."""
    if BROWSER_BACKEND == "camoufox":
        try:
            from camoufox.sync_api import Camoufox
        except ImportError:
            raise RuntimeError("Chua cai dat camoufox. Chay: pip install 'camoufox[geoip]' && camoufox fetch")
        cf_kwargs = dict(launch_kwargs)
        proxy = cf_kwargs.get("proxy")
        if isinstance(proxy, str):
            cf_kwargs["proxy"] = {"server": proxy}
        cm = Camoufox(**cf_kwargs)
        browser = cm.__enter__()
        orig_close = browser.close

        def _close():
            try:
                cm.__exit__(None, None, None)
            except Exception:
                try:
                    orig_close()
                except Exception:
                    pass

        browser.close = _close
        return browser

    from cloakbrowser import launch
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return launch(**launch_kwargs)
    try:
        asyncio.events._set_running_loop(None)
    except Exception:
        return launch(**launch_kwargs)
    return launch(**launch_kwargs)


def _offload(fn, *args, **kwargs):
    """cloakbrowser leaves a running asyncio loop; Playwright Sync API (RG) cannot run on it."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return fn(*args, **kwargs)
    box: dict = {}

    def run() -> None:
        try:
            box["v"] = fn(*args, **kwargs)
        except Exception as exc:
            box["e"] = exc

    t = threading.Thread(target=run, daemon=True)
    t.start()
    t.join()
    if "e" in box:
        raise box["e"]
    return box.get("v")


# --------------------------------------------------------------------------- #
# Shared cloakbrowser (one launch per proxy, reused across entries)
# --------------------------------------------------------------------------- #

_shared_browsers: dict[tuple[threading.Thread, str], object] = {}
_shared_browsers_lock = threading.Lock()


def _activate_browser_loop(browser) -> None:
    """Restore the owning loop before reusing a sync browser (including humanize wrappers)."""
    loop = browser._impl_obj._loop
    if loop.is_closed():
        raise RuntimeError("Browser event loop is closed")
    asyncio.events._set_running_loop(loop)


def get_shared_browser(proxy_url: str | None = None):
    # Thread objects avoid reusing a browser when the OS recycles a thread ID.
    key = (threading.current_thread(), proxy_url or "")
    with _shared_browsers_lock:
        b = _shared_browsers.get(key)
        if b is not None:
            try:
                _activate_browser_loop(b)
                if b.is_connected():
                    return b
            except Exception:
                pass
            _shared_browsers.pop(key, None)
        launch_kwargs = {"headless": True, "humanize": True, "geoip": True}
        if proxy_url:
            launch_kwargs["proxy"] = proxy_url
            print(f"  [{BROWSER_BACKEND}] Using proxy: {proxy_url[:60]}")
        print(f"  [{BROWSER_BACKEND}] Starting browser...")
        b = safe_launch(**launch_kwargs)
        _activate_browser_loop(b)
        _shared_browsers[key] = b
        return b


_browser_use_count = 0


def close_shared_browsers() -> None:
    global _browser_use_count
    with _shared_browsers_lock:
        for b in list(_shared_browsers.values()):
            try:
                _activate_browser_loop(b)
                b.close()
            except Exception:
                pass
        _shared_browsers.clear()
        _browser_use_count = 0
    _close_rg_context()


def maybe_recycle_shared_browsers(every: int = 50) -> bool:
    """Dinh ky dong shared browser sau moi N bai co mo browser de tranh phinh RAM / cham dan."""
    global _browser_use_count
    if every <= 0:
        return False
    with _shared_browsers_lock:
        has_open = bool(_shared_browsers)
    if not has_open:
        return False
    _browser_use_count += 1
    if _browser_use_count >= every:
        print(f"  [BROWSER RECYCLE] Da dung browser qua {_browser_use_count} bai -> khoi dong lai de giai phong RAM...")
        close_shared_browsers()
        return True
    return False


# --------------------------------------------------------------------------- #
# ResearchGate fallback
# --------------------------------------------------------------------------- #

RG_BASE = "https://www.researchgate.net"
RG_PROFILE_DIR = Path.home() / ".cloakbrowser-rg"
RG_SKIP_COOKIE_NAMES = set()


def _load_rg_cookies_data() -> dict:
    _rg_cookie_file = BASE_DIR / "rg_cookie.py"
    if _rg_cookie_file.exists():
        _raw = _rg_cookie_file.read_text(encoding="utf-8")
        _m = re.search(r"COOKIES\s*=\s*(\{.*)", _raw, re.S)
        if _m:
            try:
                return json.loads(_m.group(1))
            except Exception:
                try:
                    return ast.literal_eval(_m.group(1))
                except Exception as _e:
                    print(f"  [RG] rg_cookie.py parse failed: {_e}")
    return {"url": "https://www.researchgate.net", "cookies": []}


def _kill_rg_chrome() -> None:
    """Khong kill Chrome vi dang dung chung shared browser voi crawler."""
    pass


def _build_rg_pw_cookies() -> list[dict]:
    cookies_data = _load_rg_cookies_data()
    same_site_map = {"lax": "Lax", "strict": "Strict", "no_restriction": "None"}
    pw_cookies = []
    for c in cookies_data.get("cookies", []):
        name = c.get("name")
        domain = c.get("domain")
        if not name or not domain:
            continue
        if name in RG_SKIP_COOKIE_NAMES:
            continue
        ss_raw = str(c.get("sameSite", "")).lower()
        ss = same_site_map.get(ss_raw)
        sec = bool(c.get("secure", False))
        if ss == "None" and not sec:
            ss = None
        pw_cookie = {
            "name": name,
            "value": c.get("value", ""),
            "domain": domain,
            "path": c.get("path", "/"),
            "httpOnly": bool(c.get("httpOnly", False)),
            "secure": sec,
        }
        if ss:
            pw_cookie["sameSite"] = ss
        if not c.get("session") and isinstance(c.get("expirationDate"), (int, float)) and c["expirationDate"] > 0:
            pw_cookie["expires"] = int(c["expirationDate"])
        pw_cookies.append(pw_cookie)
    return pw_cookies


def _rg_wait_for_challenge(page, timeout_ms: int = 40000) -> bool:
    deadline = time.time() + timeout_ms / 1000
    while time.time() < deadline:
        try:
            title = page.title()
        except Exception:
            title = ""
        # Kiem tra xem con iframe challenge cua Cloudflare Turnstile khong
        in_cf = False
        try:
            if page.locator("iframe[src*='challenges.cloudflare.com']").count() > 0:
                in_cf = True
        except Exception:
            pass
        if not in_cf and title and not any(c in title.lower() for c in _CF_CHALLENGE_TITLES) and not re.search(
            r"just a moment|loading|please wait|checking your browser"
            r"|temporarily unavailable|security check|required"
            r"|chờ một chút|cho mot chut|vui lòng đợi|xác minh",
            title, re.I,
        ):
            return True
        _click_cf_turnstile_bbox(page)
        time.sleep(2)
    return False


def _rg_pw_proxy(proxy: str):
    """Playwright rejects user:pass@ URL string -> dict."""
    if "@" in proxy and "://" in proxy:
        scheme, rest = proxy.split("://", 1)
        auth, host = rest.rsplit("@", 1)
        user, password = auth.split(":", 1)
        return {"server": f"{scheme}://{host.rstrip('/')}", "username": user, "password": password}
    return proxy.rstrip("/")


_rg_ctx = None
_rg_ctx_proxy = ""


def _close_rg_context() -> None:
    global _rg_ctx, _rg_ctx_proxy
    ctx = _rg_ctx
    _rg_ctx = None
    _rg_ctx_proxy = ""
    if ctx is not None:
        try:
            ctx.close()
        except Exception:
            pass


def _rg_get_context(proxy: str | None):
    """Tai su dung shared browser cua crawler (khong khoi dong lai Chrome, khong bat/tat)."""
    browser = get_shared_browser(proxy)
    context = browser.new_context(accept_downloads=True)
    pw_cookies = _build_rg_pw_cookies()
    if pw_cookies:
        try:
            context.add_cookies(pw_cookies)
            print(f"  [RG] Loaded {len(pw_cookies)} cookies into browser context")
        except Exception as exc:
            print(f"  [RG] Failed to add cookies: {exc}")
    return context


def _rg_need_login(page) -> bool:
    try:
        title = page.title() or ""
        body = page.evaluate("() => (document.body?.innerText || '').slice(0, 2500)")
    except Exception:
        return False
    return bool(re.search(
        r"access restricted|unusual activity|"
        r"temporarily unavailable|security check required|verify your access",
        f"{title}\n{body}", re.I,
    ))


def _rg_ensure_login(page, search_url: str) -> bool:
    """Go straight to search (never homepage). Return False if blocked."""
    try:
        page.goto(search_url, wait_until="commit", timeout=20000)
    except Exception:
        pass
    _rg_wait_for_challenge(page, 40000)
    time.sleep(2)
    if _rg_need_login(page):
        print("  [RG] Blocked (unusual activity) — skip")
        return False
    return True


def _rg_find_publication_url(page, doi: str, expected_title: str) -> str | None:
    # Thử search DOI trước, nếu không có kết quả thì search title
    for query in [doi, expected_title]:
        if not query:
            continue
        result = _rg_search_and_check(page, query, doi)
        if result:
            return result
    return None


def _rg_search_and_check(page, query: str, doi: str) -> str | None:
    try:
        try:
            page.goto(
                f"{RG_BASE}/search?q={quote(query)}",
                wait_until="commit",
                timeout=20000,
            )
        except Exception:
            pass
        if not _rg_wait_for_challenge(page, 40000):
            return None
        time.sleep(4)

        # Check if auto-redirected to publication page
        pub_page_url = page.url
        if "/publication/" in pub_page_url:
            if _rg_check_doi_on_page(page, doi):
                return pub_page_url
            print(f"  [RG] DOI mismatch on auto-redirect, trying other results...")

        # Find all publication links (JS evaluate khong thay do SPA render, fallback regex)
        pub_links = []
        for _attempt in range(3):
            try:
                pub_links = page.evaluate(
                    """() => {
                        const links = Array.from(document.querySelectorAll('a[href*="/publication/"]'));
                        return Array.from(new Set(links.map((a) => a.href.split("?")[0])));
                    }"""
                )
                if pub_links:
                    break
            except Exception:
                time.sleep(2)
                try:
                    page.goto(f"{RG_BASE}/search?q={quote(doi)}", wait_until="commit", timeout=20000)
                    _rg_wait_for_challenge(page, 40000)
                    time.sleep(4)
                except Exception:
                    pass
        if not pub_links:
            # fallback: regex tu HTML
            import re as _re
            try:
                html = page.content()
            except Exception:
                html = ""
            for m in _re.finditer(r'href=["\']([^"\']*publication/\d+[^"\']*)', html):
                raw = m.group(1)
                link = raw.split("?")[0]
                if not link.startswith("http"):
                    link = f"https://www.researchgate.net/{link.lstrip('/')}"
                if link not in pub_links and "/figure/" not in link and "/tbl" not in link:
                    pub_links.append(link)
            print(f"  [RG] regex fallback: {len(pub_links)} links")
        if not pub_links:
            print(f"  [RG] No publication links found on search page (html {len(page.content())}B)")
            return None

        # Try each publication link, validate DOI (max 2 de tranh crash)
        for pub_link in pub_links[:2]:
            try:
                time.sleep(8)  # delay de tranh crash
                page.goto(pub_link, wait_until="domcontentloaded", timeout=30000)
            except Exception as e:
                print(f"  [RG] goto err: {str(e)[:60]}")
                time.sleep(8)
                continue
            if not _rg_wait_for_challenge(page, 40000):
                print(f"  [RG] challenge FAIL on {page.url[:60]}")
                time.sleep(8)
                continue
            if "/publication/" not in page.url:
                print(f"  [RG] not publication page: {page.url[:60]}")
                continue
            if _rg_check_doi_on_page(page, doi):
                return page.url
            print(f"  [RG] DOI mismatch on {page.url[:70]}, trying next...")
            time.sleep(5)

        return None
    except Exception:
        return None


def _rg_check_doi_on_page(page, expected_doi: str) -> bool:
    """Check if DOI on current page matches expected DOI."""
    try:
        page_doi = page.evaluate(
            """() => {
                const meta = document.querySelector('meta[name="citation_doi"]');
                if (meta?.content) return meta.content;
                const el = document.querySelector('[data-doi]');
                if (el) return el.getAttribute('data-doi');
                const text = document.body?.innerText ?? '';
                const m = text.match(/DOI:\\s*(10\\.\\S+)/i);
                return m ? m[1] : null;
            }"""
        )
        if page_doi:
            return page_doi.strip().lower() == expected_doi.strip().lower()
    except Exception:
        pass
    return False


RG_PDF_URL_JS = """() => {
    const pubId = (location.pathname.match(/\\/publication\\/(\\d+)/) || [])[1];
    const skipWrap = 'aside,footer,nav,[class*="sidebar"],[class*="recommend"],[class*="similar"],[class*="related"],[class*="citation"],[class*="reference"],[class*="discover"]';
    const meta = document.querySelector('meta[name="citation_pdf_url"]');
    if (meta?.content) {
        const m = meta.content.match(/\\/publication\\/(\\d+)/);
        if (!pubId || !m || m[1] === pubId) return meta.content;
    }
    const links = Array.from(document.querySelectorAll('a[href]'));
    const hit = links.find((el) => {
        if (!/\\.pdf(\\?|$)/i.test(el.href)) return false;
        if (el.closest(skipWrap)) return false;
        const m = el.href.match(/\\/publication\\/(\\d+)/);
        if (pubId && m && m[1] !== pubId) return false;
        return true;
    });
    return hit ? hit.href : null;
}"""

# Đánh dấu nút Download của pub hiện tại (bỏ related/sidebar/citations/card khác)
RG_MARK_DOWNLOAD_JS = """() => {
    document.querySelectorAll('[data-rg-dl]').forEach(el => el.removeAttribute('data-rg-dl'));
    const pubId = (location.pathname.match(/\\/publication\\/(\\d+)/) || [])[1];
    const skip = /recommend|similar|related|sidebar|sidenav|footer|journal-feed|citation|reference|discover|also-read/i;
    const skipWrap = 'aside,footer,nav,[class*="sidebar"],[class*="recommend"],[class*="similar"],[class*="related"],[class*="citation"],[class*="reference"],[class*="discover"],[class*="also-read"]';
    const candidates = [];
    for (const el of document.querySelectorAll('a,button,[role="button"]')) {
        const t = (el.innerText || el.textContent || '').trim().toLowerCase();
        if (!t.includes('download')) continue;
        if (el.closest(skipWrap)) continue;
        if (skip.test(el.className || '')) continue;
        const href = el.getAttribute('href') || '';
        const m = href.match(/\\/publication\\/(\\d+)/);
        if (pubId && m && m[1] !== pubId) continue;
        const card = el.closest('.nova-legacy-v-publication-item, .nova-legacy-v-entity-item, [itemprop="citation"]');
        if (card && pubId) {
            const cardPubLinks = Array.from(card.querySelectorAll('a[href*="/publication/"]'))
                .map(a => (a.getAttribute('href') || '').match(/\\/publication\\/(\\d+)/)?.[1])
                .filter(Boolean);
            if (cardPubLinks.length && !cardPubLinks.includes(pubId)) continue;
        }
        candidates.push({ el, exact: t.includes('download full-text pdf') });
    }
    const chosen = candidates.find(c => c.exact) || candidates[0];
    if (!chosen) return false;
    chosen.el.setAttribute('data-rg-dl', '1');
    return true;
}"""


def _pub_id(url: str) -> str | None:
    m = re.search(r"/publication/(\d+)", url or "")
    return m.group(1) if m else None


def _title_words(title: str) -> list[str]:
    return [w.lower() for w in re.findall(r"[a-z0-9]{5,}", (title or "").lower())]


def _title_overlap(a: str, b: str) -> float:
    wa, wb = set(_title_words(a)), set(_title_words(b))
    if not wa or not wb:
        return 0.0
    return len(wa & wb) / len(wa)


def _pdf_meta_titles(data: bytes) -> list[str]:
    out = []
    for m in re.finditer(rb"/Title\s*\(([^)]{15,400})\)", data):
        out.append(m.group(1).decode("latin-1", errors="ignore"))
    for m in re.finditer(rb"/Title\s*<([0-9a-fA-F\s]{30,800})>", data):
        try:
            raw = bytes.fromhex(re.sub(rb"\s", b"", m.group(1)).decode())
            out.append(raw.decode("utf-16-be", errors="ignore").strip("\x00"))
        except Exception:
            pass
    for m in re.finditer(
        rb"<dc:title>.*?<rdf:li[^>]*>([^<]{15,300})</rdf:li>", data, re.I | re.S
    ):
        out.append(m.group(1).decode("utf-8", errors="ignore"))
    return [t for t in out if t.strip()]


_RG_BOILERPLATE_TITLE_RE = re.compile(
    r"^(untitled|print|document\d*|slide\s*\d*|microsoft\s+word\s*-|powerpoint|acrobat)",
    re.I,
)


def _pdf_first_streams(data: bytes, max_streams: int = 8) -> list[bytes]:
    """Decompress first few PDF FlateDecode streams for DOI/text verification."""
    out = []
    for m in re.finditer(rb"stream\r?\n(.*?)\r?\nendstream", data, re.S):
        try:
            dec = zlib.decompress(m.group(1))
        except Exception:
            continue
        out.append(dec)
        if len(out) >= max_streams:
            break
    return out


def _pdf_stream_ascii(dec: bytes) -> str:
    parts = re.findall(rb"\(([^()]{1,200})\)", dec)
    return " ".join(p.decode("latin-1", errors="ignore") for p in parts)


def _rg_pdf_ok(data: bytes | None, doi: str, title: str) -> bool:
    """Reject PDF nếu DOI/title metadata không khớp entry (bắt bài nhầm RG)."""
    if not is_valid_pdf(data):
        return False
    assert data is not None
    doi_clean = re.sub(r"^https?://(dx\.)?doi\.org/", "", (doi or "").strip()).lower()
    first_streams = _pdf_first_streams(data, max_streams=6)
    if doi_clean:
        doi_bytes = doi_clean.encode("ascii", errors="ignore")
        if doi_bytes in data.lower() or any(doi_bytes in s.lower() for s in first_streams):
            return True

    # Check page-1 text streams for an explicit DIFFERENT DOI
    if doi_clean and first_streams:
        head_text = " ".join(_pdf_stream_ascii(s) for s in first_streams[:3])[:1500]
        found_dois = re.findall(r"\bdoi\s*:\s*(10\.\d{4,9}/[^\s,;)\]]+)", head_text, re.I)
        if found_dois and all(d.lower().rstrip(".") != doi_clean for d in found_dois):
            return False

    if not title:
        return True
    metas = [
        m for m in _pdf_meta_titles(data)
        if not _RG_BOILERPLATE_TITLE_RE.match(m.strip()) and len(_title_words(m)) >= 4
    ]
    if not metas:
        return True  # PDF khong co metadata -> khong reject mu
    best = max(_title_overlap(title, m) for m in metas)
    # meta title rõ khác bài mong đợi -> nhầm bài
    return best >= 0.35


def _rg_download_from_pub_page(context, page, pub_page_url: str, title: str = "", doi: str = "") -> bytes | None:
    want_pub = _pub_id(pub_page_url)

    # Nếu trang publication khai báo meta/data-doi khác với entry -> nhầm bài, bỏ qua ngay
    if doi:
        try:
            page_doi = page.evaluate(
                """() => {
                    const meta = document.querySelector('meta[name="citation_doi"]');
                    if (meta?.content) return meta.content;
                    const el = document.querySelector('[data-doi]');
                    return el ? el.getAttribute('data-doi') : null;
                }"""
            )
            doi_clean = re.sub(r"^https?://(dx\.)?doi\.org/", "", doi).strip().lower()
            if page_doi and page_doi.strip().lower() != doi_clean:
                print(f"  [RG] Pub page DOI mismatch ({page_doi} != {doi_clean}), aborting")
                return None
        except Exception:
            pass

    def accept(body: bytes | None) -> bytes | None:
        if body and is_valid_pdf(body):
            if _rg_pdf_ok(body, doi, title):
                return body
        if body and body[:4] == b"%PDF":
            print("  [RG] PDF rejected (DOI/title mismatch)")
        return None

    try:
        for _ in range(10):
            pdf_url = page.evaluate(RG_PDF_URL_JS)
            if pdf_url:
                break
            time.sleep(1)
    except Exception:
        pdf_url = None
    if pdf_url:
        got_pub = _pub_id(pdf_url)
        if want_pub and got_pub and got_pub != want_pub:
            print(f"  [RG] PDF URL pub mismatch {got_pub} != {want_pub}, ignore")
            pdf_url = None
        else:
            print(f"  [RG] PDF URL: {pdf_url[:90]}")
    if pdf_url:
        try:
            res = page.request.get(pdf_url, headers={"Referer": f"{pub_page_url}/"}, timeout=60000)
            body = res.body()
            ok = accept(body)
            if ok:
                return ok
            if not is_valid_pdf(body):
                print(f"  [RG] request.get: HTTP {res.status} | {len(body)}B (not PDF)")
        except Exception as exc:
            print(f"  [RG] request.get error: {str(exc)[:60]}")
        # request.get often 403 — skip goto pdf (gay crash), thu click Download truc tiep
        print("  [RG] request.get failed, skip goto pdf (crash risk), try Download click...")

    print("  [RG] Direct PDF failed, trying Download button click...")
    pdf_holder: dict = {}

    def looks_pdf(url: str, ct: str, body: bytes) -> bool:
        if body[:4] != b"%PDF":
            return False
        if "application/pdf" in (ct or "").lower() or "octet-stream" in (ct or "").lower():
            return True
        return bool(re.search(r"\.pdf(\?|$)|/download|download=true", url or "", re.I))

    def on_response(r):
        try:
            url = r.url or ""
            resp_pub = _pub_id(url)
            if want_pub and resp_pub and resp_pub != want_pub:
                return
            ct = r.headers.get("content-type", "")
            if not (
                "pdf" in ct.lower()
                or "octet-stream" in ct.lower()
                or re.search(r"\.pdf(\?|$)|/download|download=true", url, re.I)
            ):
                return
            b = r.body()
            if "data" not in pdf_holder and looks_pdf(url, ct, b):
                ok = accept(b)
                if ok:
                    pdf_holder["data"] = ok
                    print(f"  [RG] Intercepted PDF response: {len(ok)}B")
        except Exception:
            pass

    def on_popup(p):
        p.on("response", on_response)

    context.on("page", on_popup)
    page.on("response", on_response)
    try:
        # neu page da dong (sau goto pdf fail), tao page moi
        page_ok = True
        try:
            page.title()
        except Exception:
            page_ok = False
        if not page_ok:
            page = context.new_page()
            page.goto(pub_page_url, wait_until="domcontentloaded", timeout=30000)
            _rg_wait_for_challenge(page, 30000)
            time.sleep(3)
        # neu page dang o trang khac, ve lai publication
        elif want_pub and str(want_pub) not in page.url:
            page.goto(pub_page_url, wait_until="domcontentloaded", timeout=30000)
            time.sleep(3)
        # Chỉ click nút Download thuộc đúng publication hiện tại (không fallback sang related/sidebar)
        clicked = False
        try:
            if page.evaluate(RG_MARK_DOWNLOAD_JS):
                page.locator('[data-rg-dl="1"]').first.click(timeout=15000)
                clicked = True
        except Exception as exc:
            print(f"  [RG] marked download click err: {str(exc)[:60]}")
        if not clicked:
            try:
                ft_btn = page.locator('a:has-text("Download full-text PDF")').first
                ft_href = ft_btn.get_attribute("href", timeout=3000) or ""
                ft_pub = _pub_id(ft_href)
                if not (want_pub and ft_pub and ft_pub != want_pub):
                    ft_btn.click(timeout=10000)
                    clicked = True
            except Exception:
                pass
        if not clicked:
            print("  [RG] No Download button belonging to this publication")
            return None
        # doi response PDF (tu interceptors hoac download event)
        for _ in range(15):
            if pdf_holder.get("data"):
                break
            # check download event
            try:
                dl = page.wait_for_event("download", timeout=2000)
                dl_path = dl.path()
                if dl_path:
                    data = Path(dl_path).read_bytes()
                    ok = accept(data)
                    if ok:
                        return ok
            except Exception:
                pass
            time.sleep(2)
    except Exception as exc:
        print(f"  [RG] click error: {str(exc)[:80]}")
    # give interceptors time if download was a plain response (no download event)
    for _ in range(6):
        if pdf_holder.get("data"):
            break
        time.sleep(2)
    try:
        context.off("page", on_popup)
    except AttributeError:
        pass
    try:
        page.off("response", on_response)
    except AttributeError:
        pass
    if pdf_holder.get("data"):
        return accept(pdf_holder["data"])
    print("  [RG] No PDF intercepted after Download click")
    return None


def researchgate_direct_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """Tai truc tiep PDF ResearchGate tu link /publication/.../links/.../file.pdf
    bang cookie DataDome trong rg_cookie.py."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "RG direct: missing url"
    try:
        import json
        import curl_cffi.requests as requests
        rg_cookie_file = BASE_DIR / "rg_cookie.py"
        cks = {}
        if rg_cookie_file.exists():
            text = rg_cookie_file.read_text(encoding="utf-8")
            if "=" in text:
                cookie_json = text.split("=", 1)[1].strip()
                data = json.loads(cookie_json)
                cks = {c["name"]: c["value"] for c in data.get("cookies", [])}
        session = requests.Session(impersonate="chrome131", cookies=cks)
        resp = session.get(url, timeout=35, verify=False)
        print(f"  [RG direct] HTTP {resp.status_code} | {len(resp.content)}B")
        if resp.status_code == 200 and is_valid_pdf(resp.content):
            return resp.content, url, ""
        return None, None, f"RG direct: HTTP {resp.status_code} (blocked or not PDF)"
    except Exception as exc:
        print(f"  [RG direct] Error: {str(exc)[:80]}")
        return None, None, f"RG direct: {str(exc)[:60]}"


def researchgate_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """ResearchGate fallback: dung chung shared browser voi crawler."""
    return _rg_fetch(entry)


def _rg_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    title = _clean_search_title((entry.get("title") or "").strip())
    doi = (entry.get("doi") or "").strip()
    if not title:
        return None, None, "RG: missing title"

    # Strip HTML tags (<sub>, <sup>, etc.) and trailing punctuation before search queries
    clean_title = _clean_search_title(title)
    if not clean_title:
        return None, None, "RG: empty title after cleaning"

    # No default proxy — match Node (direct IP); do not reuse unrelated domain proxy_url
    proxy = (entry.get("rg_proxy") or "").strip() or None
    context = None
    page = None
    try:
        from urllib.parse import quote_plus
        context = _rg_get_context(proxy)
        page = context.new_page()
        search_url = f"{RG_BASE}/search.Search.html?query={quote_plus(clean_title)}&type=publication"
        if not _rg_ensure_login(page, search_url):
            return None, None, "RG: blocked (unusual activity)"
        print(f"  [RG] Searching publication by title: {clean_title[:75]}")
        print(f"  [RG] Search URL: {search_url}")
        time.sleep(3)

        # Retry if ResearchGate triggers client/challenge navigation mid-query_selector_all
        matched_link = None
        matched_title = ""
        matched_href = ""
        first_cand_title = ""
        pub_links = []
        for _scan_try in range(3):
            try:
                try:
                    page.wait_for_load_state("domcontentloaded", timeout=15000)
                except Exception:
                    pass
                _rg_wait_for_challenge(page, 20000)
                pub_links = page.query_selector_all(
                    ".nova-legacy-v-entity-item__title a, .nova-legacy-v-publication-item__title a, [itemprop='headline'] a, a[href*='publication/']"
                )
                first_cand_title = ""
                matched_link = None
                for a in pub_links:
                    try:
                        t = (a.inner_text() or "").strip()
                        href = a.get_attribute("href") or ""
                    except Exception:
                        continue
                    if not t or len(t) <= 10 or t.lower() in ("source", "article", "view access options", "full-text available", "download"):
                        if "_" in href and not first_cand_title:
                            first_cand_title = href.split("/")[-1].split("_", 1)[-1].replace("_", " ")
                        continue
                    if not first_cand_title:
                        first_cand_title = t

                    if is_title_match(clean_title, t):
                        matched_link = a
                        matched_title = t
                        matched_href = href
                        break
                    if "_" in href:
                        slug_text = href.split("/")[-1].split("_", 1)[-1].replace("_", " ")
                        if is_title_match(clean_title, slug_text):
                            matched_link = a
                            matched_title = slug_text
                            matched_href = href
                            break
                break
            except Exception as nav_exc:
                if _scan_try == 2:
                    raise
                print(f"  [RG] Search page navigated ({str(nav_exc)[:55]}), retrying...")
                time.sleep(3)

        if not pub_links:
            print("  [RG] No publication results found on search page")
            return None, None, "RG: no search results"

        if not matched_link:
            print(f"  [RG] Search results title mismatch:")
            print(f"       Expected: {clean_title}")
            print(f"       Found:    {first_cand_title or '(no title found)'}")
            return None, None, "RG: search result title mismatch"

        print(f"  [RG] Result title matched: {matched_title[:75]}")

        # Trich xuat publication ID
        m_id = re.search(r"publication/(\d+)", matched_href)
        pub_id = m_id.group(1) if m_id else ""

        dl_btn = None
        # 1. Tim nut download theo pub_id truc tiep tren trang
        if pub_id:
            dl_btn = page.query_selector(
                f'a[href*="{pub_id}"][href*=".pdf"], a[href*="{pub_id}"][href*="/links/"], a:has-text("Download")[href*="{pub_id}"]'
            )

        # 2. Neu chua thay, climb len dung card cua item do (khong leo ra container stack chung nhieu bai)
        if not dl_btn:
            card = matched_link
            for _ in range(7):
                try:
                    card = card.evaluate_handle("el => el.parentElement")
                    cls = card.evaluate("el => el?.className || ''")
                    if "entity-item" in cls or "publication-item" in cls:
                        # Bao dam card khong chua publication khac
                        card_pubs = card.evaluate(
                            """el => Array.from(new Set(
                                Array.from(el.querySelectorAll('a[href*="/publication/"]'))
                                    .map(a => (a.getAttribute('href') || '').match(/\\/publication\\/(\\d+)/)?.[1])
                                    .filter(Boolean)
                            ))"""
                        )
                        if pub_id and card_pubs and any(p != pub_id for p in card_pubs):
                            continue
                        cand_btn = card.query_selector(
                            'a:has-text("Download"), button:has-text("Download"), a[href*="/links/"][href*=".pdf"], a[href*=".pdf"]'
                        )
                        if cand_btn:
                            cand_href = cand_btn.get_attribute("href") or ""
                            cand_pub = _pub_id(cand_href)
                            if not (pub_id and cand_pub and cand_pub != pub_id):
                                dl_btn = cand_btn
                        break
                except Exception:
                    break

        pub_url = urljoin(RG_BASE, matched_href.split("?")[0]) if matched_href else search_url

        if not dl_btn:
            print("  [RG] No direct download button on search card, navigating to publication page...")
            try:
                page.goto(pub_url, wait_until="domcontentloaded", timeout=30000)
                _rg_wait_for_challenge(page, 30000)
                time.sleep(2)
                data = _rg_download_from_pub_page(context, page, pub_url, clean_title, doi)
                if data and _rg_pdf_ok(data, doi, clean_title):
                    return data, pub_url, ""
            except Exception as e:
                print(f"  [RG] goto pub page fallback error: {str(e)[:60]}")
            return None, None, "RG: no download button or PDF failed"

        print("  [RG] Found download button on matched result!")
        dl_href = dl_btn.get_attribute("href") or ""
        if dl_href:
            print(f"  [RG] Download button link: {urljoin(RG_BASE, dl_href)[:90]}")

        pdf_holder = {}

        def on_response(r):
            ct = (r.headers.get("content-type") or "").lower()
            u = r.url.lower()
            resp_pub = _pub_id(r.url)
            if pub_id and resp_pub and resp_pub != pub_id:
                return
            if "pdf" in ct or ".pdf" in u or "/links/" in u or "/download" in u:
                try:
                    b = r.body()
                    if b[:4] == b"%PDF" and "data" not in pdf_holder and _rg_pdf_ok(b, doi, clean_title):
                        pdf_holder["data"] = b
                        print(f"  [RG] Intercepted PDF response: {len(b)}B")
                except Exception:
                    pass

        page.on("response", on_response)
        context.on("page", lambda p: p.on("response", on_response))

        try:
            with page.expect_download(timeout=12000) as dl_info:
                dl_btn.click()
            download = dl_info.value
            p = download.path()
            if p:
                b = Path(p).read_bytes()
                if _rg_pdf_ok(b, doi, clean_title):
                    return b, pub_url, ""
                print("  [RG] Card download PDF rejected (DOI/title mismatch)")
        except Exception:
            pass

        for _ in range(8):
            if pdf_holder.get("data"):
                break
            time.sleep(1)

        if pdf_holder.get("data") and _rg_pdf_ok(pdf_holder["data"], doi, clean_title):
            return pdf_holder["data"], pub_url, ""

        # Fallback: neu click tren card chua tai duoc, vao trang publication
        print("  [RG] Card click did not yield PDF, navigating to publication page...")
        try:
            page.goto(pub_url, wait_until="domcontentloaded", timeout=30000)
            _rg_wait_for_challenge(page, 30000)
            time.sleep(2)
            data = _rg_download_from_pub_page(context, page, pub_url, clean_title, doi)
            if data and _rg_pdf_ok(data, doi, clean_title):
                return data, pub_url, ""
        except Exception as e:
            print(f"  [RG] goto pub page fallback error: {str(e)[:60]}")

        return None, None, "RG: PDF download failed or wrong paper"
    except Exception as exc:
        print(f"  [RG] Error: {str(exc)[:80]}")
        return None, None, f"RG: {str(exc)[:60]}"
    finally:
        try:
            if context:
                context.close()
        except Exception:
            pass


_GREEK_MAP = {
    # Lowercase Greek letters & symbols
    "α": "alpha", "β": "beta", "γ": "gamma", "δ": "delta",
    "ε": "epsilon", "ϵ": "epsilon", "϶": "epsilon", "zeta": "zeta", "ζ": "zeta",
    "η": "eta", "θ": "theta", "ϑ": "theta", "ι": "iota",
    "κ": "kappa", "ϰ": "kappa", "λ": "lambda", "μ": "mu",
    "µ": "mu",  # U+00B5 Micro sign
    "ν": "nu", "ξ": "xi", "ο": "omicron", "π": "pi", "ϖ": "pi",
    "ρ": "rho", "ϱ": "rho", "σ": "sigma", "ς": "sigma",
    "τ": "tau", "υ": "upsilon", "φ": "phi", "ϕ": "phi",
    "χ": "chi", "ψ": "psi", "ω": "omega",
    # Uppercase Greek letters
    "Α": "alpha", "Β": "beta", "Γ": "gamma", "Δ": "delta",
    "Ε": "epsilon", "Ζ": "zeta", "Η": "eta", "Θ": "theta",
    "Ι": "iota", "Κ": "kappa", "Λ": "lambda", "Μ": "mu",
    "Ν": "nu", "Ξ": "xi", "Ο": "omicron", "Π": "pi",
    "Ρ": "rho", "Σ": "sigma", "Τ": "tau", "Υ": "upsilon",
    "Φ": "phi", "Χ": "chi", "Ψ": "psi", "Ω": "omega",
}
_GREEK_PATTERN = re.compile("|".join(re.escape(k) for k in _GREEK_MAP.keys()))


def clean_title_for_comparison(title: str) -> str:
    """Lam sach title thuan chu + so, khong dau, khong the html, khong khoang trang:
    1. Unescape HTML entities (&amp;, &quot;, &#39;, &lt;, &gt;, &beta;, &alpha;, v.v.)
    2. Loai bo toan bo the HTML nhu <p>, </p>, <i>, <b>, <span>, <sub>, ...
    3. Chuyen doi cac ky tu ky hieu Hy Lap / khoa hoc (alpha, beta, gamma...) thanh chu tieng Anh
    4. Xu ly ky hieu toan/LaTeX: \\alpha -> alpha, $...$
    5. Loai bo tag cua Scholar/he thong o dau hoac trong tieu de: [PDF], [HTML], [CITATION], [BOOK], [B], [DOC]
    6. Chuan hoa Unicode (NFKD) de chuyen chi so tren/duoi ve so thuong va bo toan bo dau tieng Viet / accents
    7. Chuyen thanh chu thuong (lower)
    8. Loai bo toan bo dau phay (,), dau gach ngang (-), gach duoi (_), dau cham (.), space,
       chi giu lai duy nhat ky tu thuan chu va so: [a-z0-9]
    """
    import html
    import unicodedata
    if not title:
        return ""
    t = html.unescape(title)
    if "&" in t:
        t = html.unescape(t)
    # Loai bo HTML tags nhu <p>, <b>, <i>, <sub>, <sup>...
    t = re.sub(r"<[^>]+>", " ", t)
    # Xu ly ky hieu LaTeX \alpha, \beta...
    t = re.sub(r"\\(alpha|beta|gamma|delta|epsilon|zeta|eta|theta|iota|kappa|lambda|mu|nu|xi|omicron|pi|rho|sigma|tau|upsilon|phi|chi|psi|omega)\b", r"\1", t, flags=re.I)
    t = re.sub(r"\$([^\$]+)\$", r"\1", t)
    # Loai bo cac ky tu xuong dong / thoat literal: \n, \r, \t, \v, \f (vi du: \nIranian, \tTitle)
    t = re.sub(r"\\+[nrtvf]", " ", t)
    t = re.sub(r"[\r\n\t\v\f]+", " ", t)
    # Loai bo cac the [PDF], [HTML], [CITATION], [BOOK], [B], [DOC], v.v.
    t = re.sub(r"\[(?:pdf|html|citation|book|b|c|doc)\]", "", t, flags=re.I)
    t = re.sub(r"^\s*\[[a-z0-9]{1,10}\]\s*", "", t, flags=re.I)
    # Chuyen doi cac ky tu Hy Lap (α, β, γ, ω, μ...) sang chu tieng Anh (alpha, beta, ...)
    t = _GREEK_PATTERN.sub(lambda m: _GREEK_MAP[m.group(0)], t)
    # Xu ly d tieng Viet
    t = t.replace("đ", "d").replace("Đ", "d")
    # Chuan hoa Unicode NFKD (dua chi so tren/duoi ve so thuong, loai bo accents)
    t = unicodedata.normalize("NFKD", t)
    t = "".join(c for c in t if not unicodedata.combining(c))
    t = t.lower()
    # Chi giu lai thuan chu va so: loai bo dau phay, gach ngang, gach duoi, dau cham, space
    t = re.sub(r"[^a-z0-9]", "", t)
    return t


def _clean_search_title(title: str) -> str:
    """Strip HTML tags (e.g. <sub>, <sup>) and unescape entities for search queries."""
    if not title:
        return ""
    t = html_unescape(html_unescape(title))
    t = re.sub(r"</?(?:sub|sup|i|b|em|strong|span)[^>]*>", "", t, flags=re.I)
    t = re.sub(r"<[^>]+>", " ", t)
    t = re.sub(r"\s+", " ", t).strip()
    return re.sub(r"\.+$", "", t).strip()


def is_title_match(expected_title: str, candidate_title: str, threshold: float = 0.85) -> bool:
    """So sanh 2 title sau khi lam sach triet de:
    - Khop 100% (c1 == c2)
    - Prefix match / Substring match (ho tro truong hop title bi cat boi '...' hoac thieu subtitle)
    - Fuzzy match theo SequenceMatcher voi ty le >= threshold (mac dinh 0.85)
    """
    import difflib
    c1 = clean_title_for_comparison(expected_title)
    c2 = clean_title_for_comparison(candidate_title)
    if not c1 or not c2:
        return False
    if c1 == c2:
        return True
    min_len = min(len(c1), len(c2))
    # Neu 1 ben bi cat ngan / truncate boi '...'
    if min_len >= 15 and (c1.startswith(c2) or c2.startswith(c1)):
        return True
    # Substring match
    if min_len >= 25 and (c1 in c2 or c2 in c1):
        return True
    return difflib.SequenceMatcher(None, c1, c2).ratio() >= threshold


def _normalize_title_text(t: str) -> str:
    return clean_title_for_comparison(t)


def _is_scholar_title_match(query_title: str, candidate_title: str, threshold: float = 0.85) -> bool:
    return is_title_match(query_title, candidate_title, threshold=threshold)


def load_scholar_playwright_cookies() -> list[dict]:
    ck_file = Path(__file__).resolve().parent / "scholar_cookies.json"
    if not ck_file.exists():
        return []
    data = None
    for _ in range(3):
        try:
            data = json.loads(ck_file.read_text(encoding="utf-8"))
            break
        except Exception:
            time.sleep(0.1)
    if not data:
        return []
    try:
        same_site_map = {"lax": "Lax", "strict": "Strict", "no_restriction": "None", "unspecified": "None"}
        pw_cookies = []
        for c in data.get("cookies", []):
            domain = c.get("domain", ".google.com")
            pw_cookies.append({
                "name": c["name"],
                "value": c["value"],
                "domain": domain,
                "path": c.get("path", "/"),
                "httpOnly": c.get("httpOnly", False),
                "secure": c.get("secure", False),
                "sameSite": same_site_map.get(str(c.get("sameSite", "lax")).lower(), "Lax"),
            })
        return pw_cookies
    except Exception:
        return []


def _scholar_search_query(query: str) -> tuple[dict | None, str, float]:
    """Search Google Scholar via cloakbrowser (Direct IP), returning (result_dict, error_or_blocked, cookie_mtime)."""
    from urllib.parse import urlencode
    from bs4 import BeautifulSoup
    params = {"hl": "vi", "as_sdt": "0,5", "q": query, "btnG": ""}
    search_url = f"https://scholar.google.com/scholar?{urlencode(params)}"
    print(f"  [Scholar] Search URL: {search_url}")

    launch_kwargs = {"headless": True, "humanize": True, "geoip": True}

    ck_path = Path(__file__).resolve().parent / "scholar_cookies.json"
    used_mtime = ck_path.stat().st_mtime if ck_path.exists() else 0.0

    browser = None
    try:
        browser = safe_launch(**launch_kwargs)
        ctx = browser.new_context(
            no_viewport=True,
            accept_downloads=True,
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
        )
        user_cookies = load_scholar_playwright_cookies()
        if user_cookies:
            try:
                ctx.add_cookies(user_cookies)
            except Exception:
                pass
        page = ctx.new_page()
        page.goto(search_url, wait_until="domcontentloaded", timeout=45000)
        time.sleep(3)
        content = page.content()
        title = (page.title() or "").lower()
        content_lower = content.lower()
        if "recaptcha" in content_lower or "unusual traffic" in content_lower or "chứng minh bạn không phải" in content_lower or "chặn" in title:
            return None, "blocked", used_mtime

        soup = BeautifulSoup(content, "html.parser")
        items = soup.select(".gs_r.gs_or.gs_scl")
        if not items:
            if "không tìm thấy kết quả" in content_lower or "did not match any articles" in content_lower or "no results" in content_lower:
                return {"items": []}, "", used_mtime
            return None, "blocked", used_mtime

        results = []
        for item in items:
            title_link = item.select_one(".gs_rt a")
            pdf_link = item.select_one(".gs_or_ggsm a")
            title_text = item.select_one(".gs_rt")
            results.append({
                "title": title_text.text.strip() if title_text else "",
                "article_url": title_link["href"] if title_link and title_link.has_attr("href") else None,
                "pdf_url": pdf_link["href"] if pdf_link and pdf_link.has_attr("href") else None,
            })
        return {"items": results}, "", used_mtime
    except Exception as exc:
        err = str(exc)
        if any(w in err.lower() for w in ("timeout", "connection", "reset", "refused")):
            return None, "blocked", used_mtime
        return None, err, used_mtime
    finally:
        if browser is not None:
            try:
                browser.close()
            except Exception:
                pass


SCHOLAR_CONSECUTIVE_CAPTCHA_FAILURES = 0
MAX_CONSECUTIVE_CAPTCHA_FAILURES = 3
SCHOLAR_DISABLED_DUE_TO_CAPTCHA = False
SCHOLAR_SKIP_REASON_TEXT = "Bo qua Scholar tier vi giai captcha that bai 3 lan lien tiep"


def is_scholar_disabled_due_to_captcha() -> bool:
    return SCHOLAR_DISABLED_DUE_TO_CAPTCHA


def record_captcha_success() -> None:
    global SCHOLAR_CONSECUTIVE_CAPTCHA_FAILURES
    SCHOLAR_CONSECUTIVE_CAPTCHA_FAILURES = 0


def record_captcha_failure() -> bool:
    """Ghi nhan 1 lan giai captcha that bai.
    Tra ve True neu da dat nguong 3 lan va Scholar bi tat."""
    global SCHOLAR_CONSECUTIVE_CAPTCHA_FAILURES, SCHOLAR_DISABLED_DUE_TO_CAPTCHA
    SCHOLAR_CONSECUTIVE_CAPTCHA_FAILURES += 1
    print(f"  [Scholar] Giai captcha that bai {SCHOLAR_CONSECUTIVE_CAPTCHA_FAILURES}/{MAX_CONSECUTIVE_CAPTCHA_FAILURES} lan lien tiep.")
    if SCHOLAR_CONSECUTIVE_CAPTCHA_FAILURES >= MAX_CONSECUTIVE_CAPTCHA_FAILURES:
        SCHOLAR_DISABLED_DUE_TO_CAPTCHA = True
        print(f"  [Scholar] !!! DA THAT BAI GIAI CAPTCHA 3 LAN LIEN TIEP !!!")
        print(f"  [Scholar] Tu dong bo qua Scholar tier cho tat ca URL tiep theo.")
        return True
    return False


def scholar_download_fetch(entry: dict) -> tuple[bytes | None, str, str]:
    """Google Scholar tier fallback:
    - Chay Direct IP (khong dung proxy).
    - Query bang Title (hoac DOI neu khong co Title).
    - Check title khop (normalize HTML + dau cau, so sanh exact/contains + difflib ratio >= 0.88).
    - Retry neu gap captcha / rate limit.
    - Neu giai captcha that bai 3 lan lien tiep, tu dong bo qua Scholar tier.
    - Neu scholar tim thay ket qua khop, luon luu field `scholar_url` vao entry.
    - Thu download PDF tu link PDF tra ve tren Scholar.
    """
    if is_scholar_disabled_due_to_captcha():
        print(f"  [SCHOLAR SKIPPED] {SCHOLAR_SKIP_REASON_TEXT}")
        entry["scholar_skip_reason"] = SCHOLAR_SKIP_REASON_TEXT
        return None, "", SCHOLAR_SKIP_REASON_TEXT

    title = _clean_search_title((entry.get("title") or "").strip())
    doi = (entry.get("doi") or "").strip()
    query = title or doi
    if not query:
        return None, "", "scholar: missing title and DOI"

    max_attempts = 3
    res_data = None
    last_reason = ""

    for attempt in range(1, max_attempts + 1):
        if is_scholar_disabled_due_to_captcha():
            print(f"  [SCHOLAR SKIPPED] {SCHOLAR_SKIP_REASON_TEXT}")
            entry["scholar_skip_reason"] = SCHOLAR_SKIP_REASON_TEXT
            return None, "", SCHOLAR_SKIP_REASON_TEXT

        print(f"  [Scholar] Attempt {attempt}/{max_attempts} (direct IP)...")
        res_data, err, used_mtime = _scholar_search_query(query)
        if res_data is not None:
            break
        last_reason = err
        print(f"  [Scholar] Attempt {attempt} blocked/failed ({err})...")
        if err == "blocked":
            try:
                print("  [Scholar] Bi chan Captcha -> Kich hoat AI Captcha Agent de lay cookie...")
                agent_ok = solve_scholar_captcha_auto(headless=True)
                if agent_ok:
                    record_captcha_success()
                    print("  [Scholar] Da co cookie hop le moi! Thu lai search...")
                    continue
                else:
                    disabled = record_captcha_failure()
                    if disabled:
                        entry["scholar_skip_reason"] = SCHOLAR_SKIP_REASON_TEXT
                        return None, "", SCHOLAR_SKIP_REASON_TEXT
            except Exception as e:
                print(f"  [Scholar] AI Captcha Agent gap loi: {e}")
                disabled = record_captcha_failure()
                if disabled:
                    entry["scholar_skip_reason"] = SCHOLAR_SKIP_REASON_TEXT
                    return None, "", SCHOLAR_SKIP_REASON_TEXT
        time.sleep(3)


    if res_data is None:
        return None, "", f"scholar blocked after {max_attempts} attempts: {last_reason}"

    items = res_data.get("items", [])
    if not items:
        return None, "", "scholar: no results found"

    # Loc item khop voi title (neu co title)
    matched_item = None
    if title:
        for it in items:
            it_title = it.get("title") or ""
            if _is_scholar_title_match(title, it_title):
                matched_item = it
                break
        if not matched_item:
            cand_titles = [it.get("title", "") for it in items[:3]]
            print(f"  [Scholar] Results returned but title did not match query:")
            print(f"            Expected: {title[:75]}")
            print(f"            Found   : {cand_titles[0][:75] if cand_titles else '(none)'}")
            return None, "", "scholar: title mismatch"
    else:
        matched_item = items[0]

    art_url = matched_item.get("article_url") or ""
    pdf_cand = matched_item.get("pdf_url") or ""
    s_url = art_url or pdf_cand or ""

    # Luon luu scholar_url vao entry khi scholar tim duoc bai khop
    entry["scholar_url"] = s_url
    if pdf_cand:
        entry["scholar_pdf_url"] = pdf_cand
    print(f"  [Scholar] Matched paper -> scholar_url: {s_url}")

    if pdf_cand:
        print(f"  [Scholar] Downloading PDF candidate: {pdf_cand[:80]}...")
        cands_to_try = [pdf_cand]
        m_bs = re.search(r'/bitstreams/([0-9a-f-]{36})/download', pdf_cand, re.I)
        if m_bs:
            parts_bs = urlsplit(pdf_cand)
            cands_to_try.append(f"{parts_bs.scheme}://{parts_bs.netloc}/server/api/core/bitstreams/{m_bs.group(1)}/content")
        data, used_url, reason = curl_fetch(entry, cands_to_try)
        if data and is_valid_pdf(data):
            return data, used_url or pdf_cand, ""

    if art_url and art_url != pdf_cand:
        netloc = urlsplit(art_url).netloc
        domain_key, _, _ = route_domain(netloc)
        if domain_key and domain_key in DOMAIN_BUILDERS:
            sub_entry = dict(entry, resolve_url=art_url)
            builder = DOMAIN_BUILDERS[domain_key][1]
            sub_candidates = builder(sub_entry)
            if sub_candidates:
                data, used_url, reason = curl_fetch(sub_entry, sub_candidates)
                if data and is_valid_pdf(data):
                    return data, used_url, ""

    return None, s_url, "scholar: PDF not available or download failed"


# --------------------------------------------------------------------------- #
# Fetch: curl_cffi
# --------------------------------------------------------------------------- #

def _pdf_timeout(pdf_url: str) -> float:
    """PDF 10MB+ / tai qua proxy free thuong vuot 45s -> rieng host cham cho 300s."""
    slow_hosts = ("etd.ohiolink.edu", "osti.gov", "scholarworks.unist.ac.kr", "library.ndsu.edu", "theses.fr", "eprints.cmfri.org.in", "embrapa.br", "lakeheadu.ca")
    return 300 if any(h in (pdf_url or "") for h in slow_hosts) else REQUEST_TIMEOUT


def _curl_timeout(pdf_url: str) -> tuple[float, float]:
    """(connect_timeout, read_timeout): fail fast on dead hosts while keeping large PDF read timeout."""
    return (10, _pdf_timeout(pdf_url))


def curl_fetch(entry: dict, candidates: list[str], proxy_url: str | None = None) -> tuple[bytes | None, str, str]:
    if not candidates:
        return None, "", "no candidates"
    if proxy_url:
        session = create_curl_session_with_proxy(proxy_url)
    elif any(h in " ".join(candidates) for h in CHROME131_BLOCKED_HOSTS):
        session = create_curl_session(impersonate="chrome")
    else:
        session = create_curl_session()
    referer = entry.get("resolve_url") or (candidates[0] if candidates else "")
    if any("hrcak.srce.hr" in c for c in candidates) or "hrcak.srce.hr" in (referer or ""):
        h_cookies = load_hrcak_cookies()
        if h_cookies:
            session.cookies.update(h_cookies)
    # journalagent: referer GET với Accept: text/html bị IIS trả 406 làm hỏng session cookie
    # Bo qua pre-GET khi referer la candidate duy nhat hoac da tro thang toi PDF/purl (tranh tai 2 lan)
    skip_referer_warmup = (
        not referer
        or "journalagent.com" in referer
        or (len(candidates) == 1 and candidates[0] == referer)
        or referer.lower().endswith(".pdf")
        or "/servlets/purl/" in referer.lower()
    )
    if not skip_referer_warmup:
        try:
            r_ref = session.get(referer, timeout=15, headers={"Accept": "text/html,application/xhtml+xml"})
            if r_ref.status_code == 200 and is_valid_pdf(r_ref.content):
                return r_ref.content, referer, ""
        except Exception:
            pass

    expanded: list[str] = []
    for pdf_url in candidates:
        expanded.append(pdf_url)
        if "/doi/pdf/" in pdf_url or "/doi/epdf/" in pdf_url:
            pd = re.sub(r"/doi/(pdf|epdf)/", "/doi/pdfdirect/", pdf_url)
            if pd not in expanded:
                expanded.append(pd)
        # DSpace 7: /bitstreams/{uuid}/download tra HTML -> phai dung /server/api/.../content
        mds = re.match(r"(https?://[^/]+)/bitstreams/([0-9a-f-]{36})/download.*", pdf_url, re.I)
        if mds:
            dc = f"{mds.group(1)}/server/api/core/bitstreams/{mds.group(2)}/content"
            if dc not in expanded:
                expanded.append(dc)

    for pdf_url in expanded:
        # host SSL cert hỏng (missing intermediate) — impersonate curl bỏ verify, urllib làm backup
        if any(h in pdf_url.lower() for h in NO_VERIFY_HOSTS):
            try:
                start = time.perf_counter()
                resp = create_curl_session().get(
                    pdf_url,
                    headers={"Referer": referer, "Accept": "application/pdf,*/*;q=0.8"},
                    timeout=REQUEST_TIMEOUT,
                    allow_redirects=True,
                    verify=False,
                )
                elapsed_ms = (time.perf_counter() - start) * 1000
                print(f"  [curl-novrf] {elapsed_ms:.0f}ms | HTTP {resp.status_code} | {len(resp.content)}B | {pdf_url[:85]}")
                if resp.status_code == 200 and is_valid_pdf(resp.content):
                    return resp.content, pdf_url, ""
            except Exception as exc:
                print(f"  [curl-novrf] Error: {str(exc)[:70]}")
            try:
                import ssl
                import urllib.request
                ctx = ssl.create_default_context()
                ctx.check_hostname = False
                ctx.verify_mode = ssl.CERT_NONE
                req = urllib.request.Request(pdf_url, headers={"Referer": referer, "Accept": "application/pdf,*/*;q=0.8"})
                start = time.perf_counter()
                with urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT, context=ctx) as resp:
                    elapsed_ms = (time.perf_counter() - start) * 1000
                    data = resp.read()
                    print(f"  [urllib] {elapsed_ms:.0f}ms | HTTP {resp.status} | {len(data)}B | {pdf_url[:85]}")
                    if is_valid_pdf(data):
                        return data, pdf_url, ""
            except Exception as exc:
                print(f"  [urllib] Error: {str(exc)[:70]} | {pdf_url[:70]}")
            continue
        # iopscience: bot-check if Accept is PDF-only — use browser-like Accept
        accept = (
            "text/html,application/xhtml+xml,application/xml;q=0.9,application/pdf,*/*;q=0.8"
            if "iopscience.iop.org" in pdf_url.lower()
            else "application/pdf,*/*;q=0.8"
        )
        try:
            start = time.perf_counter()
            resp = session.get(
                pdf_url,
                headers={"Referer": referer, "Accept": accept},
                # etd.ohiolink.edu send_file: ~34MB tai ~180KB/s -> can >45s
                # osti/unist: PDF 7-11MB tai qua proxy/cham -> xem _pdf_timeout
                timeout=_curl_timeout(pdf_url),
                allow_redirects=True,
                verify=not proxy_url,
            )
            elapsed_ms = (time.perf_counter() - start) * 1000
            print(f"  [curl] {elapsed_ms:.0f}ms | HTTP {resp.status_code} | {len(resp.content)}B | {pdf_url[:85]}")
            if resp.status_code == 200 and is_valid_pdf(resp.content):
                return resp.content, pdf_url, ""
            if proxy_url and resp.status_code >= 500:
                raise RuntimeError(f"proxy HTTP {resp.status_code}")
            if resp.status_code != 200 and resp.status_code not in (404, 502, 504):
                try:
                    import requests as std_requests
                    headers = {"Referer": referer, "User-Agent": "Mozilla/5.0"}
                    req_cookies = load_hrcak_cookies() if "hrcak.srce.hr" in pdf_url else None
                    r_std = std_requests.get(pdf_url, headers=headers, cookies=req_cookies, timeout=_curl_timeout(pdf_url), allow_redirects=True)
                    if r_std.status_code == 200 and is_valid_pdf(r_std.content):
                        print(f"  [std-req] HTTP 200 | {len(r_std.content)}B | {pdf_url[:85]}")
                        return r_std.content, pdf_url, ""
                except Exception:
                    pass
        except Exception as exc:
            print(f"  [curl] Error: {str(exc)[:70]} | {pdf_url[:70]}")
            if proxy_url:
                retry_proxies = [p for p in [FALLBACK_PROXY, get_proxifly_proxy(), get_proxifly_proxy()] if p and p != proxy_url]
                for rpx in retry_proxies:
                    try:
                        r_sp = create_curl_session_with_proxy(rpx)
                        r_try = r_sp.get(
                            pdf_url,
                            headers={"Referer": referer, "Accept": accept},
                            timeout=(12, _pdf_timeout(pdf_url)),
                            allow_redirects=True,
                            verify=False,
                        )
                        print(f"  [curl-retry {rpx}] HTTP {r_try.status_code} | {len(r_try.content)}B | {pdf_url[:85]}")
                        if r_try.status_code == 200 and is_valid_pdf(r_try.content):
                            entry["proxy_url"] = rpx
                            return r_try.content, pdf_url, ""
                    except Exception:
                        continue
    return None, "", "curl download failed"


# --------------------------------------------------------------------------- #
# Fetch: cloakbrowser
# --------------------------------------------------------------------------- #

def _inpage_blob_download(
    page,
    pdf_url: str,
    filename: str = "article.pdf",
    fetch_timeout_ms: int = 25000,
    log_prefix: str = "cloakbrowser",
) -> bytes | None:
    """Fetch PDF via in-page fetch() and trigger download ONLY if bytes look like a valid PDF.

    Avoids hanging page.expect_download(timeout=45000) when fetch() returns 403/404/HTML.
    """
    try:
        meta = page.evaluate(
            """async ({url, timeoutMs, minSize}) => {
                const ctrl = new AbortController();
                const tid = setTimeout(() => ctrl.abort(), timeoutMs);
                try {
                    const resp = await fetch(url, {signal: ctrl.signal});
                    if (!resp.ok) {
                        return {ok: false, reason: 'http_' + resp.status};
                    }
                    const blob = await resp.blob();
                    if (blob.size <= minSize) {
                        return {ok: false, reason: 'too_small_' + blob.size};
                    }
                    const head = new TextDecoder('latin1').decode(
                        await blob.slice(0, 200).arrayBuffer()
                    );
                    if (!head.includes('%PDF')) {
                        return {ok: false, reason: 'not_pdf_' + blob.size};
                    }
                    window.__pendingPdfBlobUrl = URL.createObjectURL(blob);
                    return {ok: true, size: blob.size};
                } catch (err) {
                    return {ok: false, reason: String(err).slice(0, 60)};
                } finally {
                    clearTimeout(tid);
                }
            }""",
            {"url": pdf_url, "timeoutMs": fetch_timeout_ms, "minSize": MIN_PDF_SIZE},
        )
    except Exception as exc:
        print(f"  [{log_prefix}] in-page blob fetch failed: {str(exc)[:70]}")
        return None

    if not isinstance(meta, dict) or not meta.get("ok"):
        reason = meta.get("reason") if isinstance(meta, dict) else "unknown"
        print(f"  [{log_prefix}] in-page blob skipped ({reason}) | {pdf_url[:70]}")
        return None

    try:
        with page.expect_download(timeout=15000) as dl_info:
            page.evaluate(
                """(name) => {
                    const a = document.createElement('a');
                    a.href = window.__pendingPdfBlobUrl;
                    a.download = name;
                    document.body.appendChild(a);
                    a.click();
                    a.remove();
                }""",
                filename,
            )
        dl = dl_info.value
        dl_path = dl.path()
        if dl_path:
            dl_bytes = Path(dl_path).read_bytes()
            if is_valid_pdf(dl_bytes):
                print(f"  [{log_prefix}] in-page blob download OK | {len(dl_bytes)}B | {pdf_url[:80]}")
                return dl_bytes
    except Exception as e_blob:
        print(f"  [{log_prefix}] in-page blob download failed: {str(e_blob)[:70]}")
    finally:
        try:
            page.evaluate("""() => {
                if (window.__pendingPdfBlobUrl) {
                    URL.revokeObjectURL(window.__pendingPdfBlobUrl);
                    delete window.__pendingPdfBlobUrl;
                }
            }""")
        except Exception:
            pass
    return None


def cloakbrowser_fetch(entry: dict, candidates: list[str], proxy_url: str | None = None) -> tuple[bytes | None, str, str]:
    resolve_url = entry.get("resolve_url") or ""
    browser = None
    context = None
    paywall_detected = False
    try:
        try:
            browser = get_shared_browser(proxy_url)
            context = browser.new_context(no_viewport=True, accept_downloads=True)
        except Exception as be:
            if "event loop" in str(be).lower() or "closed" in str(be).lower():
                close_shared_browsers()
                browser = get_shared_browser(proxy_url)
                context = browser.new_context(no_viewport=True, accept_downloads=True)
            else:
                raise
        if "hrcak.srce.hr" in (resolve_url or "") or any("hrcak.srce.hr" in c for c in candidates):
            h_pw_cookies = load_hrcak_playwright_cookies()
            if h_pw_cookies:
                context.add_cookies(h_pw_cookies)
        page = context.new_page()
        pdf_intercepted = {}
        def on_response(res):
            try:
                if res.status != 200:
                    return
                ct = (res.headers.get("content-type") or "").lower()
                u = res.url or ""
                if "application/pdf" in ct or ".pdf" in u.lower():
                    b = res.body()
                    if is_valid_pdf(b):
                        pdf_intercepted["data"] = b
                        pdf_intercepted["url"] = u
            except Exception:
                pass
        page.on("response", on_response)

        nav_resp = None
        try:
            nav_resp = page.goto(resolve_url, timeout=45000, wait_until="domcontentloaded")
        except Exception as exc:
            if "data" in pdf_intercepted:
                print(f"  [cloakbrowser] Intercepted PDF during page.goto: {len(pdf_intercepted['data'])}B | {pdf_intercepted['url'][:80]}")
                return pdf_intercepted["data"], pdf_intercepted["url"], ""
            err_msg = str(exc)
            if "Download is starting" not in err_msg and "net::ERR_ABORTED" not in err_msg:
                print(f"  [cloakbrowser] goto failed (aborting): {err_msg[:75]}")
                return None, "", "goto timeout/unreachable"
            print(f"  [cloakbrowser] goto aborted/downloading (checking stream): {err_msg[:60]}")

        if nav_resp is not None and nav_resp.status in (502, 504) and "data" not in pdf_intercepted:
            title_low = (page.title() or "").lower()
            if not any(w in title_low for w in ("just a moment", "challenge", "chờ", "making sure", "anubis")):
                print(f"  [cloakbrowser] HTTP {nav_resp.status} gateway error (aborting)")
                return None, "", f"http {nav_resp.status}"

        try:
            for _ in range(20):
                title = (page.title() or "").lower()
                if not any(w in title for w in ("just a moment", "challenge", "chờ", "making sure", "anubis")):
                    break
                time.sleep(2)
            page.wait_for_load_state("networkidle", timeout=8000)
            time.sleep(BROWSER_WAIT_S)
        except Exception as exc:
            print(f"  [cloakbrowser] wait/networkidle error (still trying fetch): {str(exc)[:60]}")

        # Cho PDF stream hoan tat neu page la direct PDF viewer
        stream_wait_iters = 6 if (not candidates or ".pdf" in resolve_url.lower()) else 1
        for _ in range(stream_wait_iters):
            if "data" in pdf_intercepted:
                break
            time.sleep(1)

        if "data" in pdf_intercepted:
            print(f"  [cloakbrowser] Intercepted PDF directly during page.goto: {len(pdf_intercepted['data'])}B | {pdf_intercepted['url'][:80]}")
            return pdf_intercepted["data"], pdf_intercepted["url"], ""

        if not candidates or all(".pdf" not in c.lower() for c in candidates):
            try:
                html = page.content()
                if detect_paywall(html):
                    paywall_detected = True
                    print("  [cloakbrowser] PAYWALL detected in HTML")
                pdf_url = extract_citation_pdf_url(html)
                if pdf_url and pdf_url not in candidates:
                    candidates.append(pdf_url)
                    print(f"  [cloakbrowser] Extracted citation_pdf_url: {pdf_url[:85]}")
                for link in extract_pdf_hrefs(html, resolve_url):
                    if link not in candidates:
                        candidates.append(link)
            except Exception:
                pass

        expanded: list[str] = []
        for pdf_url in candidates:
            expanded.append(pdf_url)
            if "/doi/pdf/" in pdf_url or "/doi/epdf/" in pdf_url:
                pd = re.sub(r"/doi/(pdf|epdf)/", "/doi/pdfdirect/", pdf_url)
                if pd not in expanded:
                    expanded.append(pd)
            # DSpace 7: /bitstreams/{uuid}/download tra HTML -> phai dung /server/api/.../content
            mds = re.match(r"(https?://[^/]+)(/.*?)?/bitstreams/([0-9a-f-]{36})/download.*", pdf_url, re.I)
            if mds:
                dc = f"{mds.group(1)}{mds.group(2) or ''}/server/api/core/bitstreams/{mds.group(3)}/content"
                if dc not in expanded:
                    expanded.append(dc)

        retry_candidates: list[str] = []
        for pdf_url in expanded:
            keep_for_retry = True
            try:
                resp = context.request.get(pdf_url, timeout=_pdf_timeout(pdf_url) * 1000)
                body = resp.body()
                print(f"  [cloakbrowser] HTTP {resp.status} | {len(body) or 0}B | {pdf_url[:85]}")
                if resp.status == 200 and is_valid_pdf(body):
                    return body, pdf_url, ""
                if resp.status in (404, 410):
                    keep_for_retry = False
                elif resp.status == 200 and not is_valid_pdf(body):
                    try:
                        text = body.decode("utf-8", errors="replace")
                        if detect_paywall(text):
                            paywall_detected = True
                            keep_for_retry = False
                    except Exception:
                        pass
            except Exception as exc:
                print(f"  [cloakbrowser] Error: {str(exc)[:70]}")
            if keep_for_retry:
                retry_candidates.append(pdf_url)

        # In-page blob download fallback (solves Cloudflare blocking context.request)
        for pdf_url in retry_candidates:
            dl_bytes = _inpage_blob_download(page, pdf_url, filename="article.pdf", log_prefix="cloakbrowser")
            if dl_bytes is not None:
                return dl_bytes, pdf_url, ""

        if retry_candidates:
            print("  [cloakbrowser] context.request failed, switching to curl_cffi with browser cookies...")
            try:
                pw_cookies = context.cookies()
                cookie_dict = {c["name"]: c["value"] for c in pw_cookies}
                user_agent = page.evaluate("navigator.userAgent")
                print(f"  [cloakbrowser] {len(cookie_dict)} cookies | UA: {user_agent[:60]}")
                curl_session = create_curl_session()
                curl_session.cookies.update(cookie_dict)
                curl_session.headers.update({
                    "User-Agent": user_agent,
                    "Accept": "application/pdf,text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                    "Referer": resolve_url,
                })
                for pdf_url in retry_candidates:
                    try:
                        start = time.perf_counter()
                        resp = curl_session.get(pdf_url, timeout=_curl_timeout(pdf_url), allow_redirects=True)
                        elapsed_ms = (time.perf_counter() - start) * 1000
                        print(f"  [curl+ck] {elapsed_ms:.0f}ms | HTTP {resp.status_code} | {len(resp.content)}B | {pdf_url[:85]}")
                        if resp.status_code == 200 and is_valid_pdf(resp.content):
                            return resp.content, pdf_url, ""
                        if resp.status_code == 200 and not is_valid_pdf(resp.content):
                            try:
                                text = resp.content.decode("utf-8", errors="replace")
                                if detect_paywall(text):
                                    paywall_detected = True
                            except Exception:
                                pass
                    except Exception as exc:
                        print(f"  [curl+ck] Error: {str(exc)[:70]} | {pdf_url[:70]}")
            except Exception as exc:
                print(f"  [cloakbrowser] Error creating curl session: {str(exc)[:70]}")
    except Exception as exc:
        print(f"  [cloakbrowser] Error: {str(exc)[:80]}")
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass
    if paywall_detected:
        return None, "", "paywall"
    return None, "", "blocked"


# --------------------------------------------------------------------------- #
# Fetch: Springer (download event)
# --------------------------------------------------------------------------- #

def load_springer_cookies() -> list[dict]:
    ck_file = Path(__file__).resolve().parent / "springer_cookies.json"
    if not ck_file.exists():
        return []
    try:
        data = json.loads(ck_file.read_text(encoding="utf-8"))
        result = []
        for c in data["cookies"]:
            v = c["value"]
            if v.startswith('"') and v.endswith('"'):
                v = v[1:-1]
            result.append({"name": c["name"], "value": v, "domain": c["domain"], "path": c.get("path", "/")})
        return result
    except Exception:
        return []




def load_hrcak_playwright_cookies() -> list[dict]:
    ck_file = Path(__file__).resolve().parent / "hrcak_cookies.json"
    if not ck_file.exists():
        return []
    try:
        data = json.loads(ck_file.read_text(encoding="utf-8"))
        result = []
        for c in data.get("cookies", []):
            v = c["value"]
            if v.startswith('"') and v.endswith('"'):
                v = v[1:-1]
            result.append({"name": c["name"], "value": v, "domain": c.get("domain", ".srce.hr"), "path": c.get("path", "/")})
        return result
    except Exception:
        return []



def springer_download_fetch(entry: dict) -> tuple[bytes | None, str, str]:
    doi = (entry.get("doi") or "").strip()
    resolve_url = (entry.get("resolve_url") or "").strip()
    if doi.lower().endswith(".pdf"):
        doi = doi[:-4]
    if not doi:
        m = re.search(r"10\.\d{4,9}/[-._;()/:A-Za-z0-9]+", resolve_url)
        if m:
            doi = m.group(0)
            if doi.endswith(".pdf"):
                doi = doi[:-4]
            doi = doi.rstrip(".,;")
    browser = None
    paywall_detected = False
    if doi:
        article_url = f"https://link.springer.com/article/{doi}"
    elif "/content/pdf/" in resolve_url:
        article_url = resolve_url.replace("/content/pdf/", "/article/").rstrip(".pdf")
    else:
        article_url = resolve_url
    pdf_target = f"https://link.springer.com/content/pdf/{doi}.pdf" if doi else resolve_url

    print(f"  [springer] Article: {article_url[:80]}")
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True, accept_downloads=True)
        user_cookies = load_springer_cookies()
        if user_cookies:
            context.add_cookies(user_cookies)
            print(f"  [springer] {len(user_cookies)} user cookies loaded")
        page = context.new_page()
        print(f"  [springer] goto article...")
        try:
            page.goto(article_url, wait_until="domcontentloaded", timeout=40000)
        except Exception as e_goto:
            print(f"  [springer] goto error: {str(e_goto)[:60]}")

        # Wait for Fastly Challenge or Cloudflare Challenge to complete
        for _ in range(25):
            title = (page.title() or "").lower()
            if any(w in title for w in ("client challenge", "challenge", "just a moment", "loading")):
                page.wait_for_timeout(1000)
            else:
                break
        page.wait_for_timeout(1500)

        html = page.content()
        print(f"  [springer] Page: {len(html)}B | Title: {page.title()[:50]}")
        if detect_paywall(html):
            paywall_detected = True
            print("  [springer] PAYWALL detected in HTML")
        if "Download PDF" in html:
            print("  [springer] 'Download PDF' found -> open access")

        pdf_href = None
        for _ in range(20):
            try:
                el = page.query_selector('meta[name="citation_pdf_url"]')
                if el:
                    pdf_href = el.get_attribute("content")
                    if pdf_href:
                        break
                for sel in ["a[data-track-action='download pdf']", "a.c-pdf-download__link", "a[href*='content/pdf']"]:
                    btn = page.query_selector(sel)
                    if btn:
                        href = btn.get_attribute("href")
                        if href:
                            pdf_href = href
                            break
                if pdf_href:
                    break
            except Exception:
                pass
            page.wait_for_timeout(1000)

        if not pdf_href:
            pdf_href = pdf_target

        if pdf_href.startswith("/"):
            pdf_href = "https://link.springer.com" + pdf_href

        # 1. Direct download via context.request (uses clearance cookies when Fastly doesn't challenge /content/pdf)
        try:
            res = context.request.get(pdf_href, timeout=20000)
            body = res.body()
            if res.status == 200 and is_valid_pdf(body):
                print(f"  [springer] Downloaded via context.request | {len(body)}B | {pdf_href[:80]}")
                return body, pdf_href, ""
        except Exception as exc:
            print(f"  [springer] context.request error: {str(exc)[:60]}")

        # 2. Fallback to click download (avoid expect_download Waiter KeyError on late download/close
        #    and avoid calling download.path() inside pyee callback)
        dl_events = []
        inline_pdf = {}

        def on_download(download):
            dl_events.append(download)

        def on_response(res):
            try:
                if inline_pdf:
                    return
                if res.status == 200 and "application/pdf" in (res.headers.get("content-type") or "").lower():
                    b_data = res.body()
                    if is_valid_pdf(b_data):
                        inline_pdf["data"] = b_data
                        inline_pdf["url"] = res.url
            except Exception:
                pass

        page.on("download", on_download)
        page.on("response", on_response)
        context.on("page", lambda p: (p.on("download", on_download), p.on("response", on_response)))

        def _wait_for_download(max_wait_s: int = 60) -> tuple[bytes | None, str]:
            steps = max_wait_s * 2
            for _ in range(steps):
                while dl_events:
                    dl = dl_events.pop(0)
                    try:
                        dl_path = dl.path()
                        if dl_path:
                            data = Path(dl_path).read_bytes()
                            if is_valid_pdf(data):
                                print(f"  [springer] Download: {dl.suggested_filename} | {len(data)}B")
                                return data, dl.url or pdf_href
                    except Exception as e_dl:
                        print(f"  [springer] Download read error: {str(e_dl)[:60]}")
                if "data" in inline_pdf:
                    data = inline_pdf["data"]
                    print(f"  [springer] Inline PDF response | {len(data)}B")
                    return data, inline_pdf.get("url") or pdf_href
                page.wait_for_timeout(500)
            return None, ""

        clicked = False
        try:
            btn = None
            for sel in ["a[data-track-action='download pdf']", "a.c-pdf-download__link", "a[href*='content/pdf']"]:
                btns = page.query_selector_all(sel)
                for b in btns:
                    try:
                        if b.is_visible():
                            btn = b
                            break
                    except Exception:
                        pass
                if btn is None and btns:
                    btn = btns[0]
                if btn:
                    break
            if btn:
                try:
                    btn.click(timeout=15000)
                except Exception:
                    btn.click(force=True, timeout=15000)
                clicked = True
                data, final_url = _wait_for_download(max_wait_s=60)
                if data and is_valid_pdf(data):
                    return data, final_url, ""
        except Exception as exc:
            print(f"  [springer] Click download error: {str(exc)[:60]}")

        # 3. Fallback: navigate directly to pdf_href if click didn't trigger download
        if not inline_pdf and pdf_href and (not clicked or page.url != pdf_href):
            try:
                try:
                    page.goto(pdf_href, wait_until="domcontentloaded", timeout=45000)
                except Exception:
                    pass
                data, final_url = _wait_for_download(max_wait_s=45)
                if data and is_valid_pdf(data):
                    return data, final_url, ""
            except Exception as exc:
                print(f"  [springer] Direct goto PDF error: {str(exc)[:60]}")

        return None, "", "paywall" if paywall_detected else "blocked"
    except Exception as exc:
        print(f"  [springer] Error: {str(exc)[:80]}")
        return None, "", "blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass
# --------------------------------------------------------------------------- #
# Fetch: MDPI (download event)
# --------------------------------------------------------------------------- #

def hku_download_fetch(entry: dict) -> tuple[bytes | None, str, str]:
    """HKU Scholars Hub (hub.hku.hk) fetcher with Cloudflare bypass.
    1. Open handle page via cloakbrowser, solve Cloudflare challenge.
    2. Extract local bitstream link or meta citation_pdf_url.
    3. If metadata-only CRIS record (no local file), extract DOI and title,
       then resolve external publisher PDF (e.g. Wiley).
    """
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return None, "", "no url"

    browser = None
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True, accept_downloads=True)
        page = context.new_page()

        pdf_intercepted = {}
        def on_response(res):
            try:
                ct = (res.headers.get("content-type") or "").lower()
                if "application/pdf" in ct or ".pdf" in res.url.lower():
                    b_data = res.body()
                    if is_valid_pdf(b_data):
                        pdf_intercepted["data"] = b_data
                        pdf_intercepted["url"] = res.url
            except Exception:
                pass

        page.on("response", on_response)

        print(f"  [hku] Loading HKU page: {url[:80]}...")
        try:
            page.goto(url, timeout=40000)
        except Exception as eg:
            print(f"  [hku] goto error: {str(eg)[:60]}")

        for _ in range(25):
            title = (page.title() or "").lower()
            if any(w in title for w in ("just a moment", "challenge", "chờ", "making sure", "anubis", "attention required")):
                time.sleep(2)
                continue
            if "hku scholars hub" in title or (len(title) > 0 and title != "hub.hku.hk"):
                break
            time.sleep(2)

        time.sleep(2)
        if "data" in pdf_intercepted:
            return pdf_intercepted["data"], pdf_intercepted["url"], ""

        html = page.content()
        soup = BeautifulSoup(html, "html.parser")

        if not entry.get("title") and page.title():
            t = page.title()
            if "HKU Scholars Hub:" in t:
                t = t.split("HKU Scholars Hub:", 1)[1].strip()
            entry["title"] = t

        # 1. Local bitstream links
        bitstream_links = []
        meta_pdf = soup.find("meta", {"name": "citation_pdf_url"})
        if meta_pdf and meta_pdf.get("content"):
            bitstream_links.append(meta_pdf["content"])

        for a in soup.find_all("a", href=True):
            href = a["href"]
            if "/bitstream/" in href.lower() or href.lower().endswith(".pdf"):
                bitstream_links.append(urljoin(page.url, href))

        for link in bitstream_links:
            try:
                res = context.request.get(link, timeout=60000)
                if res.status == 200 and is_valid_pdf(res.body()):
                    return res.body(), link, ""
            except Exception:
                pass

        # 2. Metadata-only record: extract DOI
        doi = (entry.get("doi") or "").strip()
        if not doi:
            for m in soup.find_all("meta"):
                name = (m.get("name") or "").lower()
                val = (m.get("content") or "").strip()
                if "identifier" in name and "10." in val:
                    m_doi = re.search(r"10\.\d{4,9}/[-._;()/:A-Za-z0-9]+", val)
                    if m_doi:
                        doi = m_doi.group(0).rstrip(".,;")
                        break
        if not doi:
            for a in soup.find_all("a", href=True):
                href = a["href"]
                if "doi.org" in href:
                    m_doi = re.search(r"10\.\d{4,9}/[-._;()/:A-Za-z0-9]+", href)
                    if m_doi:
                        doi = m_doi.group(0).rstrip(".,;")
                        break

        if doi:
            if doi.lower().endswith(".pdf"):
                doi = doi[:-4]
            entry["doi"] = doi
            print(f"  [hku] Extracted publisher DOI: {doi}")

            if "10.1002/" in doi:
                wiley_url = f"https://onlinelibrary.wiley.com/doi/{doi}"
                print(f"  [hku] Resolving Wiley publisher: {wiley_url[:80]}...")
                try:
                    page.goto(wiley_url, timeout=40000)
                    for _ in range(25):
                        t = (page.title() or "").lower()
                        if any(w in t for w in ("just a moment", "chờ", "challenge", "making sure", "attention required")):
                            time.sleep(2)
                        else:
                            break
                    time.sleep(2)

                    w_soup = BeautifulSoup(page.content(), "html.parser")
                    w_meta = w_soup.find("meta", {"name": "citation_pdf_url"})
                    candidates = []
                    if w_meta and w_meta.get("content"):
                        candidates.append(w_meta["content"])
                    candidates.append(f"https://onlinelibrary.wiley.com/doi/pdfdirect/{doi}")
                    candidates.append(f"https://onlinelibrary.wiley.com/doi/pdf/{doi}")

                    for cand in candidates:
                        try:
                            res = context.request.get(cand, timeout=60000)
                            if res.status == 200 and is_valid_pdf(res.body()):
                                print(f"  [hku] Downloaded publisher PDF | {len(res.body())}B | {cand[:80]}")
                                return res.body(), cand, ""
                        except Exception:
                            pass
                except Exception as ew:
                    print(f"  [hku] Wiley resolve error: {str(ew)[:60]}")

        return None, "", "no bitstreams or publisher pdf"
    except Exception as exc:
        print(f"  [hku] Error: {str(exc)[:80]}")
        return None, "", "blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def mdpi_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "blocked"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True, accept_downloads=True)
        page = context.new_page()
        # goto bai viet, khong phai endpoint /pdf: /pdf tra Akamai interstitial +
        # Content-Disposition attachment nen page.goto treo het timeout
        landing = re.sub(r"/pdf(?:[/?#].*)?$", "", url.rstrip("/"))
        page.goto(landing or url, wait_until="domcontentloaded", timeout=REQUEST_TIMEOUT * 1000)
        for _ in range(20):
            t = (page.title() or "").lower()
            if "just a moment" in t or "challenge" in t or "chờ" in t:
                time.sleep(3)
            else:
                break
        time.sleep(3)
        links = page.eval_on_selector_all("a[href*='/pdf']", "els => els.map(e => e.href)")
        pdf_url = links[0] if links else url
        print(f"  MDPI PDF URL: {pdf_url[:80]}")
        # cookie ak_bmsc da lay duoc tu trang bai -> ctx.request lay PDF truc tiep
        try:
            resp = context.request.get(pdf_url, timeout=REQUEST_TIMEOUT * 1000)
            d = resp.body() or b""
            if is_valid_pdf(d):
                return d, pdf_url, "success"
            print(f"  MDPI ctx.request: HTTP {resp.status} {len(d)}B khong phai PDF")
        except Exception as e:
            print(f"  MDPI ctx.request error: {str(e)[:80]}")
        try:
            with page.expect_download(timeout=60000) as dl_info:
                try:
                    page.goto(pdf_url, timeout=REQUEST_TIMEOUT * 1000, wait_until="load")
                except Exception:
                    pass
            dl = dl_info.value
            dl_path = dl.path()
            if dl_path:
                d = Path(dl_path).read_bytes()
                if d[:4] == b"%PDF":
                    return d, pdf_url, "success"
        except Exception as e:
            print(f"  MDPI download error: {str(e)[:80]}")
        return None, None, "blocked"
    except Exception as e:
        print(f"  MDPI browser error: {str(e)[:100]}")
        return None, None, "blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


# --------------------------------------------------------------------------- #
# Fetch: PJPS
# --------------------------------------------------------------------------- #

CITATION_PDF_RE = re.compile(r'<meta\s+name="citation_pdf_url"\s+content="([^"]+)"', re.IGNORECASE)
PDF_LINK_RE = re.compile(r'href=["\']([^"\']*?(?:/pdf/|/download/|\.pdf)[^"\']*?)["\']', re.IGNORECASE)


def _extract_pdf_links_from_html(html: str, base_url: str) -> list[str]:
    links = []
    for m in CITATION_PDF_RE.finditer(html):
        url = m.group(1).strip()
        if url and url not in links:
            links.append(url)
    for m in PDF_LINK_RE.finditer(html):
        href = m.group(1)
        absolute = urljoin(base_url, href)
        if absolute not in links:
            links.append(absolute)
    return links


def pjps_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    resolve_url = (entry.get("resolve_url") or "").strip()
    if not resolve_url:
        return None, None, "blocked"
    try:
        session = cffi_requests.Session(impersonate="chrome131")
        session.headers.update({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
            "Accept-Language": "en-US,en;q=0.9",
        })
        resp = session.get(resolve_url, headers={"Accept": "text/html,application/xhtml+xml"}, timeout=REQUEST_TIMEOUT, allow_redirects=True)
        print(f"  [PJPS] page {resp.status_code} | {len(resp.content)}B")
        if resp.status_code == 200 and is_valid_pdf(resp.content):
            return resp.content, resolve_url, ""
        if resp.status_code != 200:
            return None, None, f"article page HTTP {resp.status_code}"
        html = resp.text
        pdf_links = _extract_pdf_links_from_html(html, resolve_url)
        if pdf_links:
            print(f"  [PJPS] Found {len(pdf_links)} PDF links")
        for pdf_url in pdf_links[:5]:
            try:
                r = session.get(pdf_url, headers={"Referer": resolve_url, "Accept": "application/pdf,*/*;q=0.8"}, timeout=REQUEST_TIMEOUT, allow_redirects=True)
                print(f"  [PJPS] PDF {r.status_code} | {len(r.content)}B | {pdf_url[:70]}")
                if r.status_code == 200 and is_valid_pdf(r.content):
                    return r.content, pdf_url, ""
            except Exception as e:
                print(f"  [PJPS] PDF error: {str(e)[:50]}")
        return None, None, "no PDF found"
    except Exception as e:
        print(f"  [PJPS] Error: {str(e)[:80]}")
        return None, None, "blocked"


def weko3_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    resolve_url = (entry.get("resolve_url") or "").strip()
    if not resolve_url:
        return None, None, "no resolve_url"
    px = entry.get("proxy_url") or KOREASCIENCE_PROXY
    entry["proxy_url"] = px
    try:
        session = cffi_requests.Session()
        session.proxies = {"http": px, "https": px}
        if ".pdf" in resolve_url.lower():
            pdf_urls = [resolve_url]
        else:
            resp = session.get(resolve_url, timeout=REQUEST_TIMEOUT, allow_redirects=True, verify=False)
            if resp.status_code == 200 and is_valid_pdf(resp.content):
                return resp.content, resolve_url, ""
            if resp.status_code != 200:
                return None, None, f"HTTP {resp.status_code}"
            pdf_urls = []
            m = extract_citation_pdf_url(resp.text)
            if m:
                pdf_urls.append(urljoin(resp.url, m))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in pdf_urls:
                    pdf_urls.append(link)

        for pdf_url in pdf_urls:
            r = session.get(pdf_url, timeout=180, allow_redirects=True, verify=False)
            if r.status_code == 200 and is_valid_pdf(r.content):
                return r.content, pdf_url, ""
        return None, None, "no valid pdf"
    except Exception as e:
        return None, None, str(e)


def pure_cf_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "no resolve_url"
    try:
        session = create_curl_session()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        pdf_urls = []
        if resp.status_code == 200:
            m = extract_citation_pdf_url(resp.text)
            if m:
                pdf_urls.append(urljoin(resp.url, m))
            for link in extract_pdf_hrefs(resp.text, resp.url):
                if link not in pdf_urls and "/files/" in link:
                    pdf_urls.append(link)
        if not pdf_urls:
            return None, None, "pure: no pdf url found"

        pdf_url = pdf_urls[0]
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        try:
            page.goto(pdf_url, wait_until="domcontentloaded", timeout=40000)
        except Exception:
            pass
        for _ in range(15):
            time.sleep(2)
            try:
                cf = page.frame_locator('iframe[src*="challenges.cloudflare.com"]').first
                cf.locator("input").first.click(timeout=2000)
            except Exception:
                pass
            title = (page.title() or "").lower()
            if "just a moment" not in title and "chờ" not in title and "attention required" not in title:
                break
        r = context.request.get(pdf_url)
        body = r.body() or b""
        if r.status == 200 and is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, f"HTTP {r.status}"
    except Exception as e:
        return None, None, str(e)


def _unicamp_download_curl(download_url: str) -> tuple[bytes | None, str, str]:
    try:
        session = create_curl_session()
        r1 = session.get(download_url, verify=False, timeout=30)
        if is_valid_pdf(r1.content):
            return r1.content, download_url, ""
        m_token = re.search(r"window\.AntiForgeryToken\s*=\s*['\"]([^'\"]+)['\"]", r1.text)
        if m_token:
            token = m_token.group(1)
            time.sleep(3.5)
            headers = {
                "RequestVerificationToken": token,
                "X-Requested-With": "XMLHttpRequest",
                "Referer": download_url,
            }
            session.post("https://repositorio.unicamp.br/acervo/validaacessodetalhe",
                         headers=headers, verify=False, timeout=30)
            r3 = session.get(download_url, verify=False, stream=True, timeout=600)
            chunks = []
            for chunk in r3.iter_content(chunk_size=131072):
                if chunk:
                    chunks.append(chunk)
            body = b"".join(chunks)
            if is_valid_pdf(body):
                return body, download_url, ""
    except Exception as e:
        print(f"  [unicamp] curl error: {e}")
    return None, download_url, "unicamp: curl failed"


def unicamp_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "no resolve_url"

    if "Download" in url and "codigoArquivo" in url:
        body, pdf_url, reason = _unicamp_download_curl(url)
        if body and is_valid_pdf(body):
            return body, pdf_url, ""

    try:
        session = create_curl_session()
        resp = session.get(url, verify=False, timeout=30)
        if resp.status_code == 200:
            for m in re.finditer(r'href=["\']([^"\']*[Dd]ownload[^"\']*codigoArquivo=[^"\']*)["\']', resp.text):
                dl_url = urljoin(resp.url, html_unescape(m.group(1)))
                body, pdf_url, reason = _unicamp_download_curl(dl_url)
                if body and is_valid_pdf(body):
                    return body, pdf_url, ""
    except Exception:
        pass

    try:
        browser = get_shared_browser()
        ctx = browser.new_context(no_viewport=True)
        page = ctx.new_page()
        page.goto(url, timeout=45000)
        page.wait_for_selector("a[href*=Download]", timeout=30000)
        pdf_urls = []
        for a in page.locator("a[href*=Download]").all():
            href = a.get_attribute("href")
            if href:
                pdf_urls.append(urljoin(page.url, href))
        for pdf_url in pdf_urls:
            body, p_url, _ = _unicamp_download_curl(pdf_url)
            if body and is_valid_pdf(body):
                return body, p_url, ""
            r = ctx.request.get(pdf_url, timeout=60000)
            body = r.body() or b""
            if r.status == 200 and is_valid_pdf(body):
                return body, pdf_url, ""
        return None, None, "unicamp: no pdf found"
    except Exception as e:
        return None, None, str(e)


def snu_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "no resolve_url"
    try:
        session = create_curl_session()
        candidates = [url] if ".pdf" in url.lower() else build_candidates_ds_js(entry)
        for pdf_url in candidates:
            r = _fetch_js_challenge(session, pdf_url, timeout=300)
            if r.status_code == 200 and is_valid_pdf(r.content):
                return r.content, pdf_url, ""
        return None, None, "snu: no valid pdf"
    except Exception as e:
        return None, None, str(e)


def csic_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """digital.csic.es: solve Anubis PoW on landing page, then download PDF using the same session."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "no resolve_url"
    import hashlib, json as _json, urllib.parse as _up
    px = entry.get("proxy_url")
    if not px and "csic.es" in url:
        px = _pick_osti_proxy(url)
        if px:
            entry["proxy_url"] = px
    try:
        session = create_curl_session_with_proxy(px) if px else create_curl_session()
        host = urlsplit(url).netloc.lower()
        resp = session.get(url, timeout=30, allow_redirects=True, verify=False)
        m = re.search(
            r'<script id="anubis_challenge" type="application/json">(.*?)</script>',
            resp.text or "", re.S,
        )
        if not m:
            text2 = resp.text or ""
            candidates = []
            pdf_url = extract_citation_pdf_url(text2)
            if pdf_url:
                candidates.append(urljoin(resp.url, pdf_url))
            for link in extract_pdf_hrefs(text2, resp.url):
                if link not in candidates:
                    candidates.append(link)
            for cand in candidates:
                r_pdf = session.get(cand, timeout=60, verify=False)
                if r_pdf.status_code == 200 and is_valid_pdf(r_pdf.content):
                    return r_pdf.content, cand, ""
            return None, None, "anubis challenge not found"
        challenge = _json.loads(m.group(1))
        chal = challenge.get("challenge") or {}
        rules = challenge.get("rules") or {}
        difficulty = rules.get("difficulty", 2)
        chal_id = chal.get("id", "")
        random_data = chal.get("randomData", "")
        prefix = 0
        while True:
            h = hashlib.sha256((random_data + str(prefix)).encode()).digest()
            if all(b == 0 for b in h[:difficulty]):
                break
            prefix += 1
        pass_url = (
            f"https://{host}/.within.website/x/cmd/anubis/api/pass-challenge"
            f"?id={chal_id}"
            f"&response={h.hex()}"
            f"&nonce={prefix}"
            f"&redir={_up.quote(url)}"
            f"&elapsedTime=0"
        )
        s = session.get(pass_url, timeout=30, verify=False, allow_redirects=False)
        if s.status_code in (200, 302):
            resp2 = session.get(s.headers.get("Location", url), timeout=60, allow_redirects=True, verify=False)
            text2 = resp2.text or ""
            candidates = []
            pdf_url = extract_citation_pdf_url(text2)
            if pdf_url:
                candidates.append(urljoin(resp2.url, pdf_url))
            for link in extract_pdf_hrefs(text2, resp2.url):
                if link not in candidates:
                    candidates.append(link)
            for cand in candidates:
                r_pdf = session.get(cand, timeout=60, verify=False)
                if r_pdf.status_code == 200 and is_valid_pdf(r_pdf.content):
                    return r_pdf.content, cand, ""
        return None, None, "anubis: failed to get pdf"
    except Exception as e:
        return None, None, str(e)



# --------------------------------------------------------------------------- #
# Fetch: OUP
# --------------------------------------------------------------------------- #

OUP_CHALLENGE_WAIT_S = 45
OUP_MAX_REFRESH = 1
OUP_REQUEST_TIMEOUT_MS = 35_000
ARTICLE_PDF_RE = re.compile(r'https?://academic\.oup\.com/[^"\'<>\s]+?/article-pdf/[^"\'<>\s]+?\.pdf')
ARTICLE_PATH_RE = re.compile(r"/(?P<journal>[a-z0-9]+)/article/(?P<vol>\d+)/(?P<issue>[^/]+)/(?P<eloc>\d+)")


def normalize_oup_url(url: str) -> str:
    parts = urlsplit(url)
    path = parts.path.rstrip("/")
    if "/article/" in path and not path.endswith(".pdf"):
        path = path + ".pdf"
    from urllib.parse import urlunsplit
    return urlunsplit((parts.scheme, parts.netloc, path, parts.query, ""))


def _oup_wait_clearance(context, page, got: dict | None = None) -> bool | str:
    for waited in range(0, OUP_CHALLENGE_WAIT_S, 2):
        if got and "data" in got:
            return True
        try:
            names = {c["name"] for c in context.cookies()}
            title = (page.title() or "").lower()
            url = page.url
            challenge = (
                not title
                or title.startswith("loading ")
                or any(c in title for c in _CF_CHALLENGE_TITLES)
            )
            is_governor = "crawlprevention" in url or "governor" in url
            if is_governor and "cf_clearance" in names:
                return "reload"
            if not challenge and not is_governor and ("cf_clearance" in names or "academic.oup.com" in url or "watermark" in url):
                if waited > 0:
                    print(f"  [OUP] clearance after {waited}s")
                return True
            if challenge:
                _click_cf_turnstile_bbox(page)
        except Exception:
            pass
        time.sleep(2)
    return False


def oup_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    raw_url = (entry.get("resolve_url") or "").strip()
    if "journal.csj.jp" in raw_url.lower():
        csj_cands = build_candidates_csj(entry)
        resolve_url = csj_cands[0] if csj_cands else raw_url
    else:
        resolve_url = re.sub(r"\?__cf_chl_rt_tk=.*$", "", raw_url)
    if not resolve_url:
        return None, None, "blocked"
    proxy_list: list[str | None] = [entry.get("proxy_url")] if entry.get("proxy_url") else [None]
    if FALLBACK_PROXY and FALLBACK_PROXY not in proxy_list:
        proxy_list.append(FALLBACK_PROXY)
    for cur_px in proxy_list:
        context = None
        try:
            browser = get_shared_browser(cur_px)
            context = browser.new_context(no_viewport=True)
            page = context.new_page()
            got: dict[str, object] = {}

            def _on_oup_resp(res):
                try:
                    if res.status != 200:
                        return
                    ct = (res.headers.get("content-type") or "").lower()
                    if "application/pdf" in ct or "watermark" in (res.url or "").lower():
                        bb = res.body()
                        if is_valid_pdf(bb):
                            got["data"] = bb
                            got["url"] = res.url
                except Exception:
                    pass

            page.on("response", _on_oup_resp)
            try:
                page.goto(resolve_url, timeout=35000, wait_until="domcontentloaded")
            except Exception:
                pass
            cleared = False
            for attempt in range(3):
                result = _oup_wait_clearance(context, page, got)
                if "data" in got:
                    return got["data"], str(got.get("url") or resolve_url), ""  # type: ignore[return-value]
                if result is True:
                    cleared = True
                    break
                if result == "reload":
                    print(f"  [OUP] Governor redirect ({'direct' if not cur_px else cur_px}), reload article (attempt {attempt+1})")
                    try:
                        page.goto(resolve_url, timeout=35000, wait_until="domcontentloaded")
                    except Exception:
                        pass
                    time.sleep(2)
                    continue
                break
            if not cleared:
                continue
            if "data" in got:
                return got["data"], str(got.get("url") or resolve_url), ""  # type: ignore[return-value]
            try:
                page.wait_for_load_state("networkidle", timeout=8000)
            except Exception:
                pass
            html = page.content()
            m = ARTICLE_PDF_RE.search(html)
            article_pdf_url = m.group(0) if m else extract_citation_pdf_url(html)
            if not article_pdf_url:
                m2 = ARTICLE_PATH_RE.search(page.url or resolve_url)
                if m2:
                    article_pdf_url = (f"https://academic.oup.com/{m2.group('journal')}/article-pdf/"
                                       f"{m2.group('vol')}/{m2.group('issue')}/{m2.group('eloc')}")
            candidates = []
            doi_url = entry.get("doi_url")
            if article_pdf_url:
                candidates.append(urljoin(page.url, article_pdf_url))
            if doi_url:
                candidates.append(doi_url + "?download=1")
            candidates.append(resolve_url + "?download=1")
            candidates.append(normalize_oup_url(resolve_url))
            candidates.append(resolve_url)
            candidates = list(dict.fromkeys(candidates))
            for refresh in range(OUP_MAX_REFRESH + 1):
                if refresh > 0:
                    print(f"  [OUP] REFRESH {refresh}/{OUP_MAX_REFRESH}")
                    try:
                        page.goto(resolve_url, timeout=35000, wait_until="domcontentloaded")
                    except Exception:
                        pass
                    result = _oup_wait_clearance(context, page, got)
                    if "data" in got:
                        return got["data"], str(got.get("url") or resolve_url), ""  # type: ignore[return-value]
                    if result is not True:
                        continue
                    try:
                        page.wait_for_load_state("networkidle", timeout=8000)
                    except Exception:
                        pass
                    html = page.content()
                    m = ARTICLE_PDF_RE.search(html)
                    new_pdf = m.group(0) if m else extract_citation_pdf_url(html)
                    if new_pdf:
                        new_pdf = urljoin(page.url, new_pdf)
                        if new_pdf not in candidates:
                            candidates.insert(0, new_pdf)
                saw_403 = False
                for cand in candidates:
                    try:
                        resp = context.request.get(cand, timeout=OUP_REQUEST_TIMEOUT_MS)
                        body = resp.body()
                        ct = (resp.headers.get("content-type") or "").lower()
                        is_pdf = body[:4] == b"%PDF" or "application/pdf" in ct
                        print(f"  [OUP] [{resp.status}] {len(body):>8}B | PDF: {is_pdf} | {cand[:70]}")
                        if resp.status == 200 and is_pdf and len(body) > MIN_PDF_SIZE:
                            return body, cand, ""
                        if resp.status == 403:
                            saw_403 = True
                    except Exception as e:
                        print(f"  [OUP] ERR: {str(e)[:50]} | {cand[:60]}")
                if not saw_403:
                    break
        except Exception as e:
            print(f"  [OUP] Error: {str(e)[:80]}")
        finally:
            if context:
                try:
                    context.close()
                except Exception:
                    pass
    return None, None, "cf challenge failed"


# --------------------------------------------------------------------------- #
# Fetch: SPGYKJ
# --------------------------------------------------------------------------- #

def spgykj_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    url = (entry.get("resolve_url") or "").strip()
    doi = (entry.get("doi") or "").strip()
    if not url:
        return None, None, "blocked"
    if "chndoi.org" in url:
        try:
            s0 = create_curl_session()
            r0 = s0.get(url, timeout=REQUEST_TIMEOUT, allow_redirects=True)
            m = re.search(r'href=["\'](https?://www\.spgykj\.com/[^"\']+)["\']', r0.text, re.I)
            if m:
                url = m.group(1)
                entry["resolve_url"] = url
                print(f"  [SPGYKJ] Resolved chndoi -> {url[:60]}")
            else:
                return None, None, "chndoi resolve failed"
        except Exception as e:
            print(f"  [SPGYKJ] chndoi err: {str(e)[:60]}")
            return None, None, "chndoi resolve failed"
    try:
        s = create_curl_session()
        r = s.get(url, timeout=REQUEST_TIMEOUT, allow_redirects=True)
        if r.status_code != 200:
            return None, None, f"http {r.status_code}"
        html = r.text
        pdf_links = re.findall(r'href=["\']([^"\']*\.pdf[^"\']*)["\']', html, re.I)
        pdf_links = [l for l in pdf_links if not l.startswith("{{") and "preview" not in l]
        if not pdf_links:
            return None, None, "no pdf link"
        for link in pdf_links[:3]:
            pdf_url = link if link.startswith("http") else f"https://www.spgykj.com{link}"
            try:
                r2 = s.get(pdf_url, timeout=REQUEST_TIMEOUT, allow_redirects=True, headers={"Referer": url})
                if r2.status_code == 200 and r2.content[:4] == b"%PDF":
                    return r2.content, pdf_url, "success"
            except Exception:
                continue
        return None, None, "pdf download failed"
    except Exception as e:
        print(f"  [SPGYKJ] Error: {str(e)[:80]}")
        return None, None, "blocked"


# --------------------------------------------------------------------------- #
# Fetch: OmicsOnline
# --------------------------------------------------------------------------- #

def omicsonline_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "blocked"
    try:
        s = create_curl_session()
        r = s.get(url, timeout=REQUEST_TIMEOUT, allow_redirects=True)
        if r.status_code != 200:
            return None, None, f"http {r.status_code}"
        html = r.text
        m = re.search(r'<meta[^>]*name=["\']citation_pdf_url["\'][^>]*content=["\']([^"\']+)["\']', html, re.I)
        pdf_url = m.group(1) if m else None
        if not pdf_url:
            links = re.findall(r'href=["\']([^"\']*\.pdf[^"\']*)["\']', html, re.I)
            pdf_url = links[0] if links else None
        if not pdf_url:
            return None, None, "no pdf link"
        pdf_url_full = pdf_url if pdf_url.startswith("http") else f"https://www.omicsonline.org{pdf_url}"
        r2 = s.get(pdf_url_full, timeout=REQUEST_TIMEOUT, allow_redirects=True, headers={"Referer": url})
        if r2.status_code == 200 and r2.content[:4] == b"%PDF":
            return r2.content, pdf_url_full, "success"
        return None, None, "pdf download failed"
    except Exception as e:
        print(f"  [OMICS] Error: {str(e)[:80]}")
        return None, None, "blocked"


# --------------------------------------------------------------------------- #
# Fetch: Preprints.org (Akamai interstitial PoW + proxy)
# --------------------------------------------------------------------------- #

def _preprints_extract_challenge(html: str) -> dict:
    mv = re.search(r'bm-verify=([^"\'&\s]+)', html)
    mj = re.search(r'var\s+j\s*=\s*i\s*\+\s*Number\s*\(\s*"(\d+)"\s*\+\s*"(\d+)"\s*\)', html)
    mi = re.search(r'var\s+i\s*=\s*(\d+)', html)
    pow_payload = re.search(r'JSON\.stringify\(\{"bm-verify":\s*"([^"]+)"', html)
    return {
        "bm_verify": pow_payload.group(1) if pow_payload else (mv.group(1) if mv else None),
        "pow_a": mj.group(1) if mj else None,
        "pow_b": mj.group(2) if mj else None,
        "timestamp": int(mi.group(1)) if mi else None,
    }


def preprints_download_fetch(entry: dict) -> tuple[bytes | None, str, str]:
    """Solve Akamai interstitial PoW via proxy, then GET PDF."""
    raw = (entry.get("resolve_url") or "").strip()
    if not raw:
        return None, "", "no resolve_url"
    # chi append /download neu chua phai download endpoint
    path = raw.rstrip("/").lower()
    urls = [raw]
    if not path.endswith(("/download", "/download_pub")):
        urls.append(raw.rstrip("/") + "/download")
    proxy = entry.get("proxy_url") or KOREASCIENCE_PROXY
    session = create_curl_session_with_proxy(proxy)
    session.headers.update({
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/pdf,*/*;q=0.8",
        "Referer": "https://www.preprints.org/",
    })
    try:
        for url in urls:
            r = session.get(url, timeout=60, allow_redirects=True)
            print(f"  [preprints] HTTP {r.status_code} | {(r.headers.get('Content-Type') or '')[:50]} | {len(r.content)}B | {url[:80]}")
            if r.status_code == 200 and is_valid_pdf(r.content):
                return r.content, url, ""

            ch = _preprints_extract_challenge(r.text)
            if ch["pow_a"] is not None and ch["timestamp"] is not None and ch["bm_verify"]:
                pow_val = ch["timestamp"] + int(ch["pow_a"] + ch["pow_b"])
                print(f"  [preprints] solve PoW pow={pow_val}")
                session.post(
                    "https://www.preprints.org/_sec/verify?provider=interstitial",
                    data=json.dumps({"bm-verify": ch["bm_verify"], "pow": pow_val}),
                    headers={"Content-Type": "application/json", "Referer": url},
                    timeout=60,
                )
                for _ in range(3):
                    r2 = session.get(url, timeout=60, allow_redirects=True)
                    print(f"  [preprints] retry HTTP {r2.status_code} | {(r2.headers.get('Content-Type') or '')[:50]} | {len(r2.content)}B")
                    if r2.status_code == 200 and is_valid_pdf(r2.content):
                        return r2.content, url, ""
                    time.sleep(1)
        return None, "", "preprints: challenge not solved"
    except Exception as e:
        print(f"  [preprints] Error: {str(e)[:80]}")
        return None, "", "preprints blocked"


def _arvan_cookies(html: str) -> dict:
    """Solve ArvanCloud __arcsjs/__arcsjsc via script/arvan_challenge.js (node)."""
    import subprocess
    js = BASE_DIR / "arvan_challenge.js"
    proc = subprocess.run(
        ["node", str(js)],
        input=html.encode("utf-8"),
        capture_output=True,
        timeout=15,
    )
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.decode("utf-8", "replace")[:300])
    return json.loads(proc.stdout.decode("utf-8"))


def joavm_download_fetch(entry: dict) -> tuple[bytes | None, str, str]:
    """IAU joavm: geo/IP 403 + ArvanCloud interstitial — free Iran IP + JS cookies."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, "", "joavm: no resolve_url"
    proxies = get_free_ir_proxies()
    if not proxies:
        return None, "", "joavm: no free IR proxies"
    for px in proxies[:12]:
        try:
            s = create_curl_session_with_proxy(px)
            r1 = s.get(url, timeout=12, allow_redirects=True,
                       headers={"Accept": "text/html,application/xhtml+xml"})
            if is_valid_pdf(r1.content):
                return r1.content, url, ""
            if "__arcsjs" not in r1.text:
                print(f"  [joavm] {px}: no challenge ({r1.status_code} {len(r1.content)}B)")
                continue
            cookies = _arvan_cookies(r1.text)
            for k, v in cookies.items():
                s.cookies.set(k, v, domain="kazerun.iau.ir")
                s.cookies.set(k, v, domain="joavm.kazerun.iau.ir")
            r2 = s.get(url, timeout=15, allow_redirects=True,
                       headers={"Accept": "application/pdf,*/*"})
            print(f"  [joavm] {px}: challenge solved, retry {r2.status_code} {len(r2.content)}B")
            if is_valid_pdf(r2.content):
                return r2.content, url, ""
        except Exception as e:
            print(f"  [joavm] {px}: {str(e)[:80]}")
    return None, "", "joavm: no working IR proxy"


# --------------------------------------------------------------------------- #
# process_entry
# --------------------------------------------------------------------------- #

def _rel_pdf_path(save_path: Path) -> str:
    """Tra duong dan tuong doi tinh tu thu muc goc scrape/ (dang pdf/<stem>/<file>.pdf)."""
    try:
        return save_path.resolve().relative_to(OUT_BASE.resolve()).as_posix()
    except ValueError:
        return str(save_path)


_PMC_COOKIES_LOCK = threading.Lock()
_PMC_COOKIES: list[dict] = []


def _apply_pmc_cookies(context) -> None:
    with _PMC_COOKIES_LOCK:
        cookies = list(_PMC_COOKIES)
    if cookies:
        try:
            context.add_cookies(cookies)
        except Exception:
            pass


def _save_pmc_cookies(context) -> None:
    try:
        all_ck = context.cookies()
    except Exception:
        return
    kept = []
    for c in all_ck:
        if "ncbi.nlm.nih.gov" not in (c.get("domain") or "").lower():
            continue
        item = {
            "name": c["name"],
            "value": c["value"],
            "domain": c["domain"],
            "path": c.get("path", "/"),
        }
        if "secure" in c:
            item["secure"] = c["secure"]
        if "httpOnly" in c:
            item["httpOnly"] = c["httpOnly"]
        if c.get("sameSite") in ("Strict", "Lax", "None"):
            item["sameSite"] = c["sameSite"]
        kept.append(item)
    if kept:
        with _PMC_COOKIES_LOCK:
            _PMC_COOKIES[:] = kept


def pmc_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """PMC: try fast EuropePMC PDF mirror first, then landing cookie-challenge + PoW -> browser."""
    resolve_url = (entry.get("resolve_url") or "").strip()
    m_pmcid = re.search(r"(PMC\d+)", resolve_url, re.I)
    if m_pmcid:
        pmcid = m_pmcid.group(1).upper()
        ep_url = f"https://europepmc.org/articles/{pmcid}?pdf=render"
        try:
            r_ep = create_curl_session().get(ep_url, timeout=(10, 45), allow_redirects=True)
            print(f"  [pmc] EuropePMC HTTP {r_ep.status_code} | {len(r_ep.content)}B | {pmcid}")
            if r_ep.status_code == 200 and is_valid_pdf(r_ep.content):
                return r_ep.content, ep_url, ""
        except Exception:
            pass
    if resolve_url.lower().endswith(".pdf") or "/pdf/" in resolve_url.lower():
        pdf_url = resolve_url if not resolve_url.endswith("/pdf/") else resolve_url + ".pdf"
        landing_url = re.sub(r"/pdf(/.*)?$", "/", resolve_url, flags=re.I)
    else:
        landing_url = resolve_url
        pdf_url = resolve_url.rstrip("/") + "/pdf/.pdf"
    context = None
    page = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        _apply_pmc_cookies(context)
        page = context.new_page()
        page.goto(landing_url, wait_until="domcontentloaded", timeout=45000)
        for _ in range(30):
            title = (page.title() or "").lower()
            if title and "challenge" not in title and "preparing" not in title:
                break
            time.sleep(2)
        _save_pmc_cookies(context)
        print(f"  [pmc] landing OK: {page.title()[:60]}")
        html = page.content()
        c_pdf = extract_citation_pdf_url(html)
        if c_pdf:
            pdf_url = urljoin(page.url, c_pdf)
        else:
            for cand in extract_pdf_hrefs(html, page.url):
                if "pmc.ncbi.nlm.nih.gov" in cand.lower():
                    pdf_url = cand
                    break

        # Loi bat cu -> browser navigate de giai challenge (cookie/PoW).
        # Uu tien toi da 3 lan: lan 1 co the tra HTML chu khong phai PoW (race cookie),
        # lan 2 tra PoW page -> phai goto them lan nua moi ra PDF.
        for attempt in (1, 2, 3):
            resp = context.request.get(pdf_url, timeout=REQUEST_TIMEOUT * 1000)
            body = resp.body() or b""
            print(f"  [pmc] ctx.request#{attempt}: HTTP {resp.status} | {len(body)}B")
            if is_valid_pdf(body):
                _save_pmc_cookies(context)
                return body, pdf_url, ""
            if attempt < 3:
                try:
                    page.goto(pdf_url, timeout=45000)
                except Exception as exc:
                    print(f"  [pmc] goto pdf (van tiep tuc): {str(exc)[:70]}")
        return None, "", "pmc: khong lay duoc PDF (PoW/challenge)"
    except Exception as exc:
        print(f"  [pmc] Error: {str(exc)[:80]}")
        return None, None, f"pmc: {str(exc)[:70]}"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


ENABLE_PMC_BROWSER = False


def pmc_search_download_fetch(entry: dict, use_browser: bool | None = None) -> tuple[bytes | None, str | None, str]:
    """PMC fallback tier (nam truoc RG tier): tim tren PMC bang API (Unpaywall/EuropePMC) -> tai bang pmc_download_fetch."""
    doi = (entry.get("doi") or "").strip()
    title = (entry.get("title") or "").strip()
    clean_title = _clean_search_title(title)

    if not doi and not clean_title:
        url = (entry.get("resolve_url") or entry.get("url") or "").strip()
        m_doi = re.search(r"10\.\d{4,9}/[-._;()/:A-Za-z0-9]+", url)
        if m_doi:
            doi = m_doi.group(0).rstrip(".,;")

    if not doi and not clean_title:
        return None, None, "PMC: missing DOI and title"

    # Tai su dung ket qua tra cuu PMC API tu Stage A (tranh goi trung lap)
    prefetched_pmc = (entry.get("_pmc_url") or "").strip()
    if prefetched_pmc:
        print(f"  [PMC] Using pre-fetched PMC URL: {prefetched_pmc}")
        pmc_entry = dict(entry, resolve_url=prefetched_pmc)
        return pmc_download_fetch(pmc_entry)

    allow_browser = ENABLE_PMC_BROWSER if use_browser is None else use_browser
    if entry.get("_pmc_api_missed") and not allow_browser:
        return None, None, "PMC: no matching results"

    # Fast-path 1: Unpaywall neu co DOI
    if doi and not entry.get("_pmc_api_missed"):
        unpaywall_url = query_unpaywall_pmc(doi)
        if unpaywall_url:
            print(f"  [PMC] Unpaywall found PMC URL: {unpaywall_url}")
            pmc_entry = dict(entry, resolve_url=unpaywall_url)
            return pmc_download_fetch(pmc_entry)

    # Fast-path 2: EuropePMC REST API (DOI hoac TITLE neu thieu DOI)
    if not entry.get("_pmc_api_missed"):
        epmc_url = query_europepmc_pmc(doi, clean_title)
        if epmc_url:
            print(f"  [PMC] EuropePMC found PMC URL: {epmc_url}")
            pmc_entry = dict(entry, resolve_url=epmc_url)
            return pmc_download_fetch(pmc_entry)

    if not allow_browser:
        return None, None, "PMC: no matching results"

    # Web search qua PMC search page (chi chay khi bat --pmc-browser)
    terms = []
    if clean_title:
        terms.append(clean_title)
    if doi and doi not in terms:
        terms.append(doi)

    browser = None
    context = None
    try:
        from urllib.parse import quote_plus
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        _apply_pmc_cookies(context)
        page = context.new_page()

        for term in terms:
            search_url = f"https://pmc.ncbi.nlm.nih.gov/search/?term={quote_plus(term)}"
            print(f"  [PMC] Searching: {term[:70]}")
            print(f"  [PMC] Search URL: {search_url}")

            page.goto(search_url, wait_until="domcontentloaded", timeout=40000)
            cleared = False
            for _ in range(20):
                t = (page.title() or "").lower()
                if t and "pmc.ncbi.nlm.nih.gov" not in t and "challenge" not in t:
                    cleared = True
                    break
                time.sleep(1)
            if cleared:
                _save_pmc_cookies(context)

            for _ in range(6):
                state = page.evaluate("""() => {
                    const hasResult = !!document.querySelector('a[href*="/articles/PMC"]');
                    const txt = (document.body && document.body.innerText || '').toLowerCase();
                    const noResult = txt.includes('no results') || txt.includes('0 results');
                    return {hasResult, noResult, ready: document.readyState === 'complete'};
                }""")
                if state.get("hasResult") or state.get("noResult") or state.get("ready"):
                    break
                time.sleep(0.25)

            # Lay danh sach ket qua
            items = page.evaluate("""() => {
                const res = [];
                const anchors = document.querySelectorAll('a');
                for (const a of anchors) {
                    const href = a.href || '';
                    const text = a.innerText.trim();
                    if (href.includes('/articles/PMC') && text.length > 5) {
                        res.push({ text: text, href: href });
                    }
                }
                return res;
            }""")

            matched_url = None
            for item in items:
                cand_title = item.get("text", "")
                cand_url = item.get("href", "")
                if clean_title and is_title_match(clean_title, cand_title):
                    print(f"  [PMC] Match title: {cand_title[:70]} -> {cand_url}")
                    matched_url = cand_url
                    break
                elif not clean_title and cand_url:
                    print(f"  [PMC] Found PMC article by DOI: {cand_url}")
                    matched_url = cand_url
                    break

            if matched_url:
                try:
                    context.close()
                except Exception:
                    pass
                context = None
                pmc_entry = dict(entry, resolve_url=matched_url)
                return pmc_download_fetch(pmc_entry)

        return None, None, "PMC: no matching results"
    except Exception as exc:
        return None, None, f"PMC error: {type(exc).__name__}: {exc}"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def mediatum_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """mediatum.ub.tum.de: /node?id={id} -> /doc/{id}/{id}.pdf hoac direct /doc/{id}/document.pdf."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "mediatum: no resolve_url"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()

        # Neu URL da la direct PDF, navigate vao landing page truoc de giai Anubis challenge
        doc_m = re.search(r"/doc/(\d+)", url)
        landing_url = f"https://mediatum.ub.tum.de/node?id={doc_m.group(1)}" if doc_m else url
        page.goto(landing_url, wait_until="domcontentloaded", timeout=45000)
        for _ in range(40):
            title = (page.title() or "").lower()
            if "just a moment" not in title and "loading" not in title \
               and "bot" not in title and "kiểm tra" not in title and "checking" not in title:
                break
            try:
                page.frame_locator('iframe[src*="challenges.cloudflare.com"]').first.locator("input").first.click(timeout=2000)
            except Exception:
                pass
            time.sleep(3)
        time.sleep(3)

        if re.search(r"\.pdf(\?|$)", url, re.I):
            pdf_url = url
        else:
            html = page.content()
            m = re.search(r'href="([^"]*?/doc/\d+/[^"]*?\.pdf)"', html, re.I)
            if not m:
                m = re.search(r'href="([^"]*?/download/\d+/[^"]*?\.pdf)"', html, re.I)
            if not m:
                m = re.search(r'href="([^"]*?\.pdf[^"]*?)"', html, re.I)
            if not m:
                return None, None, "mediatum: no /doc or /download PDF link found"
            pdf_url = m.group(1)
            if not pdf_url.startswith("http"):
                pdf_url = "https://mediatum.ub.tum.de" + pdf_url

        print(f"  [mediatum] PDF: {pdf_url[:80]}")
        resp = context.request.get(pdf_url, timeout=300000, headers={"Referer": landing_url})
        body = resp.body() or b""
        print(f"  [mediatum] GET: HTTP {resp.status} | {len(body)}B | CT: {resp.headers.get('content-type','')[:50]}")
        if is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, "mediatum: not valid PDF"
    except Exception as e:
        print(f"  [mediatum] Error: {str(e)[:80]}")
        return None, None, "mediatum: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def publications_rwth_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """publications.rwth-aachen.de: /record/{id} -> /record/{id}/files/{fid}.pdf (browser extract)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "rwth: no resolve_url"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=45000)
        time.sleep(6)
        if re.search(r'/files/[^?#]+\.pdf', url, re.I):
            resp = context.request.get(url, timeout=60000, headers={"Referer": url})
            body = resp.body() or b""
            if is_valid_pdf(body):
                return body, url, ""
        html = page.content()
        m = re.search(r'href="([^"]*?/files/[^"]*?\.pdf[^"]*?)"', html, re.I)
        if not m:
            return None, None, "rwth: no /files/*.pdf link found"
        pdf_url = m.group(1)
        if not pdf_url.startswith("http"):
            pdf_url = "https://publications.rwth-aachen.de" + pdf_url
        print(f"  [rwth] PDF: {pdf_url[:80]}")
        resp = context.request.get(pdf_url, timeout=60000, headers={"Referer": url})
        body = resp.body() or b""
        print(f"  [rwth] GET: HTTP {resp.status} | {len(body)}B | CT: {resp.headers.get('content-type','')[:40]}")
        if is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, "rwth: not valid PDF"
    except Exception as e:
        print(f"  [rwth] Error: {str(e)[:80]}")
        return None, None, "rwth: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def theses_hal_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """theses.hal.science: /{id} or /{id}/document -> direct PDF (Anubis challenge)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "theses_hal: no resolve_url"
    pdf_url = url if url.rstrip("/").endswith("/document") else url.rstrip("/") + "/document"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=45000)
        for _ in range(30):
            title = (page.title() or "").lower()
            if "just a moment" not in title and "loading" not in title \
               and "checking" not in title and "chờ" not in title and "bot" not in title:
                break
            try:
                page.frame_locator('iframe[src*="challenges.cloudflare.com"]').first.locator("input").first.click(timeout=2000)
            except Exception:
                pass
            time.sleep(3)
        time.sleep(3)
        resp = context.request.get(pdf_url, timeout=60000, headers={"Referer": url})
        body = resp.body() or b""
        print(f"  [theses_hal] GET: HTTP {resp.status} | {len(body)}B | CT: {resp.headers.get('content-type','')[:50]}")
        if is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, "theses_hal: not valid PDF"
    except Exception as e:
        print(f"  [theses_hal] Error: {str(e)[:80]}")
        return None, None, "theses_hal: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def macau_kiel_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """macau.uni-kiel.de: MCR (Munich), /receive/{id} -> /servlets/MCRFileNodeServlet/*.pdf."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "macau: no resolve_url"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        # If URL is already a PDF endpoint, goto the landing page
        start = url if not re.search(r"\.pdf($|[/?])", url, re.I) else re.sub(r"/servlets/MCRFileNodeServlet/.*", "/receive/", url)
        page.goto(start, wait_until="domcontentloaded", timeout=45000)
        for _ in range(40):
            title = (page.title() or "").lower()
            if "just a moment" not in title and "loading" not in title \
               and "checking" not in title and "chờ" not in title and "bot" not in title:
                break
            try:
                page.frame_locator('iframe[src*="challenges.cloudflare.com"]').first.locator("input").first.click(timeout=2000)
            except Exception:
                pass
            time.sleep(3)
        time.sleep(5)

        html = page.content()
        m = re.search(r'href="([^"]*?MCRFileNodeServlet/[^"]*?\.pdf[^"]*?)"', html, re.I)
        if not m:
            m = re.search(r'href="([^"]*?\.pdf[^"]*?)"', html, re.I)
        if not m:
            return None, None, "macau: no PDF link found"

        pdf_url = m.group(1)
        if not pdf_url.startswith("http"):
            pdf_url = "https://macau.uni-kiel.de" + pdf_url
        print(f"  [macau] PDF: {pdf_url[:80]}")

        resp = context.request.get(pdf_url, timeout=180000, headers={"Referer": url})
        body = resp.body() or b""
        print(f"  [macau] GET: HTTP {resp.status} | {len(body)}B | CT: {resp.headers.get('content-type','')[:50]}")
        if is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, "macau: not valid PDF"
    except Exception as e:
        print(f"  [macau] Error: {str(e)[:80]}")
        return None, None, "macau: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def theses_fr_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """theses.fr: /{id} -> API /api/v1/document/{id} returns PDF directly."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "theses_fr: no resolve_url"
    m = re.search(r"/([A-Za-z0-9]+)$", url.rstrip("/"))
    thesis_id = m.group(1) if m else None
    # URL /{id}/document -> ID la phan truoc "document"
    if thesis_id and thesis_id.lower() in ("document", "file", "download"):
        prev = url.rstrip("/").rsplit("/", 1)[0]
        m2 = re.search(r"/([A-Za-z0-9]+)/?$", prev)
        thesis_id = m2.group(1) if m2 else None
    if not thesis_id:
        return None, None, "theses_fr: no thesis ID in URL"
    api_url = f"https://theses.fr/api/v1/document/{thesis_id}"
    # API tra thang PDF (Content-Type application/pdf, redirect 302 sang pepite-depot
    # hoac theses.hal.science) -> curl la du, khong can browser.
    try:
        session = create_curl_session()
        resp = session.get(api_url, timeout=_pdf_timeout(api_url), allow_redirects=True)
        print(f"  [theses_fr] api(curl): HTTP {resp.status_code} | {len(resp.content)}B"
              f" | CT: {resp.headers.get('content-type','')[:40]}")
        if resp.status_code == 200 and is_valid_pdf(resp.content):
            return resp.content, api_url, ""
    except Exception as e:
        print(f"  [theses_fr] api(curl) error: {str(e)[:60]}")
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        # goto(api) -> API tra HTML danh sach link HAL (khong redirect) -> parse tel-*
        page.goto(api_url, wait_until="domcontentloaded", timeout=45000)
        time.sleep(6)
        try:
            api_html = page.content()
        except Exception:
            api_html = ""
        mh = re.search(r"https://theses\.hal\.science/(tel-[\w-]+)", api_html)
        if mh:
            hal_url = f"https://theses.hal.science/{mh.group(1)}"
        elif "theses.hal.science" in page.url:
            hal_url = page.url
        else:
            hal_url = api_url

        # API co the tra truc tiep file (/pollux/fichiers/download/* hoac
        # /api/v1/document/{id}/*.pdf) -> tai ngay, khong qua HAL
        if hal_url == api_url:
            for h in re.findall(r'href="([^"]+)"', api_html):
                if re.search(r"\.(css|js|ico|png|jpe?g|gif|svg)$", h, re.I):
                    continue
                if h.lower().endswith(".pdf") or "/download/" in h:
                    direct = urljoin("https://theses.fr/", h)
                    resp = context.request.get(direct, timeout=300000,
                                               headers={"Referer": api_url})
                    body = resp.body() or b""
                    print(f"  [theses_fr] direct: HTTP {resp.status} | {len(body)}B | {direct[:85]}")
                    if is_valid_pdf(body):
                        return body, direct, ""
                    return None, None, "theses_fr: not valid PDF"
        # HAL dat Anubis PoW -> goto truoc de browser giai, moi request /document
        if hal_url != api_url:
            try:
                page.goto(hal_url, wait_until="domcontentloaded", timeout=45000)
                # Anubis tu giai bang JS ~3-5s (title co the bang tieng Anh hoac Anh Han)
                time.sleep(6)
                for _ in range(15):
                    t = (page.title() or "").lower()
                    if "not a bot" not in t and "making sure" not in t \
                            and "không phải là bot" not in t:
                        break
                    time.sleep(3)
            except Exception as exc:
                print(f"  [theses_fr] HAL goto error: {str(exc)[:60]}")

        resp = context.request.get(hal_url.rstrip("/") + "/document",
                                   timeout=300000, headers={"Referer": hal_url})
        body = resp.body() or b""
        print(f"  [theses_fr] HAL doc: HTTP {resp.status} | {len(body)}B | CT: {resp.headers.get('content-type','')[:50]}")
        if is_valid_pdf(body):
            return body, hal_url, ""
        # fallback: API truc tiep (neu khong redirect)
        if hal_url != api_url:
            resp = context.request.get(api_url, timeout=60000, headers={"Referer": url})
            body = resp.body() or b""
            if is_valid_pdf(body):
                return body, api_url, ""
        return None, None, "theses_fr: not valid PDF"
    except Exception as e:
        print(f"  [theses_fr] Error: {str(e)[:80]}")
        return None, None, "theses_fr: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


_CF_CHALLENGE_TITLES = (
    "just a moment", "checking", "attention required",
    "chờ một chút", "đang kiểm tra", "verifying you are human",
    "請稍候", "请稍候", "un instant", "einen moment", "momento", "um momento",
    "لحظة",
)


def _is_cf_challenge_page(page) -> bool:
    """Detect Cloudflare interstitial challenge regardless of localized title."""
    try:
        t = (page.title() or "").lower()
        if any(c in t for c in _CF_CHALLENGE_TITLES):
            return True
        html = (page.content() or "")[:4000]
        if "challenge-platform" in html or "cf-turnstile" in html or "just a moment" in html.lower():
            return True
    except Exception:
        pass
    return False


def _click_cf_turnstile_bbox(page) -> None:
    """Click Cloudflare Turnstile checkbox via iframe bounding box (works inside closed Shadow DOM)."""
    for f in page.frames:
        if "challenges.cloudflare.com" in (f.url or ""):
            try:
                box = f.frame_element().bounding_box()
                if box and box["width"] > 0 and box["height"] > 0:
                    page.mouse.click(box["x"] + 28, box["y"] + box["height"] / 2)
                    return
            except Exception:
                pass
    try:
        page.frame_locator('iframe[src*="challenges.cloudflare.com"]').first.locator("input").first.click(timeout=1500)
    except Exception:
        pass


def cf_file_download_fetch(entry: dict, candidates: list[str]) -> tuple[bytes | None, str | None, str]:
    """File URL bi CF 'Just a moment' (Pure /files/..., portal.findresearcher.sdu.dk):
    warm landing if needed, goto file URL de browser giai challenge (qua proxy neu co),
    intercept response hoac request lai bang cf_clearance."""
    context = None
    try:
        resolve_url = entry.get("resolve_url") or ""
        proxy_url = entry.get("proxy_url") or None
        browser = get_shared_browser(proxy_url)
        context = browser.new_context(no_viewport=True, accept_downloads=True, ignore_https_errors=bool(proxy_url))
        page = context.new_page()
        intercepted: dict[str, object] = {}

        def _on_resp(res):
            try:
                if res.status != 200:
                    return
                ct = (res.headers.get("content-type") or "").lower()
                u = res.url or ""
                if "application/pdf" in ct or ".pdf" in u.lower() or "directpdfaccess" in u.lower() or "watermark" in u.lower():
                    b = res.body()
                    if is_valid_pdf(b):
                        intercepted["data"] = b
                        intercepted["url"] = u
            except Exception:
                pass

        page.on("response", _on_resp)
        if not candidates:
            clean_res = re.sub(r"\?__cf_chl_rt_tk=.*$", "", resolve_url)
            try:
                page.goto(clean_res, wait_until="domcontentloaded", timeout=45000)
            except Exception:
                pass
            for _ in range(20):
                if "data" in intercepted:
                    return intercepted["data"], str(intercepted.get("url") or clean_res), ""  # type: ignore[return-value]
                t = (page.title() or "").lower()
                if t and not t.startswith("loading ") and not any(c in t for c in _CF_CHALLENGE_TITLES):
                    break
                _click_cf_turnstile_bbox(page)
                time.sleep(2)
            time.sleep(2)
            html = page.content()
            print(f"  [cf_file] landing: {len(html)}B | title={(page.title() or '')[:50]!r}")
            m = re.search(r'citation_pdf_url" content="([^"]+)', html)
            if m:
                candidates = [urljoin(page.url, html_unescape(m.group(1)))]
                print(f"  [cf_file] extracted: {candidates[0][:85]}")
            else:
                candidates = extract_pdf_hrefs(html, page.url or clean_res)
                print(f"  [cf_file] href candidates: {len(candidates)}")
        elif resolve_url and not proxy_url and not any(h in resolve_url.lower() for h in ("opg.optica.org", "link.aps.org", "journals.aps.org", "jamanetwork.com", "__cf_chl_rt_tk")):
            # Warm landing session cookies when direct (skip when proxied or direct-PDF portals)
            try:
                page.goto(resolve_url, wait_until="domcontentloaded", timeout=30000)
                for _ in range(8):
                    t = (page.title() or "").lower()
                    if t and not any(c in t for c in _CF_CHALLENGE_TITLES):
                        break
                    _click_cf_turnstile_bbox(page)
                    time.sleep(2)
            except Exception:
                pass
        pdf_url = ""
        body = b""
        for cand in candidates:
            intercepted.clear()
            print(f"  [cf_file] goto {cand[:85]}", flush=True)
            try:
                page.goto(cand, wait_until="domcontentloaded", timeout=45000)
            except Exception:
                pass
            for _ in range(25):
                if "data" in intercepted:
                    break
                t = (page.title() or "").lower()
                if t and not t.startswith("loading ") and not _is_cf_challenge_page(page):
                    time.sleep(1)
                    break
                _click_cf_turnstile_bbox(page)
                time.sleep(2)
            if "data" in intercepted:
                body = intercepted["data"]  # type: ignore[assignment]
                pdf_url = str(intercepted.get("url") or cand)
                print(f"  [cf_file] intercepted HTTP 200 | {len(body)}B | {pdf_url[:85]}", flush=True)
                break
            time.sleep(2)
            resp = context.request.get(cand, timeout=60000,
                                       headers={"Referer": resolve_url})
            b = resp.body() or b""
            print(f"  [cf_file] HTTP {resp.status} | {len(b)}B | {cand[:85]}", flush=True)
            if resp.status == 200 and is_valid_pdf(b):
                pdf_url, body = cand, b
                break
            # 403: thu goto file URL de browser lay cf_clearance, roi request lai
            if resp.status == 403:
                try:
                    page.goto(cand, wait_until="domcontentloaded", timeout=45000)
                except Exception:
                    pass
                for _ in range(20):
                    if "data" in intercepted:
                        break
                    t = (page.title() or "").lower()
                    if t and not any(c in t for c in _CF_CHALLENGE_TITLES):
                        break
                    time.sleep(3)
                if "data" in intercepted:
                    body = intercepted["data"]  # type: ignore[assignment]
                    pdf_url = str(intercepted.get("url") or cand)
                    print(f"  [cf_file] retry intercepted HTTP 200 | {len(body)}B | {pdf_url[:85]}")
                    break
                time.sleep(2)
                resp = context.request.get(cand, timeout=300000,
                                           headers={"Referer": resolve_url})
                b = resp.body() or b""
                print(f"  [cf_file] retry HTTP {resp.status} | {len(b)}B | {cand[:85]}")
                if resp.status == 200 and is_valid_pdf(b):
                    pdf_url, body = cand, b
                    break
                # In-page blob download fallback neu context.request van bi 403
                dl_bytes = _inpage_blob_download(page, cand, filename="doc.pdf", log_prefix="cf_file")
                if dl_bytes is not None:
                    pdf_url, body = cand, dl_bytes
                    break
        if body and is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, "cf_file: not valid PDF"
    except Exception as e:
        print(f"  [cf_file] Error: {str(e)[:80]}")
        return None, None, "cf_file: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def bmj_download_fetch(entry: dict, candidates: list[str]) -> tuple[bytes | None, str | None, str]:
    """bmj.com / ard.bmj.com / bmjopen.bmj.com:
    Try direct curl first; on Cloudflare 429/403 rate-limit, rotate proxy and solve CF challenge.
    """
    if not candidates:
        return None, None, "bmj: no candidates"

    data, pdf_url, reason = curl_fetch(entry, candidates, proxy_url=None)
    if is_valid_pdf(data):
        return data, pdf_url, ""

    print("  [bmj] Direct curl blocked/rate-limited -> rotating proxy + Cloudflare bypass...")
    proxy_candidates: list[str] = []
    if entry.get("proxy_url"):
        proxy_candidates.append(entry["proxy_url"])
    for _ in range(5):
        px = get_proxifly_proxy()
        if px and px not in proxy_candidates:
            proxy_candidates.append(px)
    if FALLBACK_PROXY not in proxy_candidates:
        proxy_candidates.append(FALLBACK_PROXY)

    probe_url = candidates[0]
    for px in proxy_candidates[:4]:
        try:
            sp = create_curl_session_with_proxy(px)
            rp = sp.get(probe_url, timeout=12, allow_redirects=True, verify=False)
            print(f"  [bmj] proxy probe {px}: HTTP {rp.status_code} | {len(rp.content)}B")
            if rp.status_code == 200 and is_valid_pdf(rp.content):
                entry["proxy_url"] = px
                return rp.content, probe_url, ""
            if rp.status_code == 429:
                continue
        except Exception as exc:
            print(f"  [bmj] proxy dead {px}: {str(exc)[:60]}")
            continue

        sub_entry = dict(entry, proxy_url=px)
        data, pdf_url, cf_reason = cf_file_download_fetch(sub_entry, candidates)
        if is_valid_pdf(data):
            entry["proxy_url"] = px
            return data, pdf_url, ""

    return None, None, reason or "bmj: blocked"


def orbit_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """orbit.dtu.dk: landing curl OK nhung /files/*.pdf bi CF 'Just a moment' ->
    goto PDF truoc de browser giai challenge, roi request lai bang cookie cf_clearance."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "orbit: no resolve_url"
    context = None
    try:
        cands = build_candidates_generic(entry)
        if not cands:
            return None, None, "orbit: no PDF link on landing"
        pdf_url = cands[0]
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        try:
            page.goto(pdf_url, wait_until="domcontentloaded", timeout=45000)
        except Exception as exc:
            print(f"  [orbit] goto error: {str(exc)[:70]}")
        for _ in range(20):
            t = (page.title() or "").lower()
            if not any(c in t for c in _CF_CHALLENGE_TITLES):
                break
            time.sleep(3)
        time.sleep(2)
        resp = context.request.get(pdf_url, timeout=180000, headers={"Referer": url})
        body = resp.body() or b""
        print(f"  [orbit] HTTP {resp.status} | {len(body)}B | CT: {resp.headers.get('content-type','')[:45]}")
        if is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, "orbit: not valid PDF"
    except Exception as e:
        print(f"  [orbit] Error: {str(e)[:80]}")
        return None, None, "orbit: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def _hal_anubis_clear(page, url: str, tries: int = 3) -> None:
    """HAL (hal.science / hal.archives-ouvertes.fr) dat Anubis PoW. Go lai nhieu lan cho
    den khi title khong con la thong bao Anubis (tieng Anh hoac tieng Viet)."""
    bad = ("not a bot", "just a moment", "không phải là bot", "chờ một chút", "danh bạn")
    for _ in range(tries):
        try:
            page.goto(url, wait_until="domcontentloaded", timeout=45000)
        except Exception:
            pass
        for _ in range(15):
            if not any(x in (page.title() or "").lower() for x in bad):
                return
            time.sleep(3)


def ndsu_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """library.ndsu.edu: interstitial /bcheck (form checkbox "Check box if human")
    -> POST /bcheck/validate giu cookie trong session, roi tai PDF. PDF phai tai
    trong CUNG session da validate, dung session moi se bi bcheck lai."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "ndsu: no resolve_url"
    try:
        session = create_curl_session()
        r = session.get(f"https://library.ndsu.edu/bcheck/?origurl={url}", timeout=60, allow_redirects=True)
        if "humancheck" in (r.text or ""):
            rv = session.post("https://library.ndsu.edu/bcheck/validate",
                              data={"dest": url, "humancheck": "yes"},
                              timeout=90, allow_redirects=True)
            print(f"  [ndsu] bcheck validate: HTTP {rv.status_code} | {len(rv.content)}B | {rv.url[:80]}")
        r = session.get(url, timeout=90, allow_redirects=True)
        print(f"  [ndsu] landing: HTTP {r.status_code} | {len(r.content)}B")
        if "humancheck" in (r.text or ""):
            return None, None, "ndsu: bcheck chua qua duoc"

        targets: list[str] = []
        pdf_url = extract_citation_pdf_url(r.text)
        if pdf_url:
            targets.append(urljoin(r.url, pdf_url))
        for m in re.finditer(r"/bitstreams/([0-9a-f-]{36})/download", r.text, re.I):
            cand = f"https://library.ndsu.edu/bitstreams/{m.group(1)}/download"
            if cand not in targets:
                targets.append(cand)
        for cand in targets:
            for attempt in range(3):
                try:
                    resp = session.get(cand, timeout=_pdf_timeout(cand), allow_redirects=True,
                                       headers={"Referer": r.url})
                    print(f"  [ndsu] GET: HTTP {resp.status_code} | {len(resp.content)}B | {cand[:80]}")
                    if resp.status_code == 200 and is_valid_pdf(resp.content):
                        return resp.content, cand, ""
                except Exception as exc:
                    print(f"  [ndsu] Error (attempt {attempt + 1}): {str(exc)[:70]}")
                    time.sleep(3)
        return None, None, "ndsu: khong tai duoc PDF"
    except Exception as e:
        print(f"  [ndsu] Error: {str(e)[:80]}")
        return None, None, "ndsu: blocked"


def cf_clear_then_fetch(entry: dict, label: str = "cfclear") -> tuple[bytes | None, str | None, str]:
    """Cloudflare 'Just a moment' + DSpace legacy: browser lay cf_clearance, roi
    context.request tai citation_pdf_url (curl/requests se bi 403 vi clearance
    gan voi fingerprint browser)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, f"{label}: no resolve_url"
    bad = ("just a moment", "chờ một chút", "attention required", "loading")
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        try:
            page.goto(url, wait_until="domcontentloaded", timeout=45000)
        except Exception as exc:
            print(f"  [{label}] goto error (still trying): {str(exc)[:60]}")
        for _ in range(15):
            if not any(x in (page.title() or "").lower() for x in bad):
                break
            time.sleep(3)
        names = [c["name"] for c in context.cookies()]
        if url.lower().endswith(".pdf") or "/bitstream/" in url.lower():
            # URL truc tiep la PDF -> tai luon url sau khi CF settled
            pdf_url = url
        else:
            resp = context.request.get(url, timeout=90000)
            html = (resp.body() or b"").decode("utf-8", "replace")
            print(f"  [{label}] landing: HTTP {resp.status} | {len(html)}B")
            pdf_url = extract_citation_pdf_url(html)
            if not pdf_url:
                for link in extract_pdf_hrefs(html, url):
                    if re.search(r"/bitstream/|/retrieve/|\.pdf", link, re.I):
                        pdf_url = link
                        break
            if not pdf_url:
                return None, None, f"{label}: khong tim thay link PDF"
            if not pdf_url.startswith("http"):
                pdf_url = urljoin(url, pdf_url)
        print(f"  [{label}] PDF: {pdf_url[:95]}")

        r2 = context.request.get(pdf_url, timeout=300000, headers={"Referer": url})
        body = r2.body() or b""
        print(f"  [{label}] GET: HTTP {r2.status} | {len(body)}B | CT: {r2.headers.get('content-type','')[:40]}")
        if r2.status == 200 and is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, f"{label}: not valid PDF"
    except Exception as e:
        print(f"  [{label}] Error: {str(e)[:80]}")
        return None, None, f"{label}: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def amihuman_dspace_download_fetch(entry: dict, label: str = "amihuman") -> tuple[bytes | None, str | None, str]:
    """vet-erinar.vet.bg.ac.rs / cer.ihtm.bg.ac.rs: DSpace 5 voi reCAPTCHA 'amihuman'.
    Browser load landing page -> click Verify button -> bypass amihuman -> context.request download bitstream PDF."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, f"{label}: no resolve_url"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        try:
            page.goto(url, wait_until="domcontentloaded", timeout=40000)
        except Exception as exc:
            print(f"  [{label}] goto error (still trying): {str(exc)[:60]}")

        # Neu gap amihuman / Secure Verification -> click Verify button
        for _ in range(15):
            title = (page.title() or "").lower()
            if "secure verification" in title or "amihuman" in title:
                btn = page.query_selector("button")
                if btn and btn.is_visible():
                    try:
                        btn.click()
                        time.sleep(2)
                    except Exception:
                        pass
            elif not any(x in title for x in ("loading", "just a moment")):
                break
            time.sleep(1)

        if "handle" not in page.url and "/handle/" in url:
            try:
                page.goto(url, wait_until="domcontentloaded", timeout=40000)
                time.sleep(1)
            except Exception:
                pass

        html = page.content()
        pdf_url = extract_citation_pdf_url(html)
        if not pdf_url:
            for link in extract_pdf_hrefs(html, url):
                if re.search(r"/bitstream/|/retrieve/|\.pdf", link, re.I):
                    pdf_url = link
                    break
        if not pdf_url:
            # Fallback thu lay link bitstream qua OAI-PMH
            m = re.search(r"/handle/([^?#]+)", url)
            if m:
                parts = urlsplit(url)
                oai = (
                    f"{parts.scheme}://{parts.netloc}/oai/request?verb=GetRecord"
                    f"&metadataPrefix=oai_dc&identifier=oai:{parts.netloc}:{m.group(1)}"
                )
                try:
                    r_oai = context.request.get(oai, timeout=30000)
                    for p in re.findall(r"https?://[^\s<\"]+\.pdf", (r_oai.body() or b"").decode("utf-8", "replace")):
                        pdf_url = p
                        break
                except Exception:
                    pass

        if not pdf_url:
            return None, None, f"{label}: khong tim thay link PDF"
        if not pdf_url.startswith("http"):
            pdf_url = urljoin(url, pdf_url)
        if url.startswith("https://") and pdf_url.startswith("http://"):
            pdf_url = "https://" + pdf_url[len("http://"):]
        print(f"  [{label}] PDF URL: {pdf_url[:95]}")


        resp = context.request.get(pdf_url, timeout=60000, headers={"Referer": url})
        body = resp.body() or b""
        print(f"  [{label}] GET: HTTP {resp.status} | {len(body)}B")
        if resp.status == 200 and is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, f"{label}: not valid PDF"
    except Exception as e:
        print(f"  [{label}] Error: {str(e)[:80]}")
        return None, None, f"{label}: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass



def hal_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """hal.archives-ouvertes.fr / hal.science: Anubis PoW chan ca landing.
    API api.archives-ouvertes.fr (khong Anubis) dung de tim file that, con PDF thi
    browser giai Anubis roi context.request tai.
    HalId trong URL co the da cu -> fallback tim theo tieu de qua API."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "hal: no resolve_url"
    mh = re.search(r"(hal-?\d+)", url, re.I)
    halid = mh.group(1).replace("-", "-") if mh else ""
    if halid and not halid.startswith("hal-"):
        halid = "hal-" + halid

    api = "https://api.archives-ouvertes.fr/search/"
    files: list[str] = []
    try:
        session = create_curl_session()
        session.headers.update({"Accept": "application/json"})
        r = session.get(api, params={"q": f"halId_s:{halid}", "fl": "halId_s,files_s,fileMain_s,title_s",
                                     "wt": "json", "rows": 3}, timeout=60)
        docs = r.json()["response"]["docs"]
        if docs:
            print(f"  [hal] API tim thay {docs[0].get('halId_s')} | files={len(docs[0].get('files_s') or [])}")
        else:
            # HalId trong URL khong con ton tai -> thu tim theo tieu de
            title = (entry.get("title") or "").strip()
            print(f"  [hal] halId {halid} khong ton tai trong HAL -> fallback theo tieu de")
            if title:
                # Cat phan dinh danh o cuoi (" - SCCS/1618/2020 ..."), lowercase,
                # roi thu cac cum tu khoa ngan hon dan cho den khi ra ket qua.
                core = re.split(r"\s+[-–|]\s+", title)[0]
                core = re.sub(r"\s+", " ", core).strip().lower()
                words = core.split()
                tried = False
                for start in range(0, max(1, len(words) - 3)):
                    phrase = " ".join(words[start:]).strip(" ,.;:")
                    if len(phrase) < 20:
                        break
                    r2 = session.get(api, params={"q": f'title_t:"{phrase}"',
                                                  "fl": "halId_s,files_s,fileMain_s,title_s",
                                                  "wt": "json", "rows": 10}, timeout=60)
                    found = r2.json()["response"]["docs"]
                    tried = True
                    # uu tien ban ghi co file PDF that
                    with_file = [d for d in found if d.get("files_s")]
                    pick = with_file[:1] or found[:1]
                    if pick:
                        for d in pick:
                            print(f"  [hal] ung vien theo tieu de: {d.get('halId_s')}"
                                  f" | files={len(d.get('files_s') or [])} | {str(d.get('title_s'))[:60]}")
                        docs = pick
                        break
                if not tried or not docs:
                    print("  [hal] khong tim duoc theo tieu de")
        for d in docs:
            for f in (d.get("files_s") or []):
                if f.lower().split("?")[0].endswith(".pdf") and f not in files:
                    files.append(f)
            fm = d.get("fileMain_s")
            if fm and fm not in files:
                files.append(fm)
    except Exception as e:
        print(f"  [hal] API error: {str(e)[:70]}")

    if not files:
        return None, None, "hal: khong tim thay file PDF (halId cu / khong co full-text)"
    files.append("https://hal.science/" + halid + "/document" if halid else "")

    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        # Giai Anubis tren mot URL PDF bat ky (trang chu hay file)
        _hal_anubis_clear(page, files[0])
        print(f"  [hal] anubis cleared | cookies={[c['name'] for c in context.cookies()]}")

        for cand in [f for f in files if f]:
            try:
                resp = context.request.get(cand, timeout=300000, headers={"Referer": "https://hal.science/"})
                body = resp.body() or b""
                print(f"  [hal] GET: HTTP {resp.status} | {len(body)}B | CT: {resp.headers.get('content-type','')[:40]} | {cand[:75]}")
                if resp.status == 200 and is_valid_pdf(body):
                    return body, cand, ""
            except Exception as exc:
                print(f"  [hal] Error: {str(exc)[:70]} | {cand[:60]}")
        return None, None, "hal: khong tai duoc PDF"
    except Exception as e:
        print(f"  [hal] Error: {str(e)[:80]}")
        return None, None, "hal: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def deepblue_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """deepblue.lib.umich.edu: Cloudflare chan ca landing va /bitstreams/ download.
    Browser giai CF -> lay uuid tu citation_pdf_url, roi tai qua BACKEND host
    (backend.production.deepblue-documents.lib.umich.uk/server/api) biet host nao
    khong co Cloudflare -> curl truc tiep."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "deepblue: no resolve_url"
    backend = "https://backend.production.deepblue-documents.lib.umich.edu/server/api"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        try:
            page.goto(url, wait_until="domcontentloaded", timeout=45000)
        except Exception as exc:
            print(f"  [deepblue] goto error (still trying): {str(exc)[:60]}")
        for _ in range(20):
            title = (page.title() or "").lower()
            if "just a moment" not in title and "chờ" not in title and "challenge" not in title:
                break
            time.sleep(3)
        try:
            page.wait_for_load_state("networkidle", timeout=45000)
        except Exception:
            pass
        html = page.content()
        print(f"  [deepblue] landing title={page.title()[:50]} | html={len(html)}B")

        uuids: list[str] = []
        m = re.search(r"citation_pdf_url[^>]*content=\"[^\"]*?/bitstreams/([0-9a-f-]{36})/download", html, re.I)
        if m:
            uuids.append(m.group(1))
        for mm in re.finditer(r"/bitstreams/([0-9a-f-]{36})/download", html, re.I):
            if mm.group(1) not in uuids:
                uuids.append(mm.group(1))
        if not uuids:
            return None, None, "deepblue: khong tim thay bitstream uuid tren landing"

        session = create_curl_session()
        for bu in uuids:
            api = f"{backend}/core/bitstreams/{bu}/content"
            try:
                resp = session.get(api, timeout=_pdf_timeout(api), allow_redirects=True)
                print(f"  [deepblue] GET backend: HTTP {resp.status_code} | {len(resp.content)}B")
                if resp.status_code == 200 and is_valid_pdf(resp.content):
                    return resp.content, api, ""
            except Exception as exc:
                print(f"  [deepblue] backend error: {str(exc)[:70]}")
        return None, None, "deepblue: backend khong tra PDF"
    except Exception as e:
        print(f"  [deepblue] Error: {str(e)[:80]}")
        return None, None, "deepblue: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def nbn_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """nbn-resolving.org: URN resolver dat Anubis PoW. Browser giai PoW de lay URL dich
    (vd urn:nbn:de:bvb:... -> mediatum.ub.tum.de/node?id=...), roi chuyen sang handler
    cua domain dich thay vi tu parse."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "nbn: no resolve_url"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        try:
            page.goto(url, wait_until="domcontentloaded", timeout=45000)
        except Exception as exc:
            print(f"  [nbn] goto error (still trying): {str(exc)[:60]}")
        target = ""
        for _ in range(30):
            title = (page.title() or "").lower()
            cur = page.url or ""
            if "nbn-resolving.org" not in cur:
                target = cur
                break
            if title and "bot" not in title and "just a moment" not in title and "chờ" not in title:
                # van o nbn-resolving.org -> Anubis chua xong, cho them
                pass
            time.sleep(3)
        if not target:
            target = (entry.get("final_url") or "").strip()
        if not target:
            return None, None, "nbn: Anubis khong resolve duoc URL dich"
        print(f"  [nbn] resolved -> {target[:100]}")

        sub = dict(entry)
        sub["resolve_url"] = target
        dk, _, _ = route_domain(urlsplit(target).netloc)
        if dk == "mediatum.ub.tum.de":
            return mediatum_download_fetch(sub)
        return cloakbrowser_fetch(sub, [])
    except Exception as e:
        print(f"  [nbn] Error: {str(e)[:80]}")
        return None, None, "nbn: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def repository_rice_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """repository.rice.edu: DSpace 7, /handle/{id} -> /bitstreams/{uuid}/download.
    resolve_url co the da la truc tiep /bitstreams/{uuid}/download -> tai luon."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "rice: no resolve_url"
    # resolve_url da la PDF endpoint -> browser giai Anubis/CF r tai lai
    if re.search(r"/bitstreams/[0-9a-f-]{36}/download", url, re.I):
        context = None
        try:
            browser = get_shared_browser()
            context = browser.new_context(no_viewport=True)
            page = context.new_page()
            try:
                page.goto(url, wait_until="domcontentloaded", timeout=45000)
            except Exception:
                pass
            for _ in range(20):
                t = (page.title() or "").lower()
                if not any(c in t for c in _CF_CHALLENGE_TITLES) and "bot" not in t:
                    break
                time.sleep(3)
            time.sleep(2)
            resp = context.request.get(url, timeout=300000, headers={"Referer": "https://repository.rice.edu/"})
            body = resp.body() or b""
            print(f"  [rice] browser: HTTP {resp.status} | {len(body)}B")
            if resp.status == 200 and is_valid_pdf(body):
                return body, url, ""
        except Exception as e:
            print(f"  [rice] browser err: {str(e)[:60]}")
        finally:
            if context:
                try:
                    context.close()
                except Exception:
                    pass
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=45000)
        time.sleep(5)
        html = page.content()
        m = re.search(r'href="([^"]*?/bitstreams/[^"]*?/download[^"]*?)"', html, re.I)
        if not m:
            return None, None, "rice: no /bitstreams/*/download link found"
        pdf_url = m.group(1)
        if not pdf_url.startswith("http"):
            pdf_url = "https://repository.rice.edu" + pdf_url
        print(f"  [rice] PDF: {pdf_url[:80]}")
        resp = context.request.get(pdf_url, timeout=60000, headers={"Referer": url})
        body = resp.body() or b""
        print(f"  [rice] GET: HTTP {resp.status} | {len(body)}B")
        if is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, "rice: not valid PDF"
    except Exception as e:
        print(f"  [rice] Error: {str(e)[:80]}")
        return None, None, "rice: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def scholarsarchive_byu_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """scholarsarchive.byu.edu: BePress viewcontent voi Cloudflare protection.
    Su dung cloakbrowser_fetch de bypass CF va intercept PDF truc tiep."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "byu: no resolve_url"
    candidates = [url]
    if "/cgi/viewcontent.cgi" not in url:
        try:
            s = create_curl_session()
            r1 = s.get(url, timeout=20, allow_redirects=True)
            m = re.search(r'/cgi/viewcontent\.cgi[^"\'\s<>]*', r1.text)
            if m:
                clean_link = m.group(0).replace("&amp;", "&").replace("\\u0026", "&")
                candidates.insert(0, urljoin(r1.url, clean_link))
        except Exception:
            pass
    return cloakbrowser_fetch(entry, candidates)



def dukespace_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """dukespace.lib.duke.edu: DSpace 7, /items/{uuid} -> /bitstreams/{uuid}/download (large PDF, long timeout)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "duke: no resolve_url"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=45000)
        time.sleep(5)
        html = page.content()
        m = re.search(r'href="([^"]*?/bitstreams/[^"]*?/download[^"]*?)"', html, re.I)
        if not m:
            return None, None, "duke: no /bitstreams/*/download link found"
        pdf_url = m.group(1)
        if not pdf_url.startswith("http"):
            pdf_url = "https://dukespace.lib.duke.edu" + pdf_url
        print(f"  [duke] PDF: {pdf_url[:80]}")
        resp = context.request.get(pdf_url, timeout=300000, headers={"Referer": url})
        body = resp.body() or b""
        print(f"  [duke] GET: HTTP {resp.status} | {len(body)}B")
        if is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, "duke: not valid PDF"
    except Exception as e:
        print(f"  [duke] Error: {str(e)[:80]}")
        return None, None, "duke: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def zenodo_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """zenodo.org: CF 403 -> browser. /records/{id} -> extract /files/{id}/{file}.pdf."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "zenodo: no resolve_url"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=45000)
        time.sleep(3)
        html = page.content()
        m = re.search(r'href="([^"]*?/files/[^"]*?\.pdf[^"]*?)"', html, re.I)
        if not m:
            m = re.search(r'href="([^"]*?\.pdf[^"]*?)"', html, re.I)
        if not m:
            return None, None, "zenodo: no PDF link found"
        pdf_url = m.group(1)
        if not pdf_url.startswith("http"):
            pdf_url = "https://zenodo.org" + pdf_url
        print(f"  [zenodo] PDF: {pdf_url[:80]}")
        resp = context.request.get(pdf_url, timeout=60000, headers={"Referer": url})
        body = resp.body() or b""
        print(f"  [zenodo] GET: HTTP {resp.status} | {len(body)}B | CT: {resp.headers.get('content-type','')[:50]}")
        if is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, "zenodo: not valid PDF"
    except Exception as e:
        print(f"  [zenodo] Error: {str(e)[:80]}")
        return None, None, "zenodo: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def macau_kiel_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """macau.uni-kiel.de: MCR (Munich) -> /servlets/MCRFileNodeServlet/*.pdf (large PDF, long timeout)."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "macau: no resolve_url"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=45000)
        for _ in range(40):
            title = (page.title() or "").lower()
            if "just a moment" not in title and "loading" not in title \
               and "checking" not in title and "chờ" not in title and "bot" not in title and "đảm bảo" not in title:
                break
            try:
                page.frame_locator('iframe[src*="challenges.cloudflare.com"]').first.locator("input").first.click(timeout=2000)
            except Exception:
                pass
            time.sleep(3)
        time.sleep(5)
        if re.search(r'\.pdf($|\?)', url, re.I):
            resp = context.request.get(url, timeout=300000, headers={"Referer": url})
            body = resp.body() or b""
            if is_valid_pdf(body):
                return body, url, ""

        html = page.content()
        m = re.search(r'href="([^"]*?MCRFileNodeServlet/[^"]*?\.pdf[^"]*?)"', html, re.I)
        if not m:
            m = re.search(r'href="([^"]*?\.pdf[^"]*?)"', html, re.I)
        if not m:
            return None, None, "macau: no PDF link found"

        pdf_url = m.group(1)
        if not pdf_url.startswith("http"):
            pdf_url = "https://macau.uni-kiel.de" + pdf_url
        print(f"  [macau] PDF: {pdf_url[:80]}")

        resp = context.request.get(pdf_url, timeout=300000, headers={"Referer": url})
        body = resp.body() or b""
        print(f"  [macau] GET: HTTP {resp.status} | {len(body)}B | CT: {resp.headers.get('content-type','')[:50]}")
        if is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, "macau: not valid PDF"
    except Exception as e:
        print(f"  [macau] Error: {str(e)[:80]}")
        return None, None, "macau: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def gupea_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """gupea.ub.gu.se: DSpace 7, /items/{uuid} -> /bitstreams/{uuid}/download."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "gupea: no resolve_url"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=45000)
        for _ in range(40):
            title = (page.title() or "").lower()
            if "just a moment" not in title and "loading" not in title \
               and "bot" not in title and "kiểm tra" not in title:
                break
            try:
                page.frame_locator('iframe[src*="challenges.cloudflare.com"]').first.locator("input").first.click(timeout=2000)
            except Exception:
                pass
            time.sleep(3)
        time.sleep(3)

        html = page.content()
        m = re.search(r'href="([^"]*?/bitstreams/[^"]*?/download[^"]*?)"', html, re.I)
        if not m:
            return None, None, "gupea: no /bitstreams/*/download link found"

        pdf_url = m.group(1)
        if not pdf_url.startswith("http"):
            pdf_url = "https://gupea.ub.gu.se" + pdf_url
        print(f"  [gupea] PDF: {pdf_url[:80]}")

        resp = context.request.get(pdf_url, timeout=60000, headers={"Referer": url})
        body = resp.body() or b""
        print(f"  [gupea] GET: HTTP {resp.status} | {len(body)}B | CT: {resp.headers.get('content-type','')[:50]}")
        if is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, "gupea: not valid PDF"
    except Exception as e:
        print(f"  [gupea] Error: {str(e)[:80]}")
        return None, None, "gupea: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def uwspace_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """uwspace.uwaterloo.ca: DSpace 7, /items/{uuid} -> extract /bitstreams/{uuid}/download."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "uwspace: no resolve_url"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=45000)
        for _ in range(30):
            title = (page.title() or "").lower()
            if "just a moment" not in title and "loading" not in title \
               and "chờ" not in title and "checking" not in title and "bot" not in title:
                break
            try:
                page.frame_locator('iframe[src*="challenges.cloudflare.com"]').first.locator("input").first.click(timeout=2000)
            except Exception:
                pass
            time.sleep(3)
        time.sleep(3)

        html = page.content()
        m = re.search(r'href="([^"]*?/bitstreams/[^"]*?/download[^"]*?)"', html, re.I)
        if not m:
            return None, None, "uwspace: no /bitstreams/*/download link found"

        pdf_url = m.group(1)
        if not pdf_url.startswith("http"):
            pdf_url = "https://uwspace.uwaterloo.ca" + pdf_url
        print(f"  [uwspace] PDF: {pdf_url[:80]}")

        resp = context.request.get(pdf_url, timeout=60000, headers={"Referer": url})
        body = resp.body() or b""
        print(f"  [uwspace] GET: HTTP {resp.status} | {len(body)}B | CT: {resp.headers.get('content-type','')[:50]}")
        if is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, "uwspace: not valid PDF"
    except Exception as e:
        print(f"  [uwspace] Error: {str(e)[:80]}")
        return None, None, "uwspace: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def tue_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """research.tue.nl: CF challenge on /files/ -> goto pdf to clear, then ctx.request."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "tue: no resolve_url"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()

        # Goto landing to clear CF on main domain
        page.goto(url, wait_until="domcontentloaded", timeout=45000)
        for _ in range(30):
            title = (page.title() or "").lower()
            if "just a moment" not in title and "loading" not in title \
               and "checking" not in title and "chờ" not in title:
                break
            try:
                page.frame_locator('iframe[src*="challenges.cloudflare.com"]').first.locator("input").first.click(timeout=2000)
            except Exception:
                pass
            time.sleep(3)
        time.sleep(3)

        # Extract PDF links from landing (supports legacy /files/*.pdf and pure.tue.nl/ws/portalfiles/...)
        html = page.content()
        c_pdf = extract_citation_pdf_url(html)
        pdf_links = [c_pdf] if c_pdf else []
        pdf_links.extend(re.findall(r'href="([^"]*?(?:/ws/portalfiles/|/files/)[^"]*?\.pdf[^"]*?)"', html, re.I))
        if not pdf_links:
            return None, None, "tue: no PDF link found"

        pdf_url = pdf_links[0]
        if not pdf_url.startswith("http"):
            pdf_url = urljoin(page.url, pdf_url)
        print(f"  [tue] PDF: {pdf_url[:80]}")

        # Goto the PDF URL to clear CF on /files/ host
        try:
            page.goto(pdf_url, wait_until="domcontentloaded", timeout=45000)
        except Exception as e:
            print(f"  [tue] goto pdf: {type(e).__name__} ({str(e)[:70]})")
        for _ in range(30):
            title = (page.title() or "").lower()
            if "just a moment" not in title and "loading" not in title and "checking" not in title:
                break
            try:
                page.frame_locator('iframe[src*="challenges.cloudflare.com"]').first.locator("input").first.click(timeout=2000)
            except Exception:
                pass
            time.sleep(3)
        time.sleep(3)

        resp = context.request.get(pdf_url, timeout=60000, headers={"Referer": url})
        body = resp.body() or b""
        print(f"  [tue] GET: HTTP {resp.status} | {len(body)}B | CT: {resp.headers.get('content-type','')[:50]}")
        if is_valid_pdf(body):
            return body, pdf_url, ""
        return None, None, "tue: not valid PDF"
    except Exception as e:
        print(f"  [tue] Error: {str(e)[:80]}")
        return None, None, "tue: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def dspace_legacy_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """DSpace legacy (Cineca): CF challenge + /handle/{id}/{h} -> /bitstream/handle/{id}/{h} -> /retrieve/{uuid}/*.pdf.
    Used by iris.unipa.it, arts.units.it, and similar DSpace legacy repos."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "dspace_legacy: no resolve_url"
    domain_key, _, _ = route_domain(urlsplit(url).netloc)
    tag = domain_key or "dspace_legacy"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=45000)
        for _ in range(30):
            title = (page.title() or "").lower()
            if "just a moment" not in title and "loading" not in title \
               and "chờ" not in title and "checking" not in title:
                break
            try:
                page.frame_locator('iframe[src*="challenges.cloudflare.com"]').first.locator("input").first.click(timeout=2000)
            except Exception:
                pass
            time.sleep(3)
        time.sleep(3)

        m = re.search(r"/(?:handle|bitstream)/(\d+)/(\d+)", url)
        if not m:
            return None, None, f"{tag}: no /handle/ or /bitstream/ pattern in URL"
        prefix = m.group(0).split("/")[1]
        base = url.split(f"/{prefix}/")[0].rstrip("/")
        handle_url = f"{base}/handle/{m.group(1)}/{m.group(2)}"

        # Neu URL da la direct bitstream PDF:
        if re.search(r"\.pdf(\?|$)", url, re.I) or "/bitstream/" in url:
            resp = context.request.get(url, timeout=60000, headers={"Referer": handle_url})
            b = resp.body() or b""
            if is_valid_pdf(b):
                return b, url, ""
            arr = page.evaluate("""async (u) => {
                try {
                    const r = await fetch(u, { credentials: 'include' });
                    if (!r.ok) return null;
                    const ab = await r.arrayBuffer();
                    return Array.from(new Uint8Array(ab));
                } catch { return null; }
            }""", url)
            if arr and is_valid_pdf(bytes(arr)):
                return bytes(arr), url, ""

        bitstream_url = f"{base}/bitstream/handle/{m.group(1)}/{m.group(2)}"

        resp = context.request.get(bitstream_url, timeout=30000)
        b = resp.body() or b""
        print(f"  [{tag}] bitstream: HTTP {resp.status} | {len(b)}B")
        if resp.status != 200:
            return None, None, f"{tag}: bitstream HTTP {resp.status}"

        html_str = b.decode("utf-8", errors="replace")
        pdf_links = re.findall(r'href="([^"]*?/retrieve/[^"]*?\.pdf[^"]*?)"', html_str, re.I)
        if not pdf_links:
            return None, None, f"{tag}: no /retrieve PDF link found"

        pdf_url = pdf_links[0]
        if not pdf_url.startswith("http"):
            pdf_url = base + pdf_url
        print(f"  [{tag}] PDF: {pdf_url[:80]}")

        resp2 = context.request.get(pdf_url, timeout=60000, headers={"Referer": url})
        b2 = resp2.body() or b""
        print(f"  [{tag}] GET: HTTP {resp2.status} | {len(b2)}B")
        if is_valid_pdf(b2):
            return b2, pdf_url, ""
        return None, None, f"{tag}: not valid PDF"
    except Exception as e:
        print(f"  [{tag}] Error: {str(e)[:80]}")
        return None, None, f"{tag}: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def iris_unipa_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """iris.unipa.it: CF challenge + DSpace legacy /bitstream -> /retrieve/{uuid}/*.pdf."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "iris_unipa: no resolve_url"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=45000)
        for _ in range(30):
            title = (page.title() or "").lower()
            if "just a moment" not in title and "loading" not in title \
               and "chờ" not in title and "checking" not in title:
                break
            try:
                page.frame_locator('iframe[src*="challenges.cloudflare.com"]').first.locator("input").first.click(timeout=2000)
            except Exception:
                pass
            time.sleep(3)
        time.sleep(3)

        m = re.search(r"/handle/(\d+)/(\d+)", url)
        if not m:
            return None, None, "iris_unipa: no /handle/{id}/{handle} pattern in URL"
        bitstream_url = f"https://iris.unipa.it/bitstream/handle/{m.group(1)}/{m.group(2)}"

        resp = context.request.get(bitstream_url, timeout=30000)
        b = resp.body() or b""
        print(f"  [iris_unipa] bitstream: HTTP {resp.status} | {len(b)}B")
        if resp.status != 200:
            return None, None, f"iris_unipa: bitstream HTTP {resp.status}"

        html_str = b.decode("utf-8", errors="replace")
        pdf_links = re.findall(r'href="([^"]*?/retrieve/[^"]*?\.pdf[^"]*?)"', html_str, re.I)
        if not pdf_links:
            return None, None, "iris_unipa: no /retrieve PDF link found"

        pdf_url = pdf_links[0]
        if not pdf_url.startswith("http"):
            pdf_url = "https://iris.unipa.it" + pdf_url
        print(f"  [iris_unipa] PDF: {pdf_url[:80]}")

        resp2 = context.request.get(pdf_url, timeout=60000, headers={"Referer": url})
        b2 = resp2.body() or b""
        print(f"  [iris_unipa] GET: HTTP {resp2.status} | {len(b2)}B")
        if is_valid_pdf(b2):
            return b2, pdf_url, ""
        return None, None, "iris_unipa: not valid PDF"
    except Exception as e:
        print(f"  [iris_unipa] Error: {str(e)[:80]}")
        return None, None, "iris_unipa: blocked"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def vdu_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """www.vdu.lt (VDU CRIS): SPA frontend tren www.vdu.lt/cris, REST API o host rieng
    portalcris.vdu.lt/server -> /api/pid/find?id={handle} -> bundles -> ORIGINAL bitstream content."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "vdu: no resolve_url"
    mh = re.search(r"/cris/handle/([^?#]+)", url, re.I)
    if not mh:
        return None, None, "vdu: no /cris/handle/{id} in URL"
    handle = mh.group(1).strip("/")

    api = "https://portalcris.vdu.lt/server/api"
    try:
        session = create_curl_session()
        session.headers.update({"Accept": "application/json"})

        r = session.get(f"{api}/pid/find", params={"id": handle}, timeout=60)
        if r.status_code != 200:
            return None, None, f"vdu: pid/find HTTP {r.status_code}"
        item = r.json()
        item_uuid = item.get("id") or item.get("uuid")
        if not item_uuid:
            return None, None, "vdu: pid/find returned no item id"
        print(f"  [vdu] item {item_uuid} | {str(item.get('name',''))[:60]}")

        rb = session.get(f"{api}/core/items/{item_uuid}/bundles", timeout=60)
        if rb.status_code != 200:
            return None, None, f"vdu: bundles HTTP {rb.status_code}"
        bundles = rb.json().get("_embedded", {}).get("bundles", [])

        targets: list[dict] = []
        for b in sorted(bundles, key=lambda x: 0 if x.get("name") == "ORIGINAL" else 1):
            rbs = session.get(f"{api}/core/bundles/{b['uuid']}/bitstreams", timeout=60)
            if rbs.status_code != 200:
                continue
            for s in rbs.json().get("_embedded", {}).get("bitstreams", []):
                if (s.get("sizeBytes") or 0) > 2000:
                    targets.append(s)

        for s in targets:
            content = (s.get("_links", {}).get("content", {}) or {}).get("href")
            if not content:
                continue
            print(f"  [vdu] bitstream {str(s.get('name',''))[:60]} | {s.get('sizeBytes')}B")
            rc = session.get(content, timeout=_pdf_timeout(content), allow_redirects=True)
            print(f"  [vdu] GET: HTTP {rc.status_code} | {len(rc.content)}B")
            if rc.status_code == 200 and is_valid_pdf(rc.content):
                return rc.content, content, ""
        return None, None, "vdu: no valid PDF bitstream found"
    except Exception as e:
        print(f"  [vdu] Error: {str(e)[:80]}")
        return None, None, "vdu: blocked"




def ssrn_download_fetch(entry: dict) -> tuple[bytes | None, str, str]:
    """SSRN (papers.ssrn.com / www.ssrn.com): Cloudflare turnstile + OneTrust cookie + browser download event.

    Dung dedicated browser (khong shared) de tranh loi thread-affinity
    "cannot switch to a different thread" khi batch crawler goi tu thread khac.
    Retry toi da 3 lan voi delay tang dan + fallback direct Delivery.cfm URL.
    """
    return _ssrn_fetch(entry)


def _ssrn_fetch(entry: dict) -> tuple[bytes | None, str, str]:
    url = (entry.get("resolve_url") or "").strip()
    doi = (entry.get("doi") or "").strip()
    m_ssrn = re.search(r"abstract_id=(\d+)", url, re.I) or re.search(r"abstractid=(\d+)", url, re.I) or re.search(r"ssrn\.(\d+)", doi or url, re.I)
    abstract_id = m_ssrn.group(1) if m_ssrn else ""
    if abstract_id and "papers.ssrn.com" not in url:
        url = f"https://papers.ssrn.com/sol3/papers.cfm?abstract_id={abstract_id}"

    last_reason = ""
    proxy_candidates = []
    for cand_px in [entry.get("proxy_url"), FALLBACK_PROXY, get_proxifly_proxy()]:
        if cand_px and cand_px not in proxy_candidates:
            proxy_candidates.append(cand_px)
    if not proxy_candidates:
        proxy_candidates = [None]

    for attempt in range(3):
        if attempt > 0:
            delay = 5 + attempt * 3  # 8s, 11s
            print(f"  [ssrn] Retry {attempt + 1}/3 after {delay}s delay...")
            time.sleep(delay)

        cur_proxy = proxy_candidates[attempt % len(proxy_candidates)]
        # Dedicated browser per attempt — khong dung get_shared_browser()
        # de tranh loi greenlet "cannot switch to a different thread".
        browser = None
        context = None
        try:
            launch_kw = {"headless": True, "humanize": True}
            if cur_proxy:
                launch_kw["proxy"] = cur_proxy
                print(f"  [ssrn] Attempt {attempt + 1} via proxy {cur_proxy}")
            browser = safe_launch(**launch_kw)
            context = browser.new_context(no_viewport=True, accept_downloads=True)
            page = context.new_page()

            # Navigate (retry goto 3 lan)
            for nav_try in range(3):
                try:
                    page.goto(url, timeout=40000, wait_until="domcontentloaded")
                    break
                except Exception:
                    if nav_try == 2:
                        raise
                    time.sleep(3)

            # Cho Cloudflare turnstile / challenge pass
            cf_passed = False
            for _ in range(35):
                title = (page.title() or "").lower()
                cur_url = page.url
                if (
                    "__cf_chl_tk" in cur_url
                    or title.startswith("loading ")
                    or any(c in title for c in _CF_CHALLENGE_TITLES)
                    or "chờ" in title
                    or "loading" in title
                    or "challenge" in title
                    or "security verification" in title
                    or len(title) <= 5
                ):
                    _click_cf_turnstile_bbox(page)
                    time.sleep(2)
                else:
                    cf_passed = True
                    break

            if not cf_passed:
                print(f"  [ssrn] Attempt {attempt + 1}: Cloudflare challenge not passed (timeout)")
                last_reason = "blocked"
                continue

            time.sleep(3)

            # Tat banner OneTrust cookie de tranh chan pointer
            try:
                btn_cc = page.query_selector("#onetrust-accept-btn-handler, button:has-text('Accept All Cookies'), button:has-text('Accept')")
                if btn_cc:
                    btn_cc.click()
                    time.sleep(1)
            except Exception:
                pass

            # Tim nut / link download
            dl_btn = None
            for sel in [
                "a:has-text('Download This Paper')",
                "a[href*='Delivery.cfm']:not([href*='type=2'])",
                "a.button-download",
                "a[href*='Delivery.cfm']",
            ]:
                try:
                    el = page.query_selector(sel)
                    if el:
                        dl_btn = el
                        break
                except Exception:
                    pass

            # --- Attempt A: click download button ---
            if dl_btn:
                pdf_href = dl_btn.get_attribute("href") or f"https://papers.ssrn.com/sol3/Delivery.cfm?abstractid={abstract_id}"
                if not pdf_href.startswith("http"):
                    pdf_href = urljoin(page.url, pdf_href)
                try:
                    with page.expect_download(timeout=60000) as dl_info:
                        dl_btn.click(force=True)
                    dl = dl_info.value
                    dl_path = dl.path()
                    if dl_path:
                        data = Path(dl_path).read_bytes()
                        if is_valid_pdf(data):
                            print(f"  [ssrn] Downloaded PDF: {len(data)/1024:.1f} KB")
                            return data, pdf_href, ""
                except Exception as e_dl:
                    print(f"  [ssrn] Attempt {attempt + 1}: download button click failed: {str(e_dl)[:60]}")

            # --- Attempt B: direct Delivery.cfm URL (same context, cookies preserved) ---
            if abstract_id:
                delivery_url = f"https://papers.ssrn.com/sol3/Delivery.cfm?abstractid={abstract_id}"
                if not dl_btn:
                    print(f"  [ssrn] Attempt {attempt + 1}: No download button, trying direct Delivery.cfm...")
                else:
                    print(f"  [ssrn] Attempt {attempt + 1}: Button click failed, trying direct Delivery.cfm...")
                try:
                    with page.expect_download(timeout=45000) as dl_info:
                        page.goto(delivery_url, timeout=45000)
                    dl = dl_info.value
                    dl_path = dl.path()
                    if dl_path:
                        data = Path(dl_path).read_bytes()
                        if is_valid_pdf(data):
                            print(f"  [ssrn] Downloaded PDF via direct Delivery.cfm: {len(data)/1024:.1f} KB")
                            return data, delivery_url, ""
                except Exception as e_direct:
                    print(f"  [ssrn] Attempt {attempt + 1}: direct Delivery.cfm failed: {str(e_direct)[:60]}")

            if not dl_btn:
                last_reason = "no_download_button"
            else:
                last_reason = "download_failed"

        except Exception as exc:
            print(f"  [ssrn] Attempt {attempt + 1} error: {str(exc)[:80]}")
            last_reason = f"ssrn: {str(exc)[:50]}"
        finally:
            if context:
                try:
                    context.close()
                except Exception:
                    pass
            if browser:
                try:
                    browser.close()
                except Exception:
                    pass

    return None, "", last_reason


def sagepub_download_fetch(entry: dict, candidates: list[str]) -> tuple[bytes | None, str, str]:
    """journals.sagepub.com: needs proxy + CloakBrowser CF clearance -> ctx.request /doi/pdf/{doi}?download=true."""
    raw_url = (entry.get("resolve_url") or "").strip()
    clean_url = re.sub(r"\?__cf_chl_rt_tk=.*$", "", raw_url)
    proxy_candidates = []
    for cand_px in [entry.get("proxy_url"), FALLBACK_PROXY, get_proxifly_proxy()]:
        if cand_px and cand_px not in proxy_candidates:
            proxy_candidates.append(cand_px)
    if not proxy_candidates:
        proxy_candidates = [None]

    for cur_px in proxy_candidates[:2]:
        context = None
        try:
            browser = get_shared_browser(cur_px)
            context = browser.new_context(no_viewport=True)
            page = context.new_page()
            got: dict[str, object] = {}

            def _on_resp(res):
                try:
                    if res.status == 200 and ("pdf" in (res.headers.get("content-type") or "").lower()):
                        bb = res.body()
                        if is_valid_pdf(bb):
                            got["data"] = bb
                            got["url"] = res.url
                except Exception:
                    pass

            page.on("response", _on_resp)
            landing = clean_url or (candidates[0] if candidates else "")
            try:
                page.goto(landing, wait_until="domcontentloaded", timeout=45000)
            except Exception:
                pass
            for _ in range(20):
                if "data" in got:
                    break
                t = (page.title() or "").lower()
                if t and not t.startswith("loading ") and not any(c in t for c in _CF_CHALLENGE_TITLES):
                    time.sleep(1)
                    break
                _click_cf_turnstile_bbox(page)
                time.sleep(2)
            if "data" in got:
                return got["data"], str(got.get("url") or landing), ""  # type: ignore[return-value]

            for cand in candidates:
                try:
                    page.goto(cand, wait_until="domcontentloaded", timeout=35000)
                except Exception:
                    pass
                for _ in range(15):
                    if "data" in got:
                        break
                    t2 = (page.title() or "").lower()
                    if t2 and not t2.startswith("loading ") and not any(c in t2 for c in _CF_CHALLENGE_TITLES):
                        time.sleep(1)
                        break
                    _click_cf_turnstile_bbox(page)
                    time.sleep(2)
                if "data" in got:
                    return got["data"], str(got.get("url") or cand), ""  # type: ignore[return-value]
                resp = context.request.get(cand, timeout=30000, headers={"Referer": landing})
                bb = resp.body() or b""
                print(f"  [sagepub] HTTP {resp.status} | {len(bb)}B | {cand[:80]}", flush=True)
                if resp.status == 200 and is_valid_pdf(bb):
                    return bb, cand, ""
            return None, "", "sagepub: paywall or no PDF"
        except Exception as exc:
            print(f"  [sagepub] proxy {cur_px} err: {str(exc)[:70]}")
        finally:
            if context:
                try:
                    context.close()
                except Exception:
                    pass
    return None, "", "sagepub: blocked"


def wiley_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """onlinelibrary.wiley.com / advanced.onlinelibrary.wiley.com: solve CF Turnstile on /doi/{doi}
    landing first (follows domain redirects like advanced.onlinelibrary.wiley.com), then fetch /doi/pdfdirect/."""
    doi = _extract_wiley_doi(entry)
    if not doi:
        return None, None, "wiley: no DOI"
    landing_url = f"https://onlinelibrary.wiley.com/doi/{doi}"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(landing_url, wait_until="domcontentloaded", timeout=30000)
        for _ in range(12):
            t = (page.title() or "").lower()
            if t and not t.startswith("loading ") and not any(c in t for c in _CF_CHALLENGE_TITLES):
                time.sleep(1)
                break
            _click_cf_turnstile_bbox(page)
            time.sleep(2)
        final_host = urlsplit(page.url).netloc or "onlinelibrary.wiley.com"
        pdf_cands = list(dict.fromkeys([
            f"https://{final_host}/doi/pdfdirect/{doi}?download=true",
            f"https://onlinelibrary.wiley.com/doi/pdfdirect/{doi}?download=true",
            f"https://{final_host}/doi/pdf/{doi}",
        ]))
        for cand in pdf_cands:
            try:
                r = context.request.get(cand, timeout=20000, headers={"Referer": page.url})
                bb = r.body() or b""
                print(f"  [wiley] HTTP {r.status} | {len(bb)}B | {cand[:80]}", flush=True)
                if r.status == 200 and is_valid_pdf(bb):
                    return bb, cand, ""
            except Exception:
                pass
            dl = _inpage_blob_download(page, cand, filename="wiley.pdf", fetch_timeout_ms=15000, log_prefix="wiley")
            if dl and is_valid_pdf(dl):
                return dl, cand, ""
        return None, None, "wiley: paywall or blocked"
    except Exception as exc:
        return None, None, f"wiley: {str(exc)[:60]}"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def cf_meta_ojs_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """CF Turnstile landing -> extract citation_pdf_url / OJS /article/download/ / PDF links -> fetch in same session.
    Verified on: chemrxiv.org, www.scielo.cl, smujo.id, ejournals.epublishing.ekt.gr, nvlvet.com.ua.
    """
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "cf_meta_ojs: no URL"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=30000)

        for _ in range(12):
            t = (page.title() or "").lower()
            if t and not t.startswith("loading ") and not any(c in t for c in _CF_CHALLENGE_TITLES):
                time.sleep(1.0)
                break
            _click_cf_turnstile_bbox(page)
            time.sleep(2.0)

        final_url = page.url or url
        cands = page.evaluate("""() => {
            const out = [];
            const push = (u) => { if (u && typeof u === 'string' && !out.includes(u)) out.push(u); };
            document.querySelectorAll('meta[name="citation_pdf_url"], meta[name="CITATION_PDF_URL"]').forEach(m => push(m.content));
            document.querySelectorAll('a[href]').forEach(a => {
                const h = a.href || '';
                const t = (a.innerText || '').toLowerCase();
                const hl = h.toLowerCase();
                if (hl.includes('/suppl/') || hl.includes('suppl_file')) return;
                if (hl.includes('.pdf') || hl.includes('/article/download/') || hl.includes('pdfdirect')
                    || hl.includes('sci_pdf') || hl.includes('format=pdf')
                    || (t.includes('pdf') && (hl.includes('/article/view/') || hl.includes('/download') || hl.includes('/pdf')))) {
                    push(h);
                }
            });
            return out;
        }""") or []

        expanded: list[str] = []
        for c in cands:
            full = urljoin(final_url, c)
            if "/article/view/" in full and re.search(r"/article/view/\d+/\d+", full):
                dl = full.replace("/article/view/", "/article/download/", 1)
                if dl not in expanded:
                    expanded.append(dl)
            if full not in expanded:
                expanded.append(full)

        if not expanded:
            return None, None, "cf_meta_ojs: no PDF links found after CF"

        for cand in expanded[:5]:
            try:
                r = context.request.get(cand, timeout=25000, headers={"Referer": final_url})
                bb = r.body() or b""
                print(f"  [cf_meta_ojs] HTTP {r.status} | {len(bb)}B | {cand[:80]}", flush=True)
                if r.status == 200 and is_valid_pdf(bb):
                    return bb, cand, ""
            except Exception:
                pass
            dl = _inpage_blob_download(page, cand, filename="paper.pdf", fetch_timeout_ms=15000, log_prefix="cf_meta_ojs")
            if dl and is_valid_pdf(dl):
                return dl, cand, ""
        return None, None, "cf_meta_ojs: PDF download failed"
    except Exception as exc:
        return None, None, f"cf_meta_ojs: {str(exc)[:60]}"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def epfl_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """infoscience.epfl.ch: DSpace 7 SPA rate-limits curl (HTTP 429); resolve /record/{id} ->
    /entities/publication/{uuid} in CloakBrowser then query /server/api/core/items/{uuid}/bundles."""
    url = (entry.get("resolve_url") or "").strip()
    if not url:
        return None, None, "epfl: no URL"
    context = None
    try:
        browser = get_shared_browser()
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=45000)
        for _ in range(8):
            if "/entities/publication/" in page.url:
                break
            time.sleep(1.5)
        m_item = re.search(r"/entities/publication/([0-9a-f-]{36})", page.url, re.I)
        if not m_item:
            return None, None, "epfl: no item UUID"
        item_uuid = m_item.group(1)
        rb = context.request.get(f"https://infoscience.epfl.ch/server/api/core/items/{item_uuid}/bundles", timeout=25000)
        if rb.status != 200:
            return None, None, f"epfl: bundles HTTP {rb.status}"
        bundles = json.loads(rb.body() or b"{}").get("_embedded", {}).get("bundles", [])
        orig_first = [bd for bd in bundles if bd.get("name") == "ORIGINAL"] + [bd for bd in bundles if bd.get("name") != "ORIGINAL"]
        for bd in orig_first:
            bl = ((bd.get("_links") or {}).get("bitstreams") or {}).get("href") or ""
            bl = re.sub(r"^https?://[^/]+", "https://infoscience.epfl.ch", bl)
            if not bl:
                continue
            rbs = context.request.get(bl, timeout=25000)
            if rbs.status != 200:
                continue
            for bs in json.loads(rbs.body() or b"{}").get("_embedded", {}).get("bitstreams", []):
                fname = (bs.get("name") or "").lower()
                dl_u = ((bs.get("_links") or {}).get("content") or {}).get("href") or ""
                dl_u = re.sub(r"^https?://[^/]+", "https://infoscience.epfl.ch", dl_u)
                if not dl_u or (not fname.endswith(".pdf") and bs.get("bundleName") == "LICENSE"):
                    continue
                if fname.endswith(".pdf"):
                    rp = context.request.get(dl_u, timeout=60000)
                    bb = rp.body() or b""
                    print(f"  [epfl] {bs.get('name')} | HTTP {rp.status} | {len(bb)}B", flush=True)
                    if rp.status == 200 and is_valid_pdf(bb):
                        return bb, dl_u, ""
        return None, None, "epfl: no public PDF bitstream"
    except Exception as exc:
        return None, None, f"epfl: {str(exc)[:60]}"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def sciencedirect_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """sciencedirect.com: clear CF Turnstile -> capture direct sciencedirectassets PDF or /pdfft?md5=..."""
    raw_url = (entry.get("resolve_url") or "").strip()
    clean_url = re.sub(r"\?__cf_chl_rt_tk=.*$", "", raw_url)
    clean_url = re.sub(r"\?via%3Dihub$", "", clean_url, flags=re.I)
    if not clean_url:
        return None, None, "sciencedirect: no URL"
    proxy_list: list[str | None] = [entry.get("proxy_url")] if entry.get("proxy_url") else [None]
    alt_px = FALLBACK_PROXY or get_proxifly_proxy()
    if alt_px and alt_px not in proxy_list:
        proxy_list.append(alt_px)
    proxy_list = proxy_list[:2]
    for cur_px in proxy_list:
        sd_browser = None
        context = None
        try:
            sd_kw: dict[str, object] = {"headless": True}
            if cur_px:
                sd_kw["proxy"] = cur_px
            sd_browser = safe_launch(**sd_kw)
            context = sd_browser.new_context(no_viewport=True)
            page = context.new_page()
            got: dict[str, object] = {}

            def _on_sd_resp(res):
                try:
                    if res.status != 200:
                        return
                    ct = (res.headers.get("content-type") or "").lower()
                    u = (res.url or "").lower()
                    if "application/pdf" in ct or "sciencedirectassets.com" in u or "/pdfft" in u:
                        bb = res.body()
                        if is_valid_pdf(bb):
                            got["data"] = bb
                            got["url"] = res.url
                except Exception:
                    pass

            page.on("response", _on_sd_resp)
            try:
                page.goto(clean_url, wait_until="domcontentloaded", timeout=30000)
            except Exception:
                pass
            for _ in range(12):
                if "data" in got:
                    return got["data"], str(got.get("url") or clean_url), ""  # type: ignore[return-value]
                t = (page.title() or "").lower()
                if t and not t.startswith("loading ") and not any(c in t for c in _CF_CHALLENGE_TITLES):
                    time.sleep(1.5)
                    break
                _click_cf_turnstile_bbox(page)
                time.sleep(2)
            if "data" in got:
                return got["data"], str(got.get("url") or clean_url), ""  # type: ignore[return-value]
            cur_title = (page.title() or "").lower()
            html = page.content()
            print(f"  [sd] landing title={(page.title() or '')[:40]!r} len={len(html)} px={cur_px or 'direct'}", flush=True)
            m_pdf = re.search(r'[^\s"\'<>]+/pdfft\?[^\s"\'<>]+', html, re.I)
            if not m_pdf:
                if not cur_title or cur_title.startswith("loading ") or any(c in cur_title for c in _CF_CHALLENGE_TITLES) or len(html) < 50000:
                    continue
                return None, None, "sciencedirect: paywall or no pdfft"
            pdfft_url = urljoin("https://www.sciencedirect.com", html_unescape(m_pdf.group(0)))
            print(f"  [sd] pdfft: {pdfft_url[:80]}", flush=True)
            try:
                page.goto(pdfft_url, wait_until="domcontentloaded", timeout=25000)
            except Exception:
                pass
            for _ in range(10):
                if "data" in got:
                    return got["data"], str(got.get("url") or pdfft_url), ""  # type: ignore[return-value]
                _click_cf_turnstile_bbox(page)
                time.sleep(2)
            print(f"  [sd] after pdfft wait: url={page.url[:70]} title={(page.title() or '')[:35]!r}", flush=True)
            rp = context.request.get(pdfft_url, timeout=30000, headers={"Referer": page.url or clean_url})
            bb = rp.body() or b""
            print(f"  [sd] pdfft HTTP {rp.status} | {len(bb)}B", flush=True)
            if rp.status == 200 and is_valid_pdf(bb):
                return bb, pdfft_url, ""
        except Exception as exc:
            print(f"  [sd] err: {str(exc)[:60]}", flush=True)
        finally:
            if context:
                try:
                    context.close()
                except Exception:
                    pass
            if sd_browser:
                try:
                    sd_browser.close()
                except Exception:
                    pass
    return None, None, "sciencedirect: pdfft blocked"

def sciendo_download_fetch(entry: dict) -> tuple[bytes | None, str, str]:
    """sciendo.com / reference-global.com:
    AWS WAF challenge (202) -> cloakbrowser clear, redirect sang reference-global.com
    -> lay citation_pdf_url / expect_download -> PDF.
    """
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return None, "", "sciendo: no URL"

    try:
        browser = get_shared_browser()
        ctx = browser.new_context(accept_downloads=True, no_viewport=True, locale="en-US")
        page = ctx.new_page()
        try:
            page.goto(url, timeout=30000)
            try:
                page.wait_for_url("**/reference-global.com/**", timeout=20000)
            except Exception:
                pass
            time.sleep(3)

            content = page.content()
            pdf_url = extract_citation_pdf_url(content)
            if not pdf_url:
                m = re.search(r'href="([^"]*(?:/download/article/|\.pdf)[^"]*)"', content, re.I)
                if m:
                    pdf_url = urljoin(page.url, html_unescape(m.group(1)))

            if not pdf_url:
                doi = (entry.get("doi") or "").strip()
                if not doi:
                    m_doi = re.search(r"(10\.\d{4,9}/[-._;()/:A-Za-z0-9]+)", url)
                    if m_doi:
                        doi = m_doi.group(1)
                if doi:
                    pdf_url = f"https://reference-global.com/download/article/{doi}.pdf"

            if not pdf_url:
                return None, "", "sciendo: no PDF URL found on page"

            with page.expect_download(timeout=30000) as download_info:
                try:
                    page.goto(pdf_url)
                except Exception as e:
                    if "Download is starting" not in str(e):
                        raise
            download = download_info.value
            temp_path = Path(download.path())
            data = temp_path.read_bytes()
            if is_valid_pdf(data):
                return data, pdf_url, ""
            return None, pdf_url, f"sciendo: invalid PDF ({len(data)} bytes)"
        finally:
            ctx.close()
    except Exception as e:
        return None, "", f"sciendo: {e}"




def wjgnet_download_fetch(entry: dict) -> tuple[bytes | None, str, str]:
    """wjgnet.com: Baishideng Publishing Group.
    Trang goc co Azure WAF (403) -> cloakbrowser vuot WAF -> trich xuat link f6publishing DownLoadFile.aspx
    (uu tien TypeId=1) -> tai PDF tu Azure Blob Storage.
    """
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return None, "", "wjgnet: no url"

    try:
        browser = get_shared_browser()
        ctx = browser.new_context(no_viewport=True, locale="en-US")
        page = ctx.new_page()
        try:
            page.goto(url, timeout=30000)
            time.sleep(5)
            content = page.content()

            links = re.findall(
                r'href=[\x22\x27](https://www\.f6publishing\.com/forms/main/DownLoadFile\.aspx[^\x22\x27]+)[\x22\x27]',
                content,
                re.I,
            )
            if not links:
                return None, "", "wjgnet: no f6publishing download link found on page"

            sorted_links = sorted(
                list(set(links)),
                key=lambda l: 0 if ("TypeId=1&" in l or "TypeId=1" in l) else (1 if "TypeId=5" in l else 2),
            )

            s = create_curl_session()
            for raw_dl in sorted_links:
                dl_url = html_unescape(raw_dl)
                try:
                    r = s.get(dl_url, timeout=REQUEST_TIMEOUT, allow_redirects=True)
                    if r.status_code == 200 and is_valid_pdf(r.content):
                        return r.content, r.url or dl_url, ""
                except Exception:
                    continue

            return None, "", "wjgnet: failed to download valid PDF from f6publishing links"
        finally:
            ctx.close()
    except Exception as e:
        return None, "", f"wjgnet: {e}"




def riunet_download_fetch(entry: dict) -> tuple[bytes | None, str, str]:
    """riunet.upv.es: DSpace 7 + Anubis PoW challenge.
    Browser solves Anubis PoW on handle page, waits for redirect to /entities/publication/...,
    extracts bitstream/download link, triggers download via expect_download.
    """
    url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not url:
        return None, "", "riunet: no url"

    try:
        browser = get_shared_browser()
        ctx = browser.new_context(no_viewport=True, accept_downloads=True, locale="en-US")
        page = ctx.new_page()
        try:
            page.goto(url, wait_until="domcontentloaded", timeout=40000)
            for _ in range(25):
                t = (page.title() or "").lower()
                if "making sure" not in t and "bot" not in t and "loading" not in t:
                    break
                time.sleep(3)
            time.sleep(3)

            html = page.content()
            cands = []
            cu = extract_citation_pdf_url(html)
            if cu:
                cands.append(urljoin(page.url, cu))
            for href in extract_pdf_hrefs(html, page.url):
                if href not in cands:
                    cands.append(href)
            for b in re.findall(r'href=[\x22\x27]([^\x22\x27]*(?:bitstreams|download)[^\x22\x27]*)[\x22\x27]', html, re.I):
                u = urljoin(page.url, b)
                if u not in cands:
                    cands.append(u)

            if not cands:
                return None, "", "riunet: no bitstream link found on page"

            for cand in cands:
                try:
                    with page.expect_download(timeout=60000) as dl_info:
                        try:
                            page.goto(cand, wait_until="domcontentloaded", timeout=40000)
                        except Exception as e:
                            if "Download is starting" not in str(e):
                                raise
                    dl = dl_info.value
                    temp_p = Path(dl.path())
                    data = temp_p.read_bytes()
                    if is_valid_pdf(data):
                        return data, cand, ""
                except Exception:
                    continue

            return None, "", "riunet: failed to download valid PDF"
        finally:
            ctx.close()
    except Exception as e:
        return None, "", f"riunet: {e}"




    except Exception as e:
        return None, "", f"riunet: {e}"


def avmajournals_download_fetch(entry: dict) -> tuple[bytes | None, str | None, str]:
    """AVMA Journals (avmajournals.avma.org):
    1. Format /downloadpdf/.../*.pdf -> /view/.../*.xml.
    2. Load /view/.../*.xml in CloakBrowser and wait for Chakra/React SPA to render Download PDF link.
    3. Click Download PDF (or navigate to extracted /downloadpdf/view/.../*.pdf href) to trigger
       authenticated /rest/pdf-watermark/v1/.../watermark-pdf/ response and capture valid PDF bytes.
    """
    resolve_url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not resolve_url:
        return None, None, "avmajournals: missing resolve_url"

    view_url = _avma_to_view_url(resolve_url)
    proxy_url = entry.get("proxy_url") or None
    context = None
    try:
        browser = get_shared_browser(proxy_url)
        context = browser.new_context(
            no_viewport=True,
            accept_downloads=True,
            ignore_https_errors=bool(proxy_url),
        )
        page = context.new_page()
        captured: dict[str, bytes | str] = {}
        watermark_urls: list[str] = []

        def _attach(p):
            def _on_resp(res):
                try:
                    ct = (res.headers.get("content-type") or "").lower()
                    rurl = res.url or ""
                    if "watermark-pdf" in rurl and rurl not in watermark_urls:
                        watermark_urls.append(rurl)
                    if res.status == 200 and ("application/pdf" in ct or "watermark-pdf" in rurl):
                        b = res.body()
                        if is_valid_pdf(b):
                            captured["bytes"] = b
                            captured["url"] = rurl
                except Exception:
                    pass
            p.on("response", _on_resp)

        _attach(page)
        context.on("page", _attach)

        print(f"  [avmajournals] goto {view_url}")
        try:
            page.goto(view_url, wait_until="domcontentloaded", timeout=45000)
        except Exception:
            pass

        for _ in range(25):
            if "bytes" in captured:
                break
            t = (page.title() or "").lower()
            if any(c in t for c in _CF_CHALLENGE_TITLES):
                _click_cf_turnstile_bbox(page)
            try:
                if page.evaluate("() => !!document.querySelector('a[href*=\"downloadpdf\"]')"):
                    break
            except Exception:
                pass
            time.sleep(1.5)

        time.sleep(1)
        href = None
        try:
            href = page.evaluate("""() => {
                const toast = document.getElementById('toast:cookieBanner');
                if (toast) toast.remove();
                const a = document.querySelector('a[href*="downloadpdf"]');
                return a ? a.getAttribute('href') : null;
            }""")
        except Exception:
            pass

        def _wait_for_pdf(seconds: int) -> None:
            for _ in range(seconds):
                if "bytes" in captured:
                    return
                if watermark_urls:
                    try:
                        r_wm = context.request.get(watermark_urls[-1], timeout=30000)
                        b_wm = r_wm.body()
                        if r_wm.status == 200 and is_valid_pdf(b_wm):
                            captured["bytes"] = b_wm
                            captured["url"] = watermark_urls[-1]
                            return
                    except Exception:
                        pass
                time.sleep(1)

        if href and "bytes" not in captured:
            try:
                page.evaluate("""() => {
                    const a = document.querySelector('a[href*="downloadpdf"]');
                    if (a) a.click();
                }""")
            except Exception:
                pass

            _wait_for_pdf(8)

            if "bytes" not in captured:
                dl_url = urljoin(page.url, href)
                print(f"  [avmajournals] navigating to PDF link: {dl_url}")
                try:
                    page.goto(dl_url, wait_until="domcontentloaded", timeout=45000)
                except Exception:
                    pass
                _wait_for_pdf(20)

        if "bytes" in captured and is_valid_pdf(captured["bytes"]):  # type: ignore[arg-type]
            return captured["bytes"], str(captured.get("url") or view_url), ""  # type: ignore[return-value]
        return None, None, "avmajournals: failed to download valid PDF"
    except Exception as e:
        return None, None, f"avmajournals: {str(e)[:120]}"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def frontiers_conf_fetch(entry: dict) -> tuple[bytes | None, str, str]:
    """Frontiers conference abstract:
    1. Truy cap landing page Frontiers bang cloakbrowser voi Proxifly proxy (vuot chan NCBI doi voi IP Viet Nam).
    2. Click nut lbtnPubMed (__doPostBack sang NCBI PubMed/Bookshelf).
    3. Kiem tra xem NCBI PubMed / PMC / Bookshelf co full text PDF khong -> download qua proxy.
    4. Neu NCBI PubMed khong co full text / chi co abstract -> fallback sang ResearchGate tier.
    """
    resolve_url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    doi = (entry.get("doi") or "").strip()
    if not doi:
        m = re.search(r"(10\.3389/[^\s/?#]+)", resolve_url)
        if m:
            doi = m.group(1).rstrip("/")
            entry["doi"] = doi

    proxy_url = entry.get("proxy_url") or get_proxifly_proxy()
    entry["proxy_url"] = proxy_url

    print(f"  [Frontiers] Conference abstract: accessing via cloakbrowser + proxy ({proxy_url})...")
    ctx = None
    try:
        browser = get_shared_browser(proxy_url=proxy_url)
        ctx = browser.new_context(no_viewport=True, accept_downloads=True, locale="en-US")
        page = ctx.new_page()
        page.goto(resolve_url, wait_until="domcontentloaded", timeout=40000)
        time.sleep(2)

        # Tim nut lbtnPubMed
        btn = page.locator("#ctl00_ctl00_MainContentPlaceHolder_RightMenuContent_ucAbstractRightMenu_lbtnPubMed, a[id*='lbtnPubMed'], a[href*='lbtnPubMed']")
        if btn.count() > 0:
            print("  [Frontiers] Triggering PubMed postback via proxy...")
            try:
                with page.expect_navigation(timeout=25000):
                    btn.first.click()
            except Exception as e:
                print(f"  [Frontiers] Navigation note: {e}")

            ncbi_url = page.url
            print(f"  [NCBI] Navigated to: {ncbi_url}")
            time.sleep(3)

            if "abuse" in ncbi_url.lower() or "misuse.ncbi" in ncbi_url.lower():
                print("  [NCBI] Blocked by abuse detection.")
            else:
                html = page.content()
                # 1. Meta citation_pdf_url
                meta_pdf = extract_citation_pdf_url(html)
                if meta_pdf:
                    print(f"  [NCBI] Found meta citation_pdf_url: {meta_pdf}")
                    data, d_url, _ = curl_fetch(entry, [meta_pdf])
                    if data and is_valid_pdf(data):
                        return data, d_url, ""

                # 2. PDF links tren trang
                for href in extract_pdf_hrefs(html, ncbi_url):
                    data, d_url, _ = curl_fetch(entry, [href])
                    if data and is_valid_pdf(data):
                        return data, d_url, ""

                # 3. PMC article / Bookshelf links
                pmc_links = re.findall(r'href=[\'"]([^\'"]*?(?:pmc/articles/PMC\d+|books/NBK\d+)[^\'"]*)[\'"]', html, re.I)
                if pmc_links:
                    pmc_target = urljoin(ncbi_url, html_unescape(pmc_links[0]))
                    print(f"  [NCBI] Checking PMC/Bookshelf target: {pmc_target}")
                    try:
                        page.goto(pmc_target, wait_until="domcontentloaded", timeout=30000)
                        p_html = page.content()
                        p_meta = extract_citation_pdf_url(p_html)
                        if p_meta:
                            data, d_url, _ = curl_fetch(entry, [p_meta])
                            if data and is_valid_pdf(data):
                                return data, d_url, ""
                        for href in extract_pdf_hrefs(p_html, page.url):
                            data, d_url, _ = curl_fetch(entry, [href])
                            if data and is_valid_pdf(data):
                                return data, d_url, ""
                    except Exception:
                        pass

                print("  [NCBI] No full-text PDF found on PubMed/Bookshelf for this conference abstract.")
        else:
            print("  [Frontiers] PubMed button not found on abstract page.")
    except Exception as e:
        print(f"  [Frontiers] Browser/Proxy error: {e}")
    finally:
        if ctx:
            try:
                ctx.close()
            except Exception:
                pass

    # Fallback to ResearchGate
    print("  [Frontiers] Falling back to ResearchGate...")
    rg_bytes, rg_url, rg_reason = researchgate_download_fetch(entry)
    if rg_bytes and is_valid_pdf(rg_bytes):
        return rg_bytes, rg_url, ""
    return None, "", rg_reason or "NCBI and RG both failed"


def maxapress_download_fetch(entry: dict, candidates: list[str] | None = None) -> tuple[bytes | None, str | None, str]:
    """Maxapress (maxapress.com / www.maxapress.com):
    Load landing page in CloakBrowser so FingerprintJS sets `deviceId` cookie,
    extract `/data/article/<journal>/preview/pdf/<slug>.pdf`, and fetch via context.request.
    """
    resolve_url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not resolve_url:
        return None, None, "maxapress: missing resolve_url"

    landing_url = resolve_url
    m_pdf_url = re.search(r"/data/article/[a-z]+/preview/pdf/(([a-z]+)[-_][^/?#]+)\.pdf", resolve_url, re.I)
    if m_pdf_url:
        landing_url = f"https://www.maxapress.com/article/doi/10.48130/{m_pdf_url.group(1)}"

    proxy_url = entry.get("proxy_url") or None
    context = None
    try:
        browser = get_shared_browser(proxy_url)
        context = browser.new_context(
            no_viewport=True,
            accept_downloads=True,
            ignore_https_errors=bool(proxy_url),
        )
        page = context.new_page()
        intercepted: dict[str, object] = {}

        def _on_resp(res):
            try:
                if res.status != 200:
                    return
                ct = (res.headers.get("content-type") or "").lower()
                u = res.url or ""
                if "application/pdf" in ct or "/preview/pdf/" in u.lower():
                    b = res.body()
                    if is_valid_pdf(b):
                        intercepted["bytes"] = b
                        intercepted["url"] = u
            except Exception:
                pass

        page.on("response", _on_resp)
        print(f"  [maxapress] goto {landing_url}")
        try:
            page.goto(landing_url, wait_until="networkidle", timeout=45000)
        except Exception:
            try:
                page.wait_for_load_state("domcontentloaded", timeout=15000)
            except Exception:
                pass

        if "bytes" in intercepted:
            return intercepted["bytes"], str(intercepted.get("url") or landing_url), ""  # type: ignore[return-value]

        for _ in range(10):
            cookies = {c["name"]: c["value"] for c in context.cookies()}
            if "deviceId" in cookies:
                break
            time.sleep(0.5)

        html = ""
        try:
            html = page.content()
        except Exception:
            pass

        if "security verification" in (page.title() or "").lower() or "aliyuncaptcha" in html.lower():
            return None, None, "maxapress: security verification / captcha"

        merged_candidates: list[str] = []
        if html:
            soup = BeautifulSoup(html, "html.parser")
            for a in soup.select("a[href*='/preview/pdf/'], div.download-btn a[href]"):
                href = (a.get("href") or "").strip()
                if href and not href.startswith("javascript:"):
                    full = urljoin(page.url, href)
                    if full not in merged_candidates:
                        merged_candidates.append(full)

        for c in (candidates or []):
            if c not in merged_candidates:
                merged_candidates.append(c)

        if html:
            meta_pdf = extract_citation_pdf_url(html)
            if meta_pdf:
                full = urljoin(page.url, meta_pdf)
                if full not in merged_candidates:
                    merged_candidates.append(full)

        saw_captcha = False
        for pdf_url in merged_candidates:
            try:
                resp = context.request.get(
                    pdf_url,
                    headers={"Referer": page.url, "Accept": "application/pdf,*/*;q=0.8"},
                    timeout=_pdf_timeout(pdf_url) * 1000,
                )
                body = resp.body()
                print(f"  [maxapress] HTTP {resp.status} | {len(body)}B | {pdf_url[:85]}")
                if resp.status == 200 and is_valid_pdf(body):
                    return body, pdf_url, ""
                head = body[:4096].decode("utf-8", errors="ignore").lower()
                if "security verification" in head or "aliyuncaptcha" in head:
                    saw_captcha = True
            except Exception as exc:
                print(f"  [maxapress] request error: {str(exc)[:80]}")

        if saw_captcha:
            return None, None, "maxapress: security verification / captcha"
        return None, None, "maxapress: no valid pdf returned"
    except Exception as exc:
        return None, None, f"maxapress: {str(exc)[:80]}"
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass


def process_entry(entry: dict, out_dir: Path, enable_pmc: bool = True, enable_rg: bool = False, force_rg: bool = False, enable_scholar: bool = False) -> tuple[bool, str, str]:
    """Return (saved, pdf_path, reason).
    enable_rg=True: RG fallback (fresh context/tab per call).
    enable_scholar=True: Google Scholar fallback with round-robin proxy.
    """
    doi = (entry.get("doi") or "").strip()
    raw_url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    if not entry.get("resolve_url") and raw_url:
        entry["resolve_url"] = raw_url
    name = doi or raw_url or (entry.get("id") or "").strip() or "unknown"
    save_path = out_dir / f"{safe_filename(name)[:150]}.pdf"

    if save_path.exists() and save_path.stat().st_size > 0:
        print(f"  [SKIP] Already exists: {save_path.name}")
        existing_path = entry.get("pdf_path") or _rel_pdf_path(save_path)
        return True, existing_path, "exists"

    # --rg: uu tien ResearchGate tier truoc, neu fail/bi block thi fallback tiep sang domain scraper tier
    if force_rg:
        if not (entry.get("title") or "").strip():
            return False, "", "RG forced (--rg): missing title"
        print("  -> --rg: priority ResearchGate tier...")
        rg_bytes, rg_url, rg_reason = researchgate_download_fetch(entry)
        if rg_bytes and is_valid_pdf(rg_bytes):
            save_path.write_bytes(rg_bytes)
            entry["source"] = "researchgate"
            print(f"  [SAVE] {save_path.name} | {len(rg_bytes)/1024:.1f} KB (ResearchGate)")
            return True, _rel_pdf_path(save_path), ""
        print(f"  [RG] RG skipped/failed ({rg_reason or 'no pdf'}) -> Falling back to domain scraper tier...")

    raw_url = (entry.get("resolve_url") or entry.get("url") or "").strip()
    resolve_url = canonicalize_pmc(raw_url)
    if resolve_url != raw_url:
        entry["resolve_url"] = resolve_url
        print(f"  [PMC] old NCBI URL convert -> {resolve_url}")
    # hdl.handle.net -> 302 ra URL dich (khong can bypass CF), roi cao tren URL dich
    if resolve_url and is_hdl(resolve_url):
        target = resolve_hdl_url(resolve_url)["resolve_url"]
        if not target:
            return False, "", "hdl.handle.net: khong resolve duoc URL dich"
        print(f"  [HDL] {resolve_url} -> {target}")
        resolve_url = entry["resolve_url"] = target
    if resolve_url and is_doi_url(resolve_url):
        if not doi:
            return False, "", "resolve_url is doi.org but no DOI"
        if enable_pmc and (entry.get("title") or doi):
            print("  -> resolve_url is doi.org, trying PMC (tier truoc RG)...")
            p_bytes, p_url, p_reason = pmc_search_download_fetch(entry)
            if p_bytes and is_valid_pdf(p_bytes):
                save_path.write_bytes(p_bytes)
                entry["source"] = "pmc"
                print(f"  [SAVE] {save_path.name} | {len(p_bytes)/1024:.1f} KB (PMC)")
                return True, _rel_pdf_path(save_path), ""
        if enable_rg and entry.get("title"):
            print(f"  -> resolve_url is doi.org, trying ResearchGate (tier ke cuoi)...")
            rg_bytes, rg_url, rg_reason = researchgate_download_fetch(entry)
            if rg_bytes and is_valid_pdf(rg_bytes):
                save_path.write_bytes(rg_bytes)
                entry["source"] = "researchgate"
                print(f"  [SAVE] {save_path.name} | {len(rg_bytes)/1024:.1f} KB (ResearchGate)")
                return True, _rel_pdf_path(save_path), ""
        if enable_scholar:
            print(f"  -> resolve_url is doi.org, trying Google Scholar (tier cuoi)...")
            s_bytes, s_url, s_reason = scholar_download_fetch(entry)
            if s_bytes and is_valid_pdf(s_bytes):
                save_path.write_bytes(s_bytes)
                entry["source"] = "scholar"
                print(f"  [SAVE] {save_path.name} | {len(s_bytes)/1024:.1f} KB (Scholar)")
                return True, _rel_pdf_path(save_path), ""
            if s_reason:
                return False, "", s_reason
        return False, "", "doi.org unresolved"

    if not resolve_url:
        if not (entry.get("title") or doi):
            return False, "", "Missing resolve_url, doi, and title"
        print("  -> No resolve_url (missing DOI), trying search fallbacks by title...")
        reason = "No resolve_url/DOI and no search fallback returned a PDF"
        tiers = [
            ("PMC", "pmc", enable_pmc and bool(entry.get("title") or doi), pmc_search_download_fetch),
            ("ResearchGate", "researchgate", enable_rg and not force_rg and bool(entry.get("title")), researchgate_download_fetch),
            ("Google Scholar", "scholar", enable_scholar, scholar_download_fetch),
        ]
        for label, source, enabled, fetch in tiers:
            if not enabled:
                continue
            print(f"  -> No-URL: trying {label} search...")
            data, pdf_url, search_reason = fetch(entry)
            if is_valid_pdf(data):
                save_path.write_bytes(data)
                entry["source"] = source
                print(f"  [SAVE] {save_path.name} | {len(data)/1024:.1f} KB ({label})")
                return True, _rel_pdf_path(save_path), ""
            if search_reason:
                reason = search_reason
        return False, "", reason

    host = (urlsplit(resolve_url).hostname or "").lower()
    if any(host == domain or host.endswith("." + domain) for domain in SEARCH_ONLY_DOMAINS):
        print(f"  -> Search-only domain: {host}; skipping domain scraper, using search fallbacks...")
        reason = f"{host}: no enabled search fallback returned a PDF"
        tiers = [
            ("PMC", "pmc", enable_pmc and bool(entry.get("title") or doi), pmc_search_download_fetch),
            ("ResearchGate", "researchgate", enable_rg and not force_rg and bool(entry.get("title")), researchgate_download_fetch),
            ("Google Scholar", "scholar", enable_scholar, scholar_download_fetch),
        ]
        for label, source, enabled, fetch in tiers:
            if not enabled:
                continue
            print(f"  -> {host}: trying {label} search...")
            data, pdf_url, search_reason = fetch(entry)
            if is_valid_pdf(data):
                save_path.write_bytes(data)
                entry["source"] = source
                print(f"  [SAVE] {save_path.name} | {len(data)/1024:.1f} KB ({label})")
                return True, _rel_pdf_path(save_path), ""
            if search_reason:
                reason = search_reason
        return False, "", reason

    netloc = urlsplit(resolve_url).netloc
    domain_key, log_name, skip_p1 = route_domain(netloc)

    proxy_url = entry.get("proxy_url") or None
    if (domain_key in PROXY_DOMAINS or any(p in netloc for p in PROXY_DOMAINS)) and not proxy_url and domain_key != "joavm.kazerun.iau.ir":
        proxy_url = get_proxifly_proxy()
        entry["proxy_url"] = proxy_url

    # Domain not supported -> thu generic curl -> cloakbrowser -> RG
    if not domain_key:
        print(f"  Domain not supported: {netloc} -> trying generic curl...")
        data, pdf_url, reason = curl_fetch(entry, [resolve_url])
        if data and is_valid_pdf(data):
            save_path.write_bytes(data)
            entry["source"] = "generic_curl"
            print(f"  [SAVE] {save_path.name} | {len(data)/1024:.1f} KB (generic curl)")
            return True, _rel_pdf_path(save_path), ""
        print(f"  Generic curl failed: {reason}")
        # thu cloakbrowser
        print(f"  Trying cloakbrowser...")
        data, pdf_url, reason = cloakbrowser_fetch(entry, [resolve_url])
        if data and is_valid_pdf(data):
            save_path.write_bytes(data)
            entry["source"] = "generic_cloakbrowser"
            print(f"  [SAVE] {save_path.name} | {len(data)/1024:.1f} KB (generic cloakbrowser)")
            return True, _rel_pdf_path(save_path), ""
        print(f"  Cloakbrowser failed: {reason}")
        if enable_pmc and (entry.get("title") or doi):
            print("  Trying PMC (tier truoc RG)...")
            p_bytes, p_url, p_reason = pmc_search_download_fetch(entry)
            if p_bytes and is_valid_pdf(p_bytes):
                save_path.write_bytes(p_bytes)
                entry["source"] = "pmc"
                print(f"  [SAVE] {save_path.name} | {len(p_bytes)/1024:.1f} KB (PMC)")
                return True, _rel_pdf_path(save_path), ""
        if enable_rg and entry.get("title"):
            print(f"  Trying ResearchGate (tier ke cuoi)...")
            rg_bytes, rg_url, rg_reason = researchgate_download_fetch(entry)
            if rg_bytes and is_valid_pdf(rg_bytes):
                save_path.write_bytes(rg_bytes)
                entry["source"] = "researchgate"
                print(f"  [SAVE] {save_path.name} | {len(rg_bytes)/1024:.1f} KB (ResearchGate)")
                return True, _rel_pdf_path(save_path), ""
        if enable_scholar:
            print(f"  Trying Google Scholar (tier cuoi)...")
            s_bytes, s_url, s_reason = scholar_download_fetch(entry)
            if s_bytes and is_valid_pdf(s_bytes):
                save_path.write_bytes(s_bytes)
                entry["source"] = "scholar"
                print(f"  [SAVE] {save_path.name} | {len(s_bytes)/1024:.1f} KB (Scholar)")
                return True, _rel_pdf_path(save_path), ""
            if s_reason:
                return False, "", s_reason
        return False, "", f"Domain not supported: {netloc}"

    # Cac domain paywall/CF nang (ACS, ScienceDirect, Wiley, OUP, TandF, Sagepub):
    # Uu tien thu PMC API nhanh (~1s) truoc khi ton 30-120s vao browser/Turnstile.
    pmc_api_checked = False
    is_acs = domain_key == "pubs.acs.org" or "acs.org" in netloc.lower() or "pubs.acs.org" in netloc.lower() or (re.search(r"(?:^|\.)acs(?:\.|$)", netloc.lower()) is not None)
    is_pmc_first = is_acs or domain_key in (
        "sciencedirect.com", "www.sciencedirect.com",
        "onlinelibrary.wiley.com", "advanced.onlinelibrary.wiley.com",
        "academic.oup.com",
        "tandfonline.com", "www.tandfonline.com",
        "journals.sagepub.com", "sagepub.com",
    )
    if is_pmc_first and enable_pmc:
        print(f"  -> {domain_key}: trying fast PMC tier before domain browser...")
        pmc_api_checked = True
        p_bytes, p_url, p_reason = pmc_search_download_fetch(entry)
        if p_bytes and is_valid_pdf(p_bytes):
            save_path.write_bytes(p_bytes)
            entry["source"] = "pmc"
            print(f"  [SAVE] {save_path.name} | {len(p_bytes)/1024:.1f} KB (PMC)")
            return True, _rel_pdf_path(save_path), ""
        print(f"  [PMC] fast PMC search missed ({p_reason or 'no pdf'}) -> fallback to domain scraping...")

    builder = DOMAIN_BUILDERS[domain_key][1]
    if domain_key == "academic.oup.com":
        candidates = []
    elif skip_p1 and builder is build_candidates_generic:
        candidates = builder(entry, skip_curl_fallback=True)
    else:
        candidates = builder(entry)
    # builder co the chon proxy va ghi vao entry (vd osti.gov geo-block hoac proxy rotation)
    proxy_url = entry.get("proxy_url") or proxy_url
    print(f"  Domain: {domain_key} | candidates: {len(candidates)} | skip_p1: {skip_p1}")
    if domain_key in ("frontiersin.org", "www.frontiersin.org") and (
        "conf." in (resolve_url or "").lower()
        or "event_abstract" in (resolve_url or "").lower()
        or "conf." in (doi or "").lower()
    ):
        data, pdf_url, reason = frontiers_conf_fetch(entry)
        if data and is_valid_pdf(data):
            save_path.write_bytes(data)
            entry["source"] = entry.get("source") or "frontiers_conf"
            print(f"  [SAVE] {save_path.name} | {len(data)/1024:.1f} KB (Frontiers conference)")
            return True, _rel_pdf_path(save_path), ""
        return False, "", reason or "Frontiers conference abstract failed"


    if entry.get("_paywall"):
        return False, "", f"paywall: purchase required"

    pdf_bytes: bytes | None = None
    pdf_url = ""
    reason = ""

    if domain_key in ("www.researchgate.net", "researchgate.net"):
        print("  -> ResearchGate direct: using DataDome cookie session...")
        pdf_bytes, pdf_url, reason = researchgate_direct_download_fetch(entry)
    elif domain_key in ("hub.hku.hk", "hku.hk") or "hub.hku.hk" in netloc:
        print("  -> HKU Scholars Hub: using Cloudflare bypass & bitstream/DOI resolver...")
        pdf_bytes, pdf_url, reason = hku_download_fetch(entry)
    elif domain_key in ("link.springer.com", "hub.hku.hk", "biomedcentral.com") or "biomedcentral.com" in domain_key:
        print("  -> Springer / BioMed Central: using download event method...")
        pdf_bytes, pdf_url, reason = springer_download_fetch(entry)
    elif domain_key == "mdpi.com":
        print("  -> MDPI: using download event method...")
        pdf_bytes, pdf_url, reason = mdpi_download_fetch(entry)
    elif domain_key == "academic.oup.com":
        print("  -> OUP: using cf_clearance method...")
        pdf_bytes, pdf_url, reason = oup_download_fetch(entry)
    elif domain_key == "pjps.pk":
        print("  -> PJPS: using curl_cffi method...")
        pdf_bytes, pdf_url, reason = pjps_download_fetch(entry)
    elif "repo.nii.ac.jp" in domain_key:
        print("  -> WEKO3: proxy download fetch...")
        pdf_bytes, pdf_url, reason = weko3_download_fetch(entry)
    elif domain_key == "research.aalto.fi":
        print("  -> Aalto Pure: CF Turnstile method...")
        pdf_bytes, pdf_url, reason = pure_cf_download_fetch(entry)
    elif domain_key == "repositorio.unicamp.br":
        print("  -> Unicamp: Sophia Web browser method...")
        pdf_bytes, pdf_url, reason = unicamp_download_fetch(entry)
    elif domain_key == "s-space.snu.ac.kr":
        print("  -> SNU: js-challenge cookie method...")
        pdf_bytes, pdf_url, reason = snu_download_fetch(entry)
    elif domain_key in ("digital.csic.es", "ariasmontano.uhu.es", "agro.icm.edu.pl"):
        print("  -> Anubis: Anubis PoW -> download in same session...")
        pdf_bytes, pdf_url, reason = csic_download_fetch(entry)
    elif domain_key in ("spgykj.com", "chndoi.org"):
        print("  -> SPGYKJ: using curl_cffi method...")
        pdf_bytes, pdf_url, reason = spgykj_download_fetch(entry)
    elif domain_key == "omicsonline.org":
        print("  -> OmicsOnline: using curl_cffi method...")
        pdf_bytes, pdf_url, reason = omicsonline_download_fetch(entry)
    elif domain_key == "preprints.org":
        print("  -> Preprints: Akamai PoW + proxy...")
        if not proxy_url:
            proxy_url = get_proxifly_proxy()
            entry["proxy_url"] = proxy_url
        pdf_bytes, pdf_url, reason = preprints_download_fetch(entry)
    elif domain_key == "joavm.kazerun.iau.ir":
        print("  -> joavm: free IR proxy + ArvanCloud challenge...")
        pdf_bytes, pdf_url, reason = joavm_download_fetch(entry)
    elif domain_key == "pmc.ncbi.nlm.nih.gov":
        print("  -> PMC: cookie challenge + PoW method...")
        pdf_bytes, pdf_url, reason = pmc_download_fetch(entry)
    elif domain_key in ("art.torvergata.it", "iris.unipa.it", "arts.units.it", "arpi.unipi.it"):
        print(f"  -> {domain_key}: CF + DSpace legacy method...")
        pdf_bytes, pdf_url, reason = dspace_legacy_download_fetch(entry)
    elif domain_key == "uwspace.uwaterloo.ca":
        print("  -> uwspace: DSpace 7 method...")
        pdf_bytes, pdf_url, reason = uwspace_download_fetch(entry)
    elif domain_key == "research.tue.nl":
        print("  -> TUE: CF challenge method...")
        pdf_bytes, pdf_url, reason = tue_download_fetch(entry)
    elif domain_key == "gupea.ub.gu.se":
        print("  -> GUPEA: DSpace 7 method...")
        pdf_bytes, pdf_url, reason = gupea_download_fetch(entry)
    elif domain_key == "mediatum.ub.tum.de":
        print("  -> mediaTUM: CF + /doc PDF method...")
        pdf_bytes, pdf_url, reason = mediatum_download_fetch(entry)
    elif domain_key == "theses.fr":
        print("  -> theses.fr: HAL API method...")
        pdf_bytes, pdf_url, reason = theses_fr_download_fetch(entry)
    elif domain_key == "orbit.dtu.dk":
        print("  -> DTU Orbit: CF challenge on /files/*.pdf...")
        pdf_bytes, pdf_url, reason = orbit_download_fetch(entry)
    elif domain_key == "macau.uni-kiel.de":
        print("  -> macau.uni-kiel: MCR method...")
        pdf_bytes, pdf_url, reason = macau_kiel_download_fetch(entry)
    elif domain_key == "repository.rice.edu":
        print("  -> Rice: DSpace 7 method...")
        pdf_bytes, pdf_url, reason = repository_rice_download_fetch(entry)
    elif domain_key == "dukespace.lib.duke.edu":
        print("  -> Duke: DSpace 7 method (large PDF)...")
        pdf_bytes, pdf_url, reason = dukespace_download_fetch(entry)
    elif domain_key == "scholarsarchive.byu.edu":
        print("  -> BYU: CF challenge method...")
        pdf_bytes, pdf_url, reason = scholarsarchive_byu_download_fetch(entry)
    elif domain_key == "zenodo.org":
        print("  -> Zenodo: CF + /files PDF method...")
        pdf_bytes, pdf_url, reason = zenodo_download_fetch(entry)
    elif domain_key == "publications.rwth-aachen.de":
        print("  -> RWTH: browser extract /files/*.pdf...")
        pdf_bytes, pdf_url, reason = publications_rwth_download_fetch(entry)
    elif domain_key == "www.vdu.lt":
        print("  -> VDU: portalcris REST API (pid/find -> bundles -> bitstreams)...")
        pdf_bytes, pdf_url, reason = vdu_download_fetch(entry)
    elif domain_key == "nbn-resolving.org":
        print("  -> NBN: Anubis PoW -> resolve URN -> handler domain dich...")
        pdf_bytes, pdf_url, reason = nbn_download_fetch(entry)
    elif domain_key == "deepblue.lib.umich.edu":
        print("  -> Deep Blue: CF clearance -> backend host API...")
        pdf_bytes, pdf_url, reason = deepblue_download_fetch(entry)
    elif domain_key in ("hal.archives-ouvertes.fr", "hal.science", "hal-amu.archives-ouvertes.fr", "hal.inrae.fr", "hal.univ-antilles.fr", "hal.utc.fr"):
        print("  -> HAL: API tim file -> browser giai Anubis -> context.request...")
        pdf_bytes, pdf_url, reason = hal_download_fetch(entry)
    elif domain_key in ("ricerca.uniba.it", "tesidottorato.depositolegale.it", "openpub.fmach.it"):
        print(f"  -> {domain_key}: CF clearance -> DSpace legacy bitstream...")
        pdf_bytes, pdf_url, reason = cf_clear_then_fetch(entry, domain_key)
    elif domain_key == "library.ndsu.edu":
        print("  -> NDSU: bcheck form -> DSpace 7 bitstream (same session)...")
        pdf_bytes, pdf_url, reason = ndsu_download_fetch(entry)
    elif domain_key in ("portal.findresearcher.sdu.dk", "research.rug.nl", "researchoutput.csu.edu.au", "research-information.bris.ac.uk", "scholars.cityu.edu.hk", "research.manchester.ac.uk", "research.ed.ac.uk", "www.research.ed.ac.uk"):
        print(f"  -> Pure portal ({domain_key}): CF 'Just a moment' tren /files/... -> goto giai challenge...")
        ext_cands = [c for c in candidates if "/files/" not in c and (urlsplit(c).netloc.lower() != netloc.lower())]
        if ext_cands:
            pdf_bytes, pdf_url, reason = curl_fetch(entry, ext_cands, proxy_url=None)
        if not is_valid_pdf(pdf_bytes):
            cf_cands = [c for c in candidates if "/files/" in c or ".pdf" in c.lower()]
            pdf_bytes, pdf_url, reason = cf_file_download_fetch(entry, cf_cands)
    elif domain_key in ("vet-erinar.vet.bg.ac.rs", "cer.ihtm.bg.ac.rs", "aspace.agrif.bg.ac.rs", "farfar.pharmacy.bg.ac.rs", "fiver.ifvcns.rs", "technorep.tmf.bg.ac.rs"):
        print("  -> Amihuman reCAPTCHA: DSpace 5 verify -> context.request...")
        pdf_bytes, pdf_url, reason = amihuman_dspace_download_fetch(entry, domain_key)


    elif domain_key == "www.tdx.cat":
        print("  -> TDX: CF 'Just a moment' tren /bitstream/... -> goto giai challenge...")
        pdf_bytes, pdf_url, reason = cf_file_download_fetch(entry, candidates)
    elif domain_key in ("papers.ssrn.com", "www.ssrn.com"):
        print("  -> SSRN: proxy + CF Turnstile -> Delivery.cfm download...")
        pdf_bytes, pdf_url, reason = ssrn_download_fetch(entry)
    elif domain_key in ("journals.sagepub.com", "sagepub.com"):
        print("  -> Sagepub: proxy + CF clearance -> /doi/pdf/...")
        pdf_bytes, pdf_url, reason = sagepub_download_fetch(entry, candidates)
    elif domain_key in ("onlinelibrary.wiley.com", "advanced.onlinelibrary.wiley.com", "www.efsa.europa.eu", "efsa.europa.eu", "efsa.onlinelibrary.wiley.com"):
        print("  -> Wiley / EFSA: CF Turnstile landing -> /doi/pdfdirect/...")
        pdf_bytes, pdf_url, reason = wiley_download_fetch(entry)
    elif domain_key in (
        "chemrxiv.org", "www.chemrxiv.org",
        "www.scielo.cl", "scielo.cl",
        "smujo.id", "www.smujo.id",
        "ejournals.epublishing.ekt.gr",
        "nvlvet.com.ua", "www.nvlvet.com.ua",
    ):
        print(f"  -> {domain_key}: CloakBrowser CF -> citation_pdf_url / OJS download...")
        pdf_bytes, pdf_url, reason = cf_meta_ojs_download_fetch(entry)
    elif domain_key in ("link.aps.org", "journals.aps.org", "jamanetwork.com", "opg.optica.org"):
        print(f"  -> {domain_key}: CloakBrowser CF/challenge -> PDF response/request...")
        pdf_bytes, pdf_url, reason = cf_file_download_fetch(entry, candidates)
    elif domain_key in ("bmj.com", "bmjopen.bmj.com"):
        print(f"  -> {domain_key}: BMJ direct curl -> proxy + CF challenge fallback...")
        pdf_bytes, pdf_url, reason = bmj_download_fetch(entry, candidates)
    elif domain_key in ("journal.csj.jp", "www.journal.csj.jp"):
        print("  -> CSJ: resolve DOI -> OUP CloakBrowser...")
        pdf_bytes, pdf_url, reason = oup_download_fetch(entry)
    elif domain_key == "infoscience.epfl.ch":
        print("  -> EPFL Infoscience: DSpace 7 browser bundles API...")
        pdf_bytes, pdf_url, reason = epfl_download_fetch(entry)
    elif domain_key in ("sciencedirect.com", "www.sciencedirect.com"):
        print("  -> ScienceDirect: CF Turnstile -> /pdfft or sciencedirectassets...")
        pdf_bytes, pdf_url, reason = sciencedirect_download_fetch(entry)
    elif domain_key == "avmajournals.avma.org":
        print("  -> AVMA Journals: /view/*.xml -> Download PDF...")
        pdf_bytes, pdf_url, reason = avmajournals_download_fetch(entry)
    elif domain_key in ("maxapress.com", "www.maxapress.com"):
        print("  -> Maxapress: CloakBrowser landing (deviceId) -> preview/pdf...")
        pdf_bytes, pdf_url, reason = maxapress_download_fetch(entry, candidates)
    elif skip_p1 and not (candidates and any(re.search(r'\.pdf($|\?)|/bitstreams/|/content', c, re.I) for c in candidates)):
        print("  -> Skipping Phase 1 (curl), going to Phase 2 (cloakbrowser)...")
        reason = "skip phase1"
    elif candidates:
        pdf_bytes, pdf_url, reason = curl_fetch(entry, candidates, proxy_url=proxy_url)
        if not is_valid_pdf(pdf_bytes) and proxy_url:
            invalidate_osti_proxy(resolve_url, proxy_url)
            if domain_key == "osti.gov":
                proxy_url = None
                entry.pop("proxy_url", None)
    else:
        reason = "no candidates yet (for phase 2)"


    if not is_valid_pdf(pdf_bytes) and domain_key in ("sciendo.com", "www.sciendo.com", "reference-global.com", "www.reference-global.com"):
        print("  -> Sciendo / ReferenceGlobal: browser expect_download fallback...")
        pdf_bytes, pdf_url, reason = sciendo_download_fetch(entry)

    if not is_valid_pdf(pdf_bytes) and "repo.nii.ac.jp" not in domain_key and domain_key not in ("art.torvergata.it", "hub.hku.hk", "link.springer.com", "mdpi.com", "academic.oup.com", "pjps.pk", "spgykj.com", "chndoi.org", "omicsonline.org", "preprints.org", "joavm.kazerun.iau.ir", "pmc.ncbi.nlm.nih.gov", "iris.unipa.it", "arts.units.it", "arpi.unipi.it", "uwspace.uwaterloo.ca", "research.tue.nl", "gupea.ub.gu.se", "mediatum.ub.tum.de", "theses.fr", "repository.rice.edu", "dukespace.lib.duke.edu", "zenodo.org", "macau.uni-kiel.de", "digitalcommons.wayne.edu", "scholarcommons.sc.edu", "publications.rwth-aachen.de", "www.vdu.lt", "orbit.dtu.dk", "nbn-resolving.org", "deepblue.lib.umich.edu", "hal.archives-ouvertes.fr", "hal.science", "ricerca.uniba.it", "library.ndsu.edu", "portal.findresearcher.sdu.dk", "research.rug.nl", "www.tdx.cat", "research.aalto.fi", "repositorio.unicamp.br", "s-space.snu.ac.kr", "digital.csic.es", "vet-erinar.vet.bg.ac.rs", "cer.ihtm.bg.ac.rs", "aspace.agrif.bg.ac.rs", "researchoutput.csu.edu.au", "research-information.bris.ac.uk", "scholars.cityu.edu.hk", "research.manchester.ac.uk", "research.ed.ac.uk", "www.research.ed.ac.uk", "papers.ssrn.com", "www.ssrn.com", "journals.sagepub.com", "sagepub.com", "onlinelibrary.wiley.com", "advanced.onlinelibrary.wiley.com", "www.efsa.europa.eu", "efsa.europa.eu", "efsa.onlinelibrary.wiley.com", "chemrxiv.org", "www.chemrxiv.org", "www.scielo.cl", "scielo.cl", "smujo.id", "www.smujo.id", "ejournals.epublishing.ekt.gr", "nvlvet.com.ua", "www.nvlvet.com.ua", "link.aps.org", "journals.aps.org", "jamanetwork.com", "opg.optica.org", "bmj.com", "bmjopen.bmj.com", "journal.csj.jp", "www.journal.csj.jp", "infoscience.epfl.ch", "sciencedirect.com", "www.sciencedirect.com", "tesidottorato.depositolegale.it", "openpub.fmach.it", "www.researchgate.net", "researchgate.net", "maxapress.com", "www.maxapress.com"):
        if not skip_p1:
            print("  -> Phase 1 failed, switching to Phase 2 (cloakbrowser)...")
        pdf_bytes, pdf_url, reason = cloakbrowser_fetch(entry, candidates, proxy_url=proxy_url)

    # Phase 3: PMC fallback tier (truoc RG tier)
    if not is_valid_pdf(pdf_bytes) and enable_pmc and (entry.get("title") or doi) and (not pmc_api_checked or ENABLE_PMC_BROWSER):
        print("  -> Crawler failed, trying PMC fallback (tier truoc RG)...")
        p_bytes, p_url, p_reason = pmc_search_download_fetch(entry)
        if p_bytes and is_valid_pdf(p_bytes):
            pdf_bytes = p_bytes
            pdf_url = p_url or ""
            reason = ""
            entry["source"] = "pmc"
            print("  [PMC] Downloaded from PMC!")
        elif p_reason:
            reason = p_reason

    # Phase 4: ResearchGate fallback (tier ke cuoi, only if enabled)
    if not is_valid_pdf(pdf_bytes) and enable_rg and entry.get("title"):
        print("  -> Crawler failed, trying ResearchGate fallback (tier ke cuoi)...")
        rg_bytes, rg_url, rg_reason = researchgate_download_fetch(entry)
        if rg_bytes and is_valid_pdf(rg_bytes):
            pdf_bytes = rg_bytes
            pdf_url = rg_url or ""
            reason = ""
            entry["source"] = "researchgate"
            print("  [RG] Downloaded from ResearchGate!")
        elif rg_reason:
            reason = rg_reason

    # Phase 5: Google Scholar fallback (tier cuoi cung, when enable_scholar)
    if not is_valid_pdf(pdf_bytes) and enable_scholar:
        print("  -> Trying Google Scholar fallback (tier cuoi cung)...")
        s_bytes, s_url, s_reason = scholar_download_fetch(entry)
        if s_bytes and is_valid_pdf(s_bytes):
            pdf_bytes = s_bytes
            pdf_url = s_url or ""
            reason = ""
            entry["source"] = "scholar"
            print(f"  [Scholar] Downloaded from Google Scholar! ({s_url})")
        elif s_reason:
            reason = s_reason

    if is_valid_pdf(pdf_bytes):
        save_path.write_bytes(pdf_bytes)
        print(f"  [SAVE] {save_path.name} | {len(pdf_bytes)/1024:.1f} KB")
        return True, _rel_pdf_path(save_path), ""

    return False, "", reason


# ===========================================================================
# 3. SCHOLAR CAPTCHA (logger + Gemini keys + agent)
# ===========================================================================

# -*- coding: utf-8 -*-



SCRIPT_DIR = Path(__file__).resolve().parent
ROOT_DIR = SCRIPT_DIR.parent

# ===========================================================================
# 1. LOGGER  (Tat ca process ghi vao DUY NHAT captcha_agent/captcha_agent.log)
# ===========================================================================
CAPTCHA_DIR = ROOT_DIR / "captcha_agent"
CAPTCHA_DIR.mkdir(parents=True, exist_ok=True)

LOG_FILE = CAPTCHA_DIR / "captcha_agent.log"
CAPTCHA_LOG_FILE = LOG_FILE

_logger = None


def get_captcha_logger() -> logging.Logger:
    global _logger
    if _logger is not None:
        return _logger

    logger = logging.getLogger("captcha_agent")
    logger.setLevel(logging.INFO)

    # Tranh duplicate handlers neu import nhieu lan
    if not logger.handlers:
        formatter = logging.Formatter(
            fmt="%(asctime)s [PID %(process)d] [%(levelname)s] %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )

        # 1. File Handler ghi vao captcha_agent/captcha_agent.log (toi da 15MB, luu 3 backup)
        try:
            fh = RotatingFileHandler(
                str(LOG_FILE),
                maxBytes=15 * 1024 * 1024,
                backupCount=3,
                encoding="utf-8",
                delay=False,
            )
            fh.setFormatter(formatter)
            fh.setLevel(logging.INFO)
            logger.addHandler(fh)
        except Exception as e:
            sys.stderr.write(f"Khong the mo log file {LOG_FILE}: {e}\n")

        # 2. Console Handler in ra stdout
        sh = logging.StreamHandler(sys.stdout)
        sh.setFormatter(formatter)
        sh.setLevel(logging.INFO)
        logger.addHandler(sh)

    _logger = logger
    return _logger


def log_info(msg: str, *args):
    get_captcha_logger().info(msg, *args)


def log_warning(msg: str, *args):
    get_captcha_logger().warning(msg, *args)


def log_error(msg: str, *args):
    get_captcha_logger().error(msg, *args)


def log_quota_exhausted(key_masked: str, cooldown_s: float):
    get_captcha_logger().error(
        "[QUOTA EXHAUSTED / 429] Gemini Key ...%s bi het token/quota hoac bi rate limit! Cooldown %.0fs. Dang chuyen sang key tiep theo...",
        key_masked,
        cooldown_s,
    )


def log_all_keys_exhausted(total_keys: int):
    get_captcha_logger().critical(
        "[CRITICAL: HET TOKEN TOAN BO] Tat ca %d Gemini API keys deu bi het token / cooldown 429! Vui long dan them key vao captcha_agent/gemini_keys.txt",
        total_keys,
    )

# ===========================================================================
# 2. GEMINI KEY MANAGER  (round-robin, cooldown khi 429/503)
# ===========================================================================
log = get_captcha_logger()

# Model mac dinh cua Google AI Studio
PRIMARY_MODEL = "gemini-flash-latest"
FALLBACK_MODEL = "gemini-2.5-flash"

class GeminiKeyManager:
    def __init__(self):
        self._index = 0
        self._cooldowns: dict[str, float] = {}  # key -> timestamp duoc phep dung lai

    def load_keys(self) -> list[str]:
        """Doc danh sach API keys tu file/env moi lan goi (ho tro hot-reload them key ma khong can khoi dong lai)."""
        keys = []
        # 1. Tu file TXT (1 key/dong) - uu tien captcha_agent/gemini_keys.txt
        txt_candidates = [
            CAPTCHA_DIR / "gemini_keys.txt",
            ROOT_DIR / "gemini_keys.txt",
            SCRIPT_DIR / "gemini_keys.txt",
        ]
        for tf in txt_candidates:
            if tf.exists():
                try:
                    lines = tf.read_text(encoding="utf-8").splitlines()
                    for line in lines:
                        k = line.strip()
                        if k and not k.startswith("#") and k not in keys:
                            keys.append(k)
                except Exception as e:
                    log.warning("Khong doc duoc %s: %s", tf, e)

        # 2. Tu bien moi truong
        env_keys = os.environ.get("GEMINI_API_KEYS", "") or os.environ.get("GEMINI_API_KEY", "")
        if env_keys:
            for k in env_keys.replace(";", ",").split(","):
                k = k.strip()
                if k and k not in keys:
                    keys.append(k)

        return keys

    def get_keys_status(self) -> list[dict]:
        """Tra ve danh sach cac key kem trang thai phuc vu TUI monitor."""
        keys = self.load_keys()
        now = time.time()
        res = []
        for k in keys:
            cd = self._cooldowns.get(k, 0)
            is_cd = cd > now
            res.append({
                "key_masked": f"...{k[-6:]}" if len(k) >= 6 else k,
                "full_key": k,
                "is_cooldown": is_cd,
                "cooldown_remaining": max(0.0, cd - now),
            })
        return res

    def get_active_key(self) -> str | None:
        """Lay key kha dung ke tiep theo co che Round-Robin (bo qua cac key dang bi cooldown 429)."""
        keys = self.load_keys()
        if not keys:
            log_error("[GeminiAI] Chua co API key nao duoc cau hinh trong gemini_keys.txt!")
            return None

        now = time.time()
        # Loc cac key da het cooldown
        available = [k for k in keys if self._cooldowns.get(k, 0) <= now]
        if not available:
            log_all_keys_exhausted(len(keys))
            # Neu tat ca deu dang cooldown, chon key co thoi gian cho it nhat
            earliest = min(keys, key=lambda k: self._cooldowns.get(k, 0))
            wait_s = max(1.0, self._cooldowns.get(earliest, 0) - now)
            log_warning("Tat ca Gemini keys deu dang cooldown! Cho %.1fs...", wait_s)
            time.sleep(min(wait_s, 5.0))
            return earliest

        self._index = (self._index + 1) % len(available)
        selected = available[self._index]
        return selected

    def report_rate_limit(self, key: str, cooldown_seconds: float = 60.0):
        """Danh dau key bi 429 (Resource Exhausted) de tam thoi khong dung trong cooldown_seconds."""
        self._cooldowns[key] = time.time() + cooldown_seconds
        log_quota_exhausted(key[-6:], cooldown_seconds)

    def generate_content(self, parts: list[dict], prompt: str, model: str = PRIMARY_MODEL) -> str | None:
        """Goi Gemini API voi co che tu dong xoay key neu gap loi 429 / het quota."""
        keys = self.load_keys()
        if not keys:
            log_error("Chua co Gemini API Key nao trong captcha_agent/gemini_keys.txt!")
            return None

        # Content payload
        content_parts = []
        for p in parts:
            content_parts.append(p)
        content_parts.append({"text": prompt})

        payload = {
            "contents": [{"parts": content_parts}],
            "generationConfig": {
                "temperature": 0.0,
            },
        }

        attempts = 0
        max_attempts = len(keys) * 2

        while attempts < max_attempts:
            attempts += 1
            key = self.get_active_key()
            if not key:
                break

            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={key}"
            try:
                resp = cffi_requests.post(
                    url,
                    json=payload,
                    headers={"Content-Type": "application/json"},
                    timeout=25,
                )
                if resp.status_code == 200:
                    data = resp.json()
                    candidates = data.get("candidates", [])
                    if candidates:
                        parts_out = candidates[0].get("content", {}).get("parts", [])
                        if parts_out:
                            text_out = parts_out[0].get("text", "").strip()
                            log_info("[GeminiAI] Goi thanh cong model %s (key ...%s)", model, key[-6:])
                            return text_out
                    return None

                # Neu bi 429 (Rate limit / Quota)
                if resp.status_code == 429 or "RESOURCE_EXHAUSTED" in resp.text:
                    self.report_rate_limit(key, cooldown_seconds=60.0)
                    continue

                # Neu bi 503 (Spike in demand / High demand) -> cooldown ngan va doi key
                if resp.status_code == 503 or "UNAVAILABLE" in resp.text:
                    log_warning("Gemini API qua tai 503 (key ...%s) -> Tam chuyen key tiep theo...", key[-6:])
                    self.report_rate_limit(key, cooldown_seconds=15.0)
                    continue

                # Neu model khong ton tai -> thu fallback model
                if resp.status_code == 404 and model != FALLBACK_MODEL:
                    log_info("Model %s khong co, thu %s...", model, FALLBACK_MODEL)
                    return self.generate_content(parts, prompt, model=FALLBACK_MODEL)

                log_warning("Gemini API tra ma %d (key ...%s): %s", resp.status_code, key[-6:], resp.text[:200])
            except Exception as e:
                log_warning("Loi goi Gemini API (key ...%s): %s", key[-6:], e)
                time.sleep(1)

        return None

    def transcribe_audio(self, mp3_bytes: bytes) -> str | None:
        """Gui file mp3 cho Gemini de nhan dien giong noi (giai reCAPTCHA Audio Challenge)."""
        b64_audio = base64.b64encode(mp3_bytes).decode("ascii")
        parts = [
            {
                "inline_data": {
                    "mime_type": "audio/mp3",
                    "data": b64_audio,
                }
            }
        ]
        prompt = (
            "You are a speech transcription expert for reCAPTCHA audio. "
            "Transcribe ONLY the exact numbers or letters spoken in this audio. "
            "Output only the characters separated by spaces or as a single sequence. "
            "Do NOT include any punctuation, explanation, greeting, or quotes."
        )
        res = self.generate_content(parts, prompt)
        if not res:
            return None
        # Loc bo cac tu linh tinh neu co, chi giu chu va so
        clean = re.sub(r"[^\w\s]", "", res).strip()
        return clean

    def solve_image_tiles(self, image_bytes: bytes, instruction: str, grid_size: int = 3) -> list[int]:
        """Gui anh luoi 3x3 hoac 4x4 cho Gemini de tim cac o chua doi tuong yeu cau."""
        b64_img = base64.b64encode(image_bytes).decode("ascii")
        total_tiles = grid_size * grid_size
        parts = [
            {
                "inline_data": {
                    "mime_type": "image/png",
                    "data": b64_img,
                }
            }
        ]
        prompt = (
            f"You are solving a reCAPTCHA {grid_size}x{grid_size} image puzzle. "
            f"Instruction: '{instruction}'. "
            f"The image is divided into a {grid_size}x{grid_size} grid with tiles numbered 1 to {total_tiles} "
            f"from left to right, top to bottom (tile 1 is top-left, tile {grid_size} is top-right, etc.). "
            f"Identify all tiles that contain the requested object. "
            f"Return ONLY a JSON array of integers for the matching tiles, for example: [1, 4, 7]."
        )
        res = self.generate_content(parts, prompt)
        if not res:
            return []
        try:
            m = re.search(r"\[[0-9,\s]+\]", res)
            if m:
                return json.loads(m.group(0))
        except Exception:
            pass
        return []


# Singleton instance
gemini_manager = GeminiKeyManager()

# ===========================================================================
# 3. SCHOLAR CAPTCHA AGENT
# ===========================================================================
CK_FILE = SCRIPT_DIR / "scholar_cookies.json"
same_site_map = {"lax": "Lax", "strict": "Strict", "no_restriction": "None", "unspecified": "None"}
GROQ_API_KEY = os.environ.get("GROQ_API_KEY", "").strip()


def transcribe_audio_groq(mp3_bytes: bytes) -> str | None:
    """Gui file am thanh .mp3 sang Groq Whisper Large v3 Turbo tren LPU (chuyen gia STT so 1)."""
    import io
    import requests
    try:
        t0 = time.time()
        files = {
            "file": ("recaptcha.mp3", io.BytesIO(mp3_bytes), "audio/mp3"),
        }
        data = {
            "model": "whisper-large-v3-turbo",
            "temperature": "0.0",
            "response_format": "json",
            "prompt": "Transcribe the numbers or words spoken in this audio challenge."
        }
        headers = {
            "Authorization": f"Bearer {GROQ_API_KEY}"
        }
        res = requests.post(
            "https://api.groq.com/openai/v1/audio/transcriptions",
            headers=headers,
            files=files,
            data=data,
            timeout=12
        )
        elapsed = time.time() - t0
        if res.status_code == 200:
            raw_text = res.json().get("text", "")
            clean = re.sub(r"[^\w\s]", "", raw_text).strip()
            log_info("[CaptchaAgent] Groq Whisper nhan dien thanh cong (%.2fs): '%s'", elapsed, clean)
            return clean
        else:
            log_warning("[CaptchaAgent] Groq loi HTTP %d: %s", res.status_code, res.text[:150])
            return None
    except Exception as e:
        log_warning("[CaptchaAgent] Groq exception: %s", e)
        return None


def get_cookies_mtime() -> float:
    """Lay thoi diem sua doi file cookie gan nhat."""
    if CK_FILE.exists():
        try:
            return CK_FILE.stat().st_mtime
        except OSError:
            return 0.0
    return 0.0


def load_raw_cookies() -> list[dict]:
    if not CK_FILE.exists():
        return []
    data = None
    for _ in range(3):
        try:
            data = json.loads(CK_FILE.read_text(encoding="utf-8"))
            break
        except Exception:
            time.sleep(0.1)
    if not data:
        return []
    try:
        pw_cookies = []
        for c in data.get("cookies", []):
            domain = c.get("domain", ".google.com")
            pw_cookies.append({
                "name": c["name"],
                "value": c["value"],
                "domain": domain,
                "path": c.get("path", "/"),
                "httpOnly": c.get("httpOnly", False),
                "secure": c.get("secure", False),
                "sameSite": same_site_map.get(str(c.get("sameSite", "lax")).lower(), "Lax"),
            })
        return pw_cookies
    except Exception:
        return []


def _atomic_replace(src: Path | str, dst: Path | str, retries: int = 12, base_delay: float = 0.05) -> None:
    """os.replace voi retry backoff cho Windows (tranh WinError 5/32 khi AV/indexer/watcher lock file)."""
    src_str = str(src)
    dst_str = str(dst)
    try:
        for attempt in range(retries):
            try:
                os.replace(src_str, dst_str)
                return
            except PermissionError:
                if attempt == retries - 1:
                    raise
                time.sleep(min(base_delay * (1.5 ** attempt), 0.5))
    except Exception:
        try:
            os.remove(src_str)
        except OSError:
            pass
        raise


def save_cookies(context_cookies: list[dict]) -> None:
    data = {
        "url": "https://scholar.google.com",
        "cookies": context_cookies,
        "saved_at": time.time(),
    }
    tmp_file = CK_FILE.with_name(f"{CK_FILE.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    tmp_file.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    _atomic_replace(tmp_file, CK_FILE)
    has_ex = any(c.get("name") == "GOOGLE_ABUSE_EXEMPTION" for c in context_cookies)
    log_info("[CaptchaAgent] Da cap nhat %d cookies vao scholar_cookies.json! (GOOGLE_ABUSE_EXEMPTION: %s)", len(context_cookies), has_ex)


def is_page_blocked_by_captcha(page) -> bool:
    """Kiem tra xem page hien tai co bi Google chan reCAPTCHA / sorry page khong."""
    try:
        cur_url = page.url or ""
        if "sorry/index" in cur_url:
            return True
        if page.locator('iframe[src*="recaptcha/api2/anchor"], iframe[title*="reCAPTCHA"]').count() > 0:
            return True
        if page.locator('#gs_captcha_c, #recaptcha').count() > 0:
            return True
        # Neu khong co ket qua search -> kiem tra noi dung trang
        if page.locator(".gs_r.gs_or.gs_scl").count() == 0:
            content = (page.content() or "").lower()
            if any(w in content for w in ("recaptcha", "unusual traffic", "chứng minh", "rô-bốt", "robot", "lưu lượng bất thường")):
                return True
        return False
    except Exception:
        return False


def _solve_scholar_captcha_auto_raw(headless: bool = True) -> bool:
    """Agent chay truc tiep Playwright de giai reCAPTCHA Google Scholar, tra ve True neu thanh cong."""
    log_info("[CaptchaAgent] Khoi dong AI Captcha Agent (Groq Whisper / Gemini API)...")
    browser = None
    try:
        browser = safe_launch(headless=headless, humanize=True, geoip=True)
        ctx = browser.new_context(
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
            no_viewport=True,
        )
        existing = load_raw_cookies()
        if existing:
            try:
                ctx.add_cookies(existing)
            except Exception:
                pass

        page = ctx.new_page()
        test_url = "https://scholar.google.com/scholar?hl=vi&as_sdt=0%2C5&q=Efficacy+of+bacterial+fermented+oilcake+mix&btnG="
        page.goto(test_url, wait_until="domcontentloaded", timeout=45000)
        time.sleep(3)

        # Ho tro da vong (Scholar -> sorry/index -> Scholar ket qua)
        for step in range(1, 4):
            time.sleep(2)
            cur_url = page.url or ""
            blocked = is_page_blocked_by_captcha(page)
            results_count = page.locator(".gs_r.gs_or.gs_scl").count()

            # Neu khong bi chan va co ket qua hoac da quay ve scholar
            if not blocked:
                if results_count == 0:
                    try:
                        page.wait_for_selector(".gs_r.gs_or.gs_scl", timeout=8000)
                        results_count = page.locator(".gs_r.gs_or.gs_scl").count()
                    except Exception:
                        pass
                if results_count > 0 or ("scholar.google.com" in cur_url and "/sorry/" not in cur_url):
                    log_info("[CaptchaAgent] XAC THUC THANH CONG (Pass captcha, %d ket qua)! URL: %s", results_count, cur_url[:80])
                    save_cookies(ctx.cookies())
                    return True

            log_info("[CaptchaAgent] [Vong %d/3] Phat hien challenge tai URL: %s -> Dang xu ly...", step, cur_url[:80])

            # 1. Tim va click anchor iframe (ho tro ca api2 va enterprise recaptcha)
            anchor_frame = page.frame_locator('iframe[src*="recaptcha/api2/anchor"], iframe[src*="recaptcha/enterprise/anchor"], iframe[title*="reCAPTCHA"]').first
            anchor = anchor_frame.locator("#recaptcha-anchor, .recaptcha-checkbox").first
            try:
                anchor.wait_for(timeout=8000)
                anchor.click()
                log_info("[CaptchaAgent] Da click vao o reCAPTCHA checkbox.")
                time.sleep(3)
            except Exception as e:
                log_warning("[CaptchaAgent] Khong click duoc anchor checkbox: %s", e)

            # Check xem da pass ngay chua
            try:
                if anchor.get_attribute("aria-checked") == "true":
                    log_info("[CaptchaAgent] Checkbox da tich xanh ngay!")
                    time.sleep(3)
                    if not is_page_blocked_by_captcha(page):
                        save_cookies(ctx.cookies())
                        return True
            except Exception:
                pass

            # 2. Tim bframe challenge (ho tro ca api2 va enterprise)
            bframe = page.frame_locator('iframe[src*="recaptcha/api2/bframe"], iframe[src*="recaptcha/enterprise/bframe"]').first

            # --- THU AUDIO CHALLENGE TRUOC ---
            audio_btn = bframe.locator("#recaptcha-audio-button")
            solved_audio = False
            try:
                if audio_btn.is_visible(timeout=5000):
                    log_info("[CaptchaAgent] Tim thay nut Audio Challenge -> click nghe am thanh...")
                    audio_btn.click()
                    time.sleep(3)

                    error_elem = bframe.locator(".rc-audiochallenge-error-message")
                    if error_elem.is_visible():
                        log_warning("[CaptchaAgent] Google chan audio challenge: %s", error_elem.inner_text())
                    else:
                        download_link = bframe.locator(".rc-audiochallenge-tdownload-link")
                        audio_source = bframe.locator("#audio-source")
                        audio_url = ""
                        if download_link.is_visible():
                            audio_url = download_link.get_attribute("href") or ""
                        elif audio_source.count() > 0:
                            audio_url = audio_source.get_attribute("src") or ""

                        if audio_url:
                            log_info("[CaptchaAgent] Lay link audio: %s... -> Dang tai am thanh...", audio_url[:60])
                            audio_resp = cffi_requests.get(audio_url, timeout=20, impersonate="chrome131")
                            if audio_resp.status_code == 200 and len(audio_resp.content) > 1000:
                                log_info("[CaptchaAgent] Gui %dB am thanh sang Groq Whisper LPU...", len(audio_resp.content))
                                transcript = transcribe_audio_groq(audio_resp.content)
                                if not transcript:
                                    log_info("[CaptchaAgent] Groq that bai, fallback sang Gemini AI...")
                                    transcript = gemini_manager.transcribe_audio(audio_resp.content)

                                if transcript:
                                    log_info("[CaptchaAgent] Ket qua nhan dien: '%s' -> Dien vao form...", transcript)
                                    response_input = bframe.locator("#audio-response")
                                    response_input.fill(transcript)
                                    time.sleep(1)
                                    verify_btn = bframe.locator("#recaptcha-verify-button")
                                    try:
                                        if verify_btn.is_visible() and verify_btn.is_enabled():
                                            verify_btn.click(timeout=3000)
                                        else:
                                            response_input.press("Enter")
                                    except Exception:
                                        try:
                                            response_input.press("Enter")
                                        except Exception:
                                            pass
                                    log_info("[CaptchaAgent] Da click verify, doi 4s de he thong xu ly...")
                                    time.sleep(4)
                                    solved_audio = True
            except Exception as e:
                log_warning("[CaptchaAgent] Loi xu ly Audio challenge: %s", e)

            # --- THU VISION CHALLENGE (NEU AUDIO FAIL) ---
            if not solved_audio:
                try:
                    img_dialog = bframe.locator(".rc-imageselect-challenge, #rc-imageselect")
                    if img_dialog.is_visible(timeout=4000):
                        desc_elem = bframe.locator(".rc-imageselect-desc-wrapper, .rc-imageselect-instructions")
                        instruction = desc_elem.inner_text() if desc_elem.is_visible() else "select the matching tiles"
                        log_info("[CaptchaAgent] Thu thach hinh anh: '%s' -> Dang chup anh...", instruction)
                        screenshot_bytes = img_dialog.screenshot()
                        if screenshot_bytes:
                            log_info("[CaptchaAgent] Gui anh luoi sang Gemini Vision AI...")
                            selected_tiles = gemini_manager.solve_image_tiles(screenshot_bytes, instruction, grid_size=3)
                            log_info("[CaptchaAgent] Gemini Vision tra ve cac o can click: %s", selected_tiles)
                            tiles = bframe.locator("td.rc-imageselect-tile")
                            tile_count = tiles.count()
                            for idx in selected_tiles:
                                if 1 <= idx <= tile_count:
                                    tiles.nth(idx - 1).click()
                                    time.sleep(0.5)

                            verify_btn = bframe.locator("#recaptcha-verify-button")
                            verify_btn.click()
                            time.sleep(4)
                except Exception as e:
                    log_warning("[CaptchaAgent] Loi xu ly Vision challenge: %s", e)

        # Kiem tra lan cuoi sau khi chay xong cac vong
        time.sleep(3)
        cur_url = page.url or ""
        results_count = page.locator(".gs_r.gs_or.gs_scl").count()
        if not is_page_blocked_by_captcha(page) and (results_count > 0 or ("scholar.google.com" in cur_url and "/sorry/" not in cur_url)):
            log_info("[CaptchaAgent] XAC THUC THANH CONG!")
            save_cookies(ctx.cookies())
            return True

        log_error("[CaptchaAgent] Khong the tu dong giai captcha qua headless mode sau 3 vong.")
        return False

    except Exception as exc:
        log_error("[CaptchaAgent] Loi ngoai le: %s", exc)
        return False
    finally:
        if browser:
            try:
                browser.close()
            except Exception:
                pass


def solve_scholar_captcha_auto(headless: bool = True, synchronized: bool = False, max_wait_seconds: float = 180.0, failed_cookie_mtime: float = 0.0) -> bool:
    """Giai reCAPTCHA Google Scholar truc tiep bang AI Agent (khong dung lock)."""
    return _solve_scholar_captcha_auto_raw(headless=headless)


# ===========================================================================
# 4. HDL RESOLVER (clone tu resolve_hdl.py)
# ===========================================================================

def is_hdl(url: str) -> bool:
    host = urlsplit(url or "").netloc.lower()
    return host in ("hdl.handle.net", "handle.net") or host.endswith(".handle.net")


def _hdl_clean(url: str) -> str:
    """Bo param challenge CF (?__cf_chl_tk=...) neu browser van dang o buoc verify."""
    return re.sub(r"([?&])__cf_[^&#]*", "", url or "").rstrip("?&")


def _hdl_handle_url(url: str) -> str:
    """Chuan hoa ve https://hdl.handle.net/<handle>: bo scheme/query, HTML entity, URL rac concat."""
    m = re.search(r"hdl\.handle\.net/([^&#?\s<>]+)", url or "")
    return f"https://hdl.handle.net/{m.group(1)}" if m else (url or "")


def _hdl_resolve_cffi(url: str, max_hops: int = 6) -> str | None:
    """T1: follow redirect TUNG BUOC, chi doc header Location — khong tai trang dich
    (dich 403/Cloudflare/chet cung khong sao, 5xx/reset thi retry 1 lan)."""
    try:
        s = cffi_requests.Session(impersonate="chrome131")
        cur = url
        for hop in range(max_hops):
            try:
                r = s.get(cur, timeout=10, allow_redirects=False)
            except Exception:
                if hop:
                    return None
                time.sleep(1.5)
                r = s.get(cur, timeout=10, allow_redirects=False)
            if r.status_code in (301, 302, 303, 307, 308):
                loc = r.headers.get("location") or ""
                if not loc:
                    return None
                nxt = urljoin(cur, loc)
                if not is_hdl(nxt):
                    return nxt
                cur = nxt
                continue
            if r.status_code >= 500 and hop == 0:
                time.sleep(1.5)
                continue
            return cur if cur != url and not is_hdl(cur) else None
        return None
    except Exception:
        return None


def _hdl_resolve_api(url: str) -> str | None:
    """T2: Handle API — lay URL gia tri truc tiep, dung khi redirect bi 500/hong."""
    if not is_hdl(url):
        return None
    handle = url.split("hdl.handle.net/", 1)[1]
    try:
        r = cffi_requests.get(f"https://hdl.handle.net/api/handles/{handle}",
                              timeout=10, impersonate="chrome131")
        for v in (r.json().get("values") or []):
            val = (v.get("data") or {}).get("value")
            if isinstance(val, str) and val.startswith("http") and not is_hdl(val):
                return _hdl_clean(val)
    except Exception:
        return None
    return None


def resolve_hdl_url(url: str) -> dict:
    t0 = time.perf_counter()
    out = {"input": url, "resolve_url": "", "tier": "FAIL", "sec": 0.0}
    url = _hdl_handle_url(url)

    target = _hdl_clean(_hdl_resolve_cffi(url) or "")
    out["tier"] = "CFFI" if target else ""
    if not target:
        target = _hdl_resolve_api(url)
        out["tier"] = "API" if target else "FAIL"

    out["resolve_url"] = target
    out["sec"] = round(time.perf_counter() - t0, 1)
    return out


# ===========================================================================
# 5. CRAWLER
# ===========================================================================


# ---------------------------------------------------------------------------
# Domain tier classification — sort entries by processing cost
# ---------------------------------------------------------------------------
# Tier 0: curl-only (domain supported, skip_phase1=False, no proxy)
# Tier 1: browser  (domain supported, skip_phase1=True or special handler)
# Tier 2: proxy    (domain needs proxy from PROXY_DOMAINS)
# Tier 3: unsupported (not in DOMAIN_BUILDERS → generic fallback)

TIER_CURL = 0
TIER_BROWSER = 1
TIER_PROXY = 2
TIER_UNSUPPORTED = 3
TIER_LABELS = {
    TIER_CURL: "curl",
    TIER_BROWSER: "browser",
    TIER_PROXY: "proxy",
    TIER_UNSUPPORTED: "unsupported",
}

# Domains with dedicated browser-based handlers in process_entry
# (they always launch browser regardless of skip_phase1).
_SPECIAL_HANDLER_DOMAINS: set[str] = {
    "link.springer.com", "mdpi.com", "academic.oup.com", "pjps.pk",
    "research.aalto.fi", "repositorio.unicamp.br", "s-space.snu.ac.kr",
    "digital.csic.es", "ariasmontano.uhu.es", "digitum.um.es", "agro.icm.edu.pl",
    "directory.doabooks.org", "spgykj.com", "chndoi.org",
    "omicsonline.org", "preprints.org", "joavm.kazerun.iau.ir",
    "pmc.ncbi.nlm.nih.gov",
    "art.torvergata.it", "iris.unipa.it", "arts.units.it", "arpi.unipi.it",
    "uwspace.uwaterloo.ca", "research.tue.nl", "gupea.ub.gu.se",
    "mediatum.ub.tum.de", "theses.fr", "orbit.dtu.dk",
    "macau.uni-kiel.de", "repository.rice.edu", "dukespace.lib.duke.edu",
    "scholarsarchive.byu.edu", "zenodo.org", "publications.rwth-aachen.de",
    "www.vdu.lt", "nbn-resolving.org", "opus.uni-hohenheim.de",
    "deepblue.lib.umich.edu",
    "hal.archives-ouvertes.fr", "hal.science", "hal-amu.archives-ouvertes.fr",
    "hal.inrae.fr", "hal.univ-antilles.fr", "hal.utc.fr",
    "ricerca.uniba.it", "library.ndsu.edu",
    "portal.findresearcher.sdu.dk", "research.rug.nl", "www.tdx.cat",
    "researchoutput.csu.edu.au", "research-information.bris.ac.uk",
    "scholars.cityu.edu.hk", "research.manchester.ac.uk", "research.ed.ac.uk", "www.research.ed.ac.uk",
    "depot.ceon.pl", "cedar.wwu.edu", "cejsh.icm.edu.pl",
    "celljournal.org", "cer.ihtm.bg.ac.rs", "vet-erinar.vet.bg.ac.rs", "aspace.agrif.bg.ac.rs",
    "farfar.pharmacy.bg.ac.rs",
    "fiver.ifvcns.rs",
    "technorep.tmf.bg.ac.rs",
    "biomedcentral.com",


    "tesidottorato.depositolegale.it", "openpub.fmach.it",
    "ci.nii.ac.jp", "cir.nii.ac.jp", "cogprints.org",
    "comum.rcaap.pt", "conservancy.umn.edu", "collections.unu.edu",
    "theamericanjournals.com",
    "papers.ssrn.com", "www.ssrn.com",
    "journals.sagepub.com", "sagepub.com",
    "onlinelibrary.wiley.com", "advanced.onlinelibrary.wiley.com",
    "www.efsa.europa.eu", "efsa.europa.eu", "efsa.onlinelibrary.wiley.com",
    "chemrxiv.org", "www.chemrxiv.org",
    "www.scielo.cl", "scielo.cl",
    "smujo.id", "www.smujo.id",
    "ejournals.epublishing.ekt.gr",
    "nvlvet.com.ua", "www.nvlvet.com.ua",
    "link.aps.org", "journals.aps.org",
    "jamanetwork.com", "opg.optica.org",
    "journal.csj.jp", "www.journal.csj.jp",
    "infoscience.epfl.ch", "sciencedirect.com", "www.sciencedirect.com",
    "avmajournals.avma.org",
    "maxapress.com", "www.maxapress.com",
}


def classify_entry_tier(entry: dict, proxy_domains: set[str] | None = None) -> int:
    """Phan loai entry theo chi phi xu ly:
      0 = curl (nhanh nhat)
      1 = browser (can launch headless browser)
      2 = proxy (can ket noi qua proxy)
      3 = unsupported (generic fallback, cham nhat)
    """
    import re
    url = canonicalize_pmc((entry.get("resolve_url") or "").strip())
    doi = (entry.get("doi") or "").strip()
    if (not url or is_doi_url(url)) and re.search(r"ssrn\.(\d+)", doi or url, re.IGNORECASE):
        return TIER_BROWSER
    if not url or is_doi_url(url):
        return TIER_UNSUPPORTED
    netloc = urlsplit(url).netloc.lower()
    if "linkinghub.elsevier.com" in netloc or "sciencedirect.com" in netloc:
        return TIER_UNSUPPORTED
    domain_key, _, skip_p1 = route_domain(netloc)

    if not domain_key:
        return TIER_UNSUPPORTED

    # Domain can proxy?
    if proxy_domains and (
        domain_key in proxy_domains
        or any(p in netloc for p in proxy_domains)
    ):
        return TIER_PROXY

    # Special handler (browser-based)?
    if domain_key in _SPECIAL_HANDLER_DOMAINS:
        return TIER_BROWSER

    # skip_phase1 = True → skip curl, di thang phase 2 (browser)
    if skip_p1:
        return TIER_BROWSER

    return TIER_CURL


def sort_entries_by_tier(
    entries: list[dict], proxy_domains: set[str] | None = None,
) -> list[dict]:
    """Sort entries: curl → browser → proxy → unsupported."""
    return sorted(entries, key=lambda e: classify_entry_tier(e, proxy_domains))


def rg_domain_priority(entry: dict) -> int:
    """--rg: thu tu xu ly theo domain.

    0 = linkinghub / sciencedirect (paywall, RG co nhieu nhat) -> truoc
    1 = validate.perfdrive.com (Radware bot challenge, khong lay duoc gi)
    2 = domain binh thuong
    3 = figshare (open access, RG it can) -> cuoi
    """
    host = urlsplit((entry.get("resolve_url") or "").strip()).netloc.lower()
    if "linkinghub.elsevier.com" in host or "sciencedirect.com" in host:
        return 0
    if "perfdrive.com" in host:
        return 1
    if "figshare" in host:
        return 3
    return 2


def entry_matches(a: dict, b: dict) -> bool:
    """Kiem tra 2 entry co cung la 1 doi tuong (khop id, doi hoac resolve_url)."""
    id_a = (a.get("id") or "").strip()
    id_b = (b.get("id") or "").strip()
    if id_a and id_b:
        return id_a == id_b
    doi_a = (a.get("doi") or "").strip().lower()
    doi_b = (b.get("doi") or "").strip().lower()
    if doi_a and doi_b and doi_a == doi_b:
        return True
    k_a = entry_key(a)
    k_b = entry_key(b)
    if k_a and k_b and k_a == k_b:
        return True
    return False


def remove_ignored_from_manual(entry: dict) -> bool:
    """Xoa obj khoi manual/*.json neu ton tai voi status='ignored'."""
    manual_dir = OUT_BASE / "manual"
    if not manual_dir.exists():
        return False
    removed = False
    for p in manual_dir.glob("*.json"):
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(data, list):
            continue
        new_data = []
        file_changed = False
        for o in data:
            if not isinstance(o, dict):
                new_data.append(o)
                continue
            if entry_matches(o, entry) and (o.get("status") or "").strip().lower() == "ignored":
                file_changed = True
                removed = True
            else:
                new_data.append(o)
        if file_changed:
            save_results(p, new_data)
            print(f"  [MANUAL] Da xoa obj ignored khoi {p.name}")
    return removed


def load_skip_keys(skip_ignored: bool = True, no_upload: bool = False) -> set[str]:
    """Cac key (id + entry_key) da xu ly xong trong crawler/, upload/, manual/ (va auto/ neu co).
    - Mac dinh: skip moi bai da success (crawler/minio/db/manual) VA bai ignore/ignored trong manual/.
    - Bai failed van KHONG bi skip -> mac dinh se cao lai failed + cao bai moi (none).
    - Neu skip_ignored=False (--ignore): khong skip cac entry 'ignore'/'ignored' (de cao thu).
    """
    keys = set()
    dirs = [OUT_BASE / "crawler", OUT_BASE / "manual"]
    if not no_upload:
        dirs.extend([OUT_BASE / "upload", OUT_BASE / "auto"])

    for d in dirs:
        if not d.exists():
            continue
        for p in d.glob("*.json"):
            try:
                data = json.loads(p.read_text(encoding="utf-8-sig"))
            except Exception:
                continue
            if not isinstance(data, list):
                continue
            for o in data:
                if not isinstance(o, dict):
                    continue
                st = (o.get("status") or "").strip().lower()
                mst = (o.get("manual_status") or "").strip().lower()
                minio_ok = (
                    (o.get("minio_status") or "").strip().lower() == "success"
                    and bool((o.get("minio_url") or "").strip())
                )
                db_ok = (o.get("db_status") or "").strip().lower() == "success" or o.get("db") is True
                is_ignored = st in ("ignore", "ignored") or mst in ("ignore", "ignored")
                is_ok = (st == "success") or (mst == "success") or minio_ok or db_ok

                if is_ignored:
                    if not skip_ignored:
                        continue
                elif not is_ok:
                    continue

                iid = (o.get("id") or "").strip()
                if iid:
                    keys.add(iid)
                ek = entry_key(o)
                if ek:
                    keys.add(ek)
    return keys


def load_global_none_index() -> tuple[set[str], set[str], set[str], set[str], dict[str, int]]:
    """Quet toan bo tat ca cac file JSON trong crawler/, upload/, manual/ (va auto/ neu co).
    Dung cho mode --none: gom toan bo cac entry da tung xuat hien (du success, failed, ignored...).
    Tra ve: (global_ids, global_dois, global_urls, global_keys, source_counts)
    """
    global_ids: set[str] = set()
    global_dois: set[str] = set()
    global_urls: set[str] = set()
    global_keys: set[str] = set()
    source_counts: dict[str, int] = {"crawler": 0, "upload": 0, "manual": 0, "auto": 0}

    for source_name in ("crawler", "upload", "manual", "auto"):
        folder = OUT_BASE / source_name
        if not folder.is_dir():
            continue
        cnt = 0
        for p in sorted(folder.glob("*.json")):
            try:
                data = json.loads(p.read_text(encoding="utf-8-sig"))
            except Exception:
                continue
            if not isinstance(data, list):
                continue
            cnt += len(data)
            for x in data:
                if not isinstance(x, dict):
                    continue
                iid = (x.get("id") or "").strip()
                if iid:
                    global_ids.add(iid)
                doi = (x.get("doi") or "").strip().lower()
                if doi:
                    global_dois.add(doi)
                url = (x.get("resolve_url") or x.get("url") or "").strip().lower()
                if url and "doi.org" not in url:
                    global_urls.add(url)
                k = entry_key(x)
                if k:
                    global_keys.add(k)
        source_counts[source_name] = cnt

    return global_ids, global_dois, global_urls, global_keys, source_counts


def entry_key(e: dict) -> str:
    """Dinh danh entry: doi -> id -> resolve_url (khong dung key rong)."""
    for k in ("doi", "id", "resolve_url"):
        v = (e.get(k) or "").strip().lower()
        if v:
            return v
    return ""


def save_results(path: Path, results: list[dict], merge_on_disk: bool = False) -> list[dict]:
    """Atomic save: ghi vao file .tmp rieng theo pid/tid roi os.replace co retry sang file dich."""
    tmp = f"{path}.{os.getpid()}.{threading.get_ident()}.tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(results, fh, ensure_ascii=False, indent=2)
    _atomic_replace(tmp, path)
    return results


def load_results(path: Path) -> list[dict]:
    """Doc file JSON (khong dung filelock)."""
    if not path.exists():
        return []
    for _ in range(3):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            return data if isinstance(data, list) else []
        except Exception:
            time.sleep(0.05)
    return []


def upsert(results: list[dict], entry: dict) -> None:
    eid = (entry.get("id") or "").strip()
    if eid:
        for i, r in enumerate(results):
            if (r.get("id") or "").strip() == eid:
                results[i] = entry
                return
        results.append(entry)
        return

    key = entry_key(entry)
    if not key:
        results.append(entry)
        return
    for i, r in enumerate(results):
        if not (r.get("id") or "").strip() and entry_key(r) == key:
            results[i] = entry
            return
    results.append(entry)



FIND_READ_ONLINE_JS = """() => {
    const links = Array.from(document.querySelectorAll('a[href]'));
    const hit = links.find(a => /read online/i.test(a.textContent || ''));
    return hit ? hit.href : null;
}"""


def to_doi_url(doi: str) -> str:
    doi = (doi or "").strip().lower()
    if not doi:
        return ""
    return doi if doi.startswith("http") else f"https://doi.org/{doi}"


def cffi_ok(dest: str) -> bool:
    if not dest or is_doi_url(dest):
        return False
    host = urlsplit(dest).netloc.lower()
    if host in ("perfdrive.com", "validate.perfdrive.com"):
        return False
    if "sciencedirect.com" in host and "/science/article/pii" not in dest:
        return False
    return True


def resolve_cffi(url: str) -> str | None:
    try:
        r = cffi_requests.get(url, timeout=12, impersonate="chrome131")
        if r.status_code < 400 and cffi_ok(r.url):
            return r.url
    except Exception:
        pass
    return None


def resolve_cloakbrowser(browser, url: str) -> str | None:
    context = None
    try:
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=25000)
        final_url = page.url or ""
        if cffi_ok(final_url):
            return final_url
    except Exception:
        pass
    finally:
        if context:
            try:
                context.close()
            except Exception:
                pass
    return None


def resolve_proxy_curl(url: str) -> str | None:
    try:
        r = cffi_requests.get(
            url,
            timeout=10,
            impersonate="chrome131",
            proxies={"http": FALLBACK_PROXY, "https": FALLBACK_PROXY},
        )
        if r.status_code < 400 and cffi_ok(r.url):
            return r.url
    except Exception:
        pass
    return None


def resolve_doaj_readonline(browser, doaj_url: str) -> str | None:
    context = None
    page = None
    try:
        context = browser.new_context(no_viewport=True)
        page = context.new_page()
        page.goto(doaj_url, wait_until="domcontentloaded", timeout=40000)
        for _ in range(20):
            title = (page.title() or "").lower()
            if "just a moment" in title or "challenge" in title or "chờ" in title:
                time.sleep(3)
            else:
                break
        try:
            page.wait_for_load_state("networkidle", timeout=30000)
        except Exception:
            pass
        time.sleep(3)
        url = page.evaluate(FIND_READ_ONLINE_JS)
        if url and not is_doi_url(url):
            return url
        return None
    except Exception:
        return None
    finally:
        if page:
            try: page.close()
            except: pass
        if context:
            try: context.close()
            except: pass


class DoiResolver:
    """Resolve lai 1 phat khi resolve_url van la doi.org, dung logic cua resolve_doi.py
    (curl_cffi -> cloakbrowser -> proxy curl, + doaj 'Read Online' + hdl.handle.net).

    Dung CHUNG mot Playwright session cua workers (get_shared_browser): launch them
    session thu 2 trong cung thread se crash "Sync API inside the asyncio loop".
    """

    def __init__(self):
        self.is_doi_url = is_doi_url
        self.to_doi_url = to_doi_url
        self.resolve_cffi = resolve_cffi
        self.resolve_cloakbrowser = resolve_cloakbrowser
        self.resolve_proxy_curl = resolve_proxy_curl
        self.resolve_doaj_readonline = resolve_doaj_readonline
        self.is_hdl = is_hdl
        self.resolve_hdl_url = resolve_hdl_url
        self.stats: Counter = Counter()
        self._browser = None

    @property
    def browser(self):
        # Session duy nhat cua process (workers lo close bang close_shared_browsers).
        if self._browser is None:
            self._browser = get_shared_browser()
        return self._browser

    def _browser_call(self, fn, *args):
        """Loi launch/browser gian -> None de fallback tier sau, khong crash ca run."""
        try:
            return fn(*args)
        except Exception:
            return None

    def needs_resolve(self, url: str) -> bool:
        return self.is_doi_url((url or "").strip())

    def resolve(self, url: str, doi: str = "") -> tuple[str, str]:
        """(url cuoi, tag tier) — ('', 'FAIL') neu resolve khong duoc."""
        doi_url = (url or "").strip() or self.to_doi_url((doi or "").strip())
        raw_doi = (doi or "").strip()
        m_ssrn = re.search(r"ssrn\.(\d+)", raw_doi or doi_url, re.IGNORECASE)
        if m_ssrn:
            dest = f"https://papers.ssrn.com/sol3/papers.cfm?abstract_id={m_ssrn.group(1)}"
            self.stats["SSRN"] += 1
            return dest, "SSRN"

        if not self.is_doi_url(doi_url):
            return doi_url, "KEEP"

        dest = self.resolve_cffi(doi_url)
        tag = "CFFI"
        if not dest:
            dest = self._browser_call(self.resolve_cloakbrowser, self.browser, doi_url)
            tag = "CLOAK"
        if not dest:
            dest = self.resolve_proxy_curl(doi_url)
            tag = "PROXY"
        if not dest:
            self.stats["FAIL"] += 1
            return "", "FAIL"

        if "doaj.org" in urlsplit(dest).netloc.lower():
            ro = self._browser_call(self.resolve_doaj_readonline, self.browser, dest)
            if ro:
                dest = ro
                tag += "+DOAJ"
        if self.is_hdl(dest):
            try:
                hdl = self.resolve_hdl_url(dest)["resolve_url"]
            except Exception:
                hdl = ""
            if hdl:
                dest = hdl
                tag += "+HDL"

        if self.is_doi_url(dest):
            self.stats["FAIL"] += 1
            return "", "FAIL"
        self.stats[tag] += 1
        return dest, tag

    def close(self):
        # Browser dung chung -> chi bo tham chieu, close_shared_browsers() lo dong.
        self._browser = None


def run_one_url(url: str, out_dir: Path, enable_pmc: bool = True, enable_rg: bool = True,
                force_rg: bool = False, enable_scholar: bool = False) -> tuple[bool, str, str]:
    """Run process_entry (crawler logic) on a single URL, save PDF into out_dir.

    Usage:
        python crawler.py --one <url>                 # out_dir = test/
        python crawler.py --one <url> --out-dir <path>
    """
    entry = {"doi": "", "resolve_url": url, "id": urlsplit(url).netloc or "test"}
    m_doi = re.search(r"10\.\d{4,9}/[-._;()/:A-Za-z0-9]+", url)
    if m_doi:
        d = m_doi.group(0).rstrip(".,;")
        if d.lower().endswith(".pdf"):
            d = d[:-4]
        entry["doi"] = d
    out_dir.mkdir(parents=True, exist_ok=True)
    resolver = None
    try:
        # --one truyen doi.org -> resolve that 1 phat truoc
        res = DoiResolver()
        if res.needs_resolve(entry["resolve_url"]):
            new_url, tag = res.resolve(entry["resolve_url"])
            print(f"[RESOLVE] {entry['resolve_url']} -> {tag}: {new_url or '-'}")
            if not new_url:
                return False, "", "Resolve DOI failed (van o doi.org)"
            entry["resolve_url"] = new_url
        resolver = res
        saved, pdf_path, reason = process_entry(entry, out_dir, enable_pmc=enable_pmc, enable_rg=enable_rg,
                                                force_rg=force_rg, enable_scholar=enable_scholar)
    finally:
        if resolver is not None:
            resolver.close()
        close_shared_browsers()
    return saved, pdf_path, reason


# 15 domain đã xác nhận crawl được (generic curl / builder đã có).
# Chạy qua process_entry (logic crawler production) để verify thật.
# Fix 2026-10-09: +ejmanager, +istu, +scialert, +xml_journal, +unicamp, +unimed, +utm, +turkishneurosurgery.
TEST_URLS = [
    ("arxiv", "https://arxiv.org/abs/1007.5345v1"),
    ("doras", "http://doras.dcu.ie/15413/"),
    ("uwo_etd", "https://ir.lib.uwo.ca/etd/5354"),
    ("uwa", "https://digital.lib.washington.edu/researchworks/items/ac690cf2-4093-4b20-874e-ab52b76a2662"),
    ("lup", "http://lup.lub.lu.se/student-papers/record/8893284"),
    ("hokudai", "https://eprints.lib.hokudai.ac.jp/repo/huscap/all/56326/"),
    ("purdue", "http://docs.lib.purdue.edu/ses2014/honors/prager/17"),
    ("ejmanager", "https://www.ejmanager.com/mnstemps/39/39-1486722531.pdf?t=1791510074"),
    ("istu", "https://journals.istu.edu/izvestia_biochemi/journals/2017/01/articles/07"),
    ("scialert", "https://scialert.net/abstract/?doi=ajppaj.2017.53.70"),
    ("xml_journal", "http://jbb.xml-journal.net/en/article/doi/10.21967/jbb.v2i4.111"),
    ("unicamp", "https://repositorio.unicamp.br/Busca/Download?codigoArquivo=481269"),
    ("unimed", "https://jurnal.unimed.ac.id/2012/index.php/jpk/article/view/6203"),
    ("utm", "https://journals.utm.my/index.php/jurnalteknologi/article/view/10534"),
    ("turkishneurosurgery", "https://www.turkishneurosurgery.org.tr/Articles/Details/2052"),
    ("bmjopen", "https://bmjopen.bmj.com/content/7/Suppl_1/bmjopen-2016-015415.98"),
    ("frontiersin", "https://www.frontiersin.org/10.3389/conf.FBIOE.2016.01.00769/event_abstract"),
    ("sciendo", "https://www.sciendo.com/article/10.1515/acph-2016-0026"),
    ("plos", "https://journals.plos.org/plospathogens/article/figure?id=10.1371/journal.ppat.1005703.g006"),
    ("omicsonline", "http://omicsonline.org/open-access/recent-advances-in-chitosan-based-biosorbent-for-environmental-cleanup-2155-6199-1000e173.php?aid=70735"),
    ("chula_digiverse", "https://digiverse.chula.ac.th/Info/item/dc:31850"),
    ("wjgnet", "https://www.wjgnet.com/2220-3184/full/v6/i3/22.htm"),
    ("riunet", "https://riunet.upv.es/handle/10251/73070"),
    ("cmfri", "https://eprints.cmfri.org.in/7100/1/TH-81_Ani.pdf"),
    ("icar", "https://epubs.icar.org.in/index.php/IJF/article/view/6965"),
    ("cambridge", "https://www.cambridge.org/core/journals/proceedings-of-the-nutrition-society/article/bioactive-compounds-in-milkdairy-foods-and-their-value-to-health-at-key-life-stages-functionality-beyond-nutrient-supply/2F79A27811F35E882E26EDFEE4CBAB52"),
    ("springer", "https://link.springer.com/content/pdf/10.1007/s44463-025-00053-6.pdf"),
    ("hku", "https://hub.hku.hk/handle/10722/337394"),
    ("dspace_stir_1", "https://dspace.stir.ac.uk/bitstream/1893/12941/1/KELLING%20Ingrid_Knowledge%20is%20Power%3f_PhD%20Thesis_2012.pdf"),
    ("dspace_stir_2", "https://dspace.stir.ac.uk/bitstream/1893/25012/1/Thesis%20Mamun%202111082%20PhD%20UoS.pdf"),
    ("usm_aquila", "https://aquila.usm.edu/cgi/viewcontent.cgi?article=1680&context=dissertations"),
    ("innovareacademics", "https://journals.innovareacademics.in/index.php/ijpps/article/view/10554/4949"),
    ("opensiuc", "https://opensiuc.lib.siu.edu/cgi/viewcontent.cgi?article=1721&context=ebl"),
    ("smu", "https://scholar.smu.edu/cgi/viewcontent.cgi?article=1090&context=datasciencereview"),
    ("uliege", "https://orbi.uliege.be/handle/2268/179659"),
    ("farfar", "https://farfar.pharmacy.bg.ac.rs/handle/123456789/2145"),
    ("fiver", "https://fiver.ifvcns.rs/handle/123456789/2219"),

    ("acta_tums", "https://acta.tums.ac.ir/index.php/acta/article/view/4683"),
    ("cput", "https://digitalknowledge.cput.ac.za/bitstream/11189/6121/1/Okudoh_VI_Wallis_FM_AppSci_2007.pdf"),
    ("spasb_ro", "https://spasb.ro/index.php/public_html/article/view/1028"),
    ("alanrevista", "https://www.alanrevista.org/ediciones/2009/1/art-16"),
    ("egms", "https://www.egms.de/static/en/journals/gms/2007-5/000039.shtml"),
    ("technorep", "https://technorep.tmf.bg.ac.rs/handle/123456789/6247"),

    ("unh_scholars", "https://scholars.unh.edu/cgi/viewcontent.cgi?article=1452&context=soc_facpub"),
    ("seafdec", "https://repository.seafdec.org.ph/handle/10862/716"),
    ("asjp", "https://asjp.cerist.dz/en/article/41725"),
    ("archimer", "https://archimer.ifremer.fr/doc/00043/15456/"),
    ("aquadocs", "https://aquadocs.org/items/5399b741-73a3-4946-8ff3-def0d110bb3d"),
    ("hrcak", "https://hrcak.srce.hr/en/file/161737"),
    ("proquest", "https://www.proquest.com/openview/c996e5c923ca36f1b8f513a1c37506a3/1?pq-origsite=gscholar&cbl=18750&diss=y"),
    ("storre_stir", "https://www.storre.stir.ac.uk/handle/1893/28408"),
    ("unemi_ojs", "https://ojs.unemi.edu.ec/index.php/cienciaunemi/article/view/560/427"),
    ("veterinar_bg", "https://vet-erinar.vet.bg.ac.rs/handle/123456789/5082"),
    ("tubitak", "https://journals.tubitak.gov.tr/zoology/vol32/iss4/8/"),
    ("jifro", "https://jifro.ir/browse.php?a_id=879&sid=1&slc_lang=en"),
    ("idsi_md", "https://ibn.idsi.md/sites/default/files/imag_file/03.p.15-20_Mecanismul%20de%20proteoliza%20a%20ficocianinei%2C%20proteinei%20bioactive%20din%20spirulin%C4%83%20sub%20actiunea%20papaine.pdf"),
    ("ijournals_cn", "https://yykxjz.ijournals.cn/yykxjzen/article/abstract/20110205"),
    ("csu_pure", "https://researchoutput.csu.edu.au/en/publications/improving-the-emulsifying-properties-of-canola-meal-protein-isola/"),
    ("pan_olsztyn", "https://journal.pan.olsztyn.pl/LIMITED-ENZYMIC-HYDROLYSIS-OF-EXTRUDED-SOY-FLOUR-AS-A-METHOD-FOR-OBTAINING-NEW-FUNCTIONAL,98614,0,2.html"),
    ("spasb", "https://mail.spasb.ro/index.php/public_html/article/view/2379"),
    ("lume_ufrgs", "https://lume.ufrgs.br/handle/10183/196858"),
    ("fimek", "https://www.fimek.edu.rs/downloads/casopisi/jatem/issue/v1/15-(15)_Chrastinova_et_al.,_2018._Vol._1(1),_110-118.pdf"),
    ("depositolegale", "https://tesidottorato.depositolegale.it/bitstream/20.500.14242/371028/2/Anzani%20Cecilia_PhD%20Thesis%20in%20Food%20Science.pdf"),
    ("agro_icm", "https://agro.icm.edu.pl/agro/element/bwmeta1.element.agro-article-400a9973-dac1-4395-a011-4fc46f2f01b9"),
    ("isfj_areeo", "https://isfj.areeo.ac.ir/article_119049_en.html?lang=fa"),
    ("isfj_ir", "https://isfj.ir/browse.php?a_id=880&sid=1&slc_lang=en"),
    ("google_patents", "https://patents.google.com/patent/CN114796528B/en"),
    ("europepmc", "https://europepmc.org/article/PMC/10784493"),
    ("openpub_fmach", "https://openpub.fmach.it/handle/10449/44181"),
]


def run_seven_test(out_dir: Path) -> int:
    """Test các domain OK bằng process_entry thật, PDF lưu vào out_dir."""
    out_dir.mkdir(parents=True, exist_ok=True)
    try:
        ok = 0
        for label, url in TEST_URLS:
            # Xóa PDF cũ để test fresh (không phải "exists")
            entry = {"doi": "", "resolve_url": url, "id": label}
            for f in out_dir.glob("*.pdf"):
                if label.lower() in f.name.lower() or entry_key(entry) in f.name:
                    try:
                        f.unlink()
                    except Exception:
                        pass
            saved, pdf_path, reason = process_entry(entry, out_dir)
            mark = "OK  " if saved else "FAIL"
            print(f"{mark} | {label:10} | {pdf_path or reason}")
            if saved:
                ok += 1
        print(f"\n=== {ok}/{len(TEST_URLS)} OK ===")
        return 0 if ok == len(TEST_URLS) else 1
    finally:
        close_shared_browsers()


def find_resolve_files_by_name(
    resolve_dir: Path, name_pattern: str, start_num: int | None = None, end_num: int | None = None
) -> list[tuple[int, Path]]:
    """Tim va sap xep cac file resolve theo tien to ten va thu tu so tu nhien.
    Vi du: name_pattern='s_', start_num=3, end_num=40 -> tim tu s_3.json den s_40.json.
    """
    prefix = name_pattern.strip()
    if not prefix.endswith("_"):
        tf = [f for f in resolve_dir.iterdir() if re.match(rf"^{re.escape(prefix)}_(\d+)\.json$", f.name, re.I)]
        if tf:
            prefix = f"{prefix}_"

    pat = re.compile(rf"^{re.escape(prefix)}(\d+)\.json$", re.I)
    matched = []
    for f in resolve_dir.iterdir():
        if f.is_file():
            m = pat.match(f.name)
            if m:
                num = int(m.group(1))
                if start_num is not None and num < start_num:
                    continue
                if end_num is not None and num > end_num:
                    continue
                matched.append((num, f))
    matched.sort(key=lambda x: x[0])
    return matched


def main():
    parser = argparse.ArgumentParser(description="Crawl PDFs sequential, resume-aware.")
    parser.add_argument("--input", type=str, default=None, help="Input JSON path")
    parser.add_argument("--name", type=str, default=None,
                        help="Tien to file trong resolve/ (vi du: --name s_ se tu dong quet s_1.json, s_2.json... theo thu tu so)")
    parser.add_argument("--none", nargs="?", const="", default=None,
                        help="Chi cao cac obj chua tung xuat hien trong crawler/, upload/, manual/ (status=none; bo qua ca failed, success, ignore). Dung kem --input / --name, hoac truyen truc tiep tien to: --none data_")
    parser.add_argument("--duplicate-miss", type=str, default=None,
                        help="Tien to file trong resolve/ (vi du: --duplicate-miss r_). Cao lai cac obj status success "
                             "nhung chua upload MinIO va pdf_path khong con ton tai tren dia (da xoa pdf).")
    parser.add_argument("--n-start", type=int, default=None,
                        help="So bat dau cua file khi dung --none hoac --name (vi du: --n-start 3)")
    parser.add_argument("--n-end", type=int, default=None,
                        help="So ket thuc cua file khi dung --none hoac --name (vi du: --n-end 40)")
    parser.add_argument("--start", type=int, default=None,
                        help="So bat dau cua file khi dung --name hoac --none (alias cua --n-start)")
    parser.add_argument("--index", type=int, default=0, help="Bat dau tu entry thu N (1-based, skip cac entry truoc do)")
    parser.add_argument("--dry-run", action="store_true", help="List entries only")
    parser.add_argument("--no-pmc", action="store_true",
                        help="Khong dung tier PMC search khi that bai (hoac voi domain ACS)")
    parser.add_argument("--pmc-browser", action="store_true",
                        help="Cho phep mo CloakBrowser tim tren pmc.ncbi.nlm.nih.gov/search/ neu API Unpaywall/EuropePMC khong co (mac dinh tat de tranh cham)")
    rg_group = parser.add_mutually_exclusive_group()
    rg_group.add_argument("--no-rg", action="store_true",
                          help="Khong dung tier ResearchGate khi that bai")
    rg_group.add_argument("--rg", action="store_true",
                          help="Bo qua domain tier, di thang ResearchGate (can DOI)")
    parser.add_argument("--scholar", action="store_true",
                        help="Kich hoat Google Scholar la tier cuoi cung khi cac tier truoc that bai")
    parser.add_argument("--one", type=str, default=None,
                        help="Test 1 URL qua process_entry (crawler logic), luu PDF vao --out-dir (mac dinh test/)")
    parser.add_argument("--out-dir", type=str, default=None,
                        help="Thuy muc luu PDF cho --one (mac dinh test/)")
    parser.add_argument("--test-7", action="store_true",
                        help="Test cac domain OK trong TEST_URLS qua process_entry (logic crawler), PDF vao --out-dir (mac dinh test/)")
    parser.add_argument("--filter", nargs="?", const="", default=None,
                        help="Bo loc domain theo prefix (vi du: --filter 'book', --filter 'sheet', hoac --filter de tu dong nhan dien tu ten input). Bo qua failed/unhandled.")
    parser.add_argument("--ignore", action="store_true",
                        help="Khong bo qua cac entry 'ignored' trong manual/auto, cao thu cac entry do. Neu thanh cong se xoa khoi manual va luu success vao crawler.")
    parser.add_argument("--no-upload", action="store_true",
                        help="Thay vi lay obj da xu ly tu output/auto/, lay obj status=success tu output/crawler/ ket hop cung output/manual/")
    parser.add_argument("--frontiersin", action="store_true",
                        help="Chi loc va cao cac entry thuoc domain frontiersin.org (hoac DOI 10.3389/)")
    parser.add_argument("--camoufox", action="store_true",
                        help="Dung Camoufox thay vi CloakBrowser mac dinh")
    parser.add_argument("--curl-workers", type=int, default=8,
                        help="So luong song song cho Stage A fast-pass HTTP/curl (mac dinh: 8; dat 1 de tat da luong)")
    parser.add_argument("--browser-recycle", type=int, default=50,
                        help="Tu dong khoi dong lai trinh duyet sau moi N bai dung browser de tranh phinh RAM (mac dinh: 50; 0 = tat)")
    parser.add_argument("--rg-max-blocks", type=int, default=5,
                        help="Tam nghi fallback ResearchGate sau N lan 'RG: blocked' lien tiep (mac dinh: 5; 0 = tat breaker)")
    parser.add_argument("--rg-cooldown-seconds", type=float, default=180.0,
                        help="Thoi gian tam nghi RG (giay) khi cham --rg-max-blocks truoc khi tu dong mo lai (mac dinh: 180s; <=0 = tat han batch)")
    parser.add_argument("--max-minutes", type=float, default=0.0,
                        help="Gioi han thoi gian chay (phut) de dung an toan va luu tien do (vd: 320 cho GitHub Actions; 0 = khong gioi han)")
    parser.add_argument("--upload-minio-live", action="store_true",
                        help="Cao xong bai nao day thang PDF len goc bucket MinIO ngay lap tuc (doc 4 bien MINIO_* tu env)")
    parser.add_argument("--delete-local-after-minio", action="store_true",
                        help="Xoa file PDF tam tren dia sau khi da day MinIO thanh cong (dung cho GitHub Actions)")
    parser.add_argument("--progress-minio-key", type=str, default="",
                        help="Key JSON tien do live tren MinIO (vd: _gh_progress/<run_id>/<batch>.json) cho count_gh.py")
    parser.add_argument("--live-json-minio-key", type=str, default="",
                        help="Key snapshot JSON chi tiet tung bai tren MinIO (vd: _gh_live/<run_id>/<batch>.json) de lay giua chung")
    parser.add_argument("--captcha-test", action="store_true",
                        help="Test AI Captcha Agent giai reCAPTCHA Google Scholar roi thoat (dung them --headful de xem Chrome)")
    parser.add_argument("--headful", action="store_true",
                        help="Voi --captcha-test: mo cua so Chrome")
    args = parser.parse_args()

    if args.captcha_test:
        keys = gemini_manager.load_keys()
        print(f"Gemini API keys: {len(keys)}")
        for i, k in enumerate(keys, 1):
            print(f"  [{i}] ...{k[-6:]}")
        ok = solve_scholar_captcha_auto(headless=not args.headful)
        print(f"KET QUA: {'THANH CONG' if ok else 'THAT BAI'}")
        return 0 if ok else 1

    global ENABLE_PMC_BROWSER
    ENABLE_PMC_BROWSER = bool(args.pmc_browser)
    if args.camoufox:
        set_browser_backend("camoufox")
    else:
        set_browser_backend("cloakbrowser")

    if args.test_7:
        out_dir = Path(args.out_dir) if args.out_dir else (BASE_DIR.parent / "test")
        return run_seven_test(out_dir)

    if args.one:
        out_dir = Path(args.out_dir) if args.out_dir else (BASE_DIR.parent / "test")
        use_scholar = bool(args.scholar)
        saved, pdf_path, reason = run_one_url(args.one, out_dir, enable_pmc=not args.no_pmc,
                                              enable_rg=not args.no_rg, force_rg=args.rg,
                                              enable_scholar=use_scholar)
        print(f"URL    : {args.one}")
        print(f"Saved  : {saved}")
        print(f"PDF    : {pdf_path or '-'}")
        print(f"Reason : {reason or '-'}")
        return 0 if saved else 1

    is_none_mode = args.none is not None
    none_prefix = args.none.strip() if isinstance(args.none, str) and args.none.strip() else None

    if is_none_mode and args.duplicate_miss:
        parser.error("--none va --duplicate-miss khong dung chung")
    if not args.one and not args.input and not args.name and not none_prefix and not args.duplicate_miss:
        parser.error("One of --input, --name, --none <prefix>, --duplicate-miss, or --one is required")

    resolve_dir = OUT_BASE / "resolve"
    start_num = args.n_start if args.n_start is not None else args.start
    end_num = args.n_end

    if none_prefix or args.name or args.duplicate_miss:
        pattern = none_prefix or args.duplicate_miss or args.name
        matched_files = find_resolve_files_by_name(resolve_dir, pattern, start_num=start_num, end_num=end_num)
        if not matched_files:
            range_info = []
            if start_num is not None:
                range_info.append(f"start={start_num}")
            if end_num is not None:
                range_info.append(f"end={end_num}")
            range_msg = f" ({', '.join(range_info)})" if range_info else ""
            print(f"[ERROR] No files matching '{pattern}'{range_msg} found in {resolve_dir}")
            return 1
        input_files = [f for _, f in matched_files]
    else:
        input_path = Path(args.input)
        if not input_path.is_absolute():
            if not input_path.exists():
                candidate = resolve_dir / args.input
                if not candidate.suffix:
                    candidate = candidate.with_suffix(".json")
                if candidate.exists():
                    input_path = candidate
                else:
                    input_path = (Path.cwd() / input_path).resolve()
            else:
                input_path = input_path.resolve()
        if not input_path.exists():
            print(f"[ERROR] File not found: {input_path}")
            return 1
        input_files = [input_path]

    crawler_dir = OUT_BASE / "crawler"
    crawler_dir.mkdir(parents=True, exist_ok=True)
    manual_dir = OUT_BASE / "manual"

    results_by_stem: dict[str, list[dict]] = {}
    crawler_path_by_stem: dict[str, Path] = {}
    pdf_dir_by_stem: dict[str, Path] = {}
    existing_map: dict[str, dict] = {}
    none_by_file: dict[str, int] = {}

    total_entries_count = 0
    total_skipped_from_source = 0
    total_existing_ok_count = 0
    to_process = []
    skipped_by_index = 0
    skipped_by_filter = 0
    force_reprocess = args.index > 1 and not (args.name or is_none_mode or args.duplicate_miss)

    # Filter prefix
    passed_domains, failed_domains, unhandled_domains = set(), set(), set()
    filter_prefix = ""
    if args.filter is not None:
        from domain_filter import load_domain_status, is_scrapable_entry
        filter_prefix = args.filter.strip() if isinstance(args.filter, str) else ""
        if not filter_prefix:
            first_stem = input_files[0].stem
            guessed_prefix = (first_stem if not (args.name or none_prefix or args.duplicate_miss) else (none_prefix or args.duplicate_miss or args.name)).split("_")[0].lower()
            if (BASE_DIR.parent / "test" / guessed_prefix).is_dir():
                filter_prefix = guessed_prefix
        passed_domains, failed_domains, unhandled_domains = load_domain_status(prefix=filter_prefix)

    skip_keys = load_skip_keys(skip_ignored=not args.ignore, no_upload=args.no_upload)

    if is_none_mode:
        global_ids, global_dois, global_urls, global_keys, source_counts = load_global_none_index()
        seen_in_batch_ids: set[str] = set()
        seen_in_batch_dois: set[str] = set()
        total_already_crawled = 0

    dm_state = None
    dm_seen_ids: set[str] = set()
    if args.duplicate_miss:
        from json_records import (dm_build_state as build_state, dm_is_duplicate_miss as is_duplicate_miss, dm_load_other_keys as load_other_keys, dm_is_dup_entry as is_dup_entry)
        dm_state = build_state()
        _dm_prefix = args.duplicate_miss.strip()
        dm_other_ids, dm_other_dois = load_other_keys(_dm_prefix if _dm_prefix.endswith("_") else _dm_prefix + "_")


    for file_path in input_files:
        stem = file_path.stem
        crawler_path = crawler_dir / f"{stem}.json"
        manual_path = manual_dir / f"{stem}.json"
        pdf_dir = OUT_BASE / "pdf" / stem
        pdf_dir.mkdir(parents=True, exist_ok=True)

        if not crawler_path.exists():
            save_results(crawler_path, [])

        res = load_results(crawler_path)
        results_by_stem[stem] = res
        crawler_path_by_stem[stem] = crawler_path
        pdf_dir_by_stem[stem] = pdf_dir

        for r in res:
            k = (r.get("id") or "").strip() or entry_key(r)
            if k:
                existing_map[k] = r

        try:
            entries = json.loads(file_path.read_text(encoding="utf-8"))
        except Exception as e:
            print(f"[ERROR] Failed to read {file_path}: {e}")
            continue

        if not isinstance(entries, list):
            continue

        total_entries_count += len(entries)
        file_to_process = []

        if is_none_mode:
            # Mode --none: Tim cac obj chua tung xuat hien o bat ky dau trong crawler/, upload/, manual/
            # Cac obj da ton tai (du success, failed, ignored) thi coi nhu da qua xu ly -> bo qua!
            for i, e in enumerate(entries, 1):
                iid = (e.get("id") or "").strip()
                doi = (e.get("doi") or "").strip().lower()
                url = (e.get("resolve_url") or e.get("url") or "").strip().lower()
                k = entry_key(e)

                # Da ton tai o bat ky dau trong he thong -> bo qua
                if (
                    (iid and iid in global_ids)
                    or (doi and doi in global_dois)
                    or (k and k in global_keys)
                    or (not iid and not doi and url and "doi.org" not in url and url in global_urls)
                ):
                    total_already_crawled += 1
                    continue

                # Tranh trung lap giua cac file trong cung 1 batch scan
                if (iid and iid in seen_in_batch_ids) or (doi and doi in seen_in_batch_dois):
                    continue

                if args.filter is not None:
                    scrapable, _ = is_scrapable_entry(e, passed_domains, failed_domains, unhandled_domains)
                    if not scrapable:
                        skipped_by_filter += 1
                        continue

                if args.frontiersin:
                    url_str = f"{(e.get('resolve_url') or '')} {(e.get('url') or '')}".lower()
                    doi_str = (e.get("doi") or "").lower().strip()
                    if "frontiersin.org" not in url_str and "10.3389/" not in doi_str and "10.3389/" not in url_str:
                        skipped_by_filter += 1
                        continue

                if iid:
                    seen_in_batch_ids.add(iid)
                if doi:
                    seen_in_batch_dois.add(doi)

                e_copy = dict(e)
                e_copy["_stem"] = stem
                file_to_process.append(e_copy)

            if file_to_process:
                none_by_file[file_path.name] = len(file_to_process)
        elif args.duplicate_miss:
            # Mode --duplicate-miss: obj success, chua upload MinIO, pdf_path khong con ton tai -> cao lai
            for e in entries:
                iid = (e.get("id") or "").strip()
                if not iid or iid in dm_seen_ids:
                    continue
                if not is_duplicate_miss(e, dm_state) or not is_dup_entry(e, dm_other_ids, dm_other_dois):
                    continue
                if args.filter is not None:
                    scrapable, _ = is_scrapable_entry(e, passed_domains, failed_domains, unhandled_domains)
                    if not scrapable:
                        skipped_by_filter += 1
                        continue
                if args.frontiersin:
                    url_str = f"{(e.get('resolve_url') or '')} {(e.get('url') or '')}".lower()
                    doi_str = (e.get("doi") or "").lower().strip()
                    if "frontiersin.org" not in url_str and "10.3389/" not in doi_str and "10.3389/" not in url_str:
                        skipped_by_filter += 1
                        continue
                dm_seen_ids.add(iid)
                e_copy = dict(e)
                e_copy["_stem"] = stem
                file_to_process.append(e_copy)
            if file_to_process:
                none_by_file[file_path.name] = len(file_to_process)
        else:
            # Mode binh thuong (--input hoac --name)
            file_existing_ok = {
                entry_key(r)
                for r in res
                if (r.get("status") or "").strip().lower() == "success" and entry_key(r)
            }
            total_existing_ok_count += len(file_existing_ok)

            for i, e in enumerate(entries, 1):
                if not args.name and args.index > 1 and i < args.index:
                    skipped_by_index += 1
                    continue
                k_id = (e.get("id") or "").strip()
                k_ek = entry_key(e)
                if (k_id and k_id in skip_keys) or (k_ek and k_ek in skip_keys):
                    total_skipped_from_source += 1
                    if not force_reprocess:
                        continue
                if not force_reprocess and entry_key(e) in file_existing_ok:
                    continue
                if args.filter is not None:
                    scrapable, _ = is_scrapable_entry(e, passed_domains, failed_domains, unhandled_domains)
                    if not scrapable:
                        skipped_by_filter += 1
                        continue
                if args.frontiersin:
                    url_str = f"{(e.get('resolve_url') or '')} {(e.get('url') or '')}".lower()
                    doi_str = (e.get("doi") or "").lower().strip()
                    if "frontiersin.org" not in url_str and "10.3389/" not in doi_str and "10.3389/" not in url_str:
                        skipped_by_filter += 1
                        continue

                e_copy = dict(e)
                e_copy["_stem"] = stem
                file_to_process.append(e_copy)

        file_to_process = sort_entries_by_tier(file_to_process, PROXY_DOMAINS)
        if args.rg:
            file_to_process.sort(key=rg_domain_priority)

        to_process.extend(file_to_process)

    if (args.name or is_none_mode or args.duplicate_miss) and args.index > 1:
        if args.index <= len(to_process):
            skipped_by_index = args.index - 1
            to_process = to_process[args.index - 1:]
        else:
            skipped_by_index = len(to_process)
            to_process = []

    tier_counts = Counter(
        TIER_LABELS[classify_entry_tier(e, PROXY_DOMAINS)] for e in to_process
    )
    tier_summary = " | ".join(
        f"{label}: {tier_counts.get(label, 0)}"
        for label in TIER_LABELS.values()
    )

    rg_summary = ""
    if args.rg:
        prio_counts = Counter(rg_domain_priority(e) for e in to_process)
        rg_summary = (
            f"linkinghub: {prio_counts.get(0, 0)} | perfdrive: {prio_counts.get(1, 0)}"
            f" | other: {prio_counts.get(2, 0)} | figshare: {prio_counts.get(3, 0)}"
        )

    source_label = "crawler/ (success) + manual/" if args.no_upload else "crawler/ + upload/ + manual/"
    if is_none_mode:
        start_txt = f", --n-start {start_num}" if start_num is not None else ""
        end_txt = f", --n-end {end_num}" if end_num is not None else ""
        file_range_txt = f"{input_files[0].name} -> {input_files[-1].name}" if len(input_files) > 1 else input_files[0].name
        none_src = none_prefix or args.name or input_files[0].name
        print(f"Mode       : None scan (--none '{none_src}'{start_txt}{end_txt})")
        print(f"Files      : {len(input_files)} files ({file_range_txt})")
        print(f"Sources    : crawler={source_counts['crawler']} upload={source_counts['upload']} manual={source_counts['manual']}")
        print(f"In resolve : {total_entries_count} entries across {len(input_files)} files")
        print(f"Already in : {total_already_crawled} entries (da ton tai trong crawler/upload/manual)")
        print(f"Uncrawled  : {len(to_process)} entries chua tung xuat hien o bat ky dau (none)")
        if none_by_file:
            print("Breakdown  :")
            for fname, count in list(none_by_file.items())[:25]:
                print(f"  - {fname:<15}: {count} uncrawled")
            if len(none_by_file) > 25:
                print(f"  ... va {len(none_by_file) - 25} file khac co obj chua cao")
    elif args.duplicate_miss:
        start_txt = f", --n-start {start_num}" if start_num is not None else ""
        end_txt = f", --n-end {end_num}" if end_num is not None else ""
        file_range_txt = f"{input_files[0].name} -> {input_files[-1].name}" if len(input_files) > 1 else input_files[0].name
        print(f"Mode       : Duplicate-miss (--duplicate-miss '{args.duplicate_miss}'{start_txt}{end_txt})")
        print(f"Files      : {len(input_files)} files ({file_range_txt})")
        print(f"In resolve : {total_entries_count} entries across {len(input_files)} files")
        print(f"To process : {len(to_process)} entries trung + success + chua upload + pdf da bi xoa")
        if none_by_file:
            print("Breakdown  :")
            for fname, count in list(none_by_file.items())[:25]:
                print(f"  - {fname:<15}: {count} miss")
            if len(none_by_file) > 25:
                print(f"  ... va {len(none_by_file) - 25} file khac")
    elif args.name:
        start_txt = f", --start {start_num}" if start_num is not None else ""
        end_txt = f", --n-end {end_num}" if end_num is not None else ""
        file_range_txt = f"{input_files[0].name} -> {input_files[-1].name}" if len(input_files) > 1 else input_files[0].name
        print(f"Mode       : Multi-file (--name '{args.name}'{start_txt}{end_txt})")
        print(f"Files      : {len(input_files)} files ({file_range_txt})")
        print(f"In input   : {total_entries_count} ({total_skipped_from_source} skipped from {source_label})")
        print(f"Existing   : {len(existing_map)} ({total_existing_ok_count} success)")
        print(f"To process : {len(to_process)} (retry failed + new)")
    else:
        print(f"Input      : {input_files[0]}")
        print(f"Output     : {crawler_path_by_stem[input_files[0].stem]}")
        print(f"PDF output : {pdf_dir_by_stem[input_files[0].stem]}")
        print(f"In input   : {total_entries_count} ({total_skipped_from_source} skipped from {source_label})")
        print(f"Existing   : {len(existing_map)} ({total_existing_ok_count} success)")
        print(f"To process : {len(to_process)} (retry failed + new)")

    print(f"Tier order : {tier_summary}")
    if skipped_by_index:
        print(f"Skipped    : {skipped_by_index} entries by --index {args.index}")
    filter_label = f"ON (prefix='{filter_prefix or 'all'}', {len(passed_domains)} scrapable whitelist)" if args.filter is not None else "OFF"
    print(f"Filter mode: {filter_label}")
    if args.frontiersin:
        print("Frontiers  : ONLY frontiersin.org / 10.3389/ (--frontiersin)")
    if (args.filter is not None or args.frontiersin) and skipped_by_filter:
        print(f"Filter skip: {skipped_by_filter} entries (filtered out)")
    if not is_none_mode and not args.duplicate_miss:
        print(f"Skip source: {source_label}")
        print(f"Ignore mode: {'CRAWL IGNORED (--ignore)' if args.ignore else 'SKIP IGNORED (default)'}")
    print(f"Dry-run    : {args.dry_run}")
    if args.rg:
        use_scholar = False
        fallback_label = 'FORCE RG (--rg)'
    elif args.scholar:
        use_scholar = True
        fallback_label = 'Google Scholar (Tier cuoi cung)'
    elif args.no_rg:
        use_scholar = False
        fallback_label = 'Khong dung fallback (Domain only)'
    else:
        use_scholar = False
        fallback_label = 'ResearchGate (default)'
    print(f"PMC tier   : {'OFF (--no-pmc)' if args.no_pmc else 'ON (truoc RG)'}")
    print(f"Fallback   : {fallback_label}")
    if rg_summary:
        print(f"RG order   : {rg_summary}")
    print("-" * 70)

    if args.dry_run:
        for i, entry in enumerate(to_process, 1):
            stem = entry.get("_stem")
            doi = (entry.get("doi") or "").strip()
            url = (entry.get("resolve_url") or "").strip()
            prev = existing_map.get(entry_key(entry))
            tag = "RETRY" if prev else "NEW"
            if "doi.org" in url.lower() or not url:
                tag += "+RERESOLVE"
            tier_label = TIER_LABELS[classify_entry_tier(entry, PROXY_DOMAINS)]
            stem_prefix = f"[{stem}] " if len(input_files) > 1 else ""
            print(f"  [{i}] {stem_prefix}({tag}|{tier_label}) {doi} | {url[:50]}")
        return 0

    if not to_process:
        msg = "Nothing to process (all entries already exist in crawler/, upload/, or manual/)" if is_none_mode else "Nothing to process (all success)"
        print(msg)
        return 0

    from urllib.parse import urlsplit

    live_minio_enabled = bool(args.upload_minio_live)
    delete_after_minio = bool(args.delete_local_after_minio)
    _live_s3_tls = threading.local()
    _live_minio_ep = (os.environ.get("MINIO_ENDPOINT") or "").strip().rstrip("/")
    _live_minio_ak = (os.environ.get("MINIO_ACCESS_KEY") or "").strip()
    _live_minio_sk = (os.environ.get("MINIO_SECRET_KEY") or "").strip()
    _live_minio_bucket = (os.environ.get("MINIO_BUCKET") or "").strip()

    if live_minio_enabled and not (_live_minio_ep and _live_minio_ak and _live_minio_sk and _live_minio_bucket):
        print("[WARN] --upload-minio-live bat nhung thieu MINIO_ENDPOINT/ACCESS_KEY/SECRET_KEY/BUCKET -> tat live upload.")
        live_minio_enabled = False

    def _get_live_s3():
        cli = getattr(_live_s3_tls, "s3", None)
        if cli is not None:
            return cli
        import boto3
        from botocore.config import Config
        cli = boto3.client(
            "s3",
            endpoint_url=_live_minio_ep,
            aws_access_key_id=_live_minio_ak,
            aws_secret_access_key=_live_minio_sk,
            config=Config(
                connect_timeout=15,
                read_timeout=60,
                retries={"max_attempts": 3},
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
            ),
        )
        try:
            handlers = list(cli.meta.events._emitter._handlers.prefix_search("needs-retry.s3"))
            for h in handlers:
                if "S3RegionRedirector" in type(getattr(h, "__self__", None)).__name__:
                    cli.meta.events.unregister("needs-retry.s3", handler=h)
        except Exception:
            pass
        _live_s3_tls.s3 = cli
        return cli

    def _live_minio_upload(ent: dict, rel_pdf: str) -> None:
        if not live_minio_enabled or not rel_pdf:
            return
        if str(ent.get("minio_status") or "").lower() == "success" and str(ent.get("minio_url") or "").strip():
            return
        pdf_file = Path(rel_pdf) if Path(rel_pdf).is_absolute() else (OUT_BASE / rel_pdf)
        if not pdf_file.is_file() or pdf_file.stat().st_size <= 0:
            return
        base = pdf_file.stem
        rid_m = str(ent.get("id") or "").strip()
        doi_m = str(ent.get("doi") or "").strip()
        if rid_m and base == rid_m and doi_m:
            s_doi = re.sub(r'[<>:"/\\|?*#%\s]', "_", doi_m).strip(" ._") or "unknown"
            key = f"{s_doi}__{rid_m[:8]}.pdf"
        else:
            s_base = re.sub(r'[<>:"/\\|?*#%\s]', "_", base).strip(" ._") or "unknown"
            key = f"{s_base}.pdf"
        murl = f"{_live_minio_ep}/{_live_minio_bucket}/{key}"
        try:
            s3 = _get_live_s3()
            exists = False
            try:
                s3.head_object(Bucket=_live_minio_bucket, Key=key)
                exists = True
            except Exception:
                exists = False
            if not exists:
                with open(pdf_file, "rb") as fh:
                    s3.put_object(Bucket=_live_minio_bucket, Key=key, Body=fh, ContentType="application/pdf")
            ent["minio_status"] = "success"
            ent["minio_url"] = murl
            ent["minio_error"] = ""
            ent["db_status"] = "pending"
            ent["db_error"] = ""
            ent["status_call_api"] = "minio_only"
            print(f"  [MINIO LIVE OK] {murl}", flush=True)
            if delete_after_minio:
                try:
                    pdf_file.unlink(missing_ok=True)
                    ent["pdf_path"] = ""
                except OSError:
                    pass
        except Exception as exc:
            ent["minio_status"] = "failed"
            ent["minio_error"] = f"{type(exc).__name__}: {str(exc)[:180]}"
            print(f"  [MINIO LIVE FAIL] {pdf_file.name}: {ent['minio_error']}", flush=True)

    start = time.perf_counter()
    max_seconds = max(0.0, float(args.max_minutes or 0.0) * 60.0)
    ok = 0
    fail = 0
    resolver = None

    progress_minio_key = (args.progress_minio_key or "").strip()
    live_json_minio_key = (args.live_json_minio_key or "").strip()
    progress_minio_enabled = bool(
        (progress_minio_key or live_json_minio_key)
        and _live_minio_ep and _live_minio_ak and _live_minio_sk and _live_minio_bucket
    )
    _progress_last_push = 0.0

    def _push_live_progress(force: bool = False) -> None:
        nonlocal _progress_last_push
        if not progress_minio_enabled:
            return
        now_m = time.monotonic()
        if not force and (now_m - _progress_last_push) < 15.0:
            return
        _progress_last_push = now_m
        try:
            stem_p = input_files[0].stem
            rows_p = results_by_stem.get(stem_p, [])
            s3 = _get_live_s3()
            if progress_minio_key:
                p_ok = sum(1 for r in rows_p if str(r.get("status") or "").lower() == "success")
                p_fail = sum(1 for r in rows_p if str(r.get("status") or "").lower() == "failed")
                p_mok = sum(
                    1 for r in rows_p
                    if str(r.get("minio_status") or "").lower() == "success" and str(r.get("minio_url") or "").strip()
                )
                payload = {
                    "batch": stem_p,
                    "run_id": os.environ.get("GITHUB_RUN_ID", ""),
                    "total": len(to_process),
                    "ok": p_ok,
                    "fail": p_fail,
                    "crawled": p_ok + p_fail,
                    "minio_ok": p_mok,
                    "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                }
                s3.put_object(
                    Bucket=_live_minio_bucket,
                    Key=progress_minio_key,
                    Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                    ContentType="application/json",
                )
            if live_json_minio_key and rows_p:
                s3.put_object(
                    Bucket=_live_minio_bucket,
                    Key=live_json_minio_key,
                    Body=json.dumps(rows_p, ensure_ascii=False).encode("utf-8"),
                    ContentType="application/json",
                )
        except Exception:
            pass

    def get_resolver() -> DoiResolver:
        nonlocal resolver
        if resolver is None:
            resolver = DoiResolver()
        return resolver

    # -----------------------------------------------------------------------
    # Stage A: Multi-threaded pure-HTTP fast-pass (TIER_CURL + PMC API lookup)
    # Khong mo trinh duyet trong thread -> 100% an toan voi Playwright Sync API.
    # -----------------------------------------------------------------------
    remaining_queue = to_process
    curl_workers = max(1, int(args.curl_workers or 1))
    if curl_workers > 1 and not args.rg and len(to_process) > 1:
        _PMC_FIRST_DOMAINS = {
            "pubs.acs.org",
            "sciencedirect.com", "www.sciencedirect.com",
            "onlinelibrary.wiley.com", "advanced.onlinelibrary.wiley.com",
            "academic.oup.com",
            "tandfonline.com", "www.tandfonline.com",
            "journals.sagepub.com", "sagepub.com",
        }
        curl_indices: list[int] = []
        pmc_prefetch_indices: list[int] = []
        for idx_q, ent in enumerate(to_process):
            tier_q = classify_entry_tier(ent, PROXY_DOMAINS)
            if tier_q == TIER_CURL:
                curl_indices.append(idx_q)
            elif not args.no_pmc:
                u_q = canonicalize_pmc((ent.get("resolve_url") or "").strip())
                nl_q = urlsplit(u_q).netloc.lower() if u_q else ""
                dk_q, _, _ = route_domain(nl_q) if nl_q else ("", "", False)
                if dk_q in _PMC_FIRST_DOMAINS or "acs.org" in nl_q:
                    pmc_prefetch_indices.append(idx_q)

        if curl_indices or pmc_prefetch_indices:
            print(
                f"[STAGE A] Fast-pass HTTP da luong (workers={curl_workers}): "
                f"curl_direct={len(curl_indices)} | pmc_api_prefetch={len(pmc_prefetch_indices)}"
            )
            t_stage_a = time.perf_counter()
            succeeded_idx: set[int] = set()
            stage_a_lock = threading.Lock()
            dirty_stems: set[str] = set()
            stage_a_saved = 0

            def _fast_curl_one(idx_q: int) -> tuple[int, bool, str, str]:
                ent = to_process[idx_q]
                stem_q = ent.get("_stem") or input_files[0].stem
                pdf_dir_q = pdf_dir_by_stem[stem_q]
                doi_q = (ent.get("doi") or "").strip()
                raw_u = canonicalize_pmc((ent.get("resolve_url") or ent.get("url") or "").strip())
                if not raw_u or is_doi_url(raw_u) or is_hdl(raw_u):
                    return idx_q, False, "", ""
                name_q = doi_q or raw_u or (ent.get("id") or "").strip() or "unknown"
                save_p = pdf_dir_q / f"{safe_filename(name_q)[:150]}.pdf"
                if save_p.exists() and save_p.stat().st_size > 0:
                    return idx_q, True, _rel_pdf_path(save_p), "exists"
                nl_q = urlsplit(raw_u).netloc
                dk_q, _, skip_q = route_domain(nl_q)
                if not dk_q or skip_q or dk_q in _SPECIAL_HANDLER_DOMAINS or dk_q in PROXY_DOMAINS:
                    return idx_q, False, "", ""
                try:
                    builder_fn = DOMAIN_BUILDERS[dk_q][1]
                    cands = builder_fn(ent)
                    if not cands or ent.get("_paywall"):
                        return idx_q, False, "", ""
                    data, _, _ = curl_fetch(ent, cands, proxy_url=None)
                    if data and is_valid_pdf(data):
                        save_p.write_bytes(data)
                        return idx_q, True, _rel_pdf_path(save_p), dk_q
                except Exception:
                    return idx_q, False, "", ""
                return idx_q, False, "", ""

            def _prefetch_pmc_one(idx_q: int) -> tuple[int, str]:
                ent = to_process[idx_q]
                doi_q = (ent.get("doi") or "").strip()
                clean_t = _clean_search_title((ent.get("title") or "").strip())
                if not doi_q and not clean_t:
                    return idx_q, ""
                try:
                    if doi_q:
                        u_pmc = query_unpaywall_pmc(doi_q)
                        if u_pmc:
                            return idx_q, u_pmc
                    e_pmc = query_europepmc_pmc(doi_q, clean_t)
                    if e_pmc:
                        return idx_q, e_pmc
                except Exception:
                    pass
                return idx_q, ""

            with concurrent.futures.ThreadPoolExecutor(max_workers=curl_workers) as pool:
                curl_futs = [pool.submit(_fast_curl_one, idx_q) for idx_q in curl_indices]
                pmc_futs = [pool.submit(_prefetch_pmc_one, idx_q) for idx_q in pmc_prefetch_indices]

                for fut in concurrent.futures.as_completed(curl_futs):
                    idx_q, is_ok, rel_pdf, src_name = fut.result()
                    if not is_ok:
                        continue
                    ent = to_process[idx_q]
                    stem_q = ent.get("_stem") or input_files[0].stem
                    ent["status"] = "success"
                    ent["error_reason"] = ""
                    ent["pdf_path"] = rel_pdf
                    if src_name and src_name != "exists" and not ent.get("source"):
                        ent["source"] = src_name
                    _live_minio_upload(ent, rel_pdf)
                    clean_ent = {k: v for k, v in ent.items() if not k.startswith("_")}
                    with stage_a_lock:
                        succeeded_idx.add(idx_q)
                        ok += 1
                        stage_a_saved += 1
                        upsert(results_by_stem[stem_q], clean_ent)
                        dirty_stems.add(stem_q)
                        if stage_a_saved % 10 == 0:
                            for ds in list(dirty_stems):
                                save_results(crawler_path_by_stem[ds], results_by_stem[ds])
                            dirty_stems.clear()
                    remove_ignored_from_manual(clean_ent)

                pmc_hits = 0
                for fut in concurrent.futures.as_completed(pmc_futs):
                    idx_q, pmc_u = fut.result()
                    ent = to_process[idx_q]
                    if pmc_u:
                        ent["_pmc_url"] = pmc_u
                        pmc_hits += 1
                    else:
                        ent["_pmc_api_missed"] = True

            for ds in list(dirty_stems):
                save_results(crawler_path_by_stem[ds], results_by_stem[ds])
            _push_live_progress(force=True)
            remaining_queue = [ent for idx_q, ent in enumerate(to_process) if idx_q not in succeeded_idx]
            print(
                f"[STAGE A] Xong trong {time.perf_counter() - t_stage_a:.1f}s | "
                f"curl_ok={len(succeeded_idx)}/{len(curl_indices)} | pmc_api_hits={pmc_hits}/{len(pmc_prefetch_indices)} | "
                f"con lai Stage B={len(remaining_queue)}"
            )
            print("-" * 70)

    rg_consecutive_blocks = 0
    rg_disabled_by_breaker = False
    rg_cooldown_until = 0.0
    rg_cooldown_seconds = float(args.rg_cooldown_seconds or 0.0)
    last_stem_for_rg = ""
    stopped_by_time_limit = False

    try:
        for i, entry in enumerate(remaining_queue, 1):
            if max_seconds > 0 and (time.perf_counter() - start) >= max_seconds:
                stopped_by_time_limit = True
                print(
                    f"\n[TIME LIMIT] Da dat gioi han {args.max_minutes:.0f} phut "
                    f"(con {len(remaining_queue) - i + 1} bai chua chay) -> dung an toan & luu tien do."
                )
                break

            stem = entry.get("_stem") or input_files[0].stem
            if last_stem_for_rg and stem != last_stem_for_rg:
                # Sang file batch moi -> reset bo dem RG breaker
                rg_consecutive_blocks = 0
                rg_disabled_by_breaker = False
                rg_cooldown_until = 0.0
            last_stem_for_rg = stem

            if rg_disabled_by_breaker and rg_cooldown_until > 0 and time.monotonic() >= rg_cooldown_until:
                rg_disabled_by_breaker = False
                rg_cooldown_until = 0.0
                rg_consecutive_blocks = 0
                print("  [RG CIRCUIT-BREAKER] Het cooldown -> tu dong bat lai tier ResearchGate!")

            crawler_path = crawler_path_by_stem[stem]
            pdf_dir = pdf_dir_by_stem[stem]
            results = results_by_stem[stem]

            doi = (entry.get("doi") or "").strip()
            show_url = (entry.get("resolve_url") or "").strip() or f"https://doi.org/{doi}"
            title = (entry.get("title") or "").strip()
            stem_prefix = f"[{stem}] " if len(input_files) > 1 else ""
            print(f"\n[{i}/{len(remaining_queue)}] {stem_prefix}{show_url[:120]}")
            print(f"  Title: {title[:80] or '(No DOI)'}")

            effective_enable_rg = (not args.no_rg) and (not rg_disabled_by_breaker)

            # resolve_url con la doi.org (hoac rong nhung co DOI) -> resolve them 1 phat truoc khi cao
            # Neu ca url va doi deu rong nhung co title -> bo qua DoiResolver de fallback sang PMC/RG/Scholar
            # --rg: bo qua resolve (RG tim bang Title, khong can URL dich) -> thang tier RG
            url = (entry.get("resolve_url") or "").strip()
            has_search_fallback = bool(title) and (not args.no_pmc or effective_enable_rg or use_scholar)
            if not args.rg and (get_resolver().needs_resolve(url) or (not url and (doi or not has_search_fallback))):
                res = get_resolver()
                new_url, tag = res.resolve(url, doi)
                print(f"  [RESOLVE] {(url or doi)[:60]} -> {tag}: {new_url[:80] or '-'}")
                if not new_url:
                    entry["status"] = "failed"
                    entry["error_reason"] = (
                        f"Resolve DOI failed (van o doi.org): {url or doi}"
                    )
                    entry["pdf_path"] = ""
                    fail += 1
                    clean_entry = {k: v for k, v in entry.items() if not k.startswith("_")}
                    upsert(results, clean_entry)
                    save_results(crawler_path, results)
                    continue
                entry["resolve_url"] = new_url
                entry["resolve_tag"] = tag

            # Neu bat --filter, kiem tra domain sau khi resolve
            if args.filter is not None:
                scrapable, r_reason = is_scrapable_entry(entry, passed_domains, failed_domains, unhandled_domains)
                if not scrapable:
                    print(f"  [FILTER] Bo qua domain khong ho tro / failed sau resolve ({filter_prefix or 'all'}): {r_reason}")
                    entry["status"] = "failed"
                    entry["error_reason"] = f"Filter: {r_reason}"
                    entry["pdf_path"] = ""
                    fail += 1
                    clean_entry = {k: v for k, v in entry.items() if not k.startswith("_")}
                    upsert(results, clean_entry)
                    save_results(crawler_path, results)
                    continue

            # domain can proxy -> gan proxy_url truoc khi process
            # joavm can Iran IP (free IR list) — webshare blacklist host
            netloc = urlsplit((entry.get("resolve_url") or "")).netloc
            if (
                any(d in netloc for d in PROXY_DOMAINS)
                and "joavm.kazerun.iau.ir" not in netloc
                and not entry.get("proxy_url")
            ):
                entry["proxy_url"] = KOREASCIENCE_PROXY

            try:
                # Chay tuan tu cac tier: Domain / ACS -> PMC (truoc RG) -> ResearchGate (tier ke cuoi) -> Google Scholar (tier cuoi cung neu co --scholar)
                saved, pdf_path, reason = process_entry(
                    entry, pdf_dir, enable_pmc=not args.no_pmc, enable_rg=effective_enable_rg, force_rg=(args.rg and not rg_disabled_by_breaker), enable_scholar=use_scholar
                )
                if saved:
                    entry["status"] = "success"
                    entry["error_reason"] = ""
                    entry["pdf_path"] = pdf_path
                    ok += 1
                    if str(entry.get("source") or "").lower() == "researchgate":
                        rg_consecutive_blocks = 0
                    print(f"  [OK] PDF: {pdf_path}")
                    _live_minio_upload(entry, pdf_path)
                    clean_entry = {k: v for k, v in entry.items() if not k.startswith("_")}
                    remove_ignored_from_manual(clean_entry)
                else:
                    entry["status"] = "failed"
                    entry["error_reason"] = reason or "Unknown error"
                    entry["pdf_path"] = ""
                    fail += 1
                    if use_scholar and is_scholar_disabled_due_to_captcha():
                        entry["scholar_skip_reason"] = SCHOLAR_SKIP_REASON_TEXT
                        if SCHOLAR_SKIP_REASON_TEXT not in entry["error_reason"]:
                            entry["error_reason"] = f"{entry['error_reason']} | {SCHOLAR_SKIP_REASON_TEXT}"
                        print(f"  [SCHOLAR SKIPPED] {SCHOLAR_SKIP_REASON_TEXT}")
                    print(f"  [ERROR] {entry['error_reason']}")
            except Exception as exc:
                entry["status"] = "failed"
                entry["error_reason"] = f"Exception: {str(exc)[:200]}"
                entry["pdf_path"] = ""
                fail += 1
                if use_scholar and is_scholar_disabled_due_to_captcha():
                    entry["scholar_skip_reason"] = SCHOLAR_SKIP_REASON_TEXT
                    if SCHOLAR_SKIP_REASON_TEXT not in entry["error_reason"]:
                        entry["error_reason"] = f"{entry['error_reason']} | {SCHOLAR_SKIP_REASON_TEXT}"
                    print(f"  [SCHOLAR SKIPPED] {SCHOLAR_SKIP_REASON_TEXT}")
                print(f"  [ERROR] {entry['error_reason']}")

            clean_entry = {k: v for k, v in entry.items() if not k.startswith("_")}
            upsert(results, clean_entry)
            save_results(crawler_path, results)
            if i % 5 == 0 or i == len(remaining_queue):
                _push_live_progress(force=(i == len(remaining_queue)))

            # Dinh ky restart shared browser de chong phinh RAM
            maybe_recycle_shared_browsers(args.browser_recycle)

            # RG circuit-breaker & rate-limit cooldown
            err_reason_now = entry.get("error_reason") or ""
            if "RG: blocked" in err_reason_now:
                rg_consecutive_blocks += 1
                if args.rg_max_blocks > 0 and rg_consecutive_blocks >= args.rg_max_blocks:
                    rg_disabled_by_breaker = True
                    if rg_cooldown_seconds > 0:
                        rg_cooldown_until = time.monotonic() + rg_cooldown_seconds
                        print(
                            f"  [RG CIRCUIT-BREAKER] ResearchGate bi block lien tiep {rg_consecutive_blocks} lan "
                            f"-> tam nghi tier RG {rg_cooldown_seconds:.0f}s roi tu dong mo lai!"
                        )
                    else:
                        print(
                            f"  [RG CIRCUIT-BREAKER] ResearchGate bi block lien tiep {rg_consecutive_blocks} lan "
                            "-> tu dong tat tier RG cho phan con lai cua batch!"
                        )
                else:
                    print(f"  [RG] Cooldown 10s ({rg_consecutive_blocks}/{args.rg_max_blocks or 'inf'})...")
                    time.sleep(10)
            elif str(entry.get("source") or "").lower() == "researchgate" or err_reason_now.startswith("RG:"):
                # RG da chay binh thuong (tai duoc PDF hoac khong co nut download/khong khop title, KHONG bi block)
                rg_consecutive_blocks = 0
            if args.rg and not rg_disabled_by_breaker and i < len(remaining_queue):
                time.sleep(2)

    finally:
        _push_live_progress(force=True)
        if resolver is not None:
            try:
                resolver.close()
            except Exception:
                pass
        close_shared_browsers()

    elapsed = time.perf_counter() - start
    print(f"\n{'='*70}")
    print(f"THIS RUN: {ok} direct ok / {len(to_process)} queued (fail={fail})")
    if stopped_by_time_limit:
        print("NOTE: Dung som theo --max-minutes; chay lai se tu dong resume phan con lai.")
    if resolver is not None and resolver.stats:
        st = " | ".join(f"{k}: {v}" for k, v in sorted(resolver.stats.items()))
        print(f"Re-resolve: {st}")
    if len(input_files) > 1:
        total_ok_all = 0
        total_fail_all = 0
        total_entries_all = 0
        for cp in crawler_path_by_stem.values():
            res_f = load_results(cp)
            total_ok_all += sum(1 for e in res_f if e.get("status") == "success")
            total_fail_all += sum(1 for e in res_f if e.get("status") == "failed")
            total_entries_all += len(res_f)
        print(f"TOTAL ({len(input_files)} files): {total_ok_all} success, {total_fail_all} failed / {total_entries_all} entries")
        print(f"Time: {elapsed:.1f}s")
        return 0 if (total_fail_all == 0 or stopped_by_time_limit) else 1
    else:
        results = load_results(crawler_path_by_stem[input_files[0].stem])
        total_ok = sum(1 for e in results if e.get("status") == "success")
        total_fail = sum(1 for e in results if e.get("status") == "failed")
        print(f"TOTAL FILE: {total_ok} success, {total_fail} failed / {len(results)} entries")
        print(f"Output: {crawler_path_by_stem[input_files[0].stem]}")
        print(f"Time: {elapsed:.1f}s")
        return 0 if (total_fail == 0 or stopped_by_time_limit) else 1


if __name__ == "__main__":
    import sys
    sys.exit(main())
