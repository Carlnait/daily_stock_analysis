#!/usr/bin/env python3
"""Fetch top Shanghai & Shenzhen gainers under a price cap, deduplicate by industry,
update the GitHub Actions STOCK_LIST secret, and trigger the daily analysis workflow.
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import shutil
import subprocess
import sys
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

REPO = "Carlnait/daily_stock_analysis"
WORKFLOW_FILE = "00-daily-analysis.yml"
EASTMONEY_CLIST_URL = "https://push2.eastmoney.com/api/qt/clist/get"
SINA_HQ_NODE_URL = (
    "https://vip.stock.finance.sina.com.cn/quotes_service/api/"
    "json_v2.php/Market_Center.getHQNodeData"
)
SH_SZ_FS = "m:1+t:2,m:1+t:23,m:0+t:6,m:0+t:80"
SH_SZ_PREFIXES = ("60", "68", "00", "30")

DEFAULT_MAX_PRICE = 30.0
DEFAULT_TOP_N = 10
DEFAULT_FETCH_LIMIT = 500
SINA_MAX_PAGES = 6

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("update_stock_list")


def resolve_bin(name: str, fallback: str) -> str:
    """Resolve an executable path from PATH with a standard fallback."""
    return shutil.which(name) or fallback


def is_weekday() -> bool:
    """Return True on Monday through Friday."""
    return datetime.now().weekday() <= 4


def _to_float(val: Any) -> Optional[float]:
    """Convert API numeric field to float, returning None for missing placeholders."""
    if val is None or val == "-" or val == "":
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    if num != num:  # NaN check
        return None
    return num


def _normalize_code(raw_code: Any) -> str:
    """Strip exchange prefixes/suffixes and return the 6-digit A-share code."""
    text = str(raw_code or "").strip().lower()
    text = re.sub(r"^(sh|sz|bj)\.?|\.(sh|sz|bj)$", "", text)
    return text


def _build_candidate(
    raw_code: Any,
    name: Any,
    raw_price: Any,
    raw_change: Any,
    max_price: float,
    industry: Any = "未知",
    raw_amount: Any = None,
) -> Optional[Dict[str, Any]]:
    """Validate and normalize a candidate stock entry, or return None to skip."""
    code = _normalize_code(raw_code)
    if not code.startswith(SH_SZ_PREFIXES) or len(code) != 6:
        return None

    price = _to_float(raw_price)
    change = _to_float(raw_change)
    if price is None or price <= 0 or price > max_price or change is None:
        return None

    if raw_amount is not None:
        amount = _to_float(raw_amount)
        if amount is None or amount <= 0:
            return None

    ind_str = str(industry or "").strip() or "未知"
    if ind_str in ("-", "nan", "None"):
        ind_str = "未知"

    return {
        "code": code,
        "name": str(name or "").strip(),
        "price": price,
        "change": change,
        "industry": ind_str,
    }


def _curl_get_text(url: str, referer: str, timeout: int = 20) -> str:
    """Fetch URL body via curl with --noproxy '*'."""
    curl_bin = resolve_bin("curl", "/usr/bin/curl")
    proc = subprocess.run(
        [
            curl_bin,
            "-sS",
            "--noproxy",
            "*",
            "-m",
            str(timeout),
            "-H",
            "User-Agent: Mozilla/5.0",
            "-H",
            f"Referer: {referer}",
            url,
        ],
        capture_output=True,
    )
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(err or f"curl exit {proc.returncode}")

    for encoding in ("utf-8", "gb18030"):
        try:
            return proc.stdout.decode(encoding)
        except UnicodeDecodeError:
            continue
    return proc.stdout.decode("utf-8", errors="replace")


def fetch_candidates_via_curl(
    max_price: float,
    fetch_limit: int = DEFAULT_FETCH_LIMIT,
) -> List[Dict[str, Any]]:
    """Fetch top-gaining Shanghai & Shenzhen A-shares under max_price using Eastmoney."""
    query = (
        f"pn=1&pz={fetch_limit}&po=1&np=1"
        "&ut=bd1d9ddb04089700cf9c27f6f7426281"
        "&fltt=2&invt=2&fid=f3"
        f"&fs={SH_SZ_FS}"
        "&fields=f12,f14,f3,f2,f100"
    )
    url = f"{EASTMONEY_CLIST_URL}?{query}"

    last_err = ""
    for attempt in range(1, 4):
        try:
            raw_text = _curl_get_text(url, referer="https://quote.eastmoney.com/")
            payload = json.loads(raw_text)
        except Exception as exc:
            last_err = str(exc)
            logger.warning("Eastmoney attempt %d failed: %s", attempt, last_err)
            continue

        diff = (payload.get("data") or {}).get("diff") or []
        if not diff:
            last_err = "empty diff list"
            logger.warning("Eastmoney attempt %d returned empty data", attempt)
            continue

        candidates: List[Dict[str, Any]] = []
        for row in diff:
            item = _build_candidate(
                raw_code=row.get("f12"),
                name=row.get("f14"),
                raw_price=row.get("f2"),
                raw_change=row.get("f3"),
                max_price=max_price,
                industry=row.get("f100"),
            )
            if item is not None:
                candidates.append(item)

        candidates.sort(key=lambda item: item["change"], reverse=True)
        return candidates

    raise RuntimeError(f"Failed to fetch Eastmoney gainers after 3 attempts: {last_err}")


def fetch_candidates_via_sina_api(
    max_price: float,
    max_pages: int = SINA_MAX_PAGES,
) -> List[Dict[str, Any]]:
    """Fetch top-gaining Shanghai & Shenzhen A-shares via Sina Finance public JSON API."""
    candidates: List[Dict[str, Any]] = []
    seen_codes: set[str] = set()

    for page in range(1, max_pages + 1):
        url = (
            f"{SINA_HQ_NODE_URL}?page={page}&num=100"
            "&sort=changepercent&asc=0&node=hs_a&symbol=&_s_r_a=page"
        )
        raw_text = _curl_get_text(url, referer="https://finance.sina.com.cn/")
        rows = json.loads(raw_text)
        if not isinstance(rows, list) or not rows:
            break

        for row in rows:
            item = _build_candidate(
                raw_code=row.get("code") or row.get("symbol"),
                name=row.get("name"),
                raw_price=row.get("trade"),
                raw_change=row.get("changepercent"),
                max_price=max_price,
                raw_amount=row.get("amount"),
            )
            if item is not None and item["code"] not in seen_codes:
                seen_codes.add(item["code"])
                candidates.append(item)

        last_change = _to_float(rows[-1].get("changepercent"))
        if len(rows) < 100 or (last_change is not None and last_change <= 0 and len(candidates) >= 50):
            break

    if not candidates:
        raise RuntimeError("Sina Finance JSON API returned no matching candidates")

    candidates.sort(key=lambda item: item["change"], reverse=True)
    return candidates


def fetch_candidates_via_akshare_sina(max_price: float) -> List[Dict[str, Any]]:
    """Fetch top-gaining Shanghai & Shenzhen A-shares via akshare's Sina quote endpoint."""
    import akshare as ak  # Lazy import so standalone environments without akshare still work

    df = ak.stock_zh_a_spot()
    if df is None or df.empty:
        raise RuntimeError("ak.stock_zh_a_spot() returned empty data")

    candidates: List[Dict[str, Any]] = []
    for _, row in df.iterrows():
        price = _to_float(row.get("最新价"))
        change = _to_float(row.get("涨跌幅"))
        if change is None and price is not None:
            pre_close = _to_float(row.get("昨收"))
            if pre_close is not None and pre_close > 0:
                change = (price - pre_close) / pre_close * 100.0

        item = _build_candidate(
            raw_code=row.get("代码"),
            name=row.get("名称"),
            raw_price=price,
            raw_change=change,
            max_price=max_price,
            raw_amount=row.get("成交额"),
        )
        if item is not None:
            candidates.append(item)

    if not candidates:
        raise RuntimeError("ak.stock_zh_a_spot() produced no matching candidates")

    candidates.sort(key=lambda item: item["change"], reverse=True)
    return candidates


def enrich_industries_via_baostock(candidates: List[Dict[str, Any]]) -> None:
    """Populate missing industry labels in-place using free Baostock industry data."""
    if not any(item["industry"] == "未知" for item in candidates):
        return

    try:
        import baostock as bs
    except ImportError:
        logger.debug("baostock not installed; skipping industry enrichment")
        return

    logged_in = False
    try:
        login_res = bs.login()
        if getattr(login_res, "error_code", "") != "0":
            logger.warning("Baostock login failed: %s", getattr(login_res, "error_msg", ""))
            return
        logged_in = True

        rs = bs.query_stock_industry()
        if getattr(rs, "error_code", "") != "0":
            logger.warning("Baostock industry query failed: %s", getattr(rs, "error_msg", ""))
            return

        industry_map: Dict[str, str] = {}
        while rs.next():
            row = rs.get_row_data()
            if len(row) >= 4:
                code = _normalize_code(row[1])
                industry = str(row[3] or "").strip()
                if code and industry:
                    industry_map[code] = industry

        filled = 0
        for item in candidates:
            if item["industry"] == "未知" and item["code"] in industry_map:
                item["industry"] = industry_map[item["code"]]
                filled += 1
        logger.info("Enriched %d/%d candidate industries via Baostock", filled, len(candidates))
    except Exception as exc:
        logger.warning("Baostock industry enrichment failed: %s", exc)
    finally:
        if logged_in:
            try:
                bs.logout()
            except Exception:
                pass


def fetch_candidates(max_price: float) -> List[Dict[str, Any]]:
    """Fetch candidates using Eastmoney first, then free Sina fallbacks."""
    sources: List[tuple[str, Callable[[float], List[Dict[str, Any]]], bool]] = [
        ("Eastmoney", fetch_candidates_via_curl, False),
        ("Sina JSON API", fetch_candidates_via_sina_api, True),
        ("AkShare Sina", fetch_candidates_via_akshare_sina, True),
    ]

    errors: List[str] = []
    for source_name, fetcher, needs_industry in sources:
        try:
            candidates = fetcher(max_price)
            if not candidates:
                raise RuntimeError("no matching candidates")
            if needs_industry:
                enrich_industries_via_baostock(candidates[:100])
            logger.info("Fetched %d candidates via %s", len(candidates), source_name)
            return candidates
        except Exception as exc:
            logger.warning("%s source failed: %s", source_name, exc)
            errors.append(f"{source_name}: {exc}")

    raise RuntimeError("All candidate data sources failed: " + "; ".join(errors))


def select_top_by_industry(
    candidates: List[Dict[str, Any]],
    top_n: int,
) -> List[Dict[str, Any]]:
    """Keep at most one highest-gaining stock per industry, returning top_n items."""
    industry_best: Dict[str, Dict[str, Any]] = {}
    unknown_idx = 0
    for stock in candidates:
        ind = stock["industry"]
        if ind == "未知":
            unknown_idx += 1
            key = f"未知_{unknown_idx}"
        else:
            key = ind

        if key not in industry_best or stock["change"] > industry_best[key]["change"]:
            industry_best[key] = stock

    selected = sorted(
        industry_best.values(),
        key=lambda item: item["change"],
        reverse=True,
    )
    return selected[:top_n]


def update_gh_secret(codes: List[str], repo: str = REPO) -> None:
    """Update GitHub Actions STOCK_LIST secret via gh CLI."""
    gh_bin = resolve_bin("gh", "/opt/homebrew/bin/gh")
    code_str = ",".join(codes)
    proc = subprocess.run(
        [gh_bin, "secret", "set", "STOCK_LIST", "--body", code_str, "--repo", repo],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Failed to update STOCK_LIST secret: {proc.stderr.strip()}")
    logger.info("Updated STOCK_LIST secret for %s: %s", repo, code_str)


def trigger_workflow(repo: str = REPO, workflow_file: str = WORKFLOW_FILE) -> None:
    """Dispatch the daily analysis workflow on main."""
    gh_bin = resolve_bin("gh", "/opt/homebrew/bin/gh")
    proc = subprocess.run(
        [
            gh_bin,
            "workflow",
            "run",
            workflow_file,
            "--repo",
            repo,
            "--ref",
            "main",
            "-f",
            "mode=full",
        ],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Failed to trigger workflow {workflow_file}: {proc.stderr.strip()}")
    logger.info("Triggered workflow %s on %s", workflow_file, repo)


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Parse CLI options."""
    parser = argparse.ArgumentParser(
        description="Pick top Shanghai/Shenzhen gainers under max price by industry and update STOCK_LIST."
    )
    parser.add_argument("--max-price", type=float, default=DEFAULT_MAX_PRICE)
    parser.add_argument("--top-n", type=int, default=DEFAULT_TOP_N)
    parser.add_argument("--repo", default=REPO)
    parser.add_argument("--force", action="store_true", help="Run even on weekends.")
    parser.add_argument("--dry-run", action="store_true", help="Print selection without updating GitHub.")
    parser.add_argument("--no-trigger", action="store_true", help="Update secret without triggering workflow.")
    parser.add_argument(
        "--codes-file",
        help="Optional path to write selected comma-separated stock codes.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    """Entry point."""
    args = parse_args(argv)

    if not args.force and not is_weekday():
        logger.info("Weekend detected; skipping stock list update")
        return 0

    candidates = fetch_candidates(max_price=args.max_price)
    selected = select_top_by_industry(candidates, top_n=args.top_n)
    if len(selected) < min(3, args.top_n):
        logger.error("Too few stocks selected (%d); aborting update", len(selected))
        return 1

    print(f"Selected {len(selected)} stocks (SH+SZ, price <= {args.max_price:.2f}, deduplicated by industry):")
    for idx, stock in enumerate(selected, 1):
        print(
            f"  {idx:2d}. {stock['code']} {stock['name']} "
            f"[{stock['industry']}] price={stock['price']:.2f} change={stock['change']:+.2f}%"
        )

    codes = [stock["code"] for stock in selected]
    if args.codes_file:
        with open(args.codes_file, "w", encoding="utf-8") as fp:
            fp.write(",".join(codes))
        logger.info("Wrote selected codes to %s: %s", args.codes_file, ",".join(codes))

    if args.dry_run:
        logger.info("Dry-run mode; skipping GitHub secret update and workflow dispatch")
        return 0
    update_gh_secret(codes, repo=args.repo)
    if not args.no_trigger:
        trigger_workflow(repo=args.repo)
    return 0


if __name__ == "__main__":
    sys.exit(main())