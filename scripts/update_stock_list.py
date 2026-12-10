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
from typing import Any, Callable, Dict, List, Optional, Tuple

REPO = "Carlnait/daily_stock_analysis"
WORKFLOW_FILE = "00-daily-analysis.yml"
SINA_HQ_NODE_URL = (
    "https://vip.stock.finance.sina.com.cn/quotes_service/api/"
    "json_v2.php/Market_Center.getHQNodeData"
)
TENCENT_QUOTE_URL = "https://qt.gtimg.cn/q"
SH_PREFIXES = ("60", "68")
SZ_PREFIXES = ("00", "30")
SH_SZ_PREFIXES = SH_PREFIXES + SZ_PREFIXES
PYTDX_DEFAULT_HOSTS: List[Tuple[str, int]] = [
    ("119.147.212.81", 7709),
    ("112.74.214.43", 7727),
    ("221.231.141.60", 7709),
    ("101.227.73.20", 7709),
    ("101.227.77.254", 7709),
    ("14.215.128.18", 7709),
    ("59.173.18.140", 7709),
    ("180.153.39.51", 7709),
]

DEFAULT_MAX_PRICE = 30.0
DEFAULT_MIN_AMOUNT = 30_000_000.0  # 3000 万元（人民币元）
DEFAULT_TOP_N = 10
SINA_MAX_PAGES = 6
BATCH_QUOTE_SIZE = 80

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


def _is_excluded_name(name: str) -> bool:
    """Exclude ST/*ST, delisting ('退'), and newly listed ('N'/'C' prefix) stocks."""
    if not name:
        return True
    upper = name.upper()
    return "ST" in upper or "退" in name or upper.startswith(("N", "C"))


def _build_candidate(
    raw_code: Any,
    name: Any,
    raw_price: Any,
    raw_change: Any,
    max_price: float,
    min_amount: float = DEFAULT_MIN_AMOUNT,
    industry: Any = "未知",
    raw_amount: Any = None,
) -> Optional[Dict[str, Any]]:
    """Validate and normalize a candidate stock entry, or return None to skip."""
    code = _normalize_code(raw_code)
    if not code.startswith(SH_SZ_PREFIXES) or len(code) != 6:
        return None

    name_str = str(name or "").strip()
    if _is_excluded_name(name_str):
        return None

    price = _to_float(raw_price)
    change = _to_float(raw_change)
    if price is None or price <= 0 or price > max_price or change is None:
        return None

    if raw_amount is not None:
        amount = _to_float(raw_amount)
        if amount is None or amount <= 0 or amount < min_amount:
            return None

    ind_str = str(industry or "").strip() or "未知"
    if ind_str in ("-", "nan", "None"):
        ind_str = "未知"

    return {
        "code": code,
        "name": name_str,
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


def _fetch_baostock_industry_map() -> Dict[str, str]:
    """Fetch {6-digit code: industry} mapping via free Baostock API."""
    import baostock as bs

    logged_in = False
    try:
        login_res = bs.login()
        if getattr(login_res, "error_code", "") != "0":
            raise RuntimeError(f"Baostock login failed: {getattr(login_res, 'error_msg', '')}")
        logged_in = True

        rs = bs.query_stock_industry()
        if getattr(rs, "error_code", "") != "0":
            raise RuntimeError(f"Baostock industry query failed: {getattr(rs, 'error_msg', '')}")

        industry_map: Dict[str, str] = {}
        while rs.next():
            row = rs.get_row_data()
            if len(row) >= 4:
                code = _normalize_code(row[1])
                industry = str(row[3] or "").strip()
                if code.startswith(SH_SZ_PREFIXES) and len(code) == 6:
                    industry_map[code] = industry or "未知"
        return industry_map
    finally:
        if logged_in:
            try:
                bs.logout()
            except Exception:
                pass


def enrich_industries_via_baostock(candidates: List[Dict[str, Any]]) -> None:
    """Populate missing industry labels in-place using free Baostock industry data."""
    if not any(item["industry"] == "未知" for item in candidates):
        return

    try:
        industry_map = _fetch_baostock_industry_map()
    except ImportError:
        logger.debug("baostock not installed; skipping industry enrichment")
        return
    except Exception as exc:
        logger.warning("Baostock industry enrichment failed: %s", exc)
        return

    filled = 0
    for item in candidates:
        ind = industry_map.get(item["code"], "")
        if item["industry"] == "未知" and ind and ind != "未知":
            item["industry"] = ind
            filled += 1
    logger.info("Enriched %d/%d candidate industries via Baostock", filled, len(candidates))


def fetch_candidates_via_sina_api(
    max_price: float,
    min_amount: float = DEFAULT_MIN_AMOUNT,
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
                min_amount=min_amount,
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


def fetch_candidates_via_akshare_sina(
    max_price: float,
    min_amount: float = DEFAULT_MIN_AMOUNT,
) -> List[Dict[str, Any]]:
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
            min_amount=min_amount,
            raw_amount=row.get("成交额"),
        )
        if item is not None:
            candidates.append(item)

    if not candidates:
        raise RuntimeError("ak.stock_zh_a_spot() produced no matching candidates")

    candidates.sort(key=lambda item: item["change"], reverse=True)
    return candidates


def fetch_candidates_via_tencent(
    max_price: float,
    min_amount: float = DEFAULT_MIN_AMOUNT,
) -> List[Dict[str, Any]]:
    """Fetch SH/SZ candidates via Tencent batch quotes (qt.gtimg.cn) + Baostock list."""
    import requests

    industry_map = _fetch_baostock_industry_map()
    if not industry_map:
        raise RuntimeError("Baostock returned empty SH/SZ stock list")

    symbols = [
        f"{'sh' if code.startswith(SH_PREFIXES) else 'sz'}{code}"
        for code in sorted(industry_map)
    ]
    candidates: List[Dict[str, Any]] = []
    headers = {"Referer": "https://finance.qq.com", "User-Agent": "Mozilla/5.0"}

    with requests.Session() as session:
        for idx in range(0, len(symbols), BATCH_QUOTE_SIZE):
            batch = symbols[idx : idx + BATCH_QUOTE_SIZE]
            resp = session.get(
                f"{TENCENT_QUOTE_URL}={','.join(batch)}",
                headers=headers,
                timeout=10,
            )
            resp.raise_for_status()
            resp.encoding = "gbk"

            for line in resp.text.splitlines():
                start = line.find('"')
                end = line.rfind('"')
                if start == -1 or end <= start:
                    continue
                fields = line[start + 1 : end].split("~")
                if len(fields) < 38:
                    continue
                code = _normalize_code(fields[2])
                amount_wan = _to_float(fields[37])
                amount_yuan = amount_wan * 10_000.0 if amount_wan is not None else None
                item = _build_candidate(
                    raw_code=code,
                    name=fields[1],
                    raw_price=fields[3],
                    raw_change=fields[32],
                    max_price=max_price,
                    min_amount=min_amount,
                    industry=industry_map.get(code, "未知"),
                    raw_amount=amount_yuan,
                )
                if item is not None:
                    candidates.append(item)

    if not candidates:
        raise RuntimeError("Tencent qt.gtimg.cn returned no matching candidates")

    candidates.sort(key=lambda item: item["change"], reverse=True)
    return candidates


def fetch_candidates_via_pytdx(
    max_price: float,
    min_amount: float = DEFAULT_MIN_AMOUNT,
) -> List[Dict[str, Any]]:
    """Fetch SH/SZ candidates directly via free Tongdaxin (pytdx) TCP quote servers."""
    from pytdx.hq import TdxHq_API

    api = TdxHq_API()
    connected = False
    for host, port in PYTDX_DEFAULT_HOSTS:
        try:
            if api.connect(host, port, time_out=5):
                connected = True
                logger.info("Connected to PyTDX server %s:%d", host, port)
                break
        except Exception:
            continue

    if not connected:
        raise RuntimeError("Failed to connect to any PyTDX server")

    try:
        stock_targets: List[Tuple[int, str]] = []
        name_map: Dict[Tuple[int, str], str] = {}
        for market, prefixes in ((0, SZ_PREFIXES), (1, SH_PREFIXES)):
            start = 0
            while True:
                rows = api.get_security_list(market, start) or []
                for row in rows:
                    code = str(row.get("code") or "").strip()
                    name = str(row.get("name") or "").strip()
                    if len(code) == 6 and code.startswith(prefixes):
                        key = (market, code)
                        if key not in name_map:
                            name_map[key] = name
                            stock_targets.append(key)
                if len(rows) < 1000:
                    break
                start += 1000

        candidates: List[Dict[str, Any]] = []
        for idx in range(0, len(stock_targets), BATCH_QUOTE_SIZE):
            batch = stock_targets[idx : idx + BATCH_QUOTE_SIZE]
            quotes = api.get_security_quotes(batch) or []
            for quote in quotes:
                market = quote.get("market")
                code = str(quote.get("code") or "").strip()
                price = _to_float(quote.get("price"))
                last_close = _to_float(quote.get("last_close"))
                change = None
                if price is not None and last_close is not None and last_close > 0:
                    change = (price - last_close) / last_close * 100.0

                item = _build_candidate(
                    raw_code=code,
                    name=name_map.get((market, code), code),
                    raw_price=price,
                    raw_change=change,
                    max_price=max_price,
                    min_amount=min_amount,
                    raw_amount=quote.get("amount"),
                )
                if item is not None:
                    candidates.append(item)

        if not candidates:
            raise RuntimeError("PyTDX returned no matching candidates")

        candidates.sort(key=lambda item: item["change"], reverse=True)
        return candidates
    finally:
        try:
            api.disconnect()
        except Exception:
            pass


def fetch_candidates(
    max_price: float,
    min_amount: float = DEFAULT_MIN_AMOUNT,
    source: str = "auto",
) -> List[Dict[str, Any]]:
    """Fetch candidates across free non-Eastmoney sources with industry enrichment."""
    all_sources: Dict[str, tuple[str, Callable[[float, float], List[Dict[str, Any]]], bool]] = {
        "sina": ("Sina JSON API", fetch_candidates_via_sina_api, True),
        "akshare": ("AkShare Sina", fetch_candidates_via_akshare_sina, True),
        "tencent": ("Tencent qt.gtimg.cn", fetch_candidates_via_tencent, False),
        "pytdx": ("PyTDX", fetch_candidates_via_pytdx, True),
    }

    order = ["sina", "akshare", "tencent", "pytdx"] if source == "auto" else [source]
    errors: List[str] = []
    for key in order:
        source_name, fetcher, needs_industry = all_sources[key]
        try:
            candidates = fetcher(max_price, min_amount)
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
    parser.add_argument(
        "--min-amount",
        type=float,
        default=DEFAULT_MIN_AMOUNT,
        help="Minimum turnover amount in RMB yuan (default: 30000000).",
    )
    parser.add_argument("--top-n", type=int, default=DEFAULT_TOP_N)
    parser.add_argument("--repo", default=REPO)
    parser.add_argument("--force", action="store_true", help="Run even on weekends.")
    parser.add_argument("--dry-run", action="store_true", help="Print selection without updating GitHub.")
    parser.add_argument("--no-trigger", action="store_true", help="Update secret without triggering workflow.")
    parser.add_argument(
        "--codes-file",
        help="Optional path to write selected comma-separated stock codes.",
    )
    parser.add_argument(
        "--source",
        choices=("auto", "sina", "akshare", "tencent", "pytdx"),
        default="auto",
        help="Data source to use (default: auto fallback chain).",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    """Entry point."""
    args = parse_args(argv)

    if not args.force and not is_weekday():
        logger.info("Weekend detected; skipping stock list update")
        return 0

    candidates = fetch_candidates(
        max_price=args.max_price,
        min_amount=args.min_amount,
        source=args.source,
    )
    selected = select_top_by_industry(candidates, top_n=args.top_n)
    if len(selected) < min(3, args.top_n):
        logger.error("Too few stocks selected (%d); aborting update", len(selected))
        return 1

    print(
        f"Selected {len(selected)} stocks (SH+SZ, price <= {args.max_price:.2f}, "
        f"amount >= {args.min_amount / 1e4:.0f}万, non-ST/new, deduplicated by industry):"
    )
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