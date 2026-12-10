#!/usr/bin/env python3
"""Fetch top Shanghai & Shenzhen gainers under a price cap, deduplicate by industry,
update the GitHub Actions STOCK_LIST secret, and trigger the daily analysis workflow.
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import subprocess
import sys
from datetime import datetime
from typing import Any, Dict, List, Optional

REPO = "Carlnait/daily_stock_analysis"
WORKFLOW_FILE = "00-daily-analysis.yml"
EASTMONEY_CLIST_URL = "https://push2.eastmoney.com/api/qt/clist/get"
SH_SZ_FS = "m:1+t:2,m:1+t:23,m:0+t:6,m:0+t:80"
SH_SZ_PREFIXES = ("60", "68", "00", "30")

DEFAULT_MAX_PRICE = 30.0
DEFAULT_TOP_N = 10
DEFAULT_FETCH_LIMIT = 500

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
        return float(val)
    except (TypeError, ValueError):
        return None


def fetch_candidates_via_curl(
    max_price: float,
    fetch_limit: int = DEFAULT_FETCH_LIMIT,
) -> List[Dict[str, Any]]:
    """Fetch top-gaining Shanghai & Shenzhen A-shares under max_price using curl.

    Uses curl with --noproxy '*' so macOS proxy env vars and older system LibreSSL
    do not break Eastmoney TLS connections.
    """
    curl_bin = resolve_bin("curl", "/usr/bin/curl")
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
        proc = subprocess.run(
            [
                curl_bin,
                "-sS",
                "--noproxy",
                "*",
                "-m",
                "20",
                "-H",
                "User-Agent: Mozilla/5.0",
                "-H",
                "Referer: https://quote.eastmoney.com/",
                url,
            ],
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            last_err = proc.stderr.strip() or f"curl exit {proc.returncode}"
            logger.warning("Eastmoney request attempt %d failed: %s", attempt, last_err)
            continue

        try:
            payload = json.loads(proc.stdout)
        except json.JSONDecodeError as exc:
            last_err = f"invalid JSON: {exc}"
            logger.warning("Eastmoney parse attempt %d failed: %s", attempt, last_err)
            continue

        diff = (payload.get("data") or {}).get("diff") or []
        if not diff:
            last_err = "empty diff list"
            logger.warning("Eastmoney attempt %d returned empty data", attempt)
            continue

        candidates: List[Dict[str, Any]] = []
        for row in diff:
            code = str(row.get("f12", "")).strip()
            name = str(row.get("f14", "")).strip()
            price = _to_float(row.get("f2"))
            change = _to_float(row.get("f3"))
            industry = str(row.get("f100", "") or "").strip() or "未知"
            if industry == "-":
                industry = "未知"

            if not code.startswith(SH_SZ_PREFIXES):
                continue
            if price is None or price <= 0 or price > max_price:
                continue
            if change is None:
                continue

            candidates.append(
                {
                    "code": code,
                    "name": name,
                    "price": price,
                    "change": change,
                    "industry": industry,
                }
            )

        candidates.sort(key=lambda item: item["change"], reverse=True)
        return candidates

    raise RuntimeError(f"Failed to fetch Eastmoney gainers after 3 attempts: {last_err}")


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

    candidates = fetch_candidates_via_curl(max_price=args.max_price)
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
