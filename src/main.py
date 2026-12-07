"""Apify Actor entrypoint for remote-tech-ai-jobs-api (with PPE charging & local CLI)."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
from pathlib import Path
from typing import Any

from .engine import aggregate_jobs

DEFAULT_SOURCES = [
    "jobicy",
    "arbeitnow",
    "remoteok",
    "weworkremotely",
    "hn_hiring",
    "greenhouse",
    "ashby",
]
MAX_STORED_SEEN_KEYS = 8000


async def _run_core(
    actor_input: dict[str, Any],
    emit,
    charge_start,
    load_seen,
    save_seen,
    logger: logging.Logger,
) -> dict[str, Any]:
    sources = actor_input.get("sources") or DEFAULT_SOURCES
    gh_boards = actor_input.get("greenhouseBoards") or None
    ash_boards = actor_input.get("ashbyBoards") or None
    keywords = actor_input.get("keywords") or None
    exclude_keywords = actor_input.get("excludeKeywords") or None
    ai_ml_only = bool(actor_input.get("aiMlOnly", False))
    remote_only = bool(actor_input.get("remoteOnly", True))
    remote_scopes = actor_input.get("remoteScopes") or None
    seniority_levels = actor_input.get("seniorityLevels") or None
    min_salary_usd = max(0, int(actor_input.get("minSalaryUsd") or 0))
    published_within_days = max(0, min(365, int(actor_input.get("publishedWithinDays", 14) or 0)))
    include_description = bool(actor_input.get("includeDescription", True))
    only_new = bool(actor_input.get("onlyNew", False))
    per_source_limit = max(10, min(500, int(actor_input.get("perSourceLimit") or 100)))
    max_items = max(1, min(2000, int(actor_input.get("maxItems") or 150)))

    if not await charge_start():
        logger.warning("Spending limit reached before run start.")
        return {"emitted": 0, "limitReached": True}

    prev_seen = await load_seen("seen_job_keys") if only_new else []
    seen_set = set(prev_seen) if prev_seen else None

    jobs, fetched_keys, meta = await asyncio.to_thread(
        aggregate_jobs,
        sources=sources,
        greenhouse_boards=gh_boards,
        ashby_boards=ash_boards,
        keywords=keywords,
        exclude_keywords=exclude_keywords,
        ai_ml_only=ai_ml_only,
        remote_only=remote_only,
        remote_scopes=remote_scopes,
        seniority_levels=seniority_levels,
        min_salary_usd=min_salary_usd,
        published_within_days=published_within_days,
        include_description=include_description,
        per_source_limit=per_source_limit,
        max_items=max_items,
        seen_keys=seen_set,
    )

    emitted = 0
    limit_reached = False
    if jobs:
        emitted, limit_reached = await emit(jobs, "job-item")

    if only_new and emitted > 0:
        emitted_keys = [j["jobKey"] for j in jobs[:emitted]]
        merged = list(dict.fromkeys(emitted_keys + prev_seen))[:MAX_STORED_SEEN_KEYS]
        await save_seen("seen_job_keys", merged)

    meta["emitted"] = emitted
    meta["limitReached"] = limit_reached
    meta["onlyNew"] = only_new
    logger.info(
        "Aggregated raw=%d unique=%d emitted=%d errors=%d",
        meta["totalRawFetched"],
        meta["uniqueFetched"],
        emitted,
        len(meta["sourceErrors"]),
    )
    return meta


async def _run_apify() -> None:
    from apify import Actor  # type: ignore[import-not-found]

    async with Actor:
        actor_input = await Actor.get_input() or {}
        state_store_name = str(actor_input.get("stateStoreName") or "remote-tech-ai-jobs-delta").strip()
        kv_store = await Actor.open_key_value_store(name=state_store_name) if actor_input.get("onlyNew") else None

        async def charge_start() -> bool:
            # Startup fee is billed natively by Apify via synthetic `apify-actor-start`.
            return True

        async def emit(chunk: list[dict[str, Any]], event_name: str) -> tuple[int, bool]:
            try:
                res = await Actor.charge(event_name=event_name, count=len(chunk))
            except Exception as exc:
                if Actor.is_at_home():
                    Actor.log.error("Charging failed for event '%s' (%d items): %s", event_name, len(chunk), exc)
                    raise RuntimeError(f"Billing charge failed for event '{event_name}': {exc}") from exc
                Actor.log.debug("Charge '%s' skipped in local mode: %s", event_name, exc)
                if chunk:
                    await Actor.push_data(chunk)
                return len(chunk), False

            hit_limit = bool(getattr(res, "event_charge_limit_reached", False))
            charged = getattr(res, "charged_count", None)
            if isinstance(charged, int):
                if hit_limit and 0 <= charged < len(chunk):
                    chunk = chunk[:charged]
                elif 0 < charged < len(chunk):
                    chunk = chunk[:charged]
                    hit_limit = True

            if chunk:
                await Actor.push_data(chunk)
            return len(chunk), hit_limit

        async def load_seen(key: str) -> list[str]:
            if kv_store is None:
                return []
            val = await kv_store.get_value(key)
            return val if isinstance(val, list) else []

        async def save_seen(key: str, keys: list[str]) -> None:
            if kv_store is not None:
                await kv_store.set_value(key, keys)

        summary = await _run_core(actor_input, emit, charge_start, load_seen, save_seen, Actor.log)
        await Actor.set_value("SUMMARY", summary)


async def _run_local_cli(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(description="Remote Tech & AI Jobs Aggregator (local CLI)")
    parser.add_argument("--input", "-i", help="Path to JSON input file or inline JSON")
    parser.add_argument("--output", "-o", help="Optional path to save output JSON array")
    parser.add_argument("--state-dir", default=".local_state", help="Local delta state directory")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    logger = logging.getLogger("remote-jobs-api")

    if args.input:
        p = Path(args.input)
        actor_input = json.loads(p.read_text(encoding="utf-8")) if p.exists() else json.loads(args.input)
    else:
        actor_input = {"aiMlOnly": True, "maxItems": 20, "perSourceLimit": 40}

    collected: list[dict[str, Any]] = []
    state_root = Path(args.state_dir)

    async def charge_start() -> bool:
        return True

    async def emit(chunk: list[dict[str, Any]], event_name: str) -> tuple[int, bool]:
        collected.extend(chunk)
        return len(chunk), False

    async def load_seen(key: str) -> list[str]:
        f = state_root / f"{key}.json"
        return json.loads(f.read_text(encoding="utf-8")) if f.exists() else []

    async def save_seen(key: str, keys: list[str]) -> None:
        state_root.mkdir(parents=True, exist_ok=True)
        (state_root / f"{key}.json").write_text(json.dumps(keys), encoding="utf-8")

    summary = await _run_core(actor_input, emit, charge_start, load_seen, save_seen, logger)
    if args.output:
        Path(args.output).write_text(json.dumps(collected, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    else:
        print(json.dumps({"summary": summary, "items": collected}, ensure_ascii=False, indent=2))


async def main() -> None:
    if os.environ.get("APIFY_IS_AT_HOME") or os.environ.get("APIFY_LOCAL_STORAGE_DIR"):
        await _run_apify()
        return
    try:
        import apify  # noqa: F401  # type: ignore[import-not-found]
    except ImportError:
        await _run_local_cli(sys.argv[1:])
        return
    if len(sys.argv) > 1:
        await _run_local_cli(sys.argv[1:])
    else:
        await _run_apify()
