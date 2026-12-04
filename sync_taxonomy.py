#!/usr/bin/env python3
"""Sync official Terminal-Bench v4.1.0 taxonomy and task metadata from harbor-framework/terminal-bench.

Sources supported:
  1. Local git clone:  python3 sync_taxonomy.py --repo /path/to/terminal-bench
  2. Remote GitHub:    python3 sync_taxonomy.py [--branch v4.1.0]

Produces taxonomy.json with:
  - Official 7 top-level areas & subareas from docs/TAXONOMY.yaml
  - All 66 Terminal-Bench v4.1.0 tasks (category, subcategory, tags, default_route: cpu|compose|gpu)
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import tomllib
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
import yaml


DEFAULT_REPO_URL = "https://github.com/harbor-framework/terminal-bench.git"
DEFAULT_GITHUB_REPO = "harbor-framework/terminal-bench"
DEFAULT_REF = "v4.1.0"


def slugify(value: str) -> str:
    return value.strip().lower().replace("_", "-").replace(" ", "-")


def slug_to_label(slug: str) -> str:
    special = {
        "ml": "ML",
        "ai": "AI",
        "os": "OS",
        "cli": "CLI",
        "sql": "SQL",
        "gpu": "GPU",
        "cpu": "CPU",
        "cad": "CAD",
        "rtl": "RTL",
        "appsec": "AppSec",
    }
    words = slug.replace("_", "-").split("-")
    return " ".join(special.get(w.lower(), w.capitalize()) for w in words if w)


def parse_taxonomy_yaml(raw_text: str) -> dict[str, Any]:
    data = yaml.safe_load(raw_text) or {}
    categories: dict[str, dict[str, Any]] = {}
    order: list[str] = []

    def register(
        name: str,
        description: str = "",
        subcategories: list[dict[str, str]] | None = None,
    ) -> None:
        key = slugify(name)
        if not key:
            return
        sub_list = subcategories or []
        if key not in categories:
            order.append(key)
            categories[key] = {
                "slug": key,
                "label": name.strip() or slug_to_label(key),
                "description": description.strip(),
                "subcategories": [s["name"] for s in sub_list],
                "subcategory_descriptions": {s["name"]: s.get("description", "") for s in sub_list},
            }

    # Official docs/TAXONOMY.yaml schema: { taxonomy: { areas: [ { name, description, subareas: [...] } ] } }
    tax = data.get("taxonomy") if isinstance(data, dict) else None
    areas = tax.get("areas") if isinstance(tax, dict) else None
    if isinstance(areas, list):
        for area in areas:
            if not isinstance(area, dict) or not area.get("name"):
                continue
            subareas = []
            for sub in area.get("subareas") or []:
                if isinstance(sub, dict) and sub.get("name"):
                    subareas.append({
                        "name": str(sub["name"]).strip(),
                        "description": str(sub.get("description") or "").strip(),
                    })
                elif isinstance(sub, str) and sub.strip():
                    subareas.append({"name": sub.strip(), "description": ""})
            register(
                str(area["name"]),
                str(area.get("description") or ""),
                subareas,
            )

    return {"order": order, "categories": categories}


def parse_task_toml(task_id: str, raw_bytes: bytes, has_compose: bool) -> dict[str, Any]:
    doc = tomllib.loads(raw_bytes.decode("utf-8"))
    meta = doc.get("metadata") if isinstance(doc.get("metadata"), dict) else {}
    env = doc.get("environment") if isinstance(doc.get("environment"), dict) else {}

    category_raw = str(meta.get("category") or doc.get("category") or "").strip()
    subcategory_raw = str(meta.get("subcategory") or doc.get("subcategory") or "").strip()
    difficulty = str(meta.get("difficulty") or doc.get("difficulty") or "").strip().lower()
    tags = meta.get("tags") or doc.get("tags") or []
    if not isinstance(tags, list):
        tags = []

    gpus = env.get("gpus") or 0
    try:
        gpu_count = int(gpus)
    except (TypeError, ValueError):
        gpu_count = 0

    if gpu_count > 0:
        default_route = "gpu"
    elif has_compose:
        default_route = "compose"
    else:
        default_route = "cpu"

    return {
        "task_id": task_id,
        "category": slugify(category_raw) if category_raw else "",
        "category_label": category_raw,
        "subcategory": subcategory_raw,
        "difficulty": difficulty,
        "tags": [str(t).strip() for t in tags if str(t).strip()],
        "default_route": default_route,
        "gpus": gpu_count,
    }


def extract_from_local_repo(repo_dir: Path) -> tuple[dict[str, Any], dict[str, dict[str, Any]], str]:
    taxonomy_info: dict[str, Any] = {"order": [], "categories": {}}
    for candidate in ("docs/TAXONOMY.yaml", "docs/TAXONOMY.yml", "TAXONOMY.yaml", "TAXONOMY.yml"):
        path = repo_dir / candidate
        if path.is_file():
            taxonomy_info = parse_taxonomy_yaml(path.read_text(encoding="utf-8"))
            break

    tasks: dict[str, dict[str, Any]] = {}
    tasks_root = repo_dir / "tasks"
    if tasks_root.is_dir():
        for toml_path in sorted(tasks_root.glob("*/task.toml")):
            task_dir = toml_path.parent
            task_id = task_dir.name
            env_dir = task_dir / "environment"
            has_compose = any(
                (env_dir / name).is_file()
                for name in ("docker-compose.yaml", "docker-compose.yml", "compose.yaml", "compose.yml")
            )
            try:
                tasks[task_id] = parse_task_toml(task_id, toml_path.read_bytes(), has_compose)
            except Exception as exc:
                print(f"[warn] failed to parse {toml_path}: {exc}", file=sys.stderr)

    commit = ""
    try:
        commit = subprocess.check_output(
            ["git", "-C", str(repo_dir), "rev-parse", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except Exception:
        pass

    return taxonomy_info, tasks, commit


def fetch_github_json(url: str) -> Any:
    req = Request(url, headers={"User-Agent": "tb4vis-taxonomy-sync/1.0", "Accept": "application/vnd.github+json"})
    with urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_raw(url: str) -> bytes:
    req = Request(url, headers={"User-Agent": "tb4vis-taxonomy-sync/1.0"})
    with urlopen(req, timeout=20) as resp:
        return resp.read()


def sync_via_git_sparse(repo_url: str, ref: str) -> tuple[dict[str, Any], dict[str, dict[str, Any]], str]:
    tmpdir = Path(tempfile.mkdtemp(prefix="tb4vis-taxonomy-"))
    try:
        subprocess.run(
            ["git", "clone", "--depth", "1", "--filter=blob:none", "--sparse", "--branch", ref, repo_url, str(tmpdir)],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        subprocess.run(
            [
                "git", "-C", str(tmpdir), "sparse-checkout", "set", "--no-cone",
                "docs/TAXONOMY.yaml",
                "TAXONOMY.yaml",
                "tasks/*/task.toml",
                "tasks/*/environment/docker-compose.yaml",
                "tasks/*/environment/docker-compose.yml",
                "tasks/*/environment/compose.yaml",
                "tasks/*/environment/compose.yml",
            ],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        return extract_from_local_repo(tmpdir)
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def sync_via_github_api(github_repo: str, ref: str) -> tuple[dict[str, Any], dict[str, dict[str, Any]], str]:
    tree_doc = fetch_github_json(f"https://api.github.com/repos/{github_repo}/git/trees/{ref}?recursive=1")
    sha = str(tree_doc.get("sha", ""))
    tree = tree_doc.get("tree", [])

    taxonomy_path: str | None = None
    toml_paths: list[str] = []
    compose_tasks: set[str] = set()

    for item in tree:
        if item.get("type") != "blob":
            continue
        p = item.get("path", "")
        if p in ("docs/TAXONOMY.yaml", "docs/TAXONOMY.yml", "TAXONOMY.yaml"):
            taxonomy_path = p
        elif p.startswith("tasks/"):
            parts = p.split("/")
            if len(parts) == 3 and parts[2] == "task.toml":
                toml_paths.append(p)
            elif len(parts) == 4 and parts[2] == "environment" and parts[3] in (
                "docker-compose.yaml", "docker-compose.yml", "compose.yaml", "compose.yml"
            ):
                compose_tasks.add(parts[1])

    taxonomy_info: dict[str, Any] = {"order": [], "categories": {}}
    if taxonomy_path:
        raw = fetch_raw(f"https://raw.githubusercontent.com/{github_repo}/{ref}/{taxonomy_path}")
        taxonomy_info = parse_taxonomy_yaml(raw.decode("utf-8"))

    tasks: dict[str, dict[str, Any]] = {}

    def load_one(rel_path: str) -> tuple[str, dict[str, Any]] | None:
        task_id = rel_path.split("/")[1]
        try:
            raw = fetch_raw(f"https://raw.githubusercontent.com/{github_repo}/{ref}/{rel_path}")
            return task_id, parse_task_toml(task_id, raw, task_id in compose_tasks)
        except Exception as exc:
            print(f"[warn] failed to fetch {rel_path}: {exc}", file=sys.stderr)
            return None

    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = [pool.submit(load_one, p) for p in toml_paths]
        for fut in as_completed(futures):
            res = fut.result()
            if res:
                tasks[res[0]] = res[1]

    return taxonomy_info, tasks, sha


def build_output(
    taxonomy_info: dict[str, Any],
    tasks: dict[str, dict[str, Any]],
    source: str,
    ref: str,
    commit: str,
) -> dict[str, Any]:
    categories = dict(taxonomy_info.get("categories", {}))
    order = list(taxonomy_info.get("order", []))

    for entry in tasks.values():
        cat = entry.get("category")
        if cat and cat not in categories:
            order.append(cat)
            categories[cat] = {
                "slug": cat,
                "label": entry.get("category_label") or slug_to_label(cat),
                "description": "",
                "subcategories": [],
                "subcategory_descriptions": {},
            }
        sub = entry.get("subcategory")
        if cat and sub and sub not in categories[cat]["subcategories"]:
            categories[cat]["subcategories"].append(sub)

    route_counts = {"cpu": 0, "compose": 0, "gpu": 0}
    for entry in tasks.values():
        r = entry.get("default_route", "cpu")
        route_counts[r] = route_counts.get(r, 0) + 1

    return {
        "source": source,
        "ref": ref,
        "commit": commit,
        "route_counts": route_counts,
        "category_order": order,
        "categories": categories,
        "tasks": dict(sorted(tasks.items())),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Sync official Terminal-Bench v4.1.0 taxonomy into taxonomy.json")
    parser.add_argument("--repo", type=Path, help="Path to local harbor-framework/terminal-bench clone")
    parser.add_argument("--repo-url", default=DEFAULT_REPO_URL, help="Git repository URL")
    parser.add_argument("--github-repo", default=DEFAULT_GITHUB_REPO, help="GitHub owner/repo for API fallback")
    parser.add_argument("--branch", default=DEFAULT_REF, help="Branch or tag name (default: v4.1.0)")
    parser.add_argument("--output", type=Path, default=Path(__file__).resolve().parent / "taxonomy.json")
    args = parser.parse_args()

    if args.repo:
        taxonomy_info, tasks, commit = extract_from_local_repo(args.repo)
        source = str(args.repo.resolve())
    else:
        try:
            taxonomy_info, tasks, commit = sync_via_git_sparse(args.repo_url, args.branch)
            source = args.repo_url
        except Exception as git_err:
            print(f"[info] git sparse clone failed ({git_err}); falling back to GitHub API...", file=sys.stderr)
            try:
                taxonomy_info, tasks, commit = sync_via_github_api(args.github_repo, args.branch)
                source = f"https://github.com/{args.github_repo}"
            except (HTTPError, URLError, Exception) as api_err:
                print(f"[error] could not fetch remote taxonomy: {api_err}", file=sys.stderr)
                return 1

    payload = build_output(taxonomy_info, tasks, source, args.branch, commit)
    args.output.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    rc = payload["route_counts"]
    print(
        f"Wrote {args.output}: {len(payload['categories'])} categories, {len(payload['tasks'])} tasks "
        f"(cpu={rc['cpu']}, compose={rc['compose']}, gpu={rc['gpu']}, ref={args.branch}, commit={commit[:12] or 'n/a'})."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
