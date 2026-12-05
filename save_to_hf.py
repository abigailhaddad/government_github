"""Keep every day's data on Hugging Face, since the site only ever has the latest copy.

    python save_to_hf.py daily          # upload deploy/data/github_activity.json as daily/<date>.json
    python save_to_hf.py recover        # copy older days out of past Cloudflare Pages deployments

The dataset is abigailhaddad/federal-github-activity (public). One file per day, named for the date in the
file's own generated_at (UTC on the runner), so a second run on the same day replaces that day's file. Writing
needs HF_TOKEN; without it the script exits non-zero rather than skipping, so a run never ends green without
saving.

recover needs CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID (and optionally CLOUDFLARE_PROJECT). Cloudflare
keeps each past deployment at its own URL; for each day this takes the deployment whose data was generated
last that day, and never replaces a day the dataset already has. It prints every deployment it skipped and why.
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import requests

REPO = "abigailhaddad/federal-github-activity"
DATA = Path("deploy/data/github_activity.json")
CF_API = "https://api.cloudflare.com/client/v4"


def api():
    from huggingface_hub import HfApi

    token = os.environ.get("HF_TOKEN")
    if not token:
        sys.exit("HF_TOKEN is not set; refusing to run without saving")
    return HfApi(token=token)


def day_of(data: dict) -> str:
    return data["generated_at"][:10]


def check(data: dict) -> None:
    if not data.get("generated_at") or not isinstance(data.get("agencies"), dict) or len(data["agencies"]) < 20:
        raise ValueError("not a complete github_activity.json")


def existing_days(hf) -> set[str]:
    from huggingface_hub.errors import RepositoryNotFoundError

    try:
        files = hf.list_repo_files(REPO, repo_type="dataset")
    except RepositoryNotFoundError:
        return set()
    return {f[len("daily/"):-len(".json")] for f in files if f.startswith("daily/") and f.endswith(".json")}


def daily() -> None:
    raw = DATA.read_bytes()
    data = json.loads(raw)
    check(data)
    hf = api()
    hf.create_repo(REPO, repo_type="dataset", exist_ok=True)
    path = f"daily/{day_of(data)}.json"
    hf.upload_file(path_or_fileobj=raw, path_in_repo=path, repo_id=REPO, repo_type="dataset",
                   commit_message=f"Daily data {day_of(data)}")
    # Read it back: the run only counts as saved if the Hub returns the same bytes.
    from huggingface_hub import hf_hub_download

    back = Path(hf_hub_download(REPO, path, repo_type="dataset", token=hf.token, force_download=True)).read_bytes()
    if back != raw:
        sys.exit(f"{path} on the Hub does not match what was uploaded")
    print(f"saved {path} ({len(raw):,} bytes, {len(data['agencies'])} agencies), read back and matched")


def deployments() -> list[dict]:
    token, account = os.environ.get("CLOUDFLARE_API_TOKEN"), os.environ.get("CLOUDFLARE_ACCOUNT_ID")
    project = os.environ.get("CLOUDFLARE_PROJECT") or "federal-github-activity"
    if not token or not account:
        sys.exit("CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID are needed")
    out, page = [], 1
    while True:
        r = requests.get(f"{CF_API}/accounts/{account}/pages/projects/{project}/deployments",
                         params={"page": page, "per_page": 25}, headers={"Authorization": f"Bearer {token}"},
                         timeout=60)
        r.raise_for_status()
        body = r.json()
        out += body["result"]
        info = body.get("result_info") or {}
        if not body["result"] or page >= (info.get("total_pages") or page):
            return out
        page += 1


def recover() -> None:
    hf = api()
    hf.create_repo(REPO, repo_type="dataset", exist_ok=True)
    have = existing_days(hf)
    deps = deployments()
    print(f"{len(deps)} deployments listed; dataset already has {len(have)} days")
    best: dict[str, tuple[str, bytes]] = {}   # day -> (generated_at, raw)
    for d in deps:
        url = f"{d['url'].rstrip('/')}/data/github_activity.json"
        try:
            r = requests.get(url, timeout=60)
            r.raise_for_status()
            data = json.loads(r.content)
            check(data)
        except Exception as exc:
            print(f"skip {d.get('created_on')} {url}: {exc!r}")
            continue
        day = day_of(data)
        if day in have:
            print(f"skip {url}: dataset already has {day}")
            continue
        if day not in best or data["generated_at"] > best[day][0]:
            best[day] = (data["generated_at"], r.content)
    if not best:
        print("nothing to add")
        return
    from huggingface_hub import CommitOperationAdd

    ops = [CommitOperationAdd(path_in_repo=f"daily/{day}.json", path_or_fileobj=raw)
           for day, (_, raw) in sorted(best.items())]
    hf.create_commit(REPO, repo_type="dataset", operations=ops,
                     commit_message=f"Recovered {len(ops)} days from past Cloudflare Pages deployments")
    print(f"added {len(ops)} days: {', '.join(sorted(best))}")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "daily":
        daily()
    elif cmd == "recover":
        recover()
    else:
        sys.exit(__doc__)
