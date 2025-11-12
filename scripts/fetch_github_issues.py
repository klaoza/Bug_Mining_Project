# fetch_incremental_github_issues.py
# -----------------------------------
# Incrementally fetches GitHub issues (skipping duplicates)
# Usage: python fetch_incremental_github_issues.py

import os
import json
import requests
import time
from datetime import datetime


def fetch_incremental(
    repo,
    token=None,
    since_file="data/last_sync.txt",
    output_file="data/github_issues_raw.json",
    state="all",
    per_page=100,
    debug=True,
):
    """
    Fetch GitHub issues incrementally based on the last sync timestamp.
    """
    base_url = f"https://api.github.com/repos/{repo}/issues"
    headers = {"Accept": "application/vnd.github.v3+json"}
    if token:
        # 'token' or 'Bearer' both accepted, but 'token' works fine for classic PATs
        headers["Authorization"] = f"token {token}"

    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_file), exist_ok=True)

    # --- Load last sync time if exists ---
    since = None
    if os.path.exists(since_file):
        with open(since_file, "r", encoding="utf-8") as f:
            since = f.read().strip()
            if since:
                print(f"🕒 Resuming from last sync: {since}")

    params = {"state": state, "per_page": per_page}
    if since:
        params["since"] = since

    all_issues = []
    page = 1

    while True:
        params["page"] = page
        response = requests.get(base_url, headers=headers, params=params)

        if debug:
            print(f"⚙️  Fetching page {page} → {response.url}")

        if response.status_code == 403 and "X-RateLimit-Remaining" in response.headers:
            reset_time = int(
                response.headers.get("X-RateLimit-Reset", time.time() + 60)
            )
            wait_time = max(reset_time - time.time(), 0) + 5
            print(f"⏳ Rate limit reached — waiting {int(wait_time)}s...")
            time.sleep(wait_time)
            continue

        if response.status_code != 200:
            print(f"❌ Error {response.status_code}: {response.text}")
            break

        try:
            issues = response.json()
        except json.JSONDecodeError:
            print("❌ Invalid JSON received — skipping page.")
            break

        if not issues:
            if debug:
                print("ℹ️  No more issues found.")
            break

        # Filter out pull requests
        page_issues = [i for i in issues if "pull_request" not in i]
        all_issues.extend(page_issues)

        print(f"✅ Page {page}: {len(page_issues)} issue(s)")
        page += 1
        time.sleep(1)

    print(f"\n📦 Fetched {len(all_issues)} new/updated issues")

    # --- Deduplicate ---
    if os.path.exists(output_file):
        with open(output_file, "r", encoding="utf-8") as f:
            try:
                existing = json.load(f)
            except json.JSONDecodeError:
                existing = []

        existing_ids = {i.get("id") for i in existing}
        new_issues = [i for i in all_issues if i.get("id") not in existing_ids]
        all_issues = existing + new_issues
        print(
            f"🧹 Deduplicated → total unique: {len(all_issues)} (added {len(new_issues)})"
        )

    # --- Save results ---
    with open(output_file, "w", encoding="utf-8") as f:
        json.dump(all_issues, f, indent=2, ensure_ascii=False)
    print(f"💾 Saved issues → {output_file}")

    # --- Update sync time ---
    now = datetime.utcnow().isoformat() + "Z"
    with open(since_file, "w", encoding="utf-8") as f:
        f.write(now)
    print(f"🕒 Updated last_sync.txt → {now}")


if __name__ == "__main__":
    GITHUB_REPO = "psf/requests"  # Change this to your repo
    GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")  # or paste directly for quick test

    fetch_incremental(GITHUB_REPO, token=GITHUB_TOKEN, debug=True)
