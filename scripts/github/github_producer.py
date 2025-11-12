import os, re, json, time, requests, sqlite3
from datetime import datetime, timedelta
from confluent_kafka import Producer

# ============================================================================
# CONFIGURATION
# ============================================================================
# ============================================================================
# CONFIGURATION
# ============================================================================
REPOS = [
    # 🧠 Python & Data Science
    # "psf/requests",
    # "pandas-dev/pandas",
    # "scikit-learn/scikit-learn",
    # "numpy/numpy",
    # "tiangolo/fastapi",
    # "django/django",
    # # 💻 Web Development & Frameworks
    # "pallets/flask",
    # "facebook/react",
    # "angular/angular",
    # "vuejs/core",
    # "vercel/next.js",
    # ☁️ DevOps, Cloud & Containers
    "kubernetes/kubernetes",
    "hashicorp/terraform",
    "ansible/ansible",
    "prometheus/prometheus",
    "docker/cli",
    "helm/helm",
    # ⚙️ AI / Machine Learning
    "tensorflow/tensorflow",
    "pytorch/pytorch",
    "huggingface/transformers",
    "ultralytics/yolov5",
    "microsoft/DeepSpeed",
    # 🧩 Developer Tools & Security
    "microsoft/vscode",
    "apache/spark",
    "elastic/elasticsearch",
    "grafana/grafana",
    "curl/curl",
    "eslint/eslint",
    "webpack/webpack",
    # 🧰 Miscellaneous Active Projects
    "redis/redis",
    "postgres/postgres",
    "apache/kafka",
    "openai/openai-cookbook",
    "home-assistant/core",
]

KAFKA_BROKER = "kafka:9092"
TOPIC = "bug-vuln-issues"
TOKEN = os.getenv("GITHUB_TOKEN")
INTERVAL = 10  # seconds between API calls (adjust if needed)
STATE_DB = "/tmp/producer_state.db"
BACKFILL = False  # 🚫 Disable backfill (stream only)


print("=" * 80)
print(f"[INIT] GitHub Issues Producer – BUG MINING PROJECT")
print(f"[INFO] Repositories to monitor: {', '.join(REPOS)}")
REPO = REPOS[0]  # start from the first repository
print(f"[INFO] Starting with repository: {REPO}")
print(f"[INFO] Kafka: {KAFKA_BROKER}, Topic: {TOPIC}")
print(f"[INFO] State DB: {STATE_DB}")
print("=" * 80)


# ============================================================================
# STATE TRACKING DATABASE
# ============================================================================
def init_state_db():
    """Initialize SQLite database for tracking processed issues"""
    conn = sqlite3.connect(STATE_DB)
    cursor = conn.cursor()

    # Table to track processed issues
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS processed_issues (
            github_id INTEGER PRIMARY KEY,
            issue_number INTEGER,
            repository TEXT,
            title TEXT,
            state TEXT,
            created_at TEXT,
            updated_at TEXT,
            processed_at TEXT,
            checksum TEXT UNIQUE
        )
    """
    )

    # Index for faster lookups
    cursor.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_github_id 
        ON processed_issues(github_id)
    """
    )

    cursor.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_checksum 
        ON processed_issues(checksum)
    """
    )

    conn.commit()
    conn.close()
    print("[OK] State database initialized")


def calculate_issue_checksum(issue):
    """
    Calculate unique checksum for an issue based on immutable + mutable fields
    This detects when an issue has been UPDATED (not just re-fetched)
    """
    # Immutable fields (never change)
    immutable = f"{issue['id']}|{issue['number']}"

    # Mutable fields (can change - these indicate the issue was updated)
    mutable = f"{issue.get('state', '')}|{issue.get('updated_at', '')}|{issue.get('closed_at', '')}"

    # Combine and hash
    combined = f"{immutable}|{mutable}"
    import hashlib

    return hashlib.sha256(combined.encode()).hexdigest()


def is_issue_already_processed(github_id, checksum):
    """
    Check if issue has been processed AND hasn't been updated
    Returns: (already_processed: bool, needs_update: bool)
    """
    conn = sqlite3.connect(STATE_DB)
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT checksum, updated_at FROM processed_issues 
        WHERE github_id = ?
    """,
        (github_id,),
    )

    result = cursor.fetchone()
    conn.close()

    if result is None:
        # Never seen this issue before
        return False, False

    stored_checksum, stored_updated_at = result

    if stored_checksum == checksum:
        # Issue exists and hasn't been updated
        return True, False
    else:
        # Issue exists but has been updated (state changed, new comments, etc.)
        return True, True


def next_repo(current_repo):
    """Return the next repo in the list (cycle forever)."""
    idx = REPOS.index(current_repo)
    return REPOS[(idx + 1) % len(REPOS)]


def mark_issue_as_processed(issue, checksum):
    """Mark an issue as processed in the state database"""
    conn = sqlite3.connect(STATE_DB)
    cursor = conn.cursor()

    cursor.execute(
        """
        INSERT OR REPLACE INTO processed_issues 
        (github_id, issue_number, repository, title, state, 
         created_at, updated_at, processed_at, checksum)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """,
        (
            issue["id"],
            issue["number"],
            REPO,
            issue.get("title", ""),
            issue.get("state", ""),
            issue.get("created_at", ""),
            issue.get("updated_at", ""),
            datetime.utcnow().isoformat(),
            checksum,
        ),
    )

    conn.commit()
    conn.close()


def get_last_fetch_time():
    """Get the timestamp of the last successful fetch"""
    conn = sqlite3.connect(STATE_DB)
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT MAX(processed_at) FROM processed_issues
    """
    )

    result = cursor.fetchone()[0]
    conn.close()

    return result


# ============================================================================
# KAFKA PRODUCER SETUP
# ============================================================================
try:
    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BROKER,
            "acks": "all",
            "retries": 3,
            "compression.type": "gzip",  # Compress messages
        }
    )
    print("[OK] Kafka producer initialized")
except Exception as e:
    print(f"[ERROR] Kafka connection failed: {e}")
    exit(1)


def delivery_report(err, msg):
    """Kafka delivery callback"""
    if err is not None:
        print(f"[ERROR] Delivery failed: {err}")
    else:
        print(f"[OK] Delivered to partition {msg.partition()} @ offset {msg.offset()}")


# ============================================================================
# GITHUB API WITH AUTHENTICATION
# ============================================================================
headers = {"Accept": "application/vnd.github.v3+json"}
if TOKEN:
    headers["Authorization"] = f"token {TOKEN}"
    print("[OK] Using GitHub token for authentication")
else:
    print("[WARN] No GitHub token - you will hit rate limits quickly!")


# ============================================================================
# ISSUE CLASSIFICATION (ENHANCED)
# ============================================================================
def classify_issue(issue):
    """
    Enhanced classification using title, body, AND labels
    Returns: (label, severity, confidence_score)
    """
    title = issue.get("title", "").lower()
    body = (issue.get("body") or "").lower()
    labels = [label["name"].lower() for label in issue.get("labels", [])]

    # Combine all text
    text = f"{title} {body} {' '.join(labels)}"

    # Vulnerability patterns (high priority)
    vuln_patterns = [
        r"(sql injection|sqli)",
        r"(xss|cross-site scripting)",
        r"(csrf|cross-site request forgery)",
        r"(rce|remote code execution)",
        r"(arbitrary code execution)",
        r"(path traversal|directory traversal)",
        r"(buffer overflow)",
        r"(authentication bypass)",
        r"(privilege escalation)",
        r"(security|cve-\d+|vulnerability|exploit)",
        r"(injection attack)",
        r"(insecure|unsafe)",
    ]

    # Bug patterns
    bug_patterns = [
        r"(crash|crashes|crashed)",
        r"(error|exception|traceback)",
        r"(broken|not working|doesn\'t work)",
        r"(fails|failed|failure)",
        r"(bug|issue)",
        r"(memory leak)",
        r"(deadlock|race condition)",
        r"(incorrect|wrong|invalid)",
        r"(regression)",
        r"(freeze|hang|stuck)",
    ]

    # Check GitHub labels first (most reliable)
    if any("security" in label or "vulnerability" in label for label in labels):
        return "vulnerability", "critical", 0.95

    if any("bug" in label for label in labels):
        return "bug", "medium", 0.85

    # Check text patterns
    vuln_matches = sum(1 for pattern in vuln_patterns if re.search(pattern, text))
    bug_matches = sum(1 for pattern in bug_patterns if re.search(pattern, text))

    if vuln_matches > 0:
        severity = "critical" if vuln_matches >= 2 else "high"
        confidence = min(0.6 + (vuln_matches * 0.1), 0.9)
        return "vulnerability", severity, confidence

    if bug_matches > 0:
        severity = "high" if bug_matches >= 3 else "medium"
        confidence = min(0.5 + (bug_matches * 0.1), 0.8)
        return "bug", severity, confidence

    # Not classified
    return None, None, 0.0


# ============================================================================
# EXTRACT AND ENRICH DATA
# ============================================================================
def extract_and_enrich_issue(issue):
    """
    Extract relevant fields from GitHub issue and add derived fields
    This creates the COMPLETE data structure for Cassandra
    """
    # Classify the issue
    label, severity, confidence = classify_issue(issue)

    if label is None:
        return None  # Skip non-bug/non-vulnerability issues

    # Extract technology from labels or body
    technology = extract_technology(issue)

    # Create enriched data structure
    enriched = {
        # ✅ PRIMARY KEY - Use GitHub's unique ID
        "id": str(issue["id"]),  # GitHub's immutable issue ID
        # ✅ ORIGINAL FIELDS
        "issue_number": issue["number"],  # Human-readable issue number
        "repository": REPO,
        "title": issue.get("title", ""),
        "body": issue.get("body", ""),
        # ✅ CLASSIFICATION (derived)
        "label": label,
        "severity": severity,
        "confidence_score": confidence,
        # ✅ TECHNOLOGY (derived)
        "technology": technology,
        # ✅ METADATA
        "state": issue.get("state", "open"),
        "created_at": issue.get("created_at", ""),
        "updated_at": issue.get("updated_at", ""),
        "closed_at": issue.get("closed_at", ""),
        # ✅ USER INFO
        "author": issue.get("user", {}).get("login", "unknown"),
        "author_type": issue.get("user", {}).get("type", "User"),
        # ✅ ENGAGEMENT METRICS
        "comments_count": issue.get("comments", 0),
        # ✅ LABELS (GitHub's own tags)
        "github_labels": [label["name"] for label in issue.get("labels", [])],
        # ✅ URLS
        "url": issue.get("html_url", ""),
        "api_url": issue.get("url", ""),
        # ✅ PROCESSING METADATA
        "fetched_at": datetime.utcnow().isoformat() + "Z",
        "checksum": calculate_issue_checksum(issue),
    }

    return enriched


def extract_technology(issue):
    """Extract technology/language from issue labels or body"""
    labels = [label["name"].lower() for label in issue.get("labels", [])]
    body = (issue.get("body") or "").lower()
    title = issue.get("title", "").lower()

    text = f"{' '.join(labels)} {title} {body}"

    # Technology mapping
    tech_keywords = {
        "python": ["python", "py", "python3"],
        "javascript": ["javascript", "js", "node", "nodejs"],
        "java": ["java", "jdk", "jvm"],
        "c++": ["c++", "cpp"],
        "c": ["c language", " c "],
        "rust": ["rust", "cargo"],
        "go": ["golang", " go "],
        "ruby": ["ruby", "rails"],
        "php": ["php"],
        "typescript": ["typescript", "ts"],
    }

    for tech, keywords in tech_keywords.items():
        if any(kw in text for kw in keywords):
            return tech

    return "unknown"


# ============================================================================
# MAIN PRODUCER LOOP
# ============================================================================
def main():
    # Initialize state tracking
    init_state_db()

    # Get last fetch time to optimize API calls
    last_fetch = get_last_fetch_time()
    print(f"[INFO] Last fetch: {last_fetch or 'Never'}")

    iteration = 0
    url = f"https://api.github.com/repos/{REPO}/issues"

    # -----------------------------------------------------------------------
    # BACKFILL MODE
    # -----------------------------------------------------------------------
    if BACKFILL:
        print("[BACKFILL] Fetching full history of issues (all pages)...")
        page = 1
        total = 0

        while True:
            params = {"state": "all", "per_page": 100, "page": page}
            response = requests.get(url, headers=headers, params=params, timeout=10)
            issues_page = [i for i in response.json() if "pull_request" not in i]
            if not issues_page:
                break

            for issue in issues_page:
                github_id = issue["id"]
                checksum = calculate_issue_checksum(issue)
                already_processed, needs_update = is_issue_already_processed(
                    github_id, checksum
                )

                if not already_processed or needs_update:
                    enriched_data = extract_and_enrich_issue(issue)
                    if enriched_data:
                        producer.produce(
                            topic=TOPIC,
                            key=str(github_id),
                            value=json.dumps(enriched_data).encode("utf-8"),
                            callback=delivery_report,
                        )
                        mark_issue_as_processed(issue, checksum)
                        total += 1

            producer.flush()
            print(f"[BACKFILL] Page {page} processed — {len(issues_page)} issues")
            page += 1
            time.sleep(2)  # light delay to respect API rate limit

        print(f"[BACKFILL] Done! Added/verified {total} issues total.")
        return  # ✅ exit after backfill is complete

    # -----------------------------------------------------------------------
    # STREAMING MODE
    # -----------------------------------------------------------------------
    while True:
        iteration += 1
        print(f"\n{'='*80}")
        print(f"[ITERATION {iteration}] Fetching issues from GitHub API")
        print(f"{'='*80}")

        params = {
            "state": "all",  # Get both open and closed
            "per_page": 100,  # Max per page
            "sort": "updated",  # Most recently updated first
            "direction": "desc",
        }

        # If we have a last fetch time, only get issues updated since then
        if last_fetch:
            since_time = datetime.fromisoformat(
                last_fetch.replace("Z", "")
            ) - timedelta(hours=1)
            params["since"] = since_time.isoformat() + "Z"
            print(f"[INFO] Fetching issues updated since: {params['since']}")

        try:
            response = requests.get(url, headers=headers, params=params, timeout=10)
        except Exception as e:
            print(f"[ERROR] Network failure: {e}")
            time.sleep(INTERVAL)
            continue

        print(f"[HTTP] Status: {response.status_code}")

        rate_limit_remaining = response.headers.get("X-RateLimit-Remaining", "unknown")
        rate_limit_reset = response.headers.get("X-RateLimit-Reset", "unknown")
        print(f"[RATE LIMIT] Remaining: {rate_limit_remaining}")

        if response.status_code == 403:
            print(f"[ERROR] Rate limit exceeded. Reset at: {rate_limit_reset}")
            print("[INFO] Waiting 60 minutes...")
            time.sleep(3600)
            continue

        if response.status_code != 200:
            print(f"[ERROR] GitHub API error: {response.text[:200]}")
            time.sleep(INTERVAL)
            continue

        issues = [i for i in response.json() if "pull_request" not in i]
        print(f"[INFO] Retrieved {len(issues)} issues (excluding PRs)")

        new_count = updated_count = skipped_count = sent_count = 0

        for issue in issues:
            github_id = issue["id"]
            checksum = calculate_issue_checksum(issue)
            already_processed, needs_update = is_issue_already_processed(
                github_id, checksum
            )

            if already_processed and not needs_update:
                skipped_count += 1
                continue

            enriched_data = extract_and_enrich_issue(issue)
            if enriched_data is None:
                skipped_count += 1
                continue

            if already_processed:
                updated_count += 1
                print(
                    f"[UPDATE] Issue #{issue['number']}: {enriched_data['title'][:50]}"
                )
            else:
                new_count += 1
                print(f"[NEW] Issue #{issue['number']}: {enriched_data['title'][:50]}")

            try:
                print("[DEBUG] Produced JSON:")
                print(json.dumps(enriched_data, indent=2, ensure_ascii=False))
                producer.produce(
                    topic=TOPIC,
                    key=str(github_id),
                    value=json.dumps(enriched_data).encode("utf-8"),
                    callback=delivery_report,
                )
                producer.poll(0)

                mark_issue_as_processed(issue, checksum)
                sent_count += 1

                print(
                    f"    └─ {enriched_data['label'].upper():14} | "
                    f"{enriched_data['severity']:8} | "
                    f"confidence: {enriched_data['confidence_score']:.2f}"
                )

            except Exception as e:
                print(f"[ERROR] Failed to send to Kafka: {e}")

        producer.flush()

        print(f"\n{'='*80}")
        print(f"[SUMMARY] Iteration {iteration} complete")
        print(f"  • New issues: {new_count}")
        print(f"  • Updated issues: {updated_count}")
        print(f"  • Skipped (already processed): {skipped_count}")
        print(f"  • Sent to Kafka: {sent_count}")
        print(f"  • Timestamp: {datetime.utcnow().isoformat()}Z")
        print(f"{'='*80}")

        print(f"[INFO] Sleeping for {INTERVAL} seconds...")
        time.sleep(INTERVAL)


def stream_issues_forever():
    global REPO

    print("\n🌊 [STREAM] GitHub Issues Producer - Streaming Live to Kafka...")
    print("---------------------------------------------------------------\n")

    iteration = 0
    seen_ids = set()
    no_new_counter = 0  # Track consecutive idle iterations

    while True:
        iteration += 1
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        print(f"\n{'='*80}")
        print(f"[{now}] 🌀 Iteration {iteration} — Monitoring: {REPO}")
        print(f"{'='*80}")

        try:
            params = {
                "state": "all",
                "per_page": 100,
                "sort": "updated",
                "direction": "desc",
            }

            # Fetch issues for the current repository
            response = requests.get(
                f"https://api.github.com/repos/{REPO}/issues",
                headers=headers,
                params=params,
                timeout=10,
            )

            if response.status_code != 200:
                print(f"[{now}] ⚠️ GitHub API Error {response.status_code} for {REPO}")
                time.sleep(INTERVAL)
                continue

            issues = [i for i in response.json() if "pull_request" not in i]
            print(
                f"[{now}] 📦 Retrieved {len(issues)} issues (excluding PRs) from {REPO}"
            )

            # If repo returns nothing → immediately switch
            if not issues:
                print(
                    f"[{now}] ⚙️ No issues found in {REPO}, moving to next repository."
                )
                REPO = next_repo(REPO)
                print(f"[{now}] 🌍 Now monitoring repository: {REPO}")
                time.sleep(5)
                continue

            new_count = 0

            for issue in issues:
                issue_id = issue["id"]
                checksum = calculate_issue_checksum(issue)
                already_processed, needs_update = is_issue_already_processed(
                    issue_id, checksum
                )

                if already_processed and not needs_update:
                    continue  # skip if no change

                enriched = extract_and_enrich_issue(issue)
                if enriched:
                    producer.produce(
                        topic=TOPIC,
                        key=str(issue_id),
                        value=json.dumps(enriched).encode("utf-8"),
                        callback=delivery_report,
                    )
                    producer.poll(0)
                    mark_issue_as_processed(issue, checksum)
                    new_count += 1

                    print(
                        f"[{now}] 🚀 Sent: {enriched['label'].upper():12} | "
                        f"{enriched['repository']:15} | "
                        f"{enriched['title'][:60]}"
                    )

            producer.flush()

            if new_count == 0:
                no_new_counter += 1
                print(f"[{now}] 💡 No new issues in {REPO} (idle {no_new_counter}x)")

                # Switch after 3 consecutive idle rounds
                if no_new_counter >= 3:
                    REPO = next_repo(REPO)
                    print(f"[{now}] 🔁 Switching to next repo: {REPO}")
                    no_new_counter = 0
                    print(f"[{now}] 🌍 Now monitoring repository: {REPO}")
            else:
                no_new_counter = 0
                print(f"[{now}] ✅ {new_count} new/updated issues streamed to Kafka.\n")

        except Exception as e:
            print(f"[{now}] ❌ Exception: {e}")

        print(f"[INFO] Sleeping for {INTERVAL} seconds before next check...\n")
        time.sleep(INTERVAL)


if __name__ == "__main__":
    try:
        init_state_db()

        # 🧩 NORMAL EXECUTION (real GitHub mode)
        if BACKFILL:
            print("🕓 Running in BACKFILL mode (one-time historical load)...")
            main()
            print("✅ Backfill complete. Switching to STREAMING mode...\n")
            BACKFILL = False  # disable it after the first pass
            stream_issues_forever()
        else:
            print("🚀 Running in STREAMING mode...")
            stream_issues_forever()

    except KeyboardInterrupt:
        print("\n[INFO] Shutting down producer gracefully...")
        producer.flush()
        print("[OK] Producer stopped gracefully")
