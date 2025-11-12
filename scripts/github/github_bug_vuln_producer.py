import os, re, json, time, requests
from datetime import datetime
from confluent_kafka import Producer

# --- CONFIG ---
REPO = "psf/requests"  # Use a repo with many issues
KAFKA_BROKER = "kafka:9092"
TOPIC = "bug-vuln-issues"
TOKEN = os.getenv("GITHUB_TOKEN")
INTERVAL = 5  # seconds between API calls

print("=" * 80)
print(f"[INIT] GitHub -> Kafka producer started for repository: {REPO}")
print(f"[INFO] Target Kafka broker: {KAFKA_BROKER}, topic: {TOPIC}")
print("=" * 80)

# --- SETUP PRODUCER ---
try:
    producer = Producer(
        {"bootstrap.servers": KAFKA_BROKER, "acks": "all", "retries": 3}
    )
    print("[OK] Kafka producer initialized successfully")
except Exception as e:
    print(f"[ERROR] Kafka connection failed: {e}")
    exit(1)

# --- AUTH HEADERS ---
headers = {"Accept": "application/vnd.github.v3+json"}
if TOKEN:
    headers["Authorization"] = f"token {TOKEN}"
else:
    print(
        "[WARN] No GitHub token found in environment variable GITHUB_TOKEN (you may hit rate limits)"
    )


# --- CLASSIFICATION ---
def classify_issue(title, body):
    text = f"{title} {body}".lower()
    if re.search(r"(injection|xss|overflow|exploit|vulnerab|csrf|security)", text):
        return "vulnerability", "high"
    elif re.search(r"(error|crash|fail|exception|bug|broken|not work|traceback)", text):
        return "bug", "medium"
    else:
        return None, None


# --- DELIVERY REPORT ---
def delivery_report(err, msg):
    if err is not None:
        print(f"[ERROR] Delivery failed for record {msg.key()}: {err}")
    else:
        print(
            f"[OK] Delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}"
        )


# --- MAIN LOOP ---
while True:
    print("\n--- Fetching GitHub issues ---")
    url = f"https://api.github.com/repos/{REPO}/issues"
    params = {"state": "all", "per_page": 30}
    try:
        response = requests.get(url, headers=headers, params=params)
    except Exception as e:
        print(f"[ERROR] Network failure: {e}")
        time.sleep(INTERVAL)
        continue

    print(f"[HTTP] GET {response.url} -> Status {response.status_code}")

    if response.status_code != 200:
        print(
            f"[ERROR] GitHub API returned {response.status_code}: {response.text[:200]}"
        )
        time.sleep(INTERVAL)
        continue

    issues = [i for i in response.json() if "pull_request" not in i]
    print(f"[INFO] Retrieved {len(issues)} raw issues")

    count_sent = 0
    for issue in issues:
        title = issue.get("title", "")
        body = issue.get("body", "")
        label, severity = classify_issue(title, body)
        if not label:
            continue

        data = {
            "id": str(issue["id"]),
            "repository": REPO,
            "title": title,
            "body": body,
            "label": label,
            "severity": severity,
            "url": issue["html_url"],
        }

        try:
            producer.produce(
                topic=TOPIC,
                key=str(issue["id"]),
                value=json.dumps(data).encode("utf-8"),
                callback=delivery_report,
            )
            producer.poll(0)
            count_sent += 1
            print(f"[SEND] {label.upper():14} | {severity:6} | {title[:60]}")
        except Exception as e:
            print(f"[ERROR] Kafka send failed: {e}")

    producer.flush()
    print(
        f"[SUMMARY] Sent {count_sent} records to Kafka topic '{TOPIC}' at {datetime.utcnow().isoformat()}Z"
    )
    print("=" * 80)
    time.sleep(INTERVAL)
