import feedparser
import json
import os
import time
from datetime import datetime

feeds = {
    "bbc": "http://feeds.bbci.co.uk/news/rss.xml",
    "cnn": "http://rss.cnn.com/rss/edition.rss",
    "aljazeera": "https://www.aljazeera.com/xml/rss/all.xml",
    "nytimes": "https://rss.nytimes.com/services/xml/rss/nyt/HomePage.xml",
    "guardian": "https://www.theguardian.com/world/rss",
}

out_dir = "data/stream"
os.makedirs(out_dir, exist_ok=True)


def fetch_batch():
    rows = []
    for name, url in feeds.items():
        parsed = feedparser.parse(url)
        for entry in parsed.entries[:25]:
            rows.append({
                "source": name,
                "title": entry.get("title", ""),
                "link": entry.get("link", ""),
                "published": entry.get("published", ""),
                "timestamp": datetime.utcnow().isoformat()
            })
    path = os.path.join(out_dir, f"batch_{int(time.time())}.json")
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
    print(f"wrote {len(rows)} headlines to {path}")


if __name__ == "__main__":
    while True:
        try:
            fetch_batch()
        except Exception as e:
            print("ingest error:", e)
        time.sleep(20)
