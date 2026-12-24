"""원준노래방 공식 브랜드곡 무작위 검색.

data/songs.json에서 곡 하나를 무작위로 골라 검색 링크를 만들고
results/latest.json 과 results/history.jsonl 에 기록한다.
"""
import json
import random
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.parse import quote_plus

ROOT = Path(__file__).resolve().parent
KST = timezone(timedelta(hours=9))

def main():
    data = json.loads((ROOT / "data" / "songs.json").read_text(encoding="utf-8"))
    songs = data["songs"]
    song = random.choice(songs)
    query = f"원준노래방 {song['artist']} {song['title']}".strip()
    result = {
        "searched_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "brand": data.get("brand", "원준노래방"),
        "song": song,
        "query": query,
        "search_urls": {
            "google": "https://www.google.com/search?q=" + quote_plus(query),
            "youtube": "https://www.youtube.com/results?search_query=" + quote_plus(query),
        },
    }
    out = ROOT / "results"
    out.mkdir(exist_ok=True)
    (out / "latest.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    with (out / "history.jsonl").open("a", encoding="utf-8") as f:
        f.write(json.dumps(result, ensure_ascii=False) + "\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))

if __name__ == "__main__":
    main()
