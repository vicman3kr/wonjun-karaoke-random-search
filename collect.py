#!/usr/bin/env python3
"""원준노래방 서버 무작위 검색 수집기.

공식 6개 브랜드(금영KY, TJ태진, 은성, 뮤즈온라인/MoPlay, JW노래방,
원곡노래방)를 무작위 질의로 Piped/Invidious 공개 인스턴스에서 검색해
곡 후보(videoId, 제목, 채널)를 data/candidates.json 에 누적·중복 제거한다.

표준 라이브러리만 사용한다. GitHub Actions에서 매시간 실행되는 것을
전제로 하며, 로컬에서도 그대로 실행할 수 있다.

환경변수:
  QUERIES_PER_BRAND  브랜드당 질의 수 (기본 12)
  MAX_CANDIDATES     후보 보관 상한 (기본 50000, 넘으면 오래된 것부터 제거)
                     곡당 약 220바이트라 5만 곡이면 파일이 약 11MB다.
                     노래방이 시작할 때 이 파일을 통째로 받으므로,
                     기기 다운로드·파싱 부담을 고려한 최대치다.
  CANDIDATES_PATH    출력 파일 경로 (기본: 스크립트 옆 data/candidates.json)
  CHOSUNG_PATH       초성 사전 파일 경로 (기본: 후보 파일 옆 chosung.json)
  EMBED_CHECK_LIMIT  한 번 실행에서 임베드 확인할 곡 수 상한 (기본 1000)
  EMBED_WORKERS      임베드 확인 동시 요청 수 (기본 8)

임베드 확인: YouTube oEmbed 응답으로 판정한다. 200이면 임베드 가능
(embed=true), 401/403이면 소유자가 임베드를 막은 곡(embed=false),
404면 삭제·비공개(embed=false, embedStatus=404). 그 외 오류는
미확인으로 남겨 다음 실행에서 다시 확인한다. 임베드 불가 곡도 지우지
않고 표시만 한다 — 노래방이 외부재생 후보로 쓸 수 있기 때문이다.
썸네일 존재 여부와 Invidious 스트림 목록은 임베드 불가 곡에서도
나와서 재생 가능 신호로 쓰지 않는다(실측 확인).

제목정리: 수집 때마다 후보 제목에서 브랜드 표시를 떼고 제목(songTitle)과
가수(artist)를 나눠 candidates.json에 함께 저장하고, 중복을 뺀
제목·가수 목록을 data/chosung.json 초성 사전으로 자동 생성한다.
노래방 본체는 이 사전을 받아 초성검색 확장에 쓴다.
"""
import concurrent.futures
import json
import os
import random
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

# 노래방 본체와 같은 검색 소스(+여분 Piped 1곳). 질의마다 시작 소스를
# 돌려가며 써서 한 인스턴스에 부하가 몰리지 않게 한다.
SOURCES = [
    ("piped", "https://api.piped.private.coffee"),
    ("piped", "https://pipedapi.ducks.party"),
    ("piped", "https://pipedapi.leptons.xyz"),
    ("invidious", "https://yt.chocolatemoo53.com"),
]

BRANDS = [
    {
        "key": "ky",
        "label": "금영KY",
        "suffixes": ["금영노래방"],
        "num": "KY",
        "pattern": re.compile(r"금영\s*노래방|KY\s*노래방|KY\s*Karaoke|\bKY\.?\s*\d{3,}\b", re.I),
        "channel_exact": re.compile(r"^\s*(KY|금영노래방)\s*$", re.I),
    },
    {
        "key": "tj",
        "label": "TJ태진",
        "suffixes": ["TJ노래방", "태진노래방"],
        "num": "TJ",
        "pattern": re.compile(r"태진\s*노래방|TJ\s*노래방|TJ\s*Karaoke|\bTJ\.?\s*\d{3,}\b", re.I),
        "channel_exact": re.compile(r"^\s*(TJ|태진노래방|TJ노래방)\s*$", re.I),
    },
    {
        "key": "eunseong",
        "label": "은성",
        "suffixes": ["은성노래방", "은성반주기"],
        "pattern": re.compile(r"은성\s*(노래방|반주기)"),
    },
    {
        "key": "muse",
        "label": "뮤즈온라인/MoPlay",
        "suffixes": ["뮤즈온라인", "MoPlay노래방"],
        "pattern": re.compile(r"뮤즈온라인|moplay", re.I),
    },
    {
        "key": "jw",
        "label": "JW노래방",
        "suffixes": ["JW노래방", "JW Karaoke"],
        "pattern": re.compile(r"jw\s*(노래방|karaoke)|jwplay", re.I),
    },
    {
        "key": "original",
        "label": "원곡노래방",
        # 따옴표 없이는 "원곡" 일반 영상이 대부분이라 브랜드 질의를 고정한다.
        "suffixes": ['"원곡노래방"'],
        "pattern": re.compile(r"원곡\s*노래방"),
    },
]

# 노래방 본체 isBannedChannelSong 과 같은 제외 목록.
BANNED = [
    "라이브데일리싱어", "livedailysinger",
    "폴스타", "polstar",
    "김꼬룡", "kimkkoryong",
    "tj노래방라운지", "tjkaraokelounge",
]

WORDS = [
    "사랑", "이별", "그리움", "추억", "눈물", "행복", "인생", "청춘", "밤", "별",
    "달", "바람", "비", "눈", "봄", "여름", "가을", "겨울", "바다", "산",
    "강", "고향", "엄마", "아버지", "친구", "연인", "그대", "당신", "마음", "꿈",
    "희망", "세월", "시간", "약속", "미소", "노래", "춤", "술", "잔", "꽃",
    "장미", "백합", "동백", "벚꽃", "단풍", "노을", "새벽", "황혼", "아침", "저녁",
    "하늘", "구름", "햇살", "그림자", "향기", "소리", "목소리", "기억", "망각", "운명",
    "인연", "재회", "작별", "귀향", "여행", "길", "다리", "역", "항구", "섬",
    "마을", "도시", "거리", "창문", "문", "방", "집", "창가", "골목", "시장",
    "학교", "졸업", "입학", "군대", "전역", "결혼", "축하", "생일", "감사", "미안",
    "용서", "고백", "청혼", "키스", "포옹", "손", "눈빛", "미련", "후회", "그리워",
    "보고싶다", "사랑해", "좋아해", "행복해", "슬퍼", "외로워", "쓸쓸", "쓸쓸해", "아파", "힘들",
    "지쳐", "웃어", "울어", "춤춰", "노래해", "트로트", "발라드", "댄스", "힙합", "록",
    "재즈", "포크", "7080", "8090", "최신곡", "인기곡", "명곡", "애창곡", "남자키", "여자키",
    "원키", "듀엣", "합창", "어린이", "동요", "찬송", "군가", "민요", "타령", "아리랑",
    "봄날", "여름밤", "가을밤", "겨울밤", "첫사랑", "짝사랑", "옛사랑", "새사랑", "진짜사랑", "가짜사랑",
    "사랑이야기", "이별이야기",
]

VIDEO_ID_RE = re.compile(r"^[\w-]{11}$")
USER_AGENT = "wonjun-karaoke-random-search/1.0 (+https://github.com/vicman3kr/wonjun-karaoke-random-search)"


def is_banned(title, channel):
    compact = re.sub(r"[^0-9a-z가-힣]", "", (title + " " + channel).lower())
    return any(b in compact for b in BANNED)


def detect_brand(title, channel):
    text = title + " " + channel
    for brand in BRANDS:
        if brand["pattern"].search(text):
            return brand["key"]
        exact = brand.get("channel_exact")
        if exact and exact.match(channel or ""):
            return brand["key"]
    return None


# --- 제목·가수 정리 -------------------------------------------------------
# 브랜드별 제목 표기 순서가 다르다(실측):
#   금영/TJ/은성/JW: "제목 - 가수" (JW는 "제목 / 가수 / JW Karaoke")
#   뮤즈온라인/원곡노래방: "가수 - 제목"
ARTIST_FIRST_BRANDS = {"muse", "original"}

# 구간 자체가 브랜드·잡음이라 제목/가수가 될 수 없는 것들.
NOISE_SEG_RE = re.compile(
    r"^(?:ky|tj|jw|ky\s*karaoke|tj\s*karaoke|jw\s*karaoke|jwplay|"
    r"금영\s*노래방|태진\s*노래방|tj\s*노래방|jw\s*노래방|은성\s*(?:노래방|반주기)|"
    r"뮤즈온라인|모플레이|moplay|원곡\s*노래방|노래방|가라오케|karaoke|"
    r"멜로디\s*제거|mr|ar|가사|반주|반주곡|원음|lyrics?|official|공식|"
    r"남자키|여자키|남키|여키|원키|키\s*[+-]?\d+|[+-]\d+\s*키|"
    r"(?:ky|tj)\.?\s*\d+|ost|mv)$",
    re.I,
)
# 가수 자리에 와도 실제 가수가 아닌 분류어.
GENERIC_ARTIST_RE = re.compile(
    r"^(?:동요|어린이\s*동요|jw\s*동요|만화\s*주제곡|주제곡|찬송가|개편\s*찬송가\s*\d*\s*장?|"
    r"민요|군가|합창|듀엣|mr|가사|반주)$",
    re.I,
)
BRACKET_RE = re.compile(r"\[[^\]]*\]|\([^)]*\)|【[^】]*】|《[^》]*》|<[^>]*>")
SEG_SPLIT_RE = re.compile(r"\s+[-–—|/·:;~ㅣ]\s+|\s*[-–—|]\s+|\s+/\s+")


def _clean_seg(seg):
    seg = seg.strip(" \t\r\n*_·-–—|/.,'\"“”‘’")
    # 구간 안에 남은 브랜드·잡음 꼬리 제거 (예: "조용필 노래방",
    # "원곡노래방 Karaoke MR 가사"처럼 겹친 꼬리도 반복해서 뗀다)
    for _ in range(5):
        new = re.sub(
            r"\s*(?:원곡\s*노래방|금영\s*노래방|태진\s*노래방|tj\s*노래방|"
            r"노래방|가라오케|karaoke|금영|태진|반주곡?|멜로디\s*제거|"
            r"가사|lyrics?|원음|mr|ar)\s*$",
            "", seg, flags=re.I,
        ).strip()
        if new == seg:
            break
        seg = new
    return seg.strip(" \t*_·-–—|/.,'\"“”‘’")


def parse_title_artist(title, channel, brand):
    """후보 제목에서 브랜드 표시를 떼고 (제목, 가수)를 나눈다.

    괄호 안은 브랜드·곡번호·피처링·버전 표시가 대부분이라 통째로 뺀다.
    가수를 못 찾으면 가수는 빈 문자열이다.
    """
    t = BRACKET_RE.sub(" ", str(title or ""))
    t = re.sub(r"\b(?:ky|tj)\.?\s*\d{3,}\b", " ", t, flags=re.I)
    t = re.sub(r"곡번호\s*:?\s*\d+", " ", t)
    t = re.sub(r"#\S+", " ", t)  # 해시태그는 제목이 아니다
    t = re.sub(r"\s+", " ", t).strip()
    # "금영노래방 반주곡 가수 - 제목" 같은 비공식 표기는 가수가 앞이다
    m = re.match(r"^(?:금영|태진|tj)\s*노래방\s*반주곡\s+(.+?)\s*[-–—]\s*(.+)$", t, re.I)
    if m:
        return _clean_seg(m.group(2))[:80], _clean_seg(m.group(1))[:40]
    segs = []
    for part in SEG_SPLIT_RE.split(t):
        seg = _clean_seg(part)
        if not seg or NOISE_SEG_RE.match(seg):
            continue
        if seg not in segs:
            segs.append(seg)
    if not segs:
        return "", ""
    if len(segs) == 1:
        song_title, artist = segs[0], ""
    elif brand in ARTIST_FIRST_BRANDS:
        artist, song_title = segs[0], " - ".join(segs[1:])
    else:
        song_title, artist = segs[0], segs[1]
    # "#2키내림 제목"처럼 키 표시가 제목 앞에 붙은 경우
    song_title = re.sub(r"^[+-]?\d+\s*키\s*(?:내림|올림|다운|업)?\s+", "", song_title).strip()
    # "조용필 7집 사랑하기 때문에"처럼 앨범 표시가 제목 앞에 붙은 경우
    m = re.match(r"^.+?\s+\d+\s*집\.?\s+(.+)$", song_title)
    if m:
        song_title = m.group(1).strip()
    # 제목 앞에 가수 이름이 다시 붙어 있으면 뗀다
    if artist and song_title.startswith(artist + " "):
        song_title = song_title[len(artist):].strip()
    artist = re.sub(r"\s+노래$", "", artist).strip()
    if GENERIC_ARTIST_RE.match(artist) or NOISE_SEG_RE.match(artist):
        artist = ""
    if len(artist) > 40:
        artist = artist[:40].rstrip()
    return song_title[:80].strip(), artist


CHO = "ㄱㄲㄴㄷㄸㄹㅁㅂㅃㅅㅆㅇㅈㅉㅊㅋㅌㅍㅎ"


def chosung_of(text):
    out = []
    for ch in str(text or ""):
        code = ord(ch) - 0xAC00
        if 0 <= code < 11172:
            out.append(CHO[code // 588])
        elif ch.isalnum():
            out.append(ch.lower())
    return "".join(out)


def build_chosung_entries(rows):
    """제목·가수 중복을 뺀 초성 사전 항목 [제목, 가수] 목록."""
    seen = {}
    for row in rows:
        song_title = (row.get("songTitle") or "").strip()
        artist = (row.get("artist") or "").strip()
        if not song_title:
            continue
        if len(chosung_of(song_title)) < 2 and len(chosung_of(artist)) < 2:
            continue
        seen[(song_title, artist)] = [song_title, artist]
    return sorted(seen.values(), key=lambda e: (e[0], e[1]))


def pick_query(rng, brand):
    suffix = rng.choice(brand["suffixes"])
    r = rng.random()
    if r < 0.15 and brand.get("num"):
        return "%s %d %s" % (brand["num"], rng.randint(10000, 89999), suffix)
    if r < 0.7:
        return "%s %s %s" % (rng.choice(WORDS), rng.choice(WORDS), suffix)
    return "%s %s" % (rng.choice(WORDS), suffix)


def fetch_json(url, timeout=10):
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def parse_items(kind, data):
    items = []
    if kind == "invidious":
        for it in data if isinstance(data, list) else []:
            if not isinstance(it, dict) or it.get("type") != "video":
                continue
            items.append({
                "id": it.get("videoId"),
                "title": it.get("title") or "",
                "channel": it.get("author") or "",
                "duration": it.get("lengthSeconds"),
            })
    else:
        for it in (data or {}).get("items") or []:
            if not isinstance(it, dict):
                continue
            m = re.search(r"[?&]v=([\w-]{11})", it.get("url") or "")
            items.append({
                "id": m.group(1) if m else None,
                "title": it.get("title") or "",
                "channel": it.get("uploaderName") or "",
                "duration": it.get("duration"),
            })
    return items


def search(rng, query, start_idx):
    """소스를 돌려가며 시도해 첫 성공 결과를 반환. (items, source_label)"""
    enc = urllib.parse.quote(query)
    for step in range(len(SOURCES)):
        kind, base = SOURCES[(start_idx + step) % len(SOURCES)]
        if kind == "invidious":
            url = base + "/api/v1/search?type=video&q=" + enc
        else:
            url = base + "/search?filter=videos&q=" + enc
        try:
            data = fetch_json(url)
        except Exception as exc:  # 인스턴스 다운·차단·타임아웃은 다음 소스로
            print("  ! %s 실패 (%s)" % (base, exc), file=sys.stderr)
            continue
        items = parse_items(kind, data)
        if items:
            # Piped는 절반쯤 다음 페이지까지 이어서 더 모은다.
            if kind == "piped" and isinstance(data, dict) and data.get("nextpage") and rng.random() < 0.5:
                try:
                    nxt = fetch_json(
                        base + "/nextpage/search?nextpage="
                        + urllib.parse.quote(str(data["nextpage"]))
                        + "&filter=videos&q=" + enc
                    )
                    items += parse_items(kind, nxt)
                except Exception:
                    pass
            return items, base
    return [], None


def check_embed(vid):
    """oEmbed로 임베드 가능 여부 확인. (True/False/None, HTTP 상태)"""
    url = "https://www.youtube.com/oembed?" + urllib.parse.urlencode({
        "url": "https://www.youtube.com/watch?v=" + vid,
        "format": "json",
    })
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=8) as resp:
            resp.read()
            return True, resp.status
    except urllib.error.HTTPError as exc:
        if exc.code in (401, 403, 404):
            return False, exc.code
        return None, exc.code
    except Exception:
        return None, None


def check_embeds(existing, rng, limit, workers, now_dt):
    """미확인 곡부터, 그다음 7일 넘게 지난 확인을 다시 확인한다."""
    if limit <= 0:
        return 0, 0, 0
    unchecked = [r for r in existing.values() if "embed" not in r]
    rng.shuffle(unchecked)  # 브랜드가 한쪽으로 몰리지 않게
    stale_before = (now_dt - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
    stale = sorted(
        (r for r in existing.values()
         if "embed" in r and (r.get("embedCheckedAt") or "") < stale_before),
        key=lambda r: r.get("embedCheckedAt") or "",
    )
    targets = (unchecked + stale)[:limit]
    if not targets:
        return 0, 0, 0
    now = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    ok = blocked = unknown = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        results = pool.map(lambda r: (r, check_embed(r["id"])), targets)
        for row, (embed, status) in results:
            if embed is None:
                unknown += 1
                continue
            row["embed"] = embed
            row["embedStatus"] = status
            row["embedCheckedAt"] = now
            if embed:
                ok += 1
            else:
                blocked += 1
    return ok, blocked, unknown


def load_existing(path):
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    rows = data.get("candidates") if isinstance(data, dict) else data
    out = {}
    for row in rows or []:
        if isinstance(row, dict) and VIDEO_ID_RE.match(str(row.get("id") or "")):
            out[row["id"]] = row
    return out


def main():
    rng = random.Random()
    queries_per_brand = int(os.environ.get("QUERIES_PER_BRAND", "12"))
    max_candidates = int(os.environ.get("MAX_CANDIDATES", "50000"))
    out_path = Path(os.environ.get(
        "CANDIDATES_PATH",
        str(Path(__file__).resolve().parent / "data" / "candidates.json"),
    ))

    existing = load_existing(out_path)
    before = len(existing)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    added = 0
    source_cursor = rng.randrange(len(SOURCES))

    brands = BRANDS[:]
    rng.shuffle(brands)
    for brand in brands:
        brand_added = 0
        for _ in range(queries_per_brand):
            query = pick_query(rng, brand)
            items, source = search(rng, query, source_cursor)
            source_cursor += 1
            for it in items:
                vid = it["id"]
                if not vid or not VIDEO_ID_RE.match(vid) or vid in existing:
                    continue
                title = str(it["title"]).strip()[:200]
                channel = str(it["channel"]).strip()[:100]
                if not title or is_banned(title, channel):
                    continue
                detected = detect_brand(title, channel)
                if not detected:
                    continue
                dur = it["duration"]
                if isinstance(dur, (int, float)) and dur and not (45 <= dur <= 720):
                    continue
                existing[vid] = {
                    "id": vid,
                    "title": title,
                    "channel": channel,
                    "brand": detected,
                    "duration": int(dur) if isinstance(dur, (int, float)) and dur else None,
                    "addedAt": now,
                }
                added += 1
                brand_added += 1
            time.sleep(0.3)  # 공개 인스턴스 예의상 간격
        print("%s: +%d곡" % (brand["label"], brand_added))

    embed_limit = int(os.environ.get("EMBED_CHECK_LIMIT", "1000"))
    embed_workers = int(os.environ.get("EMBED_WORKERS", "8"))
    e_ok, e_blocked, e_unknown = check_embeds(
        existing, rng, embed_limit, embed_workers, datetime.now(timezone.utc))
    print("임베드 확인: 가능 %d, 불가 %d, 미확인(오류) %d" % (e_ok, e_blocked, e_unknown))

    rows = sorted(existing.values(), key=lambda r: r.get("addedAt") or "")
    if len(rows) > max_candidates:
        rows = rows[-max_candidates:]

    # 제목·가수 정리: 기존 후보까지 매번 다시 나눠 규칙 개선이 전체에 반영된다.
    for row in rows:
        song_title, artist = parse_title_artist(
            row.get("title"), row.get("channel"), row.get("brand"))
        row["songTitle"] = song_title
        row["artist"] = artist
    titled = sum(1 for r in rows if r.get("songTitle"))
    with_artist = sum(1 for r in rows if r.get("artist"))

    payload = {
        "updatedAt": now,
        "count": len(rows),
        "embeddable": sum(1 for r in rows if r.get("embed") is True),
        "embedBlocked": sum(1 for r in rows if r.get("embed") is False),
        "embedUnknown": sum(1 for r in rows if "embed" not in r),
        "titled": titled,
        "withArtist": with_artist,
        "candidates": rows,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    tmp.replace(out_path)

    # 초성 사전: 제목·가수 중복을 뺀 [제목, 가수] 목록을 따로 자동 생성한다.
    entries = build_chosung_entries(rows)
    chosung_path = Path(os.environ.get(
        "CHOSUNG_PATH", str(out_path.parent / "chosung.json")))
    chosung_payload = {
        "updatedAt": now,
        "count": len(entries),
        "entries": entries,
    }
    chosung_path.parent.mkdir(parents=True, exist_ok=True)
    ctmp = chosung_path.with_suffix(".json.tmp")
    ctmp.write_text(
        json.dumps(chosung_payload, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8")
    ctmp.replace(chosung_path)
    print("제목정리: 제목 %d곡, 가수까지 %d곡, 초성 사전 %d항목 -> %s"
          % (titled, with_artist, len(entries), chosung_path))
    print("총 %d곡 (기존 %d + 신규 %d), 임베드 가능 %d / 불가 %d / 미확인 %d -> %s"
          % (len(rows), before, added, payload["embeddable"],
             payload["embedBlocked"], payload["embedUnknown"], out_path))
    return 0


if __name__ == "__main__":
    sys.exit(main())
