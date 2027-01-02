#!/usr/bin/env python3
"""원준노래방 서버 무작위 검색 수집기.

공식 6개 브랜드(금영KY, TJ태진, 은성, 뮤즈온라인/MoPlay, JW노래방,
원곡노래방)를 무작위 질의로 Piped/Invidious 공개 인스턴스에서 검색해
곡 후보(videoId, 제목, 채널)를 data/candidates.json 에 누적·중복 제거한다.

표준 라이브러리만 사용한다. GitHub Actions에서 15분마다 실행되는 것을
전제로 하며, 로컬에서도 그대로 실행할 수 있다. 검색은 병렬로 돌리고,
죽은 검색 소스는 그 실행 동안 건너뛰어 한 소스의 장애가 전체 수집을
늦추지 않게 한다.

환경변수:
  QUERIES_PER_BRAND  브랜드당 질의 수 (기본 36, 15분마다 실행)
  SEARCH_WORKERS     검색 동시 요청 수 (기본 6)
  MAX_CANDIDATES     후보 보관 상한 (기본 150000, 넘으면 오래된 것부터 제거)
                     후보는 압축 배열 형식(format=2)으로 저장해 곡당
                     약 150바이트라 8만 곡이어도 파일이 약 12MB다.
                     노래방은 첫 화면 뒤 유휴 시간에 받고, 이미 아는
                     곡은 빼고 검증 대기열도 상한을 둬 기기 부담을 줄인다.
  CANDIDATES_PATH    출력 파일 경로 (기본: 스크립트 옆 data/candidates.json)
  CHOSUNG_PATH       초성 사전 파일 경로 (기본: 후보 파일 옆 chosung.json)
  EMBED_CHECK_LIMIT  한 번 실행에서 임베드 확인할 곡 수 상한 (기본 4000)
  EMBED_WORKERS      임베드 확인 동시 요청 수 (기본 24)
  POPULAR_PATH       인기곡 차트 파일 경로 (기본: 후보 파일 옆 popular.json)
  POPULAR_LIMIT      인기곡 목록에 담을 곡 수 상한 (기본 48)
  POPULAR_CHART      0이면 TJ 차트 갱신을 건너뜀 (기본 1)
  POPULAR_FORCE      1이면 오늘 이미 갱신했어도 차트를 다시 만듦 (기본 0)

임베드 확인: YouTube oEmbed 응답으로 판정한다. 200이면 임베드 가능
(embed=true), 401/403이면 소유자가 임베드를 막은 곡(embed=false),
404면 삭제·비공개로 보고 후보에서 지운다(외부 앱에서도 재생할 수
없으므로 외부재생 후보로도 쓸 수 없다. 다시 공개되면 검색 수집이
새로 찾아낸다). 그 외 오류는 미확인으로 남겨 다음 실행에서 다시
확인한다. 임베드만 막힌 곡(401/403)은 지우지 않고 표시만 한다 —
노래방이 외부재생 후보로 쓸 수 있기 때문이다.
썸네일 존재 여부와 Invidious 스트림 목록은 임베드 불가 곡에서도
나와서 재생 가능 신호로 쓰지 않는다(실측 확인).

제목정리: 수집 때마다 후보 제목에서 브랜드 표시를 떼고 제목(songTitle)과
가수(artist)를 나눠 candidates.json에 함께 저장하고, 중복을 뺀
제목·가수 목록을 data/chosung.json 초성 사전으로 자동 생성한다.
노래방 본체는 이 사전을 받아 초성검색 확장에 쓴다.

인기곡 차트: 곡 후보 수집은 매시간이지만 차트는 매일 한 번만
갱신한다. 한국 날짜가 바뀐 뒤 첫 수집에서만 TJ미디어 공식
TOP100 차트(당월 1일~오늘, tjmedia.com/chart/top100 가 쓰는 공개
API)를 받아, 순위대로 후보 곡과 맞춰 data/popular.json 을 자동
생성하고, 그날 나머지 수집에서는 기존 파일을 그대로 둔다. 노래방
본체는 이 파일을 받아 인기곡 목록을 차트 순위로 갱신한다. 차트
받기에 실패하면 기존 popular.json 을 그대로 두고 다음 수집에서
다시 시도한다(성공할 때까지는 그날의 한 번으로 치지 않는다).
"""
import concurrent.futures
import json
import os
import random
import re
import sys
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

# 노래방 본체와 같은 검색 소스(+여분 Piped 1곳). 질의마다 시작 소스를
# 돌려가며 써서 한 인스턴스에 부하가 몰리지 않게 한다.
SOURCES = [
    ("piped", "https://api.piped.private.coffee"),
    ("invidious", "https://yt.chocolatemoo53.com"),
    ("piped", "https://pipedapi.ducks.party"),
    ("piped", "https://pipedapi.leptons.xyz"),
    ("piped", "https://pipedapi.kavin.rocks"),
    ("piped", "https://api.piped.video"),
    ("invidious", "https://invidious.tiekoetter.com"),
]
# 소스별 연속 실패 횟수. 2번 연속 실패하면 그 실행에서는 건너뛴다.
# 죽은 소스를 질의마다 다시 두드리면 타임아웃만 쌓여 수집이 몇 배로
# 느려진다(실측: 소스 4곳 중 2곳이 502인 상태에서 72개 질의가
# 2분 넘게 끝나지 않음). 다음 실행에서는 다시 시도하므로 소스가
# 살아나면 자동으로 다시 쓰인다.
_source_failures = {}
_source_lock = threading.Lock()


def _source_dead(base):
    with _source_lock:
        return _source_failures.get(base, 0) >= 2


def _source_result(base, ok):
    with _source_lock:
        if ok:
            _source_failures[base] = 0
        else:
            _source_failures[base] = _source_failures.get(base, 0) + 1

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
        # 후순위 브랜드 SingKAR. 질의 6개.
        "key": "singkar",
        "label": "SingKAR",
        "suffixes": ["SingKAR노래방", "SingKAR"],
        "pattern": re.compile(r"sing\s*kar|싱카", re.I),
        "queries": 6,
        "secondary": True,
    },
    # 후순위 브랜드: 수집은 하되 질의를 적게 돌리고, 본체 전체 메뉴에서는
    # 우선 브랜드 뒤에 놓인다. 초성 사전에는 함께 들어간다.
    {
        "key": "joyful",
        "label": "조이풀가라오케",
        "suffixes": ["조이풀가라오케"],
        "pattern": re.compile(r"조이풀\s*가라오케"),
        "secondary": True,
    },
    {
        "key": "jjang",
        "label": "짱가라오케",
        "suffixes": ["짱가라오케"],
        "pattern": re.compile(r"짱\s*가라오케"),
        "secondary": True,
    },
    {
        "key": "magicsing",
        "label": "매직씽",
        "suffixes": ["매직씽노래방"],
        "pattern": re.compile(r"매직씽"),
        "secondary": True,
    },
    {
        "key": "singit",
        "label": "싱잇",
        "suffixes": ["싱잇노래방"],
        "pattern": re.compile(r"싱잇\s*노래방"),
        "secondary": True,
    },
    {
        "key": "lala",
        "label": "라라노래방",
        "suffixes": ["라라노래방"],
        "pattern": re.compile(r"라라\s*노래방"),
        "secondary": True,
    },
    {
        "key": "neongkul",
        "label": "넝쿨노래방",
        "suffixes": ["넝쿨노래방"],
        "pattern": re.compile(r"넝쿨\s*노래방"),
        "secondary": True,
    },
    {
        "key": "koke",
        "label": "KOKE노래방",
        "suffixes": ["KOKE노래방"],
        "pattern": re.compile(r"\bkoke\b", re.I),
        "secondary": True,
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
    "그리운", "보고픈", "잊지못해", "돌아와", "떠나지마", "기다릴게", "약속해", "영원히", "순간", "추억속",
    "첫눈", "첫비", "첫키스", "설렘", "두근", "심장", "눈물방울", "한숨", "미련없이", "후회없이",
    "인생길", "세월아", "청춘아", "고향길", "귀향길", "타향", "객지", "나그네", "방랑", "유랑",
    "술한잔", "막걸리", "소주", "맥주", "포장마차", "선술집", "밤거리", "새벽길", "달빛", "별빛",
    "장미꽃", "들꽃", "코스모스", "해바라기", "진달래", "철쭉", "목련", "라일락", "아카시아", "은행잎",
    "봄비", "여름비", "가을비", "겨울비", "소나기", "장마", "태풍", "눈보라", "서리", "얼음",
    "어머니", "아버지", "할머니", "할아버지", "아들", "딸", "형제", "자매", "가족", "식구",
    "군인", "병사", "전우", "휴가", "면회", "편지", "소포", "기차", "버스", "배",
    "1980", "1990", "2000", "7080가요", "8090가요", "트로트메들리", "성인가요", "전통가요", "신곡", "최신",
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
    r"뮤즈온라인|모플레이|moplay|원곡\s*노래방|sing\s*kar(?:\s*노래방)?|싱카(?:\s*노래방)?|sing\s*kar(?:\s*노래방)?|싱카(?:\s*노래방)?|조이풀\s*가라오케|짱\s*가라오케|매직씽(?:\s*노래방)?|싱잇(?:\s*노래방)?|라라\s*노래방|넝쿨\s*노래방|koke(?:\s*노래방)?|노래방|가라오케|karaoke|"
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
            r"\s*(?:원곡\s*노래방|금영\s*노래방|태진\s*노래방|tj\s*노래방|조이풀\s*가라오케|짱\s*가라오케|매직씽(?:\s*노래방)?|싱잇(?:\s*노래방)?|라라\s*노래방|넝쿨\s*노래방|koke(?:\s*노래방)?|"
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
    # "장윤정 /악보/MR"처럼 가수 뒤에 붙은 악보·MR·가사 꼬리 제거
    artist = re.split(r"\s*/\s*(?:악보|mr|가사|반주)", artist, flags=re.I)[0].strip()
    artist = re.sub(r"\s+노래$", "", artist).strip()
    # "금영노래방 미소를 띄우며..."처럼 제목 앞 브랜드 머리 제거
    song_title = re.sub(
        r"^(?:ky\s*)?(?:금영\s*노래방|태진\s*노래방|tj\s*노래방|은성\s*반주기)\s+",
        "", song_title, flags=re.I).strip()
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

# 가수 사전: 제목 칸에 이 이름이 정확히 들어가 있고 가수 칸이 사전에 없으면
# 제목·가수가 뒤바뀐 것으로 보고 맞바꾼다 (기기 사전과 같은 목록).
SINGER_NAMES = {
    "10cm", "2pm", "ABBA", "AKMU", "AOA", "Adele",
    "Aimyon", "Akina Nakamori", "Alicia Keys", "Andrea Bocelli", "Anzen Chitai", "Arashi",
    "Ariana Grande", "BABYMONSTER", "BLACKPINK", "BOYNEXTDOOR", "Backstreet Boys", "Bee Gees",
    "Beyonce", "Billie Eilish", "Billy Joel", "Bon Jovi", "Britney Spears", "Bruno Mars",
    "Bryan Adams", "Camila Cabello", "Carpenters", "Celine Dion", "Charlie Puth", "Coldplay",
    "Culture Club", "Demi Lovato", "Demis Roussos", "Diana Ross", "Donna Summer", "Drake",
    "Dua Lipa", "Duran Duran", "ENHYPEN", "EXID", "Eagles", "Ed Sheeran",
    "Elton John", "Elvis Presley", "Eminem", "Enrique Iglesias", "Eric Clapton", "Eurythmics",
    "Frank Sinatra", "Fujii Kaze", "G-Dragon", "Gen Hoshino", "George Michael", "ILLIT",
    "IU", "IVE", "Imagine Dragons", "Jason Mraz", "Jennifer Lopez", "John Legend",
    "Josh Groban", "Julio Iglesias", "Justin Bieber", "KISS OF LIFE", "Kenshi Yonezu", "Koji Tamaki",
    "LE SSERAFIM", "Lady Gaga", "Lana Del Rey", "Lionel Richie", "Madonna", "Mariah Carey",
    "Maroon 5", "Metallica", "Michael Bolton", "Michael Buble", "Michael Jackson", "Mika Nakashima",
    "Miley Cyrus", "Mr.Children", "NCT", "Namie Amuro", "Nana Mouskouri", "NewJeans",
    "Nirvana", "Norah Jones", "Oasis", "Official HIGE DANdism", "One Direction", "OneRepublic",
    "PSY", "Post Malone", "QWER", "Queen", "RIIZE", "Radiohead",
    "Richard Marx", "Ricky Martin", "Rihanna", "SEVENTEEN", "SG워너비", "Sam Smith",
    "Sarah Brightman", "Seiko Matsuda", "Selena Gomez", "Shakira", "Shawn Mendes", "Southern All Stars",
    "Spitz", "Stevie Wonder", "Stray Kids", "TWICE", "TWS", "Taylor Swift",
    "The Beatles", "The Weeknd", "Utada Hikaru", "Vaundy", "WOODZ", "Wham",
    "Whitney Houston", "YOASOBI", "ZEROBASEONE", "aespa", "aoa", "bts",
    "exid", "exo", "god", "itzy", "izi", "nct",
    "qwer", "sg워너비", "tws", "woodz", "가비엔제이", "갓세븐",
    "강다니엘", "강문경", "강진", "강태관", "강혜연", "거미",
    "거북이", "걸스데이", "검정치마", "경서", "골든차일드", "구창모",
    "국카스텐", "권은비", "권진아", "규현", "그레이", "금잔디",
    "기리보이", "길구봉구", "김건모", "김경호", "김광석", "김국환",
    "김나영", "김다현", "김동률", "김민기", "김민종", "김범룡",
    "김범수", "김사랑", "김상희", "김세정", "김세환", "김수찬",
    "김수철", "김수희", "김연우", "김연자", "김완선", "김용임",
    "김용필", "김윤아", "김의영", "김장훈", "김정구", "김정애",
    "김정호", "김종국", "김종서", "김중연", "김지애", "김진표",
    "김채원", "김추자", "김태우", "김필", "김현식", "김현정",
    "김현철", "김혜연", "김호중", "김흥국", "김희재", "나르샤",
    "나상도", "나얼", "나윤권", "나인뮤지스", "나카모리 아키나", "나카시마 미카",
    "나태주", "나훈아", "남승민", "남인수", "남일해", "남진",
    "너바나", "노라조", "노브레인", "녹색지대", "뉴이스트", "뉴진스",
    "닐로", "다비치", "다섯손가락", "다이나믹듀오", "다이애나 로스", "다이애나로스",
    "달샤벳", "더보이즈", "더콰이엇", "데이브레이크", "델리스파이스", "도끼",
    "도나 서머", "도나서머", "동방신기", "두아 리파", "두아리파", "듀란듀란",
    "듀스", "드리핀", "들국화", "디제이디오씨", "라디오헤드", "라이오넬 리치",
    "라이오넬리치", "라이즈", "럼블피쉬", "레드벨벳", "레이디 가가", "레이디가가",
    "레인보우", "로꼬", "로제", "로켓펀치", "룰라", "류원정",
    "류지광", "류진", "르세라핌", "리사", "리쌍", "리처드 막스",
    "리처드막스", "린", "릴보이", "마돈나", "마룬5", "마마무",
    "마야", "마이앤트메리", "마이진", "마이클 볼튼", "마이클 잭슨", "마이클볼튼",
    "마이클잭슨", "마츠다 세이코", "머라이어 캐리", "머라이어캐리", "먼데이키즈", "메탈리카",
    "멜로망스", "모모랜드", "몬스타엑스", "무룡", "문별", "문주란",
    "문희옥", "미스터 칠드런", "미쓰에이", "미야오", "민요", "민해경",
    "바닐라어쿠스틱", "바이브", "박구윤", "박남정", "박미경", "박민수",
    "박봄", "박상철", "박서진", "박완규", "박원", "박은옥",
    "박인희", "박일준", "박재란", "박재범", "박재정", "박재홍",
    "박정운", "박정현", "박지현", "박진영", "박현빈", "박혜경",
    "박효신", "방실이", "방탄소년단", "배수지", "배아현", "배일호",
    "배치기", "배호", "백난아", "백년설", "백두산", "백설희",
    "백스트리트 보이즈", "백스트리트보이즈", "백아연", "백예린", "백지영", "백현",
    "뱅크", "버벌진트", "버스커버스커", "버즈", "베이비몬스터", "베이비복스",
    "베이식", "변진섭", "별사랑", "보아", "보이넥스트도어", "본 조비",
    "본조비", "볼빨간사춘기", "봄여름가을겨울", "부활", "브라운아이드걸스", "브라운아이드소울",
    "브라운아이즈", "브라이언 아담스", "브라이언아담스", "브레이브걸스", "브로콜리너마저", "브루노 마스",
    "브루노마스", "브리트니 스피어스", "브리트니스피어스", "블락비", "블랙핑크", "비비",
    "비스트", "비욘세", "비원에이포", "비지스", "비투비", "비틀즈",
    "빅마마", "빅뱅", "빅스", "빈지노", "빌리", "빌리 아일리시",
    "빌리 조엘", "빌리아일리시", "빌리조엘", "빛과소금", "사랑과평화", "사이먼 앤 가펑클",
    "사이먼도미닉", "사이먼앤가펑클", "사잔 올스타즈", "산울림", "산이", "새소년",
    "샘 스미스", "샘김", "샘스미스", "샤이니", "서영은", "서유석",
    "서인영", "서지오", "서태지", "서태지와아이들", "선미", "선우정아",
    "설운도", "성시경", "세븐", "세븐틴", "셀린 디온", "셀린디온",
    "소녀시대", "소방차", "소유", "소찬휘", "소향", "손담비",
    "손태진", "손호영", "솔라", "솔리드", "송가인", "송골매",
    "송대관", "송창식", "수란", "슈퍼주니어", "슈프림팀", "슈화",
    "스윙스", "스탠딩에그", "스테이씨", "스트레이키즈", "스티비 원더", "스티비원더",
    "스피카", "스핏츠", "시나위", "신성우", "신승훈", "신용재",
    "신유", "신인선", "신중현", "신해철", "실리카겔", "심수봉",
    "싸이", "씨스타", "씨야", "씨엘", "아델", "아라시",
    "아리아나 그란데", "아리아나그란데", "아무로 나미에", "아바", "아스트로", "아웃사이더",
    "아이묭", "아이브", "아이유", "아이콘", "아일릿", "악뮤",
    "안성훈", "안예은", "안재욱", "안전지대", "알리", "애프터스쿨",
    "양지원", "양지은", "양희은", "어니언스", "어반자카파", "어쿠스틱콜라보",
    "언니네이발관", "엄정화", "에녹", "에드 시런", "에드시런", "에릭 클랩튼",
    "에릭클랩튼", "에스이에스", "에스파", "에이티즈", "에이핑크", "에일리",
    "에픽하이", "엑소", "엔믹스", "엔하이픈", "엘비스 프레슬리", "엘비스프레슬리",
    "엘튼 존", "엘튼존", "엠블랙", "엠씨더맥스", "엠투엠", "여자친구",
    "여행스케치", "영탁", "오마이걸", "오승근", "오아시스", "오유진",
    "오피셜히게단디즘", "옥상달빛", "온앤오프", "왁스", "왬", "요네즈 켄시",
    "요아소비", "우디", "우원재", "우주소녀", "우타다 히카루", "워너원",
    "원더걸스", "원디렉션", "원슈타인", "원어스", "원타임", "위너",
    "위켄드", "위클리", "위키미키", "유리상자", "유리스믹스", "유승준",
    "유재하", "유지나", "유희열", "윤도현", "윤도현밴드", "윤미래",
    "윤민수", "윤복희", "윤상", "윤수일", "윤수현", "윤종신",
    "윤태화", "윤하", "윤형주", "은가은", "은지원", "이글스",
    "이난영", "이동원", "이무진", "이문세", "이미자", "이상은",
    "이선희", "이소라", "이수영", "이승기", "이승철", "이승환",
    "이애란", "이연실", "이영지", "이은미", "이은하", "이자연",
    "이장희", "이적", "이정현", "이즈나", "이진아", "이찬원",
    "이창섭", "이펙스", "이하이", "이효리", "인순이", "인피니트",
    "임영웅", "임재범", "임정희", "임주리", "임창정", "임한별",
    "있지", "자두", "자우림", "자이언티", "작은거인", "잔나비",
    "장기하", "장민호", "장범준", "장윤정", "장필순", "저스틴 비버",
    "저스틴비버", "적재", "전람회", "전소미", "전영록", "전유진",
    "전인권", "전종혁", "정국", "정기고", "정다경", "정동원",
    "정서주", "정수라", "정승환", "정엽", "정은지", "정인",
    "정지훈", "정태춘", "정훈희", "제니", "제로베이스원", "제이레빗",
    "제이홉", "젝스키스", "조덕배", "조명섭", "조미미", "조성모",
    "조용필", "조유리", "조정민", "조지 마이클", "조지마이클", "조째즈",
    "조항조", "죠지", "주현미", "주호", "지누션", "지드래곤",
    "지민", "지수", "지오디", "지코", "진미령", "진성",
    "진해성", "찬열", "찰리 푸스", "찰리푸스", "창모", "채령",
    "채연", "채정안", "청하", "체리블렛", "체리필터", "최백호",
    "최성수", "최수호", "최숙자", "최예나", "최진희", "최희준",
    "추혁진", "카더가든", "카라", "카리나", "카즈하", "카펜터스",
    "캣츠아이", "컬처 클럽", "컬처클럽", "케이윌", "케플러", "코드쿤스트",
    "코요태", "콜드플레이", "쿠와타 케이스케", "쿨", "퀸", "크라잉넛",
    "크래비티", "크러쉬", "클론", "키스오브라이프", "키키", "타마키 코지",
    "타블로", "태연", "태진아", "터보", "테일러 스위프트", "테일러스위프트",
    "템페스트", "토이", "투모로우바이투게더", "투애니원", "투어스", "트레저",
    "트와이스", "티아라", "틴탑", "팔로알토", "패닉", "패티김",
    "퍼플키스", "펀치", "페퍼톤스", "펜타곤", "포맨", "포미닛",
    "포스트맨", "폴킴", "프랭크 시나트라", "프랭크시나트라", "프로미스나인", "플라이투더스카이",
    "핑클", "하동균", "하이라이트", "하춘화", "하츠투하츠", "하현우",
    "한대수", "한로로", "한명숙", "한영애", "한혜진", "해바라기",
    "허각", "허윤진", "헤이즈", "헬로비너스", "혁오", "현숙",
    "현아", "현인", "현진영", "현철", "형돈이와대준이", "혜은이",
    "호시노 겐", "홍경민", "홍은채", "홍지윤", "홍진영", "화사",
    "황가람", "황금심", "황민호", "황윤성", "황인욱", "황치열",
    "효린", "후지이 카제", "후쿠야마 마사하루", "휘성", "휘인", "휘트니 휴스턴",
    "휘트니휴스턴",
}


def fix_swapped_titles(rows):
    """제목이 가수 이름이고 가수가 사전에 없으면 맞바꾼다. 반환: 바꾼 수."""
    def norm(text):
        return re.sub(r"[^0-9a-z가-힣]", "", str(text or "").lower())
    singer_norms = {norm(n) for n in SINGER_NAMES}
    swapped = 0
    for row in rows:
        title = (row.get("songTitle") or "").strip()
        artist = (row.get("artist") or "").strip()
        if title and artist and norm(title) in singer_norms and norm(artist) not in singer_norms:
            row["songTitle"], row["artist"] = artist, title
            swapped += 1
    return swapped

def cross_validate_titles(rows):
    """같은 곡이 여러 브랜드에 있는 점을 이용해 제목·가수를 교차검증한다.

    - 띄어쓰기만 다른 표기(브로콜리너마저/브로콜리 너마저)는 가장 많이
      쓰인 표기로 통일한다.
    - 같은 제목에 가수가 강하게 일치하면(3곡 이상, 75% 이상) 가수가
      비어 있는 곡에 그 가수를 채운다.
    제목이 같아도 다른 곡일 수 있어, 이미 적힌 가수는 바꾸지 않는다.
    반환: (표기 통일 수, 가수 채움 수)
    """
    from collections import Counter, defaultdict

    def norm(text):
        return re.sub(r"[^0-9a-z가-힣]", "", str(text or "").lower())

    unified = 0
    for field in ("songTitle", "artist"):
        spellings = defaultdict(Counter)
        for row in rows:
            value = (row.get(field) or "").strip()
            if value:
                spellings[norm(value)][value] += 1
        canonical = {}
        for key, counter in spellings.items():
            if len(counter) > 1:
                canonical[key] = counter.most_common(1)[0][0]
        for row in rows:
            value = (row.get(field) or "").strip()
            best = canonical.get(norm(value))
            if value and best and best != value:
                row[field] = best
                unified += 1

    votes = defaultdict(Counter)
    for row in rows:
        title = (row.get("songTitle") or "").strip()
        artist = (row.get("artist") or "").strip()
        if title and artist:
            votes[norm(title)][artist] += 1
    filled = 0
    for row in rows:
        title = (row.get("songTitle") or "").strip()
        if not title or (row.get("artist") or "").strip():
            continue
        counter = votes.get(norm(title))
        if not counter:
            continue
        total = sum(counter.values())
        artist, count = counter.most_common(1)[0]
        if total >= 3 and count / total >= 0.75:
            row["artist"] = artist
            filled += 1
    return unified, filled


def pick_query(rng, brand, pool=None):
    """질의 하나를 만든다. pool은 기존 후보의 (가수 목록, 제목 단어 목록).

    일반 단어 조합만으로는 같은 곡만 반복해서 돌아오므로, 이미 모은
    곡의 가수·제목 단어로도 검색해 다른 브랜드 버전과 같은 가수의
    다른 곡을 끌어온다. 포화를 늦추는 핵심이다.
    """
    suffix = rng.choice(brand["suffixes"])
    r = rng.random()
    artists, title_words = pool or ([], [])
    if r < 0.10 and brand.get("num"):
        return "%s %d %s" % (brand["num"], rng.randint(10000, 89999), suffix)
    if r < 0.32 and artists:
        return "%s %s" % (rng.choice(artists), suffix)
    if r < 0.50 and title_words:
        w = rng.choice(title_words)
        if rng.random() < 0.4:
            w2 = rng.choice(title_words)
            if w2 != w:
                w = w + " " + w2
        return "%s %s" % (w, suffix)
    if r < 0.82:
        return "%s %s %s" % (rng.choice(WORDS), rng.choice(WORDS), suffix)
    return "%s %s" % (rng.choice(WORDS), suffix)


def build_query_pool(existing):
    """기존 후보에서 가수 이름과 제목 단어 목록을 만든다."""
    artists = []
    words = []
    seen_a = set()
    seen_w = set()
    for row in existing.values():
        artist = (row.get("artist") or "").strip()
        if artist and artist not in seen_a and len(artist) >= 2:
            seen_a.add(artist)
            artists.append(artist)
        for w in re.split(r"[^0-9a-z가-힣]+", (row.get("songTitle") or "").lower()):
            if len(w) >= 2 and w not in seen_w:
                seen_w.add(w)
                words.append(w)
    return artists, words


def fetch_json(url, timeout=6):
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


def search(query, start_idx, pages=2):
    """소스를 돌려가며 시도해 첫 성공 결과를 반환. (items, source_label)

    죽은 소스(연속 2회 실패)는 건너뛰고, 성공한 소스에서는 다음
    페이지까지 이어서 받아 질의 하나당 곡 수를 늘린다(Piped
    nextpage, Invidious page=2 모두 실측으로 다른 곡이 돌아옴).
    """
    enc = urllib.parse.quote(query)
    for step in range(len(SOURCES)):
        kind, base = SOURCES[(start_idx + step) % len(SOURCES)]
        if _source_dead(base):
            continue
        if kind == "invidious":
            url = base + "/api/v1/search?type=video&q=" + enc
        else:
            url = base + "/search?filter=videos&q=" + enc
        try:
            data = fetch_json(url)
        except Exception as exc:  # 인스턴스 다운·차단·타임아웃은 다음 소스로
            _source_result(base, False)
            print("  ! %s 실패 (%s)" % (base, exc), file=sys.stderr)
            continue
        items = parse_items(kind, data)
        if not items:
            _source_result(base, False)
            continue
        _source_result(base, True)
        # 다음 페이지까지 이어서 더 모은다. 실패해도 첫 페이지는 쓴다.
        for page in range(2, pages + 1):
            try:
                if kind == "invidious":
                    nxt = fetch_json(
                        base + "/api/v1/search?type=video&page=%d&q=" % page + enc)
                elif isinstance(data, dict) and data.get("nextpage"):
                    nxt = fetch_json(
                        base + "/nextpage/search?nextpage="
                        + urllib.parse.quote(str(data["nextpage"]))
                        + "&filter=videos&q=" + enc)
                    data = nxt
                else:
                    break
                more = parse_items(kind, nxt)
                if not more:
                    break
                items += more
            except Exception:
                break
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


def check_embeds(existing, rng, limit, workers, now_dt, priority_ids=None):
    """검색될 가능성이 큰 곡부터 임베드를 확인한다.

    순서: ① 인기곡 차트에 오른 곡 중 미확인 ② 새로 수집된 미확인 곡
    (최근 추가순 — 신곡일수록 검색될 가능성이 크다) ③ 30일 넘게 지난
    확인의 재확인. 무작위 재확인은 후순위로 밀려, 기기 검색 때 서버
    확인 결과를 바로 쓸 수 있는 곡이 먼저 쌓인다.
    """
    if limit <= 0:
        return 0, 0, 0
    priority_ids = priority_ids or []
    prio_rank = {vid: i for i, vid in enumerate(priority_ids)}
    unchecked = [r for r in existing.values() if "embed" not in r]
    # 같은 추가 시각 안에서는 브랜드가 한쪽으로 몰리지 않게 섞은 뒤
    # 최근 추가순으로 정렬한다(안정 정렬이라 섞인 순서가 유지된다).
    rng.shuffle(unchecked)
    unchecked.sort(key=lambda r: r.get("addedAt") or "", reverse=True)
    unchecked.sort(key=lambda r: prio_rank.get(r["id"], len(prio_rank)))
    stale_before = (now_dt - timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    stale = sorted(
        (r for r in existing.values()
         if "embed" in r and (r.get("embedCheckedAt") or "") < stale_before),
        key=lambda r: (prio_rank.get(r["id"], len(prio_rank)),
                       r.get("embedCheckedAt") or ""),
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


def prune_gone(existing):
    """삭제·비공개(oEmbed 404)로 확인된 곡을 후보에서 지운다.

    임베드만 막힌 곡(401/403)은 외부재생 후보로 쓸 수 있어 남기지만,
    사라진 곡은 어디서도 재생할 수 없어 목록에 남길 이유가 없다.
    지운 곡수를 돌려준다.
    """
    gone = [vid for vid, row in existing.items()
            if row.get("embedStatus") == 404]
    for vid in gone:
        del existing[vid]
    return len(gone)


# --- 인기곡 차트 (TJ미디어 공식 TOP100) -----------------------------------
# tjmedia.com/chart/top100 페이지가 쓰는 공개 API. CORS 허용 헤더가 없어
# 노래방 기기에서 직접 받을 수 없으므로, 이 서버 수집이 대신 받아
# data/popular.json 으로 만들어 둔다. 기간은 페이지 기본값과 같은
# 당월 1일~오늘(KST)이다.
TJ_CHART_URL = "https://www.tjmedia.com/legacy/api/topAndHot100"
KST = timezone(timedelta(hours=9))
BRAND_RANK = {"ky": 0, "eunseong": 1, "muse": 2, "jw": 3, "original": 4, "tj": 5}


def _chart_clean(text):
    """차트 문자열의 보이지 않는 문자(제로폭 등)를 떼고 공백을 정리한다."""
    text = unicodedata.normalize("NFKC", str(text or ""))
    text = re.sub(r"[\u200b-\u200f\ufeff]", "", text)
    return re.sub(r"\s+", " ", text).strip()


def _chart_display(text):
    """표시용 제목·가수: 괄호 안 부제(OST 표기 등)를 뗀다."""
    text = re.sub(r"\([^)]*\)|\[[^\]]*\]", " ", _chart_clean(text))
    return re.sub(r"\s+", " ", text).strip(" -·")


def _norm_key(text):
    text = unicodedata.normalize("NFKC", str(text or "")).lower()
    text = re.sub(r"\([^)]*\)|\[[^\]]*\]", " ", text)
    return re.sub(r"[^0-9a-z가-힣ぁ-んァ-ヶ一-龥]", "", text)


def fetch_tj_chart(now_dt=None, attempts=3):
    """TJ TOP100 차트를 받아 [{rank,title,artist,tjNo}] 로 돌려준다.

    응답이 중간에 끊기는 일이 있어(실측) 몇 번 다시 시도한다.
    전부 실패하면 예외를 올려 호출 쪽이 기존 파일을 유지하게 한다.
    """
    now_kst = (now_dt or datetime.now(timezone.utc)).astimezone(KST)
    start = now_kst.strftime("%Y-%m-01")
    end = now_kst.strftime("%Y-%m-%d")
    body = urllib.parse.urlencode({
        "chartType": "TOP",
        "searchStartDate": start,
        "searchEndDate": end,
        "strType": "",
    }).encode("utf-8")
    last_exc = None
    for attempt in range(attempts):
        req = urllib.request.Request(TJ_CHART_URL, data=body, headers={
            "User-Agent": USER_AGENT,
            "Referer": "https://www.tjmedia.com/chart/top100",
            "Accept": "application/json",
        })
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                data = json.loads(resp.read().decode("utf-8", "replace"))
            items = ((data.get("resultData") or {}).get("items")) or []
            chart = []
            for it in items:
                if not isinstance(it, dict):
                    continue
                title = _chart_clean(it.get("indexTitle"))
                artist = _chart_clean(it.get("indexSong"))
                if not title:
                    continue
                try:
                    rank = int(it.get("rank") or len(chart) + 1)
                except (TypeError, ValueError):
                    rank = len(chart) + 1
                chart.append({
                    "rank": rank,
                    "title": title,
                    "artist": artist,
                    "tjNo": str(it.get("pro") or ""),
                })
            if len(chart) < 10:
                raise ValueError("차트 곡이 너무 적음: %d곡" % len(chart))
            chart.sort(key=lambda x: x["rank"])
            return chart, start, end
        except Exception as exc:  # 끊긴 응답·일시 오류는 다시 시도
            last_exc = exc
            if attempt + 1 < attempts:
                time.sleep(2 + attempt * 3)
    raise last_exc


def _match_score(row, chart_artist):
    """후보 곡이 차트 곡의 반주로 얼마나 맞는지 (낮을수록 좋음)."""
    embed = row.get("embed")
    score = 0 if embed is True else (40 if embed is None else 80)
    score += BRAND_RANK.get(row.get("brand"), 6) * 4
    cand_artist = _norm_key(row.get("artist"))
    want_artist = _norm_key(chart_artist)
    if cand_artist and want_artist:
        if cand_artist == want_artist:
            score -= 30
        elif cand_artist in want_artist or want_artist in cand_artist:
            score -= 15
        else:
            score += 25
    else:
        score += 5
    if re.search(r"멜로디\s*제거|남자키|여자키|[+-]\d+\s*키", row.get("title") or ""):
        score += 12
    return score


def build_popular(chart, rows, limit=48):
    """차트 순위대로 후보 곡과 맞춰 인기곡 목록을 만든다.

    제목이 정확히 맞는 후보 중에서 임베드 가능·공식 브랜드·가수 일치
    순으로 고른다. 맞는 곡이 없는 차트 곡은 건너뛰고 다음 순위로
    채운다. 같은 영상은 한 번만 넣는다.
    """
    by_title = {}
    for row in rows:
        key = _norm_key(row.get("songTitle"))
        if key:
            by_title.setdefault(key, []).append(row)
    songs = []
    used = set()
    for entry in chart:
        if len(songs) >= limit:
            break
        pool = [r for r in by_title.get(_norm_key(entry["title"]), [])
                if r["id"] not in used and not is_banned(r.get("title"), r.get("channel"))]
        if not pool:
            continue
        best = min(pool, key=lambda r: _match_score(r, entry["artist"]))
        used.add(best["id"])
        dur = best.get("duration")
        dur_text = ""
        if isinstance(dur, (int, float)) and dur:
            dur_text = "%d:%02d" % (int(dur) // 60, int(dur) % 60)
        title = _chart_display(entry["title"]) or _chart_display(best.get("songTitle"))
        artist = _chart_display(entry["artist"]) or _chart_display(best.get("artist"))
        songs.append({
            "rank": entry["rank"],
            "id": best["id"],
            "title": (title + " - " + artist) if artist else title,
            "channel": str(best.get("channel") or "")[:100],
            "duration": dur_text,
            "brand": best.get("brand") or "",
            "chartTitle": entry["title"],
            "chartArtist": entry["artist"],
            "tjNo": entry.get("tjNo") or "",
        })
    return songs


def _popular_updated_today(popular_path, now_dt):
    """기존 popular.json 이 오늘(KST) 이미 갱신됐으면 True.

    updatedAt(UTC ISO)을 KST 날짜로 바꿔 오늘 날짜와 비교한다.
    파일이 없거나 읽을 수 없거나 곡이 너무 적으면 False 를 돌려
    다시 만들게 한다.
    """
    try:
        data = json.loads(popular_path.read_text(encoding="utf-8"))
        songs = data.get("songs") or []
        if len(songs) < 10:
            return False
        updated = datetime.strptime(
            str(data.get("updatedAt") or ""), "%Y-%m-%dT%H:%M:%SZ"
        ).replace(tzinfo=timezone.utc)
    except Exception:
        return False
    today_kst = (now_dt or datetime.now(timezone.utc)).astimezone(KST).date()
    return updated.astimezone(KST).date() == today_kst


def itunes_cross_check(rows, out_path, now_iso):
    """아이튠즈 검색으로 제목·가수를 대조한다 (분당 약 20회 제한 준수).

    실행마다 가수 40명을 골라 조회하고 결과를 data/itunes.json에 누적한다.
    확인된 (제목, 가수) 쌍과 뒤바뀐 곡은 맞바꾸고, 가수가 빈 곡은
    같은 제목의 확인된 가수가 하나뿐일 때 채운다.
    """
    from collections import Counter
    path = out_path.parent / "itunes.json"
    store = {"checked": {}, "pairs": []}
    if path.exists():
        try:
            loaded = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                store = loaded
        except Exception:
            pass
    checked = store.get("checked") or {}
    pairs = store.get("pairs") or []
    pair_set = {(t, a) for t, a in pairs}
    counts = Counter((r.get("artist") or "").strip() for r in rows)
    artists = [a for a, c in counts.most_common() if a and c >= 3]
    artists.sort(key=lambda a: (checked.get(a, ""), 0 if re.search(r"[가-힣]", a) else 1))
    todo = artists[:40]
    fetched = 0
    for artist in todo:
        url = ("https://itunes.apple.com/search?term="
               + urllib.parse.quote(artist)
               + "&entity=song&limit=200")
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "wonjun-karaoke/1.0"})
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = json.loads(resp.read().decode("utf-8", "ignore"))
            for item in data.get("results", []):
                title = (item.get("trackName") or "").strip()
                singer = (item.get("artistName") or "").strip()
                if title and singer and (title, singer) not in pair_set:
                    pair_set.add((title, singer))
                    pairs.append([title, singer])
            fetched += 1
        except Exception as exc:
            print("아이튠즈 조회 실패 %s: %s" % (artist, exc), file=sys.stderr)
        checked[artist] = now_iso
        time.sleep(3.5)
    if len(pairs) > 80000:
        pairs = pairs[-80000:]
        pair_set = {(t, a) for t, a in pairs}
    store = {"updatedAt": now_iso, "checked": checked, "pairs": pairs}
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(store, ensure_ascii=False, separators=(",", ":")),
                   encoding="utf-8")
    tmp.replace(path)
    def norm(text):
        return re.sub(r"[^0-9a-z가-힣]", "", str(text or "").lower())
    verified = {(norm(t), norm(a)) for t, a in pairs}
    title_artists = {}
    for t, a in pairs:
        title_artists.setdefault(norm(t), set()).add(a)
    swapped = filled = 0
    for row in rows:
        title = (row.get("songTitle") or "").strip()
        artist = (row.get("artist") or "").strip()
        if title and artist and (norm(artist), norm(title)) in verified \
                and (norm(title), norm(artist)) not in verified:
            row["songTitle"], row["artist"] = artist, title
            swapped += 1
        elif title and not artist:
            cands = title_artists.get(norm(title)) or set()
            if len(cands) == 1:
                row["artist"] = next(iter(cands))
                filled += 1
    print("아이튠즈 대조: 가수 %d명 조회, 확인 쌍 %d개, 뒤바뀜 수정 %d곡, 빈 가수 채움 %d곡"
          % (fetched, len(pairs), swapped, filled))
    return swapped, filled


def update_popular(rows, out_path, now_iso, now_dt):
    """TJ 차트를 받아 popular.json 을 갱신한다. 실패하면 기존 파일 유지.

    매일 한 번만 갱신한다: 오늘(KST) 이미 성공한 파일이 있으면
    차트를 다시 받지 않고 건너뛴다. 곡 후보 수집 자체는 매시간
    그대로 돈다. POPULAR_FORCE=1 이면 강제로 다시 만든다.
    """
    if os.environ.get("POPULAR_CHART", "1") == "0":
        print("인기곡 차트: 건너뜀 (POPULAR_CHART=0)")
        return None
    popular_path = Path(os.environ.get(
        "POPULAR_PATH", str(out_path.parent / "popular.json")))
    if (os.environ.get("POPULAR_FORCE", "0") != "1"
            and _popular_updated_today(popular_path, now_dt)):
        print("인기곡 차트: 오늘 이미 갱신됨, 건너뜀 (매일 한 번)")
        return None
    try:
        limit = int(os.environ.get("POPULAR_LIMIT", "48"))
    except ValueError:
        limit = 48
    try:
        chart, start, end = fetch_tj_chart(now_dt)
        songs = build_popular(chart, rows, limit=max(1, limit))
        if len(songs) < 10:
            raise ValueError("맞는 곡이 너무 적음: %d곡" % len(songs))
    except Exception as exc:
        print("인기곡 차트 갱신 실패, 기존 파일 유지: %s" % exc, file=sys.stderr)
        return None
    payload = {
        "updatedAt": now_iso,
        "source": "TJ미디어 TOP100",
        "sourceUrl": "https://www.tjmedia.com/chart/top100",
        "periodStart": start,
        "periodEnd": end,
        "chartCount": len(chart),
        "count": len(songs),
        "songs": songs,
    }
    popular_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = popular_path.with_suffix(".json.tmp")
    tmp.write_text(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8")
    tmp.replace(popular_path)
    print("인기곡 차트: TJ TOP100 %s~%s, %d곡 중 %d곡 맞춤 -> %s"
          % (start, end, len(chart), len(songs), popular_path))
    return payload


def _epoch(iso):
    try:
        return int(datetime.strptime(str(iso or ""), "%Y-%m-%dT%H:%M:%SZ")
                   .replace(tzinfo=timezone.utc).timestamp())
    except Exception:
        return 0


def _iso(epoch):
    try:
        epoch = int(epoch)
    except (TypeError, ValueError):
        return ""
    if epoch <= 0:
        return ""
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def compact_payload(rows, now):
    """후보를 압축 배열 형식(format=2)으로 만든다.

    행: [id, 제목, 채널번호, 길이초, 추가시각(epoch), 임베드(1/0/-1),
         임베드상태, 임베드확인시각(epoch), 곡제목, 가수, 브랜드번호]
    채널·브랜드는 사전(channels/brands) 번호로 줄인다. 객체 형식
    곡당 약 329바이트가 약 151바이트로 줄어, 상한을 8만 곡으로
    올려도 파일 크기가 지금 2만4천 곡 객체 형식과 비슷하다.
    노래방 본체 v369부터 이 형식을 읽고, 옛 객체 형식도 계속 읽는다.
    """
    channels = sorted({str(r.get("channel") or "") for r in rows})
    brands = sorted({str(r.get("brand") or "") for r in rows})
    cmap = {c: i for i, c in enumerate(channels)}
    bmap = {b: i for i, b in enumerate(brands)}
    out_rows = []
    for r in rows:
        embed = r.get("embed")
        out_rows.append([
            r["id"],
            str(r.get("title") or "")[:200],
            cmap[str(r.get("channel") or "")],
            r.get("duration"),
            _epoch(r.get("addedAt")),
            1 if embed is True else (-1 if embed is False else 0),
            r.get("embedStatus"),
            _epoch(r.get("embedCheckedAt")),
            str(r.get("songTitle") or "")[:80],
            str(r.get("artist") or "")[:40],
            bmap[str(r.get("brand") or "")],
        ])
    return {
        "format": 2,
        "updatedAt": now,
        "count": len(rows),
        "embeddable": sum(1 for r in rows if r.get("embed") is True),
        "embedBlocked": sum(1 for r in rows if r.get("embed") is False),
        "embedUnknown": sum(1 for r in rows if "embed" not in r),
        "titled": sum(1 for r in rows if r.get("songTitle")),
        "withArtist": sum(1 for r in rows if r.get("artist")),
        "channels": channels,
        "brands": brands,
        "candidates": out_rows,
    }


def load_existing(path):
    """기존 후보를 읽는다. 옛 객체 형식과 압축 배열 형식 모두 지원."""
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    rows = data.get("candidates") if isinstance(data, dict) else data
    channels = data.get("channels") or [] if isinstance(data, dict) else []
    brands = data.get("brands") or [] if isinstance(data, dict) else []
    out = {}
    for row in rows or []:
        if isinstance(row, list):
            # [id, 제목, 채널번호, 길이, 추가epoch, 임베드, 상태,
            #  확인epoch, 곡제목, 가수, 브랜드번호]
            if len(row) < 11 or not VIDEO_ID_RE.match(str(row[0] or "")):
                continue
            rec = {
                "id": row[0],
                "title": row[1] or "",
                "channel": channels[row[2]] if isinstance(row[2], int) and 0 <= row[2] < len(channels) else "",
                "duration": row[3],
                "addedAt": _iso(row[4]),
                "songTitle": row[8] or "",
                "artist": row[9] or "",
                "brand": brands[row[10]] if isinstance(row[10], int) and 0 <= row[10] < len(brands) else "",
            }
            if row[5] == 1:
                rec["embed"] = True
            elif row[5] == -1:
                rec["embed"] = False
            if "embed" in rec:
                rec["embedStatus"] = row[6]
                rec["embedCheckedAt"] = _iso(row[7])
            out[rec["id"]] = rec
        elif isinstance(row, dict) and VIDEO_ID_RE.match(str(row.get("id") or "")):
            out[row["id"]] = row
    return out


def main():
    rng = random.Random()
    queries_per_brand = int(os.environ.get("QUERIES_PER_BRAND", "36"))
    max_candidates = int(os.environ.get("MAX_CANDIDATES", "150000"))
    out_path = Path(os.environ.get(
        "CANDIDATES_PATH",
        str(Path(__file__).resolve().parent / "data" / "candidates.json"),
    ))

    existing = load_existing(out_path)
    before = len(existing)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    added = 0

    pool = build_query_pool(existing)
    brands = BRANDS[:]
    rng.shuffle(brands)
    # 질의를 먼저 만들고(중복 제거) 병렬로 검색한다. 순차 검색은
    # 죽은 소스 타임아웃이 질의마다 쌓여 몇 분씩 걸렸다.
    tasks = []
    seen_queries = set()
    source_cursor = rng.randrange(len(SOURCES))
    for brand in brands:
        made = 0
        tries = 0
        brand_queries = brand.get("queries") or (6 if brand.get("secondary") else queries_per_brand)
        while made < brand_queries and tries < brand_queries * 8:
            tries += 1
            query = pick_query(rng, brand, pool)
            if query in seen_queries:
                continue
            seen_queries.add(query)
            tasks.append((brand, query, source_cursor))
            source_cursor += 1
            made += 1
    rng.shuffle(tasks)
    search_workers = int(os.environ.get("SEARCH_WORKERS", "6"))
    brand_added = {b["key"]: 0 for b in BRANDS}
    with concurrent.futures.ThreadPoolExecutor(
            max_workers=max(1, search_workers)) as executor:
        futures = [executor.submit(search, query, cursor)
                   for _brand, query, cursor in tasks]
        for (brand, _query, _cursor), future in zip(tasks, futures):
            try:
                items, _source = future.result()
            except Exception:
                items = []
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
                brand_added[detected] += 1
    for brand in BRANDS:
        print("%s: +%d곡" % (brand["label"], brand_added[brand["key"]]))

    embed_limit = int(os.environ.get("EMBED_CHECK_LIMIT", "4000"))
    embed_workers = int(os.environ.get("EMBED_WORKERS", "24"))
    # 인기곡 차트 곡은 검색될 가능성이 커서 임베드 확인을 먼저 한다.
    # 차트를 새로 받는 것은 매일 한 번뿐이라, 기존 popular.json의
    # 곡 id만 읽어 우선순위로 쓴다(추가 요청 없음).
    priority_ids = []
    try:
        popular_path = Path(os.environ.get(
            "POPULAR_PATH", str(out_path.parent / "popular.json")))
        popular_data = json.loads(popular_path.read_text(encoding="utf-8"))
        priority_ids = [r["id"] for r in popular_data.get("songs", [])
                        if isinstance(r, dict) and r.get("id")]
    except Exception:
        priority_ids = []
    e_ok, e_blocked, e_unknown = check_embeds(
        existing, rng, embed_limit, embed_workers,
        datetime.now(timezone.utc), priority_ids=priority_ids)
    print("임베드 확인: 가능 %d, 불가 %d, 미확인(오류) %d" % (e_ok, e_blocked, e_unknown))
    gone = prune_gone(existing)
    if gone:
        print("삭제·비공개 곡 %d곡을 후보에서 지웠습니다" % gone)

    rows = sorted(existing.values(), key=lambda r: r.get("addedAt") or "")
    if len(rows) > max_candidates:
        rows = rows[-max_candidates:]

    # 제목·가수 정리: 기존 후보까지 매번 다시 나눠 규칙 개선이 전체에 반영된다.
    for row in rows:
        song_title, artist = parse_title_artist(
            row.get("title"), row.get("channel"), row.get("brand"))
        row["songTitle"] = song_title
        row["artist"] = artist
    swapped = fix_swapped_titles(rows)
    unified, filled = cross_validate_titles(rows)
    print("가수 사전 뒤바뀜 수정 %d곡" % swapped)
    print("교차검증: 표기 통일 %d건, 빈 가수 채움 %d곡" % (unified, filled))
    try:
        itunes_cross_check(rows, out_path, now)
    except Exception as exc:
        print("아이튠즈 대조 실패, 건너뜀: %s" % exc, file=sys.stderr)
    titled = sum(1 for r in rows if r.get("songTitle"))
    with_artist = sum(1 for r in rows if r.get("artist"))

    payload = compact_payload(rows, now)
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
    # 델타 파일: 최근 2일 안에 새로 들어오거나 삭제 확인된 곡만 따로
    # 만들어, 기기가 열 때마다 전체 목록을 받지 않아도 되게 한다.
    # count에는 전체 곡수를 넣어 기기가 서버 총곡수를 알 수 있게 한다.
    week_ago = datetime.now(timezone.utc).timestamp() - 2 * 86400
    delta_rows = [r for r in rows
                  if _epoch(r.get("addedAt")) >= week_ago
                  or (r.get("embedStatus") == 404
                      and _epoch(r.get("embedCheckedAt")) >= week_ago)]
    delta_payload = compact_payload(delta_rows, now)
    delta_payload["count"] = len(rows)
    delta_payload["delta"] = True
    delta_path = out_path.parent / "delta.json"
    dtmpp = delta_path.with_suffix(".json.tmp")
    dtmpp.write_text(json.dumps(delta_payload, ensure_ascii=False,
                                separators=(",", ":")), encoding="utf-8")
    dtmpp.replace(delta_path)
    print("델타 파일 %d곡 -> %s" % (len(delta_rows), delta_path))

    # 채널-브랜드 표: 한 브랜드 곡이 대부분인 채널은 제목 표시가 약해도
    # 그 브랜드로 볼 수 있게 채널별 대표 브랜드를 따로 만든다.
    from collections import Counter, defaultdict
    by_channel = defaultdict(Counter)
    for row in rows:
        if row.get("channel") and row.get("brand"):
            by_channel[row["channel"]][row["brand"]] += 1
    channel_brands = {}
    for channel, counter in by_channel.items():
        total = sum(counter.values())
        brand, count = counter.most_common(1)[0]
        if total >= 20 and count / total >= 0.85:
            channel_brands[channel] = brand
    channels_path = out_path.parent / "channels.json"
    channels_payload = {"updatedAt": now, "count": len(channel_brands),
                        "channels": channel_brands}
    ktmp = channels_path.with_suffix(".json.tmp")
    ktmp.write_text(json.dumps(channels_payload, ensure_ascii=False,
                               separators=(",", ":")), encoding="utf-8")
    ktmp.replace(channels_path)
    print("채널-브랜드 표 %d채널 -> %s" % (len(channel_brands), channels_path))

    print("제목정리: 제목 %d곡, 가수까지 %d곡, 초성 사전 %d항목 -> %s"
          % (titled, with_artist, len(entries), chosung_path))
    print("총 %d곡 (기존 %d + 신규 %d), 임베드 가능 %d / 불가 %d / 미확인 %d -> %s"
          % (len(rows), before, added, payload["embeddable"],
             payload["embedBlocked"], payload["embedUnknown"], out_path))

    # 인기곡 차트: TJ 공식 TOP100을 순위대로 후보와 맞춰 popular.json 생성.
    # 매일 한 번만(오늘 이미 됐으면 건너뜀). 실패해도 후보 수집 결과는
    # 그대로 두고 기존 인기곡 파일을 유지하며 다음 수집에서 다시 시도한다.
    update_popular(rows, out_path, now, datetime.now(timezone.utc))
    return 0


if __name__ == "__main__":
    sys.exit(main())
