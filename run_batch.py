import fcntl
import json
import os
import re
import time
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
import feedparser
import requests
from bs4 import BeautifulSoup
from deep_translator import GoogleTranslator

STATE_FILE = "processed_posts.json"
LOCK_FILE = ".run_batch.lock"
THREADS_API_BASE = "https://graph.threads.net/v1.0"
MAX_THREAD_LENGTH = 480
MAX_ITEMS_PER_RUN = 2
DAILY_MAX_POSTS = 8
POST_INTERVAL_SECONDS = 20
KST = timezone(timedelta(hours=9))
DEFAULT_FEED_TEMPLATE = "https://fxtwitter.com/{username}/feed.xml"


class AccountManager:
    """퍼오는 계정과 업로드 계정을 언제든지 함수로 변경할 수 있는 관리자"""

    def __init__(self, source_username: str, threads_user_id: str, threads_access_token: str, include_replies: bool = False):
        self.source_username = source_username.lstrip("@")
        self.include_replies = include_replies
        self.threads_user_id = threads_user_id
        self.threads_access_token = threads_access_token

    def set_source_account(self, x_username: str, include_replies: bool = False):
        self.source_username = x_username.lstrip("@")
        self.include_replies = include_replies

    def set_upload_account(self, threads_user_id: str, threads_access_token: str):
        self.threads_user_id = threads_user_id
        self.threads_access_token = threads_access_token


class BatchExecutionLock:
    """중복 실행 및 배치 밀림 방지를 위한 파일 락"""

    def __init__(self, lock_path: str = LOCK_FILE):
        self.lock_path = lock_path
        self.fp = None

    def acquire(self) -> bool:
        self.fp = open(self.lock_path, "w", encoding="utf-8")
        try:
            fcntl.flock(self.fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.fp.write(f"pid={os.getpid()} started_at={datetime.now(KST).isoformat()}\n")
            self.fp.flush()
            return True
        except BlockingIOError:
            print("[실행 스킵] 이전 배치가 아직 실행 중입니다.")
            self.fp.close()
            self.fp = None
            return False

    def release(self):
        if self.fp:
            try:
                fcntl.flock(self.fp.fileno(), fcntl.LOCK_UN)
            finally:
                self.fp.close()
                self.fp = None


def load_state() -> dict:
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            if isinstance(data, dict):
                data.setdefault("initialized_at", None)
                data.setdefault("processed_ids", [])
                data.setdefault("daily_counts", {})
                return data
    return {"initialized_at": None, "processed_ids": [], "daily_counts": {}}


def save_state(state: dict):
    seen = set()
    deduped = []
    for pid in state.get("processed_ids", []):
        if pid and pid not in seen:
            seen.add(pid)
            deduped.append(pid)
    state["processed_ids"] = deduped[-1000:]

    daily_counts = state.get("daily_counts", {})
    if isinstance(daily_counts, dict):
        recent_keys = sorted(daily_counts.keys())[-30:]
        state["daily_counts"] = {k: daily_counts[k] for k in recent_keys}

    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)


def parse_entry_datetime_kst(entry) -> datetime:
    if getattr(entry, "published", None):
        try:
            dt = parsedate_to_datetime(entry.published)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(KST)
        except Exception:
            pass
    if getattr(entry, "published_parsed", None):
        return datetime(*entry.published_parsed[:6], tzinfo=timezone.utc).astimezone(KST)
    return datetime.now(KST)


def normalize_handle(raw: str) -> str:
    val = (raw or "").strip()
    if not val:
        return ""
    if "x.com/" in val or "twitter.com/" in val:
        val = val.rstrip("/").split("/")[-1]
    return val.lstrip("@").strip()


def extract_author_handle(entry, fallback_username: str) -> str:
    clean_fallback = normalize_handle(fallback_username)
    author = getattr(entry, "author", None) or getattr(entry, "dc_creator", None) or ""
    if isinstance(author, dict):
        author = author.get("name") or author.get("href") or ""
    handle = normalize_handle(str(author))
    return handle or clean_fallback


def extract_parent_author_handle(bq_soup, title: str, reply_text: str, target_handle: str) -> str:
    target_lower = target_handle.lower()

    for a_tag in bq_soup.find_all("a"):
        href = a_tag.get("href") or ""
        m_url = re.search(r"(?:https?://)?(?:www\.)?(?:x\.com|twitter\.com)/([A-Za-z0-9_]{1,15})(?:/status/\d+|/?$)", href)
        if m_url:
            cand = m_url.group(1)
            if cand.lower() not in {"home", "explore", "notifications", "messages", "i", "search", "settings", target_lower}:
                return cand
        txt_handle = normalize_handle(a_tag.get_text(" ", strip=True))
        if txt_handle and txt_handle.lower() != target_lower and re.fullmatch(r"[A-Za-z0-9_]{1,15}", txt_handle):
            return txt_handle

    bq_plain = bq_soup.get_text(" ", strip=True)
    for m in re.finditer(r"@([A-Za-z0-9_]{1,15})", bq_plain):
        cand = m.group(1)
        if cand.lower() != target_lower:
            return cand

    for m in re.finditer(r"@([A-Za-z0-9_]{1,15})", reply_text):
        cand = m.group(1)
        if cand.lower() != target_lower:
            return cand

    for m in re.finditer(r"@([A-Za-z0-9_]{1,15})", title):
        cand = m.group(1)
        if cand.lower() != target_lower:
            return cand

    return ""


def extract_post_and_reply_context(entry, target_username: str):
    """타겟 계정 본문 및 대댓글(원글 작성자 및 원글 인용 블록 포함) 추출"""
    target_handle = normalize_handle(target_username)
    title = (getattr(entry, "title", "") or "").strip()
    summary_html = getattr(entry, "summary", "") or getattr(entry, "description", "") or ""
    soup = BeautifulSoup(summary_html, "html.parser")

    images = []
    for img in soup.find_all("img"):
        src = img.get("src")
        if src and src.startswith("http") and src not in images:
            images.append(src)

    for br in soup.find_all("br"):
        br.replace_with("\n")

    parent_blocks = []
    for bq in soup.find_all("blockquote"):
        parent_author = extract_parent_author_handle(bq, title, soup.get_text("\n"), target_handle)
        bq_text = bq.get_text("\n").strip()
        if bq_text:
            parent_blocks.append((parent_author, bq_text))
        bq.decompose()

    reply_or_main_text = soup.get_text("\n").strip() or title
    is_reply_by_target = (
        title.startswith("Re:")
        or reply_or_main_text.startswith("@")
        or len(parent_blocks) > 0
    )

    if is_reply_by_target and parent_blocks:
        formatted_parents = []
        for p_author, p_text in parent_blocks:
            label = f"[원본 글 (@{p_author})]" if p_author else "[원본 글]"
            formatted_parents.append(f"{label}\n{p_text}")
        parent_section = "\n\n".join(formatted_parents)
        combined_orig = (
            f"{parent_section}\n\n"
            f"[@{target_handle} 답글]\n{reply_or_main_text}"
        )
    elif is_reply_by_target:
        p_author = extract_parent_author_handle(BeautifulSoup("", "html.parser"), title, reply_or_main_text, target_handle)
        if p_author:
            combined_orig = f"[원본 글 작성자: @{p_author}]\n[@{target_handle} 답글]\n{reply_or_main_text}"
        else:
            combined_orig = f"[@{target_handle} 답글]\n{reply_or_main_text}"
    else:
        combined_orig = reply_or_main_text

    return combined_orig.strip(), images, is_reply_by_target


def translate_to_korean(text: str) -> str:
    if not text:
        return ""
    hangul_count = len(re.findall(r"[가-힣]", text))
    alpha_count = len(re.findall(r"[A-Za-z]", text))
    if hangul_count > 0 and alpha_count == 0:
        return ""
    try:
        time.sleep(0.5)
        return GoogleTranslator(source="auto", target="ko").translate(text)
    except Exception as e:
        print(f"[번역 오류] {e}")
        return ""


def split_text_chunks(text: str, max_len: int = MAX_THREAD_LENGTH) -> list:
    if len(text) <= max_len:
        return [text]
    chunks = []
    remaining = text
    while remaining:
        if len(remaining) <= max_len:
            chunks.append(remaining)
            break
        split_idx = remaining.rfind("\n", 0, max_len)
        if split_idx == -1:
            split_idx = remaining.rfind(" ", 0, max_len)
        if split_idx == -1:
            split_idx = max_len
        chunks.append(remaining[:split_idx].strip())
        remaining = remaining[split_idx:].strip()
    return chunks


def post_to_threads(user_id: str, token: str, text: str, image_urls=None, reply_to_id=None):
    url_create = f"{THREADS_API_BASE}/{user_id}/threads"
    url_publish = f"{THREADS_API_BASE}/{user_id}/threads_publish"

    payload = {"text": text, "access_token": token}
    if reply_to_id:
        payload["reply_to_id"] = reply_to_id

    used_media = False
    if image_urls and len(image_urls) == 1:
        payload["media_type"] = "IMAGE"
        payload["image_url"] = image_urls[0]
        used_media = True
    elif image_urls and len(image_urls) > 1:
        children_ids = []
        for img_url in image_urls[:10]:
            try:
                item_res = requests.post(
                    url_create,
                    data={
                        "media_type": "IMAGE",
                        "image_url": img_url,
                        "is_carousel_item": "true",
                        "access_token": token,
                    },
                    timeout=15,
                ).json()
                if "id" in item_res:
                    children_ids.append(item_res["id"])
            except Exception as e:
                print(f"[캐러셀 아이템 실패] {img_url} -> {e}")
        if len(children_ids) >= 2:
            payload["media_type"] = "CAROUSEL"
            payload["children"] = ",".join(children_ids)
            used_media = True
        elif len(children_ids) == 1:
            payload["media_type"] = "IMAGE"
            payload["image_url"] = image_urls[0]
            used_media = True
        else:
            payload["media_type"] = "TEXT"
    else:
        payload["media_type"] = "TEXT"

    try:
        res = requests.post(url_create, data=payload, timeout=15).json()
    except Exception as e:
        print(f"[컨테이너 요청 실패] {e}")
        return None

    creation_id = res.get("id")
    if not creation_id:
        if used_media and payload.get("media_type") != "TEXT":
            print(f"[미디어 컨테이너 실패 -> 텍스트 폴백] {res}")
            fallback_payload = {"text": text, "media_type": "TEXT", "access_token": token}
            if reply_to_id:
                fallback_payload["reply_to_id"] = reply_to_id
            res = requests.post(url_create, data=fallback_payload, timeout=15).json()
            creation_id = res.get("id")
            used_media = False
        if not creation_id:
            print(f"[컨테이너 생성 실패] {res}")
            return None

    if used_media:
        time.sleep(3)

    try:
        pub_res = requests.post(
            url_publish,
            data={"creation_id": creation_id, "access_token": token},
            timeout=15,
        ).json()
    except Exception as e:
        print(f"[발행 요청 실패] {e}")
        return None

    return pub_res.get("id")


def resolve_feed_url(username: str) -> str:
    clean_user = normalize_handle(username)
    env_url = os.getenv("FEED_URL", "").strip()
    if env_url:
        return env_url.replace("{username}", clean_user)
    return DEFAULT_FEED_TEMPLATE.format(username=clean_user)


def fetch_entries(feed_url: str):
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "application/rss+xml, application/atom+xml, application/xml, text/xml;q=0.9, */*;q=0.8",
    }
    try:
        resp = requests.get(feed_url, headers=headers, timeout=15)
        if resp.status_code != 200 or not resp.text.strip():
            print(f"[피드 응답 비정상] {feed_url} -> HTTP {resp.status_code}")
            return []
        parsed = feedparser.parse(resp.text)
        entries = getattr(parsed, "entries", None) or []
        print(f"[피드 수신 성공] {feed_url} ({len(entries)}건)")
        return entries
    except Exception as e:
        print(f"[피드 조회 실패] {feed_url} -> {e}")
        return []


def run_batch(
    account_mgr: AccountManager,
    feed_url: str,
    max_items: int = MAX_ITEMS_PER_RUN,
    daily_max: int = DAILY_MAX_POSTS,
    post_interval: int = POST_INTERVAL_SECONDS,
):
    lock = BatchExecutionLock()
    if not lock.acquire():
        return

    try:
        state = load_state()
        now_kst = datetime.now(KST)
        today_key = now_kst.strftime("%Y-%m-%d")

        if not state.get("initialized_at"):
            state["initialized_at"] = now_kst.isoformat()
        base_start_dt = datetime.fromisoformat(state["initialized_at"])

        processed_ids = state.get("processed_ids", [])
        processed_set = set(processed_ids)
        daily_counts = state.get("daily_counts", {})
        today_posted = int(daily_counts.get(today_key, 0))

        entries = fetch_entries(feed_url)
        if not entries:
            print("피드 항목 없음")
            save_state(state)
            return

        # 최초 실행 시점에 이미 존재하던 과거 글은 모두 처리 완료 목록에 등록해 신규 글만 처리
        state_dirty = False
        for entry in entries:
            entry_id = getattr(entry, "id", None) or getattr(entry, "link", None)
            if not entry_id or entry_id in processed_set:
                continue
            post_dt_kst = parse_entry_datetime_kst(entry)
            if post_dt_kst <= base_start_dt:
                processed_ids.append(entry_id)
                processed_set.add(entry_id)
                state_dirty = True

        if state_dirty:
            state["processed_ids"] = processed_ids
            save_state(state)

        if today_posted >= daily_max:
            print(f"[일일 상한 도달] {today_key} 이미 {today_posted}/{daily_max}건 게시 완료")
            return

        processed_in_run = 0
        for entry in reversed(entries):
            if processed_in_run >= max_items:
                print(f"[회당 상한 도달] 이번 실행에서 {processed_in_run}/{max_items}건 게시 완료")
                break
            if today_posted >= daily_max:
                print(f"[일일 상한 도달] {today_key} 누적 {today_posted}/{daily_max}건 게시 완료")
                break

            entry_id = getattr(entry, "id", None) or getattr(entry, "link", None)
            if not entry_id or entry_id in processed_set:
                continue

            author_handle = extract_author_handle(entry, account_mgr.source_username)
            orig_text, images, is_reply = extract_post_and_reply_context(entry, account_mgr.source_username)

            if is_reply and not account_mgr.include_replies:
                processed_ids.append(entry_id)
                processed_set.add(entry_id)
                state["processed_ids"] = processed_ids
                save_state(state)
                continue

            ko_text = translate_to_korean(orig_text)
            sections = [f"[작성자: @{author_handle}]"]
            if orig_text:
                sections.append(orig_text)
            if ko_text:
                sections.append(f"---\n{ko_text}")

            full_body = "\n\n".join(sections).strip()
            chunks = split_text_chunks(full_body)
            if not chunks and images:
                chunks = [f"[작성자: @{author_handle}]"]

            if processed_in_run > 0:
                time.sleep(post_interval)

            parent_id = None
            all_ok = True
            for idx, chunk in enumerate(chunks):
                if idx > 0:
                    time.sleep(5)
                posted_id = post_to_threads(
                    user_id=account_mgr.threads_user_id,
                    token=account_mgr.threads_access_token,
                    text=chunk,
                    image_urls=images if idx == 0 else None,
                    reply_to_id=parent_id,
                )
                if posted_id:
                    parent_id = posted_id
                else:
                    all_ok = False
                    break

            if all_ok and parent_id:
                processed_ids.append(entry_id)
                processed_set.add(entry_id)
                today_posted += 1
                daily_counts[today_key] = today_posted
                state["processed_ids"] = processed_ids
                state["daily_counts"] = daily_counts
                save_state(state)
                processed_in_run += 1
    finally:
        lock.release()


if __name__ == "__main__":
    include_replies_flag = os.getenv("INCLUDE_REPLIES", "false").strip().lower() in {"1", "true", "yes"}
    mgr = AccountManager(
        source_username=os.getenv("SOURCE_USERNAME", "Jaemyung_Lee"),
        threads_user_id=os.environ["THREADS_USER_ID"],
        threads_access_token=os.environ["THREADS_ACCESS_TOKEN"],
        include_replies=include_replies_flag,
    )
    target_feed_url = resolve_feed_url(mgr.source_username)
    run_batch(
        account_mgr=mgr,
        feed_url=target_feed_url,
        max_items=MAX_ITEMS_PER_RUN,
        daily_max=DAILY_MAX_POSTS,
        post_interval=POST_INTERVAL_SECONDS,
    )
