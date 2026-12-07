import json
import os
import time
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
import feedparser
import requests
from bs4 import BeautifulSoup
from deep_translator import GoogleTranslator

STATE_FILE = "processed_posts.json"
THREADS_API_BASE = "https://graph.threads.net/v1.0"
MAX_THREAD_LENGTH = 480
KST = timezone(timedelta(hours=9))


class AccountManager:
    """퍼오는 계정과 업로드 계정을 언제든지 함수로 변경할 수 있는 관리자"""

    def __init__(self, source_username: str, threads_user_id: str, threads_access_token: str, include_replies: bool = True):
        self.source_username = source_username.lstrip("@")
        self.include_replies = include_replies
        self.threads_user_id = threads_user_id
        self.threads_access_token = threads_access_token

    def set_source_account(self, x_username: str, include_replies: bool = True):
        self.source_username = x_username.lstrip("@")
        self.include_replies = include_replies

    def set_upload_account(self, threads_user_id: str, threads_access_token: str):
        self.threads_user_id = threads_user_id
        self.threads_access_token = threads_access_token


def load_state() -> dict:
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    return {"initialized_at": None, "processed_ids": []}


def save_state(state: dict):
    state["processed_ids"] = state["processed_ids"][-1000:]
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


def extract_post_and_reply_context(entry, target_username: str):
    """타겟 계정 본문 및 대댓글(원글 인용 블록 포함) 추출"""
    title = (getattr(entry, "title", "") or "").strip()
    summary_html = getattr(entry, "summary", "") or ""
    soup = BeautifulSoup(summary_html, "html.parser")

    images = []
    for img in soup.find_all("img"):
        src = img.get("src")
        if src and src.startswith("http") and src not in images:
            images.append(src)

    for br in soup.find_all("br"):
        br.replace_with("\n")

    parent_texts = []
    for bq in soup.find_all("blockquote"):
        bq_text = bq.get_text("\n").strip()
        if bq_text:
            parent_texts.append(bq_text)
        bq.decompose()

    reply_or_main_text = soup.get_text("\n").strip()
    is_reply_by_target = (
        title.startswith("Re:")
        or reply_or_main_text.startswith("@")
        or len(parent_texts) > 0
    )

    if is_reply_by_target and parent_texts:
        parent_block = "\n".join(parent_texts)
        combined_orig = (
            f"[원본 글]\n{parent_block}\n\n"
            f"[@{target_username} 답글]\n{reply_or_main_text}"
        )
    elif is_reply_by_target:
        combined_orig = f"[@{target_username} 답글]\n{reply_or_main_text}"
    else:
        combined_orig = reply_or_main_text

    return combined_orig.strip(), images


def translate_to_korean(text: str) -> str:
    if not text:
        return ""
    try:
        return GoogleTranslator(source="auto", target="ko").translate(text)
    except Exception as e:
        print(f"[번역 오류] {e}")
        return "(번역 실패)"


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

    if image_urls and len(image_urls) == 1:
        payload["media_type"] = "IMAGE"
        payload["image_url"] = image_urls[0]
    elif image_urls and len(image_urls) > 1:
        children_ids = []
        for img_url in image_urls[:10]:
            item_res = requests.post(
                url_create,
                data={
                    "media_type": "IMAGE",
                    "image_url": img_url,
                    "is_carousel_item": "true",
                    "access_token": token,
                },
                timeout=20,
            ).json()
            if "id" in item_res:
                children_ids.append(item_res["id"])
        if children_ids:
            payload["media_type"] = "CAROUSEL"
            payload["children"] = ",".join(children_ids)
        else:
            payload["media_type"] = "TEXT"
    else:
        payload["media_type"] = "TEXT"

    res = requests.post(url_create, data=payload, timeout=20).json()
    creation_id = res.get("id")
    if not creation_id:
        print(f"[컨테이너 생성 실패] {res}")
        return None

    if image_urls:
        time.sleep(5)

    pub_res = requests.post(
        url_publish,
        data={"creation_id": creation_id, "access_token": token},
        timeout=20,
    ).json()
    return pub_res.get("id")


def fetch_entries_from_sources(rss_base_urls: list, username: str, include_replies: bool = True):
    clean_user = username.lstrip("@")
    for base_url in rss_base_urls:
        root = base_url.rstrip("/")
        candidates = (
            [f"{root}/{clean_user}/includeReplies=1", f"{root}/{clean_user}/true", f"{root}/{clean_user}"]
            if include_replies
            else [f"{root}/{clean_user}/false", f"{root}/{clean_user}"]
        )
        for url in candidates:
            try:
                resp = requests.get(
                    url,
                    headers={"User-Agent": "Mozilla/5.0 (compatible; Feedbot/1.0)"},
                    timeout=15,
                )
                if resp.status_code != 200 or not resp.text.strip():
                    continue
                parsed = feedparser.parse(resp.text)
                if getattr(parsed, "entries", None):
                    print(f"[피드 수신 성공] {url} ({len(parsed.entries)}건)")
                    return parsed.entries
            except Exception as e:
                print(f"[피드 조회 실패] {url} -> {e}")
    return []


def run_batch(account_mgr: AccountManager, rss_base_urls: list, backfill_historical: bool = True):
    state = load_state()
    now_kst = datetime.now(KST)

    if not state.get("initialized_at"):
        state["initialized_at"] = now_kst.isoformat()
    base_start_dt = datetime.fromisoformat(state["initialized_at"])
    processed_ids = state.get("processed_ids", [])

    entries = fetch_entries_from_sources(
        rss_base_urls=rss_base_urls,
        username=account_mgr.source_username,
        include_replies=account_mgr.include_replies,
    )
    if not entries:
        print("피드 항목 없음")
        save_state(state)
        return

    for entry in reversed(entries):
        entry_id = getattr(entry, "id", None) or getattr(entry, "link", None)
        if not entry_id or entry_id in processed_ids:
            continue

        post_dt_kst = parse_entry_datetime_kst(entry)
        is_historical = post_dt_kst < base_start_dt
        if is_historical and not backfill_historical:
            continue

        orig_text, images = extract_post_and_reply_context(entry, account_mgr.source_username)
        ko_text = translate_to_korean(orig_text)

        sections = []
        if is_historical:
            sections.append(f"[원본 게시일: {post_dt_kst.strftime('%Y-%m-%d %H:%M KST')}]")
        if orig_text:
            sections.append(orig_text)
        if ko_text:
            sections.append(f"---\n{ko_text}")

        full_body = "\n\n".join(sections).strip()
        chunks = split_text_chunks(full_body)
        if not chunks and images:
            chunks = [f"[원본 게시일: {post_dt_kst.strftime('%Y-%m-%d %H:%M KST')}]" if is_historical else ""]

        parent_id = None
        all_ok = True
        for idx, chunk in enumerate(chunks):
            posted_id = post_to_threads(
                user_id=account_mgr.threads_user_id,
                token=account_mgr.threads_access_token,
                text=chunk,
                image_urls=images if idx == 0 else None,
                reply_to_id=parent_id,
            )
            if posted_id:
                parent_id = posted_id
                time.sleep(2)
            else:
                all_ok = False
                break

        if all_ok and parent_id:
            processed_ids.append(entry_id)
            state["processed_ids"] = processed_ids
            save_state(state)


if __name__ == "__main__":
    mgr = AccountManager(
        source_username=os.getenv("SOURCE_USERNAME", "Jaemyung_Lee"),
        threads_user_id=os.environ["THREADS_USER_ID"],
        threads_access_token=os.environ["THREADS_ACCESS_TOKEN"],
        include_replies=True,
    )
    env_urls = os.getenv("RSS_BASE_URLS", "").strip()
    if env_urls:
        base_urls = [u.strip() for u in env_urls.split(",") if u.strip()]
    else:
        single_url = os.getenv("RSS_BASE_URL", "https://rsshub.app/twitter/user").strip()
        base_urls = [
            single_url,
            "https://rsshub.rssforever.com/twitter/user",
            "https://rsshub.pseudoyu.com/twitter/user",
            "https://rsshub.moeyu.cn/twitter/user",
        ]
    run_batch(
        account_mgr=mgr,
        rss_base_urls=base_urls,
        backfill_historical=True,
    )
