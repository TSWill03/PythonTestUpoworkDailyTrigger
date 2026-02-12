import os
import io
import csv
import json
import time
import logging
from typing import Dict, List, Optional, Tuple

import requests
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload, MediaIoBaseUpload
from google.oauth2.credentials import Credentials

# -------------------------
# CONFIG (env vars)
# -------------------------
API_BASE_URL = os.getenv("API_BASE_URL", "").rstrip("/")
API_KEY = os.getenv("API_KEY", "")
USERS_CSV_FILE_ID = os.getenv("USERS_CSV_FILE_ID", "")  # easiest: Drive fileId
DRIVE_ROOT_FOLDER_ID = os.getenv("DRIVE_ROOT_FOLDER_ID", "root")  # "root" or a folderId
OAUTH_TOKEN_JSON = os.getenv("OAUTH_TOKEN_JSON", "token.json")  # OAuth refresh token file
STATE_PATH = os.getenv("STATE_PATH", "state.json")
RUN_SLEEP_SEC = float(os.getenv("RUN_SLEEP_SEC", "0.2"))  # gentle pacing between API calls

# If API pagination differs, adapt these keys:
PAGINATION_CURSOR_KEY = os.getenv("PAGINATION_CURSOR_KEY", "next_cursor")
VIDEOS_LIST_KEY = os.getenv("VIDEOS_LIST_KEY", "videos")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("archiver")


# -------------------------
# Google Drive helpers
# -------------------------
def get_drive_service() -> object:
    """
    Uses OAuth token.json (with refresh token) to access the user's My Drive.
    token.json should contain valid OAuth creds (generated once).
    """
    if not os.path.exists(OAUTH_TOKEN_JSON):
        raise FileNotFoundError(f"OAuth token file not found: {OAUTH_TOKEN_JSON}")

    creds = Credentials.from_authorized_user_file(OAUTH_TOKEN_JSON, scopes=[
        "https://www.googleapis.com/auth/drive"
    ])
    return build("drive", "v3", credentials=creds)


def drive_download_file(service, file_id: str) -> bytes:
    request = service.files().get_media(fileId=file_id)
    fh = io.BytesIO()
    downloader = MediaIoBaseDownload(fh, request)
    done = False
    while not done:
        status, done = downloader.next_chunk()
        if status:
            log.info("Downloading users.csv: %d%%", int(status.progress() * 100))
    return fh.getvalue()


def drive_find_or_create_folder(service, name: str, parent_id: str) -> str:
    # Search folder by name under parent
    q = (
        f"mimeType='application/vnd.google-apps.folder' "
        f"and name='{name}' and '{parent_id}' in parents and trashed=false"
    )
    res = service.files().list(q=q, fields="files(id,name)", pageSize=10).execute()
    files = res.get("files", [])
    if files:
        return files[0]["id"]

    folder_metadata = {
        "name": name,
        "mimeType": "application/vnd.google-apps.folder",
        "parents": [parent_id],
    }
    folder = service.files().create(body=folder_metadata, fields="id").execute()
    return folder["id"]


def drive_file_exists(service, parent_folder_id: str, filename: str) -> bool:
    q = (
        f"'{parent_folder_id}' in parents and name='{filename}' "
        f"and trashed=false"
    )
    res = service.files().list(q=q, fields="files(id)", pageSize=1).execute()
    return len(res.get("files", [])) > 0


def drive_upload_bytes(service, parent_folder_id: str, filename: str, content: bytes) -> str:
    media = MediaIoBaseUpload(io.BytesIO(content), mimetype="video/mp4", resumable=True)
    file_metadata = {"name": filename, "parents": [parent_folder_id]}
    created = service.files().create(body=file_metadata, media_body=media, fields="id").execute()
    return created["id"]


# -------------------------
# State helpers
# -------------------------
def load_state(path: str) -> Dict:
    if not os.path.exists(path):
        return {"processed": {}}  # processed[username] = set(video_id)
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def save_state(path: str, state: Dict) -> None:
    with open(path, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, ensure_ascii=False)


def is_processed(state: Dict, username: str, video_id: str) -> bool:
    return video_id in set(state.get("processed", {}).get(username, []))


def mark_processed(state: Dict, username: str, video_id: str) -> None:
    state.setdefault("processed", {}).setdefault(username, [])
    if video_id not in state["processed"][username]:
        state["processed"][username].append(video_id)


# -------------------------
# API helpers (adapt to API spec)
# -------------------------
def api_list_videos(username: str, cursor: Optional[str] = None) -> Dict:
    """
    Expected response example:
    {
      "videos": [{"id":"123","download_url":"...","published_at":"..."}],
      "next_cursor": "abc"  # or null/empty
    }
    """
    headers = {"Authorization": f"Bearer {API_KEY}"} if API_KEY else {}
    params = {"username": username}
    if cursor:
        params["cursor"] = cursor

    url = f"{API_BASE_URL}/videos"
    r = requests.get(url, headers=headers, params=params, timeout=60)
    if r.status_code == 429:
        raise RuntimeError("Rate limited (429)")
    r.raise_for_status()
    return r.json()


def download_video_bytes(download_url: str) -> bytes:
    with requests.get(download_url, stream=True, timeout=120) as r:
        r.raise_for_status()
        return r.content


# -------------------------
# Core workflow
# -------------------------
def parse_users_csv(content: bytes) -> List[Tuple[str, str]]:
    rows: List[Tuple[str, str]] = []
    reader = csv.DictReader(io.StringIO(content.decode("utf-8", errors="replace")))
    for row in reader:
        username = (row.get("username") or "").strip()
        project = (row.get("projectname") or "").strip()
        if not username or not project:
            log.warning("Skipping CSV row with missing fields: %s", row)
            continue
        rows.append((username, project))
    return rows


def ensure_target_folder(service, projectname: str, username: str) -> str:
    project_folder = drive_find_or_create_folder(service, projectname, DRIVE_ROOT_FOLDER_ID)
    user_folder = drive_find_or_create_folder(service, username, project_folder)
    dv_folder = drive_find_or_create_folder(service, "downloaded_videos", user_folder)
    return dv_folder


def process_account(service, state: Dict, username: str, projectname: str) -> None:
    log.info("Processing account: username=%s project=%s", username, projectname)
    target_folder_id = ensure_target_folder(service, projectname, username)

    cursor = None
    page = 0
    while True:
        page += 1
        try:
            payload = api_list_videos(username, cursor=cursor)
        except Exception as e:
            log.error("API error for %s (page %d): %s", username, page, str(e))
            break

        videos = payload.get(VIDEOS_LIST_KEY, []) or []
        log.info("Fetched %d videos (page %d) for %s", len(videos), page, username)

        for v in videos:
            video_id = str(v.get("id") or "").strip()
            url = (v.get("download_url") or "").strip()
            if not video_id:
                log.info("SKIP: missing video_id (username=%s)", username)
                continue

            filename = f"{video_id}.mp4"

            # Duplicate prevention: local state + Drive exists check
            if is_processed(state, username, video_id):
                log.info("SKIP: already processed in state (%s)", filename)
                continue
            if drive_file_exists(service, target_folder_id, filename):
                log.info("SKIP: file already exists in Drive (%s)", filename)
                mark_processed(state, username, video_id)
                continue
            if not url:
                log.info("SKIP: missing download_url (%s)", filename)
                continue

            # Download + upload
            try:
                content = download_video_bytes(url)
                drive_upload_bytes(service, target_folder_id, filename, content)
                mark_processed(state, username, video_id)
                log.info("OK: uploaded %s to Drive", filename)
            except Exception as e:
                log.error("FAIL: %s (%s)", filename, str(e))
                continue

            time.sleep(RUN_SLEEP_SEC)

        cursor = payload.get(PAGINATION_CURSOR_KEY)
        if not cursor:
            break

    save_state(STATE_PATH, state)


def main():
    if not API_BASE_URL or not USERS_CSV_FILE_ID:
        raise ValueError("Missing required env vars: API_BASE_URL, USERS_CSV_FILE_ID (and API_KEY if needed).")

    drive = get_drive_service()
    state = load_state(STATE_PATH)

    csv_bytes = drive_download_file(drive, USERS_CSV_FILE_ID)
    accounts = parse_users_csv(csv_bytes)

    log.info("Loaded %d accounts from users.csv", len(accounts))
    for username, projectname in accounts:
        process_account(drive, state, username, projectname)

    log.info("DONE.")


if __name__ == "__main__":
    main()
