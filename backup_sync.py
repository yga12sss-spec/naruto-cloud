#!/usr/bin/env python3
"""
Hugging Face Dataset Git LFS 3-step sync & backup tool (pure Python stdlib).
- Step 1: POST /api/datasets/{repo}/preupload/main
- Step 2: POST /{repo}.git/info/lfs/objects/batch -> PUT upload -> POST verify
- Step 3: POST /api/datasets/{repo}/commit/main (NDJSON header + lfsFile)

Commands:
  python3 backup_sync.py download-bundle <target_dir>
  python3 backup_sync.py restore-save <save_json_path>
  python3 backup_sync.py backup-save <save_json_path> [--force]
  python3 backup_sync.py upload-file <local_path> <remote_path> [commit_msg]
  python3 backup_sync.py daemon <save_json_path> [interval_sec]
"""

import base64
import gzip
import hashlib
import json
import os
import shutil
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

HF_BASE = "https://huggingface.co"
STATUS_FILE = Path("/tmp/naruto_logs/backup_status.json")

BUNDLE_REMOTE = "pgame_bundle.tar.gz"
SAVE_REMOTE = "naruto_save_latest.json.gz"


def get_hf_config():
    repo = os.environ.get("HF_REPO", "yvippro11/naruto-save").strip()
    token = os.environ.get("HF_TOKEN", "").strip()
    return repo, token


def write_status(data):
    try:
        STATUS_FILE.parent.mkdir(parents=True, exist_ok=True)
        cur = {}
        if STATUS_FILE.exists():
            try:
                cur = json.loads(STATUS_FILE.read_text(encoding="utf-8"))
            except Exception:
                cur = {}
        cur.update(data)
        cur["updated_at"] = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())
        STATUS_FILE.write_text(json.dumps(cur, indent=2), encoding="utf-8")
    except Exception:
        pass


def hf_request(url, method="GET", data=None, headers=None, timeout=120):
    hdrs = {"User-Agent": "naruto-cloud-sync/1.0"}
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, dict(resp.headers), resp.read()


def download_hf_file(remote_path, dest_path):
    repo, token = get_hf_config()
    if not repo or not token:
        raise RuntimeError("Missing HF_REPO or HF_TOKEN environment variable")
    url = f"{HF_BASE}/datasets/{repo}/resolve/main/{remote_path}"
    req = urllib.request.Request(
        url,
        headers={
            "Authorization": f"Bearer {token}",
            "User-Agent": "naruto-cloud-sync/1.0",
        },
    )
    tmp = str(dest_path) + ".part"
    with urllib.request.urlopen(req, timeout=180) as resp, open(tmp, "wb") as out:
        while True:
            chunk = resp.read(65536)
            if not chunk:
                break
            out.write(chunk)
    os.replace(tmp, dest_path)
    return os.path.getsize(dest_path)


def upload_hf_lfs(local_path, remote_path, commit_message="Update file"):
    """3-step Hugging Face Git LFS upload (never overwrites unrelated files)."""
    repo, token = get_hf_config()
    if not repo or not token:
        raise RuntimeError("Missing HF_REPO or HF_TOKEN environment variable")

    local_path = Path(local_path)
    size = local_path.stat().st_size
    h = hashlib.sha256()
    with open(local_path, "rb") as f:
        sample = f.read(512)
        h.update(sample)
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    oid = h.hexdigest()

    auth_hdr = {"Authorization": f"Bearer {token}"}

    # Step 1: preupload
    pre_url = f"{HF_BASE}/api/datasets/{repo}/preupload/main"
    pre_body = json.dumps(
        {
            "files": [
                {
                    "path": remote_path,
                    "size": size,
                    "sample": base64.b64encode(sample).decode("ascii"),
                }
            ]
        }
    ).encode("utf-8")
    _, _, raw = hf_request(
        pre_url,
        method="POST",
        data=pre_body,
        headers={**auth_hdr, "Content-Type": "application/json"},
    )
    pre_resp = json.loads(raw.decode("utf-8"))
    upload_mode = pre_resp["files"][0].get("uploadMode", "lfs")

    if upload_mode == "regular":
        # Small non-LFS file: direct base64 commit
        b64 = base64.b64encode(local_path.read_bytes()).decode("ascii")
        ndjson = (
            json.dumps({"key": "header", "value": {"summary": commit_message}})
            + "\n"
            + json.dumps(
                {
                    "key": "file",
                    "value": {
                        "path": remote_path,
                        "encoding": "base64",
                        "content": b64,
                    },
                }
            )
            + "\n"
        ).encode("utf-8")
    else:
        # Step 2: LFS batch -> PUT -> verify
        batch_url = f"{HF_BASE}/datasets/{repo}.git/info/lfs/objects/batch"
        batch_body = json.dumps(
            {
                "operation": "upload",
                "transfers": ["basic", "multipart"],
                "hash_algo": "sha_256",
                "objects": [{"oid": oid, "size": size}],
            }
        ).encode("utf-8")
        _, _, raw = hf_request(
            batch_url,
            method="POST",
            data=batch_body,
            headers={
                **auth_hdr,
                "Accept": "application/vnd.git-lfs+json",
                "Content-Type": "application/vnd.git-lfs+json",
            },
        )
        batch_resp = json.loads(raw.decode("utf-8"))
        obj = batch_resp["objects"][0]
        if "error" in obj:
            raise RuntimeError(f"LFS batch error: {obj['error']}")

        actions = obj.get("actions") or {}
        if "upload" in actions:
            up = actions["upload"]
            up_headers = dict(up.get("header") or {})
            # Stream upload via PUT
            if up_headers.get("chunk_size"):
                # Multipart upload
                chunk_size = int(up_headers["chunk_size"])
                parts = []
                with open(local_path, "rb") as f:
                    idx = 1
                    while True:
                        buf = f.read(chunk_size)
                        if not buf:
                            break
                        part_url = up_headers[str(idx)]
                        req = urllib.request.Request(part_url, data=buf, method="PUT")
                        with urllib.request.urlopen(req, timeout=300) as r:
                            etag = r.headers.get("ETag", "").strip('"')
                        parts.append({"partNumber": idx, "etag": etag})
                        idx += 1
                comp_url = actions["verify"]["href"]
                comp_hdrs = dict(actions["verify"].get("header") or {})
                comp_hdrs["Content-Type"] = "application/json"
                comp_body = json.dumps({"oid": oid, "parts": parts}).encode("utf-8")
                hf_request(comp_url, method="POST", data=comp_body, headers=comp_hdrs, timeout=120)
            else:
                # Single-part PUT
                up_headers["Content-Length"] = str(size)
                with open(local_path, "rb") as f:
                    data_bytes = f.read()
                hf_request(up["href"], method="PUT", data=data_bytes, headers=up_headers, timeout=300)
                if "verify" in actions:
                    ver = actions["verify"]
                    ver_hdrs = dict(ver.get("header") or {})
                    ver_hdrs["Content-Type"] = "application/json"
                    ver_body = json.dumps({"oid": oid, "size": size}).encode("utf-8")
                    hf_request(ver["href"], method="POST", data=ver_body, headers=ver_hdrs, timeout=120)

        # Step 3: Commit NDJSON with lfsFile
        ndjson = (
            json.dumps({"key": "header", "value": {"summary": commit_message}})
            + "\n"
            + json.dumps(
                {
                    "key": "lfsFile",
                    "value": {
                        "path": remote_path,
                        "algo": "sha256",
                        "oid": oid,
                        "size": size,
                    },
                }
            )
            + "\n"
        ).encode("utf-8")

    commit_url = f"{HF_BASE}/api/datasets/{repo}/commit/main"
    _, _, raw = hf_request(
        commit_url,
        method="POST",
        data=ndjson,
        headers={**auth_hdr, "Content-Type": "application/x-ndjson"},
        timeout=120,
    )
    return json.loads(raw.decode("utf-8"))


def cmd_download_bundle(target_dir):
    target_dir = Path(target_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(suffix=".tar.gz", delete=False) as tf:
        tmp_path = tf.name
    try:
        print(f"[sync] Downloading {BUNDLE_REMOTE} from HF...")
        sz = download_hf_file(BUNDLE_REMOTE, tmp_path)
        print(f"[sync] Downloaded {sz} bytes, extracting to {target_dir}...")
        with tarfile.open(tmp_path, "r:gz") as tar:
            tar.extractall(path=target_dir)
        write_status({"bundle_ok": True, "bundle_bytes": sz})
        print("[sync] Bundle extracted successfully.")
    finally:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)


def cmd_restore_save(save_path):
    save_path = Path(save_path)
    save_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(suffix=".json.gz", delete=False) as tf:
        tmp_gz = tf.name
    try:
        print(f"[sync] Checking {SAVE_REMOTE} on HF...")
        sz = download_hf_file(SAVE_REMOTE, tmp_gz)
        with gzip.open(tmp_gz, "rb") as gz_in:
            raw = gz_in.read()
        data = json.loads(raw.decode("utf-8"))
        tmp_json = str(save_path) + ".restored"
        with open(tmp_json, "wb") as out:
            out.write(raw)
        os.replace(tmp_json, save_path)
        n_acc = len(data.get("accounts") or {})
        print(f"[sync] Restored save.json ({sz} bytes gz, {n_acc} accounts).")
        write_status({"restore_ok": True, "restored_accounts": n_acc})
    except urllib.error.HTTPError as e:
        if e.code == 404:
            print("[sync] No previous save on HF yet (404). Starting fresh.")
            write_status({"restore_ok": True, "restored_accounts": 0, "note": "fresh_start"})
        else:
            print(f"[sync] Restore HTTP error: {e}")
            write_status({"restore_ok": False, "restore_error": str(e)})
    except Exception as e:
        print(f"[sync] Restore error: {e}")
        write_status({"restore_ok": False, "restore_error": str(e)})
    finally:
        if os.path.exists(tmp_gz):
            os.unlink(tmp_gz)


_last_hash = None


def cmd_backup_save(save_path, force=False):
    global _last_hash
    save_path = Path(save_path)
    if not save_path.exists() or save_path.stat().st_size == 0:
        print("[sync] save.json missing or empty, skip backup.")
        return False

    raw = save_path.read_bytes()
    # Validate JSON before uploading so we never corrupt HF backup
    parsed = json.loads(raw.decode("utf-8"))
    n_acc = len(parsed.get("accounts") or {})
    cur_hash = hashlib.sha256(raw).hexdigest()

    if not force and cur_hash == _last_hash:
        return False

    with tempfile.NamedTemporaryFile(suffix=".json.gz", delete=False) as tf:
        tmp_gz = tf.name
    try:
        with gzip.open(tmp_gz, "wb", compresslevel=6) as gz_out:
            gz_out.write(raw)
        gz_sz = os.path.getsize(tmp_gz)
        ts = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())
        res = upload_hf_lfs(tmp_gz, SAVE_REMOTE, commit_message=f"Auto-save ({n_acc} accounts) at {ts}")
        _last_hash = cur_hash
        print(f"[sync] Backed up save.json ({gz_sz} bytes gz, {n_acc} accounts) -> HF OK")
        write_status(
            {
                "last_backup_ok": True,
                "last_backup_at": ts,
                "last_backup_bytes": gz_sz,
                "accounts_count": n_acc,
                "last_commit": res.get("commitOid", ""),
            }
        )
        return True
    except Exception as e:
        print(f"[sync] Backup failed: {e}")
        write_status({"last_backup_ok": False, "last_backup_error": str(e)})
        return False
    finally:
        if os.path.exists(tmp_gz):
            os.unlink(tmp_gz)


def cmd_restore_acl(acl_path):
    acl_path = Path(acl_path)
    acl_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        sz = download_hf_file("proxy_acl.json", acl_path)
        json.loads(acl_path.read_text(encoding="utf-8"))
        print(f"[sync] Restored proxy_acl.json ({sz} bytes).")
    except urllib.error.HTTPError as e:
        if e.code == 404:
            print("[sync] No proxy_acl.json on HF yet (404). Using default open ACL.")
        else:
            print(f"[sync] Restore ACL HTTP error: {e}")
    except Exception as e:
        print(f"[sync] Restore ACL error: {e}")


def cmd_daemon(save_path, interval=180):
    print(f"[sync] Daemon running every {interval}s for {save_path}")
    # Seed initial hash from restored file so we don't immediately re-upload identical state
    p = Path(save_path)
    global _last_hash
    if p.exists():
        try:
            _last_hash = hashlib.sha256(p.read_bytes()).hexdigest()
        except Exception:
            pass
    while True:
        time.sleep(interval)
        try:
            cmd_backup_save(save_path, force=False)
        except Exception as e:
            print(f"[sync] Daemon loop error: {e}")


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(1)
    cmd = sys.argv[1]
    if cmd == "download-bundle":
        cmd_download_bundle(sys.argv[2])
    elif cmd == "restore-save":
        cmd_restore_save(sys.argv[2])
    elif cmd == "restore-acl":
        cmd_restore_acl(sys.argv[2])
    elif cmd == "backup-save":
        force = "--force" in sys.argv[3:]
        ok = cmd_backup_save(sys.argv[2], force=force)
        sys.exit(0 if ok or not force else 1)
    elif cmd == "upload-file":
        local_p = sys.argv[2]
        remote_p = sys.argv[3]
        msg = sys.argv[4] if len(sys.argv) > 4 else f"Upload {remote_p}"
        res = upload_hf_lfs(local_p, remote_p, commit_message=msg)
        print(json.dumps(res))
    elif cmd == "daemon":
        interval = int(sys.argv[3]) if len(sys.argv) > 3 else 180
        cmd_daemon(sys.argv[2], interval)
    else:
        print(f"Unknown command: {cmd}")
        sys.exit(1)


if __name__ == "__main__":
    main()
