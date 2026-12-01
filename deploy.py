#!/usr/bin/env python3
"""
Deploy script for Ninja Rebirth Cloud (Render Free + Hugging Face + GitHub).

Commands:
  python deploy.py local   - Validate Python/JSON/JS syntax & build pgame_bundle.tar.gz (excludes save.json)
  python deploy.py upload  - Upload pgame_bundle.tar.gz to HF via Git LFS & push atomic commit to GitHub
"""

import base64
import json
import os
import py_compile
import shutil
import subprocess
import sys
import tarfile
import urllib.error
import urllib.request
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent
GAME_SRC = Path(os.environ.get("GAME_SRC", r"C:\Users\hain7\.gemini\antigravity\scratch\ninja-rebirth-android\ninja-rebirth-local"))
BUNDLE_OUT = PROJECT_DIR / "pgame_bundle.tar.gz"

HF_REPO = os.environ.get("HF_REPO", "yvippro11/naruto-save")
GH_REPO = os.environ.get("GH_REPO", "yga12sss-spec/naruto-cloud")

# Data files to include in code bundle (STRICTLY excludes save.json, save-sv1.json, backup/)
DATA_INCLUDE = [
    "ConfigData.json",
    "costumes.json",
    "giftcodes.json",
    "head_ok.json",
    "vn-source-1.0.4.99.json",
]


def check_syntax():
    print("[deploy] 1. Checking Python syntax...")
    for py in PROJECT_DIR.glob("*.py"):
        py_compile.compile(str(py), doraise=True)
        print(f"  OK: {py.name}")

    print("[deploy] 2. Checking JSON files...")
    for jf in DATA_INCLUDE:
        p = GAME_SRC / "data" / jf
        if p.exists():
            json.loads(p.read_text(encoding="utf-8"))
            print(f"  OK: data/{jf}")

    print("[deploy] 3. Checking Node.js syntax...")
    node_bin = shutil.which("node")
    if not node_bin:
        print("  SKIP: node not installed locally (Docker container uses node:20-slim)")
    else:
        for js in (GAME_SRC / "server").rglob("*.js"):
            if "node_modules" in js.parts or js.name.startswith("._"):
                continue
            r = subprocess.run([node_bin, "--check", str(js)], capture_output=True, text=True)
            if r.returncode != 0:
                raise RuntimeError(f"JS syntax error in {js}: {r.stderr}")
        print("  OK: All server/*.js valid")


def build_bundle():
    print(f"[deploy] 4. Packaging {BUNDLE_OUT.name} (excluding save.json & macOS ._* files)...")
    if not (GAME_SRC / "server" / "index.js").exists():
        raise FileNotFoundError(f"Missing server/index.js in {GAME_SRC}")

    def filter_fn(ti: tarfile.TarInfo):
        name = Path(ti.name).name
        if name.startswith("._") or name == ".DS_Store":
            return None
        return ti

    with tarfile.open(BUNDLE_OUT, "w:gz", compresslevel=6) as tar:
        tar.add(GAME_SRC / "server", arcname="server", filter=filter_fn)
        for df in DATA_INCLUDE:
            p = GAME_SRC / "data" / df
            if p.exists():
                tar.add(p, arcname=f"data/{df}", filter=filter_fn)
        hot_dir = GAME_SRC / "data" / "hot"
        if hot_dir.exists():
            tar.add(hot_dir, arcname="data/hot", filter=filter_fn)

    sz_mb = BUNDLE_OUT.stat().st_size / (1024 * 1024)
    print(f"[deploy] Built {BUNDLE_OUT} ({sz_mb:.2f} MB) — save.json NOT included (safe!)")


def cmd_local():
    check_syntax()
    build_bundle()
    print("[deploy] local check & bundle DONE.")


def cmd_upload():
    if not BUNDLE_OUT.exists():
        cmd_local()

    hf_token = os.environ.get("HF_TOKEN", "").strip()
    gh_token = os.environ.get("GH_TOKEN", "").strip()
    if not hf_token:
        raise RuntimeError("Missing HF_TOKEN env var")
    if not gh_token:
        raise RuntimeError("Missing GH_TOKEN env var")

    # 1. Upload pgame_bundle.tar.gz to Hugging Face via Git LFS 3-step API
    print(f"[deploy] Uploading {BUNDLE_OUT.name} -> HF dataset {HF_REPO} (Git LFS)...")
    env = dict(os.environ)
    env["HF_REPO"] = HF_REPO
    env["HF_TOKEN"] = hf_token
    r = subprocess.run(
        [sys.executable, str(PROJECT_DIR / "backup_sync.py"), "upload-file", str(BUNDLE_OUT), "pgame_bundle.tar.gz", "Update pgame_bundle.tar.gz"],
        env=env,
        capture_output=True,
        text=True,
    )
    if r.returncode != 0:
        raise RuntimeError(f"HF upload failed:\n{r.stdout}\n{r.stderr}")
    print("[deploy] HF upload OK:", r.stdout.strip())

    # 2. Push atomic commit to GitHub via GitHub REST API (no git binary required)
    print(f"[deploy] Pushing Docker/scripts to GitHub {GH_REPO}...")
    files_to_push = [
        "Dockerfile",
        "start_cloud.sh",
        "cloud_proxy.py",
        "backup_sync.py",
        "deploy.py",
        ".gitignore",
        "README.md",
    ]

    def gh_api(path, method="GET", body=None):
        url = f"https://api.github.com/repos/{GH_REPO}{path}"
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(
            url,
            data=data,
            method=method,
            headers={
                "Authorization": f"Bearer {gh_token}",
                "Accept": "application/vnd.github+json",
                "User-Agent": "naruto-cloud-deploy/1.0",
                "Content-Type": "application/json",
            },
        )
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read()
            return json.loads(raw.decode("utf-8")) if raw else {}

    # Check if main branch exists; if repo is completely empty, seed README.md via Contents API first
    parent_sha = None
    base_tree_sha = None
    try:
        ref = gh_api("/git/ref/heads/main")
        parent_sha = ref["object"]["sha"]
        commit_obj = gh_api(f"/git/commits/{parent_sha}")
        base_tree_sha = commit_obj["tree"]["sha"]
    except urllib.error.HTTPError as e:
        if e.code in (404, 409):
            print("[deploy] Empty repo detected — initializing main branch...")
            readme_bytes = (PROJECT_DIR / "README.md").read_bytes()
            init_resp = gh_api(
                "/contents/README.md",
                method="PUT",
                body={
                    "message": "Initial commit",
                    "content": base64.b64encode(readme_bytes).decode("ascii"),
                    "branch": "main",
                },
            )
            parent_sha = init_resp["commit"]["sha"]
            base_tree_sha = init_resp["commit"]["tree"]["sha"]
        else:
            raise

    # Create blobs & single atomic tree + commit
    tree_items = []
    for fname in files_to_push:
        raw = (PROJECT_DIR / fname).read_bytes()
        if fname.endswith(".sh"):
            raw = raw.replace(b"\r\n", b"\n")
        blob = gh_api(
            "/git/blobs",
            method="POST",
            body={"content": base64.b64encode(raw).decode("ascii"), "encoding": "base64"},
        )
        mode = "100755" if fname.endswith(".sh") else "100644"
        tree_items.append({"path": fname, "mode": mode, "type": "blob", "sha": blob["sha"]})

    tree_body = {"tree": tree_items}
    if base_tree_sha:
        tree_body["base_tree"] = base_tree_sha
    new_tree = gh_api("/git/trees", method="POST", body=tree_body)

    new_commit = gh_api(
        "/git/commits",
        method="POST",
        body={
            "message": "Deploy Ninja Rebirth Cloud (Render + HF LFS auto-save)",
            "tree": new_tree["sha"],
            "parents": [parent_sha],
        },
    )
    gh_api(
        "/git/refs/heads/main",
        method="PATCH",
        body={"sha": new_commit["sha"], "force": True},
    )
    print(f"[deploy] GitHub atomic commit OK -> main ({new_commit['sha'][:10]})")


def main():
    if len(sys.argv) < 2 or sys.argv[1] not in ("local", "upload"):
        print(__doc__)
        sys.exit(1)
    if sys.argv[1] == "local":
        cmd_local()
    else:
        cmd_upload()


if __name__ == "__main__":
    main()
