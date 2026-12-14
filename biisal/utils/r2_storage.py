import os
import json
import asyncio
import datetime
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

MANIFEST_KEY = "file-manifest.json"
METADATA_KEY = "website_metadata.json"


def r2_config_missing() -> list:
    need = ["R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_ACCOUNT_ID", "R2_BUCKET_NAME"]
    return [k for k in need if not os.environ.get(k)]


class R2Storage:
    def __init__(self):
        self.bucket = os.environ["R2_BUCKET_NAME"]
        self.client = boto3.client(
            "s3",
            endpoint_url=f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
            aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
            aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
            region_name="auto",
            config=Config(signature_version="s3v4", retries={"max_attempts": 5}),
        )

    def _exists(self, key: str) -> bool:
        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def _put_json(self, key: str, data) -> None:
        body = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
        self.client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=body,
            ContentType="application/json; charset=utf-8",
        )

    def _get_json(self, key: str, default):
        try:
            obj = self.client.get_object(Bucket=self.bucket, Key=key)
            return json.loads(obj["Body"].read().decode("utf-8"))
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return default
            raise

    def _upload_unique(self, folder: str, stem: str, data) -> str:
        """Upload as folder/stem.json; if taken, use stem_1.json, stem_2.json ..."""
        n = 0
        while True:
            file_name = f"{stem}.json" if n == 0 else f"{stem}_{n}.json"
            key = f"{folder}/{file_name}" if folder else file_name
            if not self._exists(key):
                self._put_json(key, data)
                return file_name
            n += 1

    async def upload_unique(self, folder: str, stem: str, data) -> str:
        return await asyncio.to_thread(self._upload_unique, folder, stem, data)

    async def get_json(self, key: str, default):
        return await asyncio.to_thread(self._get_json, key, default)

    async def put_json(self, key: str, data) -> None:
        await asyncio.to_thread(self._put_json, key, data)


def _new_node(name: str) -> dict:
    return {
        "name": name,
        "type": "Content Folder",
        "stats": {"sub_folders": 0, "items": 0, "questions": 0, "articles": 0},
        "children": [],
    }


def add_to_metadata(meta: dict, folder_path: str, question_count: int) -> None:
    """Add one quiz file to the website_metadata.json tree, creating folders as needed."""
    chain = [meta]
    node = meta
    for part in [p for p in folder_path.split("/") if p]:
        child = next((c for c in node.setdefault("children", []) if c.get("name") == part), None)
        if child is None:
            child = _new_node(part)
            node["children"].append(child)
            node.setdefault("stats", {}).setdefault("sub_folders", 0)
            node["stats"]["sub_folders"] += 1
            if node is not meta and node["stats"].get("items", 0) == 0:
                node["type"] = "Category"
        chain.append(child)
        node = child
    for n in chain:
        st = n.setdefault("stats", {"sub_folders": 0, "items": 0, "questions": 0, "articles": 0})
        st["items"] = st.get("items", 0) + 1
        st["questions"] = st.get("questions", 0) + question_count


def add_to_manifest(manifest: dict, folder_path: str, file_name: str) -> None:
    folders = manifest.setdefault("folders", {})
    entry = folders.setdefault(folder_path, {"type": "quiz", "files": []})
    if file_name not in entry["files"]:
        entry["files"].append(file_name)
    manifest["lastUpdated"] = datetime.date.today().isoformat()
