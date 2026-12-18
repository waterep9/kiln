"""内容寻址 Blob 存储（缓存归档与构建产物共用）。

- 路径 `root/<sha[:2]>/<sha>`，写入走同目录临时文件 + `os.replace`，不会出现半截文件；
- 读回时重新计算 sha256，与寻址名不一致即抛 `BlobCorrupted`（磁盘损坏 / 篡改都能发现）；
- 删除由 Store 在事务提交后按引用计数触发（`refs == 0` 才 unlink），
  这里只提供无锁的文件级原语。
"""

from __future__ import annotations

import hashlib
import os
import threading
import uuid


class BlobStore:
    def __init__(self, root: str) -> None:
        self.root = os.path.abspath(root)
        os.makedirs(self.root, exist_ok=True)
        self._lock = threading.Lock()

    @staticmethod
    def digest(data: bytes) -> str:
        return hashlib.sha256(data).hexdigest()

    def path_for(self, sha: str) -> str:
        return os.path.join(self.root, sha[:2], sha)

    def exists(self, sha: str) -> bool:
        return os.path.exists(self.path_for(sha))

    def put(self, data: bytes) -> tuple[str, int]:
        sha = self.digest(data)
        path = self.path_for(sha)
        if os.path.exists(path):
            return sha, len(data)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = f"{path}.{uuid.uuid4().hex}.tmp"
        with open(tmp, "wb") as fh:
            fh.write(data)
        os.replace(tmp, path)
        return sha, len(data)

    def get(self, sha: str) -> bytes:
        from .errors import BlobCorrupted

        path = self.path_for(sha)
        try:
            with open(path, "rb") as fh:
                data = fh.read()
        except FileNotFoundError as exc:
            raise BlobCorrupted("对象数据缺失", sha256=sha) from exc
        actual = self.digest(data)
        if actual != sha:
            raise BlobCorrupted(
                "对象数据校验失败", sha256=sha, actual=actual
            )
        return data

    def delete(self, sha: str) -> bool:
        path = self.path_for(sha)
        try:
            os.unlink(path)
            return True
        except FileNotFoundError:
            return False
