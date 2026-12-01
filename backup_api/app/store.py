"""磁盘持久化：作业元数据 + 只追加批次回执台账（纯标准库）。

目录布局（BACKUP_DIR 下）::

    receipts.jsonl          # 只追加的批次回执台账，每行一条 JSON，O_APPEND + fsync
    jobs/<job_id>.json      # 每个作业一份元数据，临时文件 + os.replace 原子替换
    jobs/<job_id>/          # 该作业的 CSV / ZIP 成品

设计目标：API 重启后仅凭磁盘即可重建作业视图；源库离线也能核对已完成备份、
下载原 ZIP。所有操作只用标准库，离线自测可直接使用。
"""
from __future__ import annotations

import json
import os
import tempfile
from typing import Optional


class JsonFileStore:
    def __init__(self, backup_dir: str) -> None:
        self.backup_dir = backup_dir
        self.jobs_dir = os.path.join(backup_dir, "jobs")
        self.receipts_path = os.path.join(backup_dir, "receipts.jsonl")
        os.makedirs(self.jobs_dir, exist_ok=True)

    # ---------------- 作业元数据 ----------------

    def job_file(self, job_id: str) -> str:
        return os.path.join(self.jobs_dir, f"{job_id}.json")

    def save_job(self, data: dict) -> None:
        """原子写入作业元数据（同目录临时文件 + replace + fsync）。"""
        target = self.job_file(data["job_id"])
        fd, tmp = tempfile.mkstemp(prefix=".job-", suffix=".tmp", dir=self.jobs_dir)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fp:
                json.dump(data, fp, ensure_ascii=False, indent=2)
                fp.flush()
                os.fsync(fp.fileno())
            os.replace(tmp, target)
            self._fsync_dir(self.jobs_dir)
        except BaseException:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass
            raise

    def load_job_file(self, path: str) -> Optional[dict]:
        try:
            with open(path, "r", encoding="utf-8") as fp:
                return json.load(fp)
        except (FileNotFoundError, json.JSONDecodeError):
            return None

    def iter_job_files(self):
        try:
            names = sorted(os.listdir(self.jobs_dir))
        except FileNotFoundError:
            return
        for name in names:
            if name.endswith(".json"):
                yield os.path.join(self.jobs_dir, name)

    # ---------------- 批次回执（只追加） ----------------

    def append_receipt(self, receipt: dict) -> None:
        """以 O_APPEND 追加一条回执并 fsync；提交成功后才调用。"""
        line = (json.dumps(receipt, ensure_ascii=False) + "\n").encode("utf-8")
        fd = os.open(
            self.receipts_path,
            os.O_WRONLY | os.O_CREAT | os.O_APPEND,
            0o600,
        )
        try:
            os.write(fd, line)
            os.fsync(fd)
        finally:
            os.close(fd)

    def list_receipts(self) -> list[dict]:
        receipts: list[dict] = []
        try:
            with open(self.receipts_path, "r", encoding="utf-8") as fp:
                for line in fp:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        receipts.append(json.loads(line))
                    except json.JSONDecodeError:
                        # 末尾半行（极端掉电场景）跳过，不影响台账其余部分
                        continue
        except FileNotFoundError:
            return []
        return receipts

    def find_receipt(self, receipt_id: str) -> Optional[dict]:
        for receipt in self.list_receipts():
            if receipt.get("receipt_id") == receipt_id:
                return receipt
        return None

    @staticmethod
    def _fsync_dir(path: str) -> None:
        try:
            fd = os.open(path, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)
