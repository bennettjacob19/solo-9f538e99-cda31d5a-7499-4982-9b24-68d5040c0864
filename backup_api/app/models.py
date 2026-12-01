"""备份任务与表级状态模型（纯标准库，可离线测试）。

状态机：
  作业 job：RUNNING -> SUCCEEDED / FAILED
  表 table：PENDING -> EXPORTING -> DONE
                     \\-> FAILED（断线）-> EXPORTING（补读）-> DONE
                                       \\-> FAILED（窗口到期/快照失效，整单失败）

模型可序列化为 JSON 落盘、重启后 from_dict 重建，因此核对与下载不依赖进程内存。
"""
from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class JobStatus(str, Enum):
    RUNNING = "RUNNING"          # 还有表未导出，或处于补读窗口
    SUCCEEDED = "SUCCEEDED"      # 两张表 CSV 齐备
    FAILED = "FAILED"            # 窗口到期 / 快照失效 / 不可恢复错误


class TableStatus(str, Enum):
    PENDING = "PENDING"
    EXPORTING = "EXPORTING"
    DONE = "DONE"
    FAILED = "FAILED"


# 备份固定导出的两张表（逻辑名 -> 物理表名）
EXPORT_TABLES = {
    "orders": "publish_orders",
    "details": "publish_order_details",
}


@dataclass
class TableState:
    name: str                       # 逻辑名 orders / details
    table_name: str                 # 物理表名
    status: TableStatus = TableStatus.PENDING
    csv_path: Optional[str] = None  # 落盘成功后的最终 CSV 路径
    rows_exported: int = 0
    bytes_exported: int = 0
    attempts: int = 0               # 含首次导出在内的尝试次数
    last_error: Optional[str] = None
    # 最近一次断线时间；None 表示当前没有未恢复的断线
    failed_at: Optional[float] = None

    def mark_exporting(self) -> None:
        self.attempts += 1
        self.status = TableStatus.EXPORTING
        self.last_error = None

    def mark_done(self, csv_path: str, rows: int, size: int) -> None:
        self.status = TableStatus.DONE
        self.csv_path = csv_path
        self.rows_exported = rows
        self.bytes_exported = size
        self.failed_at = None
        self.last_error = None

    def mark_failed(self, error: str, now: float) -> None:
        self.status = TableStatus.FAILED
        self.last_error = error
        self.failed_at = now

    def is_done(self) -> bool:
        return self.status is TableStatus.DONE

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "table_name": self.table_name,
            "status": self.status.value,
            "csv_path": self.csv_path,
            "rows_exported": self.rows_exported,
            "bytes_exported": self.bytes_exported,
            "attempts": self.attempts,
            "last_error": self.last_error,
            "failed_at": self.failed_at,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "TableState":
        return cls(
            name=data["name"],
            table_name=data["table_name"],
            status=TableStatus(data["status"]),
            csv_path=data.get("csv_path"),
            rows_exported=data.get("rows_exported", 0),
            bytes_exported=data.get("bytes_exported", 0),
            attempts=data.get("attempts", 0),
            last_error=data.get("last_error"),
            failed_at=data.get("failed_at"),
        )


@dataclass
class BackupJob:
    job_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    status: JobStatus = JobStatus.RUNNING
    snapshot_id: Optional[str] = None
    snapshot_holder_pid: Optional[int] = None
    # pg_current_snapshot() 落盘的 xmin:xmax:xip，离线核对的依据
    snapshot_meta: Optional[dict] = None
    # 墙钟创建时间（重启后仍有意义）；created_at 保留单调时钟用于进程内计时
    wall_created_at: float = field(default_factory=time.time)
    created_at: float = field(default_factory=time.monotonic)
    tables: dict[str, TableState] = field(default_factory=dict)
    zip_path: Optional[str] = None
    zip_sha256: Optional[str] = None
    zip_size: Optional[int] = None
    fail_reason: Optional[str] = None
    # 快照是否已确认失效（holder 连接断开 / PG 报错）
    snapshot_dead: bool = False
    # 重启恢复标记：本作业是从磁盘恢复的，holder 连接已不存在
    recovered: bool = False

    @staticmethod
    def new() -> "BackupJob":
        job = BackupJob()
        job.tables = {
            logical: TableState(name=logical, table_name=physical)
            for logical, physical in EXPORT_TABLES.items()
        }
        return job

    def all_tables_done(self) -> bool:
        return all(t.is_done() for t in self.tables.values())

    def failed_tables(self) -> list[TableState]:
        return [t for t in self.tables.values() if t.status is TableStatus.FAILED]

    def fail(self, reason: str) -> None:
        self.status = JobStatus.FAILED
        self.fail_reason = reason

    def to_dict(self) -> dict:
        return {
            "job_id": self.job_id,
            "status": self.status.value,
            "snapshot_id": self.snapshot_id,
            "snapshot_holder_pid": self.snapshot_holder_pid,
            "snapshot_meta": self.snapshot_meta,
            "wall_created_at": self.wall_created_at,
            "created_at": self.created_at,
            "zip_path": self.zip_path,
            "zip_sha256": self.zip_sha256,
            "zip_size": self.zip_size,
            "fail_reason": self.fail_reason,
            "snapshot_dead": self.snapshot_dead,
            "recovered": self.recovered,
            "tables": {name: t.to_dict() for name, t in self.tables.items()},
        }

    @classmethod
    def from_dict(cls, data: dict) -> "BackupJob":
        job = cls(
            job_id=data["job_id"],
            status=JobStatus(data["status"]),
            snapshot_id=data.get("snapshot_id"),
            snapshot_holder_pid=data.get("snapshot_holder_pid"),
            snapshot_meta=data.get("snapshot_meta"),
            wall_created_at=data.get("wall_created_at", time.time()),
            created_at=time.monotonic(),
            zip_path=data.get("zip_path"),
            zip_sha256=data.get("zip_sha256"),
            zip_size=data.get("zip_size"),
            fail_reason=data.get("fail_reason"),
            snapshot_dead=data.get("snapshot_dead", False),
            recovered=data.get("recovered", False),
            tables={
                name: TableState.from_dict(tdata)
                for name, tdata in data.get("tables", {}).items()
            },
        )
        return job
