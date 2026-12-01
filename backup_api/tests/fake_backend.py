"""离线自测：内存假后端，模拟 PG 快照/COPY/断线/事务可见性，仅依赖标准库。"""
from __future__ import annotations

import asyncio
import time

from app.manager import (
    ExportResult,
    SnapshotInvalidError,
    TableExportError,
)
from app.models import BackupJob, TableState


class FakeBackend:
    """行为契约与 PgBackend 对齐：

    - acquire_snapshot 返回快照 id、holder pid 与 ``xmin:xmax:xip`` 快照文本；
    - export_table 分批写 .partial CSV，支持 is_interrupted 中断（抛 TableExportError）；
    - holder 被 terminate 后，任何复用该快照的导出抛 SnapshotInvalidError；
    - 每个快照固化当时的数据行数版本，用于断言并行导出读到同一版本；
    - business_write 模拟真实事务：可选择延迟到取快照之后再 COMMIT，
      其 xid 会出现在快照 xip 中，核对应判 NOT_INCLUDED。
    """

    def __init__(
        self,
        table_rows: dict[str, int] | None = None,
        chunk_delay: float = 0.01,
        chunks: int = 10,
        first_xid: int = 10000,
    ) -> None:
        # 逻辑表名 -> 当前已提交的数据行数（业务写入会增长）
        self.table_rows = table_rows or {"orders": 2000, "details": 200_000}
        self.chunk_delay = chunk_delay
        self.chunks = chunks
        self._holders: dict[str, dict] = {}
        self._next_snapshot = 0
        # 模拟 PG 的事务号时钟与在途事务集合
        self._next_xid = first_xid
        self._active_xids: set[int] = set()
        # 已 begin 未 commit 的写入：xid -> 追加行数
        self._pending_writes: dict[str, dict] = {}
        # 每次导出尝试看到的快照版本，供测试断言
        self.export_attempts: list[tuple[str, str, int]] = []
        # (snapshot_id, table_name) 被导出的次数
        self.export_counts: dict[tuple[str, str], int] = {}
        # 每次导出尝试的 (表名, 开始时间, 结束时间)，用于断言两表并行重叠
        self.export_windows: list[tuple[str, float, float]] = []

    def _alloc_xid(self) -> int:
        xid = self._next_xid
        self._next_xid += 1
        self._active_xids.add(xid)
        return xid

    def _snapshot_text(self, version: dict[str, int]) -> str:
        # xip = 快照时刻仍在途的事务；xmin=min(xip) 或 xmax（无在途事务时）
        xmax = self._next_xid
        if self._active_xids:
            xmin = min(self._active_xids)
            xip = sorted(self._active_xids)
        else:
            xmin = xmax
            xip = []
        return f"{xmin}:{xmax}:{','.join(str(x) for x in xip)}"

    async def acquire_snapshot(self) -> tuple[str, int, str]:
        self._next_snapshot += 1
        snap = f"0000000A-000000{self._next_snapshot:02X}-0"
        version = dict(self.table_rows)
        snapshot_text = self._snapshot_text(version)
        # 快照固化当前已提交行数版本与在途事务集合
        self._holders[snap] = {
            "pid": 20000 + self._next_snapshot,
            "version": version,
            "alive": True,
            "snapshot_text": snapshot_text,
        }
        await asyncio.sleep(0)
        return snap, self._holders[snap]["pid"], snapshot_text

    async def release_snapshot(self, snapshot_id: str) -> None:
        self._holders.pop(snapshot_id, None)

    async def snapshot_alive(self, job: BackupJob) -> bool:
        holder = self._holders.get(job.snapshot_id or "")
        return bool(holder and holder["alive"])

    async def terminate_holder(self, job: BackupJob) -> None:
        holder = self._holders.get(job.snapshot_id or "")
        if holder:
            holder["alive"] = False
        self._holders.pop(job.snapshot_id or "", None)

    # ---------------- 只追加写入（含延迟提交） ----------------

    def business_write(
        self, orders: int = 0, details_per_order: int = 0
    ) -> None:
        """同步便捷方法：立即提交的业务写入（只影响新版本，快照版本不变）。"""
        xid = self._alloc_xid()
        details = orders * details_per_order
        self.table_rows["orders"] += orders
        self.table_rows["details"] += details
        self._active_xids.discard(xid)

    async def begin_business_write(
        self, orders: int = 1, details_per_order: int = 1
    ) -> dict:
        """开启一个尚未提交的写入事务，返回预回执（writer_xid 已分配）。

        数据暂存在 _pending_writes，commit_business_write 前对任何快照不可见。
        """
        xid = self._alloc_xid()
        order_min = self.table_rows["orders"] + 1
        detail_min = self.table_rows["details"] + 1
        info = {
            "writer_xid": xid,
            "orders": orders,
            "details_per_order": details_per_order,
            "order_id_min": order_min,
            "order_id_max": order_min + orders - 1,
            "detail_id_min": detail_min,
            "detail_id_max": detail_min + orders * details_per_order - 1,
            "inserted_orders": orders,
            "inserted_details": orders * details_per_order,
        }
        self._pending_writes[str(xid)] = info
        await asyncio.sleep(0)
        return dict(info)

    async def commit_business_write(self, writer_xid: int) -> None:
        """提交在途写入：行数此刻才进入已提交版本（可能晚于某个快照）。"""
        info = self._pending_writes.pop(str(writer_xid))
        self.table_rows["orders"] += info["inserted_orders"]
        self.table_rows["details"] += info["inserted_details"]
        self._active_xids.discard(writer_xid)
        await asyncio.sleep(0)

    async def rollback_business_write(self, writer_xid: int) -> None:
        self._pending_writes.pop(str(writer_xid), None)
        self._active_xids.discard(writer_xid)
        await asyncio.sleep(0)

    async def business_write(self, orders: int, details_per_order: int) -> dict:
        """Backend 协议方法：单事务追加并立即"提交"，返回收据信息。"""
        info = await self.begin_business_write(orders, details_per_order)
        await self.commit_business_write(info["writer_xid"])
        return info

    async def export_table(
        self,
        job: BackupJob,
        table: TableState,
        dest_csv_path: str,
        is_interrupted,
    ) -> ExportResult:
        holder = self._holders.get(job.snapshot_id or "")
        if not holder or not holder["alive"]:
            raise SnapshotInvalidError(f"快照 {job.snapshot_id} 已失效")

        key = (job.snapshot_id, table.name)
        self.export_counts[key] = self.export_counts.get(key, 0) + 1
        attempt = self.export_counts[key]
        # 固化快照版本里的行数
        total_rows = holder["version"][table.name]
        self.export_attempts.append((job.snapshot_id, table.name, attempt))

        per_chunk = max(1, total_rows // self.chunks)
        written_rows = 0
        size = 0
        started = time.monotonic()
        try:
            with open(dest_csv_path, "wb") as fp:
                fp.write(b"id,data\n")
                size += 7
                while written_rows < total_rows:
                    await asyncio.sleep(self.chunk_delay)
                    if not holder["alive"]:
                        raise SnapshotInvalidError("导出途中 holder 被终止")
                    n = min(per_chunk, total_rows - written_rows)
                    block = "".join(f"{written_rows + i},v\n" for i in range(n)).encode()
                    fp.write(block)
                    fp.flush()
                    size += len(block)
                    written_rows += n
                    if is_interrupted():
                        raise TableExportError(
                            f"模拟断线：{table.table_name} 导到 {written_rows}/{total_rows} 行断开"
                        )
        finally:
            self.export_windows.append((table.name, started, time.monotonic()))
        return ExportResult(rows=total_rows, size_bytes=size)
