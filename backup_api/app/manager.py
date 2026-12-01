"""备份作业管理器（核心业务逻辑，仅依赖标准库）。

PostgreSQL 相关操作被抽象成 Backend 协议注入，因此本模块可以用内存假后端
在没有数据库/第三方库的环境下离线自测。

关键规则：
1. 建单即开启一个 REPEATABLE READ 事务拿到快照 id 与快照文本
   （pg_current_snapshot 的 xmin:xmax:xip），事务连接在整单生命周期内
   持有快照；两张表用各自的连接 SET TRANSACTION SNAPSHOT 复用同一快照并行导出。
2. 单表断线后进入 FAILED，30 秒补读窗口内可单独重试该表；已 DONE 的表不重读，
   其 CSV 原样沿用，补读仍按原快照判断可见性。
3. 快照失效（holder 连接被终止等）或窗口到期仍未导齐 -> 整单 FAILED 并释放快照。
4. 两张表都 DONE 才生成 ZIP，否则下载接口拒绝。
5. 只追加的样例写入在单个事务内提交，成功后才生成批次回执并追加台账。
6. 核对只看快照元数据（纯算术）与 ZIP 是否存在，不扫描 CSV/ZIP 正文、
   不访问源库；因此 API 重启、源库离线后仍可核对并下载原 ZIP。
"""
from __future__ import annotations

import asyncio
import datetime as _dt
import hashlib
import logging
import os
import time
import uuid
from typing import Callable, Optional, Protocol

from .models import BackupJob, JobStatus, TableState, TableStatus
from .snapshot import SnapshotInfo
from .store import JsonFileStore

logger = logging.getLogger("backup.manager")


class TableExportError(Exception):
    """导出过程中连接断开等可重试错误。"""


class SnapshotInvalidError(Exception):
    """原快照已失效，重试无意义，整单失败。"""


class ReceiptError(Exception):
    """批次写入失败，无回执（事务未提交）。"""


class ExportResult:
    def __init__(self, rows: int, size_bytes: int):
        self.rows = rows
        self.size_bytes = size_bytes


class Backend(Protocol):
    """由 PostgreSQL 适配层实现；测试时用假实现替换。"""

    async def acquire_snapshot(self) -> tuple[str, int, str]:
        """开启持有快照的事务。

        返回 (snapshot_id, holder 后端进程 pid, pg_current_snapshot 文本)。
        """

    async def release_snapshot(self, snapshot_id: str) -> None:
        """提交/回滚 holder 事务，释放快照。"""

    async def snapshot_alive(self, job: BackupJob) -> bool:
        """holder 事务与快照是否仍然有效。"""

    async def export_table(
        self,
        job: BackupJob,
        table: TableState,
        dest_csv_path: str,
        is_interrupted: Callable[[], bool],
    ) -> ExportResult:
        """用独立连接复用 job 的快照导出单表到 CSV。

        is_interrupted 返回 True 时，应在写完部分数据后抛出 TableExportError，
        用于模拟读表断线。断线产生的 .partial 文件由管理器清理。
        """

    async def business_write(self, orders: int, details_per_order: int) -> dict:
        """单事务只追加发布单与明细，COMMIT 成功后返回事务信息。

        返回字段：writer_xid、order_id_min/max、detail_id_min/max、inserted_*。
        """


class BackupManager:
    def __init__(
        self,
        backend: Backend,
        backup_dir: str,
        retry_window_seconds: float = 30.0,
        sweep_interval: float = 1.0,
    ) -> None:
        self.backend = backend
        self.backup_dir = backup_dir
        self.retry_window = retry_window_seconds
        self.sweep_interval = sweep_interval
        self.store = JsonFileStore(backup_dir)
        self._jobs: dict[str, BackupJob] = {}
        # 每张表一把"尝试锁"：同一表的导出/补读互斥，不同表互不阻塞 -> 两表并行
        self._table_locks: dict[str, dict[str, asyncio.Lock]] = {}
        # 作业级状态锁：保护状态机迁移
        self._state_locks: dict[str, asyncio.Lock] = {}
        # 每张表挂起的断线模拟标记：job_id -> {table_name, ...}
        self._pending_faults: dict[str, set[str]] = {}
        self._sweeper_task: Optional[asyncio.Task] = None
        os.makedirs(self.backup_dir, exist_ok=True)

    # ---------------- 生命周期 ----------------

    async def start(self) -> None:
        self._recover_from_disk()
        if self._sweeper_task is None:
            self._sweeper_task = asyncio.create_task(self._sweep_expired())

    async def stop(self) -> None:
        if self._sweeper_task is not None:
            self._sweeper_task.cancel()
            self._sweeper_task = None
        # 关闭时释放所有仍持有的快照（恢复来的作业没有 holder，释放为 no-op）
        for job in list(self._jobs.values()):
            if job.status is JobStatus.RUNNING and job.snapshot_id:
                await self._safe_release(job)

    def _recover_from_disk(self) -> None:
        """API 重启后从 jobs/*.json 重建作业视图（不依赖源库）。"""
        recovered = 0
        for path in self.store.iter_job_files():
            data = self.store.load_job_file(path)
            if not data:
                continue
            job = BackupJob.from_dict(data)
            job.recovered = True
            # 进程已死，holder 连接不可能还在；未完成作业确定性地置 FAILED
            if job.status is JobStatus.RUNNING:
                job.snapshot_dead = True
                for table in job.tables.values():
                    if not table.is_done() and table.status is not TableStatus.FAILED:
                        table.mark_failed(
                            "API 重启：holder 连接随进程消失", time.monotonic()
                        )
                job.fail("API 重启：备份进程中断，原快照 holder 已不存在")
                self.store.save_job(job.to_dict())
            self._jobs[job.job_id] = job
            self._state_locks[job.job_id] = asyncio.Lock()
            self._table_locks[job.job_id] = {
                name: asyncio.Lock() for name in job.tables
            }
            recovered += 1
        if recovered:
            logger.info("从磁盘恢复 %s 个备份作业", recovered)

    # ---------------- 查询 ----------------

    def get_job(self, job_id: str) -> BackupJob:
        if job_id not in self._jobs:
            raise KeyError(job_id)
        return self._jobs[job_id]

    def list_jobs(self) -> list[BackupJob]:
        return list(self._jobs.values())

    def seconds_left_in_window(self, job: BackupJob, table: TableState) -> Optional[float]:
        if table.failed_at is None:
            return None
        return max(0.0, self.retry_window - (time.monotonic() - table.failed_at))

    def _persist(self, job: BackupJob) -> None:
        """状态迁移后落盘；磁盘故障不掩盖内存状态，仅记录日志。"""
        try:
            self.store.save_job(job.to_dict())
        except Exception:
            logger.exception("job %s 状态落盘失败", job.job_id)

    # ---------------- 建单 / 导出 ----------------

    async def create_job(self, fail_tables: Optional[list[str]] = None) -> BackupJob:
        job = BackupJob.new()
        self._jobs[job.job_id] = job
        self._state_locks[job.job_id] = asyncio.Lock()
        self._table_locks[job.job_id] = {name: asyncio.Lock() for name in job.tables}
        if fail_tables:
            unknown = set(fail_tables) - set(job.tables)
            if unknown:
                raise ValueError(f"unknown table(s): {sorted(unknown)}")
            self._pending_faults[job.job_id] = set(fail_tables)

        job_dir = os.path.join(self.backup_dir, job.job_id)
        os.makedirs(job_dir, exist_ok=True)
        self._persist(job)

        # 1) 先拿到全单统一快照（同时固化快照文本，供离线核对）
        try:
            snapshot_id, holder_pid, snapshot_text = await self.backend.acquire_snapshot()
        except Exception as exc:
            job.fail(f"acquire snapshot failed: {exc}")
            self._persist(job)
            raise
        job.snapshot_id = snapshot_id
        job.snapshot_holder_pid = holder_pid
        job.snapshot_meta = SnapshotInfo.parse(snapshot_text).to_meta()
        logger.info(
            "job %s acquired snapshot %s (pid=%s, snapshot=%s)",
            job.job_id, snapshot_id, holder_pid, snapshot_text,
        )
        self._persist(job)

        # 2) 两张表各自起任务，从同一快照并行导出
        for logical_name in job.tables:
            asyncio.create_task(self._run_export(job.job_id, logical_name))
        return job

    def _csv_paths(self, job: BackupJob, table: TableState) -> tuple[str, str]:
        job_dir = os.path.join(self.backup_dir, job.job_id)
        final_path = os.path.join(job_dir, f"{table.name}.csv")
        partial_path = final_path + ".partial"
        return final_path, partial_path

    async def _run_export(self, job_id: str, table_name: str) -> None:
        job = self._jobs[job_id]
        table = job.tables[table_name]
        final_path, partial_path = self._csv_paths(job, table)

        # 每表独立尝试锁：同表导出/补读互斥，两张表之间完全并行
        async with self._table_locks[job_id][table_name]:
            async with self._state_locks[job_id]:
                if job.status is not JobStatus.RUNNING:
                    return
                if table.is_done():
                    # 已导好的表永不重读
                    return
                if not await self._snapshot_usable(job):
                    await self._fail_job(job, "snapshot invalid before export")
                    return
                table.mark_exporting()
                self._persist(job)

            # 每次检查都实时读取挂起标记，使"导出进行中挂断线"也能生效
            def is_interrupted() -> bool:
                return table_name in self._pending_faults.get(job_id, set())

            try:
                result = await self.backend.export_table(
                    job, table, partial_path, is_interrupted
                )
            except SnapshotInvalidError as exc:
                self._consume_fault(job_id, table_name)
                async with self._state_locks[job_id]:
                    job.snapshot_dead = True
                    table.mark_failed(str(exc), time.monotonic())
                    await self._fail_job(job, f"snapshot invalid: {exc}")
                return
            except TableExportError as exc:
                self._consume_fault(job_id, table_name)
                # 清掉断线产生的残文件；下次补读从头 COPY，但仍走原快照
                self._remove_quietly(partial_path)
                async with self._state_locks[job_id]:
                    table.mark_failed(str(exc), time.monotonic())
                    await self._check_window(job)
                    self._persist(job)
                logger.warning(
                    "job %s table %s interrupted: %s；进入 %.0f 秒补读窗口",
                    job_id, table_name, exc, self.retry_window,
                )
                return
            except Exception as exc:  # 未预期错误同样按断线处理，留给补读一次机会
                self._consume_fault(job_id, table_name)
                self._remove_quietly(partial_path)
                async with self._state_locks[job_id]:
                    table.mark_failed(f"unexpected: {exc!r}", time.monotonic())
                    await self._check_window(job)
                    self._persist(job)
                logger.exception("job %s table %s unexpected error", job_id, table_name)
                return

            # 成功：partial 原子改名，已 DONE 的其他表完全不受影响
            async with self._state_locks[job_id]:
                if job.status is not JobStatus.RUNNING:
                    self._remove_quietly(partial_path)
                    return
                os.replace(partial_path, final_path)
                table.mark_done(final_path, result.rows, result.size_bytes)
                logger.info(
                    "job %s table %s DONE rows=%s", job_id, table_name, result.rows
                )
                if job.all_tables_done():
                    await self._complete_job(job)
                else:
                    self._persist(job)

    def _consume_fault(self, job_id: str, table_name: str) -> None:
        faults = self._pending_faults.get(job_id)
        if faults:
            faults.discard(table_name)

    # ---------------- 断线补读 ----------------

    async def retry_table(self, job_id: str, table_name: str, fail_again: bool = False) -> BackupJob:
        job = self.get_job(job_id)
        if table_name not in job.tables:
            raise ValueError(f"unknown table: {table_name}")
        table = job.tables[table_name]

        async with self._state_locks[job_id]:
            # 幂等：已导好的表永不重读，作业结束后也允许安全调用
            if table.is_done():
                return job
            if table.status is not TableStatus.FAILED:
                raise RuntimeError(f"table {table_name} 当前状态 {table.status.value}，无需重试")

            # 补读窗口优先判断：窗口到期是该表不可补读的确定性原因
            left = self.seconds_left_in_window(job, table)
            if left is None or left <= 0:
                await self._fail_job(job, f"表 {table_name} 补读窗口（{self.retry_window:.0f}s）已到期")
                raise TimeoutError("补读窗口已到期，整单失败")

            if job.snapshot_dead or not await self._snapshot_usable(job):
                job.snapshot_dead = True
                await self._fail_job(job, "原快照已失效，补读被拒绝")
                raise SnapshotInvalidError("原快照已失效，整单失败")

            if job.status is not JobStatus.RUNNING:
                raise SnapshotInvalidError(f"job {job_id} 已结束（{job.status.value}），无法补读")

            if fail_again:
                self._pending_faults.setdefault(job_id, set()).add(table_name)

        logger.info("job %s retry table %s，窗口剩余 %.1fs", job_id, table_name, left)
        asyncio.create_task(self._run_export(job_id, table_name))
        return job

    def arm_disconnect(self, job_id: str, table_name: str) -> None:
        """模拟读表断线：给指定表的下一次导出尝试挂上中断标记。

        表正在 EXPORTING 也能挂：后端在批次间隙检查标记并主动断开。
        """
        job = self.get_job(job_id)
        if table_name not in job.tables:
            raise ValueError(f"unknown table: {table_name}")
        if job.status is not JobStatus.RUNNING:
            raise RuntimeError(f"job {job_id} 已结束")
        self._pending_faults.setdefault(job_id, set()).add(table_name)

    async def kill_snapshot(self, job_id: str) -> BackupJob:
        """模拟快照失效：终止 holder 后端进程（由后端实现终止动作）。"""
        job = self.get_job(job_id)
        if job.status is not JobStatus.RUNNING:
            return job
        # 优先走后端的"硬终止"（PG: pg_terminate_backend），假后端可退化为 release
        terminate = getattr(self.backend, "terminate_holder", None)
        if terminate is not None:
            await terminate(job)
        else:
            await self.backend.release_snapshot(job.snapshot_id or "")
        job.snapshot_dead = True
        # 正在跑的导出依赖该快照，下一次后端交互会报错；这里同时把未完成表标记掉
        async with self._state_locks[job_id]:
            for table in job.tables.values():
                if not table.is_done() and table.status is not TableStatus.FAILED:
                    table.mark_failed("snapshot holder terminated", time.monotonic())
            await self._fail_job(job, "快照 holder 连接被终止，快照失效")
        return job

    # ---------------- 窗口巡检 / 收尾 ----------------

    async def _sweep_expired(self) -> None:
        while True:
            try:
                await asyncio.sleep(self.sweep_interval)
                for job in list(self._jobs.values()):
                    if job.status is JobStatus.RUNNING:
                        async with self._state_locks[job.job_id]:
                            await self._check_window(job)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("sweep error")

    async def _check_window(self, job: BackupJob) -> None:
        if job.status is not JobStatus.RUNNING:
            return
        for table in job.failed_tables():
            left = self.seconds_left_in_window(job, table)
            if left is not None and left <= 0:
                await self._fail_job(
                    job,
                    f"表 {table.name} 断线后 {self.retry_window:.0f}s 补读窗口到期仍未导齐",
                )
                return
        self._persist(job)

    async def _snapshot_usable(self, job: BackupJob) -> bool:
        if job.snapshot_dead or not job.snapshot_id:
            return False
        try:
            return await self.backend.snapshot_alive(job)
        except Exception:
            logger.exception("snapshot_alive check failed")
            return False

    async def _complete_job(self, job: BackupJob) -> None:
        if not job.all_tables_done():
            return
        job.status = JobStatus.SUCCEEDED
        # 数据已全部落盘，快照不再需要
        await self._safe_release(job)
        # 两份 CSV 齐备 -> 打包 ZIP，开放下载
        self.build_zip_when_ready(job)
        self._persist(job)
        logger.info("job %s 全部表导出完成，快照已释放，ZIP 已打包", job.job_id)

    async def _fail_job(self, job: BackupJob, reason: str) -> None:
        if job.status is JobStatus.FAILED:
            return
        job.fail(reason)
        await self._safe_release(job)
        self._persist(job)
        logger.error("job %s FAILED: %s", job.job_id, reason)

    async def _safe_release(self, job: BackupJob) -> None:
        if not job.snapshot_id:
            return
        try:
            await self.backend.release_snapshot(job.snapshot_id)
        except Exception:
            logger.exception("release snapshot failed for job %s", job.job_id)

    @staticmethod
    def _remove_quietly(path: str) -> None:
        try:
            os.remove(path)
        except FileNotFoundError:
            pass

    # ---------------- ZIP 门禁 ----------------

    def zip_path_if_ready(self, job_id: str) -> str:
        job = self.get_job(job_id)
        if not job.all_tables_done():
            raise RuntimeError("两份 CSV 未齐备，ZIP 暂不开放下载")
        if job.zip_path is None:
            raise RuntimeError("ZIP 尚未打包")
        if not os.path.exists(job.zip_path):
            raise RuntimeError("ZIP 文件丢失")
        return job.zip_path

    def build_zip_when_ready(self, job: BackupJob) -> Optional[str]:
        """两张表都 DONE 后打包（含 sha256 指纹）；否则返回 None。"""
        if not job.all_tables_done():
            return None
        import zipfile

        zip_path = os.path.join(self.backup_dir, job.job_id, f"backup_{job.job_id}.zip")
        digest = hashlib.sha256()
        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
            for table in job.tables.values():
                assert table.csv_path and os.path.exists(table.csv_path)
                zf.write(table.csv_path, arcname=os.path.basename(table.csv_path))
        with open(zip_path, "rb") as fp:
            for chunk in iter(lambda: fp.read(1 << 20), b""):
                digest.update(chunk)
        job.zip_path = zip_path
        job.zip_sha256 = digest.hexdigest()
        job.zip_size = os.path.getsize(zip_path)
        return zip_path

    # ---------------- 只追加样例写入 + 批次回执 ----------------

    async def business_write(
        self, orders: int, details_per_order: int
    ) -> dict:
        """单事务追加写入，COMMIT 成功才生成回执并追加台账，否则抛错无回执。"""
        info = await self.backend.business_write(orders, details_per_order)
        receipt = {
            "receipt_id": uuid.uuid4().hex,
            "committed_at": _dt.datetime.now(_dt.timezone.utc).isoformat(),
            "writer_xid": int(info["writer_xid"]),
            "orders_requested": int(orders),
            "details_per_order": int(details_per_order),
            "order_id_min": info.get("order_id_min"),
            "order_id_max": info.get("order_id_max"),
            "detail_id_min": info.get("detail_id_min"),
            "detail_id_max": info.get("detail_id_max"),
            "inserted_orders": info.get("inserted_orders", int(orders)),
            "inserted_details": info.get(
                "inserted_details", int(orders) * int(details_per_order)
            ),
        }
        # 事务已提交，回执只增落盘（fsync）
        self.store.append_receipt(receipt)
        logger.info(
            "批次写入已提交 receipt=%s xid=%s orders=[%s..%s] details=[%s..%s]",
            receipt["receipt_id"], receipt["writer_xid"],
            receipt["order_id_min"], receipt["order_id_max"],
            receipt["detail_id_min"], receipt["detail_id_max"],
        )
        return receipt

    def list_receipts(self) -> list[dict]:
        return self.store.list_receipts()

    # ---------------- 快照核对（离线、不扫正文） ----------------

    def verify_receipt(self, job_id: str, receipt: dict) -> dict:
        """按作业实际使用的 PG 快照核对批次是否被收录。

        全程不访问数据库、不扫描 CSV/ZIP 正文：
        - RUNNING            -> PENDING（备份进行中，结论待定）
        - FAILED             -> CANNOT_VERIFY（作业失败）
        - ZIP 缺失           -> CANNOT_VERIFY（成品丢失）
        - ZIP 可下载后        -> INCLUDED / NOT_INCLUDED（快照可见性算术判定）
        """
        job = self.get_job(job_id)
        base = {
            "job_id": job.job_id,
            "job_status": job.status.value,
            "receipt_id": receipt.get("receipt_id"),
            "writer_xid": receipt.get("writer_xid"),
        }

        if job.status is JobStatus.RUNNING:
            return {**base, "verdict": "PENDING",
                    "reason": "备份进行中，作业尚未取得最终成品，结论待定"}

        if job.status is JobStatus.FAILED:
            return {**base, "verdict": "CANNOT_VERIFY",
                    "reason": f"备份作业失败：{job.fail_reason or '未知原因'}"}

        # SUCCEEDED：ZIP 必须真实可下载（只检查文件是否存在，不读正文）
        if not job.zip_path or not os.path.exists(job.zip_path):
            return {**base, "verdict": "CANNOT_VERIFY",
                    "reason": "备份成品 ZIP 丢失，无法核对"}

        if not job.snapshot_meta:
            return {**base, "verdict": "CANNOT_VERIFY",
                    "reason": "该作业缺少快照元数据（早于核对功能启用），无法核对"}

        writer_xid = receipt.get("writer_xid")
        if writer_xid is None:
            raise ValueError("回执缺少 writer_xid，无法按快照核对")

        snap = SnapshotInfo.from_meta(job.snapshot_meta)
        visible = snap.committed_xid_visible(int(writer_xid))
        verdict = "INCLUDED" if visible else "NOT_INCLUDED"
        return {
            **base,
            "verdict": verdict,
            "snapshot": snap.raw or f"{snap.xmin}:{snap.xmax}:{','.join(map(str, snap.xip))}",
            "zip_path": job.zip_path,
            "zip_sha256": job.zip_sha256,
            "zip_size": job.zip_size,
            "reason": (
                "写入事务对备份快照可见：发布单与明细在同一事务提交，两表一起收录"
                if visible else
                "写入事务对备份快照不可见（取快照时仍在途或快照后才开始），两表均未收录"
            ),
        }
