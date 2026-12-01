"""批次回执 + 快照核对 + 重启/离线恢复的离线自测（纯标准库）。

运行：python -m unittest tests.test_receipt_verify -v
覆盖：
 10. 快照可见性算术（xmin:xmax:xip 边界 + xid 回卷）
 11. 只追加写入提交成功才给回执，台账只增落盘
 12. 取快照后才提交的写入 -> NOT_INCLUDED（先 BEGIN 后 COMMIT 的关键边界）
 13. 快照前已提交 -> INCLUDED；快照后才开始的事务 -> NOT_INCLUDED
 14. 备份进行中 PENDING；作业失败 / ZIP 丢失 -> CANNOT_VERIFY
 15. 补读沿用原快照，核对结论不随重试改变
 16. API 重启后从磁盘恢复：完成态可离线核对、原链接下载同一份 ZIP
 17. 重启时仍在跑的作业确定性 FAILED；回执台账跨重启保留
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.manager import BackupManager  # noqa: E402
from app.models import JobStatus, TableStatus  # noqa: E402
from app.snapshot import SnapshotInfo  # noqa: E402
from tests.fake_backend import FakeBackend  # noqa: E402
from tests.test_core import _wait_done, _wait_table  # noqa: E402


def async_test(coro):
    def wrapper(self):
        return asyncio.run(coro(self))
    return wrapper


class OfflineBackend:
    """模拟源库离线：任何数据库交互都抛错，验证核对/下载不依赖源库。"""

    async def acquire_snapshot(self, *a, **kw):
        raise RuntimeError("source database offline")

    async def release_snapshot(self, *a, **kw):
        raise RuntimeError("source database offline")

    async def snapshot_alive(self, *a, **kw):
        raise RuntimeError("source database offline")

    async def export_table(self, *a, **kw):
        raise RuntimeError("source database offline")

    async def business_write(self, *a, **kw):
        raise RuntimeError("source database offline")


class ReceiptVerifyCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="backup-rcpt-")

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def make_manager(self, backend: FakeBackend | None = None,
                     window: float = 30.0, sweep: float = 0.05) -> BackupManager:
        return BackupManager(
            backend=backend or FakeBackend(),
            backup_dir=self.tmp,
            retry_window_seconds=window,
            sweep_interval=sweep,
        )

    # ---------- 10. 快照算术 ----------

    def test_10_snapshot_visibility_arithmetic(self):
        snap = SnapshotInfo.parse("100:110:103,105")
        # 早于 xmin：快照前已提交 -> 可见
        self.assertTrue(snap.committed_xid_visible(99))
        # 区间内且不在 xip -> 可见
        self.assertTrue(snap.committed_xid_visible(102))
        self.assertTrue(snap.committed_xid_visible(109))
        # 区间内且在 xip（取快照时在途）-> 不可见，即使后来提交
        self.assertFalse(snap.committed_xid_visible(103))
        self.assertFalse(snap.committed_xid_visible(105))
        # >= xmax：快照后才开始 -> 不可见
        self.assertFalse(snap.committed_xid_visible(110))
        self.assertFalse(snap.committed_xid_visible(200))

    def test_10b_snapshot_xid_wraparound(self):
        # 回卷场景：数值上接近 2^32 的 xid 实际比 xmin=5 更老
        snap = SnapshotInfo.parse("5:10:7")
        self.assertFalse(snap.committed_xid_visible(7))       # xip
        self.assertTrue(snap.committed_xid_visible(5))        # 区间内非 xip
        self.assertTrue(snap.committed_xid_visible(2**32 - 1))  # 绕回的老事务
        self.assertFalse(snap.committed_xid_visible(10))      # xmax 之后

    # ---------- 11. 回执与台账 ----------

    @async_test
    async def test_11_write_committed_returns_receipt_and_appends_ledger(self):
        backend = FakeBackend()
        mgr = self.make_manager(backend)
        await mgr.start()

        receipt = await mgr.business_write(3, 7)
        self.assertEqual(receipt["inserted_orders"], 3)
        self.assertEqual(receipt["inserted_details"], 21)
        self.assertEqual(
            receipt["order_id_max"] - receipt["order_id_min"] + 1, 3
        )
        self.assertEqual(
            receipt["detail_id_max"] - receipt["detail_id_min"] + 1, 21
        )
        self.assertIsInstance(receipt["writer_xid"], int)
        self.assertTrue(receipt["receipt_id"])

        # 台账只增落盘，重启后仍可读
        ledger = mgr.store.list_receipts()
        self.assertEqual(len(ledger), 1)
        self.assertEqual(ledger[0]["receipt_id"], receipt["receipt_id"])
        with open(mgr.store.receipts_path, "rb") as fp:
            self.assertEqual(len(fp.read().splitlines()), 1)
        await mgr.stop()

    # ---------- 12. 取快照后才提交（关键边界） ----------

    @async_test
    async def test_12_commit_after_snapshot_taken_is_not_included(self):
        backend = FakeBackend(chunk_delay=0.01, chunks=8)
        mgr = self.make_manager(backend)
        await mgr.start()

        # 写入事务先 BEGIN（xid 已分配、在途），此时备份取快照
        info = await backend.begin_business_write(2, 4)
        job = await mgr.create_job()
        # 快照文本必须把该在途 xid 记进 xip
        self.assertIn(str(info["writer_xid"]), job.snapshot_meta["raw"])
        # 取快照之后才 COMMIT
        await backend.commit_business_write(info["writer_xid"])

        await _wait_done(job, timeout=10)
        result = mgr.verify_receipt(job.job_id, {
            "receipt_id": "r-late-commit",
            "writer_xid": info["writer_xid"],
        })
        self.assertEqual(result["verdict"], "NOT_INCLUDED")
        # 两表共用同一快照，结论同时覆盖发布单与明细
        self.assertIn("两表均未收录", result["reason"])
        await mgr.stop()

    # ---------- 13. 快照前/后事务的结论 ----------

    @async_test
    async def test_13_before_snapshot_included_after_snapshot_not(self):
        backend = FakeBackend(chunk_delay=0.01, chunks=8)
        mgr = self.make_manager(backend)
        await mgr.start()

        # 快照前已提交 -> 应收录
        before = await mgr.business_write(1, 2)
        job = await mgr.create_job()
        await _wait_done(job, timeout=10)

        r_before = mgr.verify_receipt(job.job_id, before)
        self.assertEqual(r_before["verdict"], "INCLUDED")

        # 快照之后才开始并提交的新事务 -> 不收录
        after = await mgr.business_write(1, 2)
        r_after = mgr.verify_receipt(job.job_id, after)
        self.assertEqual(r_after["verdict"], "NOT_INCLUDED")
        await mgr.stop()

    # ---------- 14. PENDING / CANNOT_VERIFY 门禁 ----------

    @async_test
    async def test_14_pending_failed_and_missing_zip_verdicts(self):
        backend = FakeBackend(chunk_delay=0.02, chunks=12)
        mgr = self.make_manager(backend)
        await mgr.start()
        receipt = {"receipt_id": "r1", "writer_xid": 999999}

        # 进行中 -> PENDING
        job = await mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, timeout=10)
        self.assertEqual(
            mgr.verify_receipt(job.job_id, receipt)["verdict"], "PENDING"
        )

        # 窗口到期整单失败 -> CANNOT_VERIFY
        mgr.retry_window = 0.0
        await asyncio.sleep(0.15)
        self.assertIs(job.status, JobStatus.FAILED)
        r_failed = mgr.verify_receipt(job.job_id, receipt)
        self.assertEqual(r_failed["verdict"], "CANNOT_VERIFY")
        self.assertIn("作业失败", r_failed["reason"])
        await mgr.stop()

        # 成品丢失 -> 成功作业也只能 CANNOT_VERIFY；恢复后重新可核对
        backend2 = FakeBackend(chunk_delay=0.005, chunks=4)
        mgr2 = self.make_manager(backend2)
        await mgr2.start()
        good_receipt = await mgr2.business_write(1, 1)
        job2 = await mgr2.create_job()
        await _wait_done(job2, timeout=10)
        zip_path = mgr2.zip_path_if_ready(job2.job_id)
        os.remove(zip_path)
        r_lost = mgr2.verify_receipt(job2.job_id, good_receipt)
        self.assertEqual(r_lost["verdict"], "CANNOT_VERIFY")
        self.assertIn("ZIP 丢失", r_lost["reason"])
        # 重新打包（模拟成品恢复）后结论恢复，且链接路径不变
        mgr2.build_zip_when_ready(job2)
        self.assertEqual(
            mgr2.verify_receipt(job2.job_id, good_receipt)["verdict"],
            "INCLUDED",
        )
        self.assertEqual(mgr2.zip_path_if_ready(job2.job_id), zip_path)
        await mgr2.stop()

    # ---------- 15. 补读不改变核对结论 ----------

    @async_test
    async def test_15_retry_keeps_same_snapshot_and_verdict(self):
        backend = FakeBackend(chunk_delay=0.01, chunks=10)
        mgr = self.make_manager(backend)
        await mgr.start()

        info = await backend.begin_business_write(1, 3)
        job = await mgr.create_job(fail_tables=["details"])
        await backend.commit_business_write(info["writer_xid"])
        await _wait_table(job, "details", TableStatus.FAILED, timeout=10)
        snapshot_before = job.snapshot_meta

        await mgr.retry_table(job.job_id, "details")
        await _wait_done(job, timeout=10)
        # 补读沿用原快照：快照元数据一字不变
        self.assertEqual(job.snapshot_meta, snapshot_before)
        result = mgr.verify_receipt(job.job_id, {
            "receipt_id": "r", "writer_xid": info["writer_xid"],
        })
        self.assertEqual(result["verdict"], "NOT_INCLUDED")
        await mgr.stop()

    # ---------- 16/17. 重启恢复 + 离线核对与下载 ----------

    @async_test
    async def test_16_restart_then_offline_verify_and_same_zip(self):
        backend = FakeBackend(chunk_delay=0.005, chunks=4)
        mgr = self.make_manager(backend)
        await mgr.start()
        receipt = await mgr.business_write(2, 3)
        job = await mgr.create_job()
        await _wait_done(job, timeout=10)
        job_id = job.job_id
        zip_path = job.zip_path
        sha_before = job.zip_sha256
        self.assertTrue(os.path.exists(zip_path))

        # 模拟 API 重启 + 源库离线：新进程只带磁盘状态，后端一用就报错
        mgr2 = BackupManager(
            OfflineBackend(), backup_dir=self.tmp,
            retry_window_seconds=30, sweep_interval=0.05,
        )
        await mgr2.start()
        recovered = mgr2.get_job(job_id)
        self.assertIs(recovered.status, JobStatus.SUCCEEDED)
        self.assertTrue(recovered.recovered)

        # 离线核对：不触碰后端，结论与重启前一致
        result = mgr2.verify_receipt(job_id, receipt)
        self.assertEqual(result["verdict"], "INCLUDED")
        self.assertEqual(result["zip_sha256"], sha_before)

        # 原链接下载同一份 ZIP：路径不变、内容 sha256 一致
        same_path = mgr2.zip_path_if_ready(job_id)
        self.assertEqual(same_path, zip_path)
        with open(same_path, "rb") as fp:
            self.assertEqual(hashlib.sha256(fp.read()).hexdigest(), sha_before)

        # 台账跨重启保留
        self.assertEqual(
            [r["receipt_id"] for r in mgr2.list_receipts()],
            [receipt["receipt_id"]],
        )
        await mgr2.stop()

    @async_test
    async def test_17_running_job_after_restart_is_failed_and_cannot_verify(self):
        backend = FakeBackend(chunk_delay=0.01)
        mgr = self.make_manager(backend)
        await mgr.start()
        job = await mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, timeout=10)
        job_id = job.job_id
        await mgr.stop()

        # 重启（源库离线）：仍在 RUNNING 的作业确定性 FAILED
        mgr2 = BackupManager(
            OfflineBackend(), backup_dir=self.tmp,
            retry_window_seconds=30, sweep_interval=0.05,
        )
        await mgr2.start()
        recovered = mgr2.get_job(job_id)
        self.assertIs(recovered.status, JobStatus.FAILED)
        self.assertTrue(recovered.snapshot_dead)
        result = mgr2.verify_receipt(job_id, {"receipt_id": "r", "writer_xid": 1})
        self.assertEqual(result["verdict"], "CANNOT_VERIFY")
        self.assertIn("重启", result["reason"])
        # 落盘文件也已更新为 FAILED
        on_disk = mgr2.store.load_job_file(mgr2.store.job_file(job_id))
        self.assertEqual(on_disk["status"], "FAILED")
        await mgr2.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
