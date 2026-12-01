"""PostgreSQL 快照可见性判断（纯标准库，离线可用）。

快照文本来自 holder 事务里的 ``pg_current_snapshot()::text``，形如
``xmin:xmax:xip_list``，例如 ``1024:1050:1026,1030``。

判断一个**已提交**事务的 xid 是否对该快照可见，等价于判断该事务写入的行
是否进入了基于该快照导出的 CSV（两张表共用同一快照，一次判定即可）：

================== ========================================================
xid < xmin         快照取得前已提交 -> 可见（收录）
xmin <= xid < xmax 仅当 xid 不在 xip（快照取得时仍在途的事务）中才可见
xid >= xmax        快照取得后才开始的事务 -> 不可见（未收录）
================== ========================================================

典型边界：事务在取快照**之前**已经 BEGIN、但在取快照**之后**才 COMMIT，
其 xid 必然出现在 xip 中，因此即使提交成功也判定为未收录——断线补读沿用
原快照时结论保持不变。

XID 是 32 位循环计数器，这里按 PostgreSQL 的半圈（2^31）约定处理回卷。
"""
from __future__ import annotations

from dataclasses import dataclass

_XID_MASK = (1 << 32) - 1
_HALF_SPAN = 1 << 31


@dataclass(frozen=True)
class SnapshotInfo:
    xmin: int
    xmax: int
    xip: tuple[int, ...]
    raw: str = ""

    @classmethod
    def parse(cls, text: str) -> "SnapshotInfo":
        parts = text.strip().split(":")
        if len(parts) not in (2, 3):
            raise ValueError(f"非法 PostgreSQL 快照文本: {text!r}")
        xmin, xmax = int(parts[0]), int(parts[1])
        xip = tuple(int(x) for x in parts[2].split(",") if x) if len(parts) == 3 else ()
        return cls(xmin=xmin, xmax=xmax, xip=xip, raw=text.strip())

    @classmethod
    def from_meta(cls, meta: dict) -> "SnapshotInfo":
        return cls(
            xmin=int(meta["xmin"]),
            xmax=int(meta["xmax"]),
            xip=tuple(int(x) for x in (meta.get("xip") or ())),
            raw=meta.get("raw", ""),
        )

    def to_meta(self) -> dict:
        return {
            "xmin": self.xmin,
            "xmax": self.xmax,
            "xip": list(self.xip),
            "raw": self.raw,
        }

    def committed_xid_visible(self, xid: int) -> bool:
        """已提交事务 xid 对本快照是否可见（即其写入是否被备份收录）。"""
        xid &= _XID_MASK
        # [xmin, xmax) 的前向跨度（正常情况下远小于半圈）
        horizon = (self.xmax - self.xmin) & _XID_MASK
        # xid 相对 xmin 的前向距离
        forward = (xid - self.xmin) & _XID_MASK

        if forward < horizon:
            # 落在 [xmin, xmax)：快照时刻在途（xip）的事务不可见
            return xid not in self.xip

        # forward >= horizon：xid == xmax、比 xmax 更新，或回卷后实际更老的事务。
        # 落在后半圈说明 xid 数值上"绕了一圈"，实际比 xmin 更老、早已提交。
        if forward > _HALF_SPAN:
            return True
        return False
