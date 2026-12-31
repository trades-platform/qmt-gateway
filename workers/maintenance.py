"""日常维护：定时备份策略的本地状态库。"""

from __future__ import annotations

import datetime
import re
import subprocess
import sys
from pathlib import Path
from typing import Annotated

import msgspec

from qgw_worker.api import Params, Result, Run, Worker, task, times

StrategyId = Annotated[str, msgspec.Meta(pattern=r"^[A-Za-z][A-Za-z0-9_.-]{0,63}$")]


class BackupParams(Params, frozen=True):
    strategies: Annotated[
        tuple[StrategyId, ...], msgspec.Meta(title="策略", description="要备份的策略标识", min_length=1)
    ]
    state_root: Annotated[
        str, msgspec.Meta(title="策略状态目录", description="绝对路径，与 strategy_runner.state_root 相同")
    ]
    dest_dir: Annotated[
        str, msgspec.Meta(title="备份目录", description="绝对路径，不能位于策略状态目录内；不存在时自动创建")
    ]
    keep: Annotated[int, msgspec.Meta(title="保留份数", description="每个策略保留最近的几份备份", ge=1)] = 14

    def __post_init__(self) -> None:
        for name in ("state_root", "dest_dir"):
            if not Path(getattr(self, name)).is_absolute():
                raise ValueError(f"{name} 必须是绝对路径")


class StateBackup(Worker):
    """策略状态库备份

    在线备份指定策略的 state.db，策略运行中也可执行。文件名为 <策略>-<YYYYMMDD-HHMMSS>.db（本机时间），
    只清理这种名称的旧文件。恢复步骤见 doc/strategy-runtime.md §4.3。
    """

    Params = BackupParams
    params: BackupParams

    @task(title="备份策略状态库", triggers=[times("16:30")])
    def backup(self, run: Run) -> Result:
        """逐个备份并清理旧文件。某个策略失败不影响其余策略，但本次运行记为失败。"""
        dest_dir = self._checked_dest_dir()
        sids = tuple(dict.fromkeys(self.params.strategies))
        stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
        written: list[str] = []
        removed: list[str] = []
        failed: dict[str, str] = {}
        for i, sid in enumerate(sids, start=1):
            run.check_cancelled()
            dest = dest_dir / f"{sid}-{stamp}.db"
            try:
                self._backup_one(run, sid, dest)
                written.append(dest.name)
                self._remove_old(sid, dest, removed)
            except (OSError, RuntimeError) as exc:
                failed[sid] = str(exc)[:300]
                self.log.error("备份失败", strategy=sid, error=failed[sid])
            run.progress(sid, current=i, total=len(sids))
        summary = f"已备份 {len(written)}/{len(sids)} 个策略"
        if failed:
            summary += f"；失败：{'、'.join(failed)}"
        return Result(summary, {"written": written, "removed": removed, "failed": failed}, ok=not failed)

    def _checked_dest_dir(self) -> Path:
        """The backup directory with symlinks resolved. Checked on every run, as links may change in between."""
        root = Path(self.params.state_root)
        if not root.is_dir():
            raise ValueError(f"策略状态目录不存在：{root}")
        dest = Path(self.params.dest_dir).resolve()
        above = [p for p in (dest, *dest.parents) if p.exists()]
        for state_dir in (root, *(root / sid for sid in self.params.strategies)):
            # Compares the directories themselves, so differences in letter case or mount path do not matter.
            if state_dir.exists() and any(p.samefile(state_dir) for p in above):
                raise ValueError(f"备份目录不能位于策略状态目录内：{dest}")
        return dest

    def _backup_one(self, run: Run, sid: str, dest: Path) -> None:
        argv = [sys.executable, "-m", "qgw_strategy", "state", "backup", sid, str(dest)]
        argv += ["--state-root", self.params.state_root]
        try:
            with subprocess.Popen(
                argv, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
            ) as proc:
                try:
                    while True:
                        try:
                            _out, err = proc.communicate(timeout=0.2)
                            break
                        except subprocess.TimeoutExpired:
                            run.check_cancelled()
                except BaseException:
                    proc.kill()
                    raise
        finally:
            # The command removes its temporary file unless it was killed.
            for tmp in dest.parent.glob(f"{dest.name}.tmp-*"):
                try:
                    tmp.unlink()
                except OSError as exc:
                    self.log.warning("临时文件未能删除", file=tmp.name, error=str(exc))
        if proc.returncode != 0:
            lines = err.decode("utf-8", "replace").strip().splitlines()
            raise RuntimeError(lines[-1].removeprefix("error: ") if lines else f"退出码 {proc.returncode}")

    def _remove_old(self, sid: str, newest: Path, removed: list[str]) -> None:
        """Keep ``newest`` and the ``keep - 1`` latest others, even if the clock was set back."""
        name_re = re.compile(re.escape(sid) + r"-[0-9]{8}-[0-9]{6}\.db")
        others = sorted(
            p
            for p in newest.parent.iterdir()
            if name_re.fullmatch(p.name) and p != newest and p.is_file() and not p.is_symlink()
        )
        for old in others[: max(0, len(others) - (self.params.keep - 1))]:
            old.unlink()
            removed.append(old.name)
