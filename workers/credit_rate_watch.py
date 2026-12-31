"""信用账户巡检：找出年利率过高的未了结合约。"""

from __future__ import annotations

from typing import Annotated, Any

import msgspec

from qgw_worker.api import (
    AccountList,
    Debt,
    GatewayAccess,
    GatewayQueryError,
    Params,
    Result,
    Run,
    Worker,
    task,
    times,
)

# 运行结果至多 16 KiB，超过会整个丢弃，因此只列出一部分；日志中始终是全部。
MAX_LISTED = 40


class CreditAccess(GatewayAccess, frozen=True):
    """只列出信用账户；不需要下载历史数据，表单中不显示该开关并固定为 false。"""

    accounts: Annotated[
        AccountList, msgspec.Meta(description="要巡检的信用账户", extra_json_schema={"x-qgw-account-type": "CREDIT"})
    ]
    allow_download: Annotated[bool, msgspec.Meta(extra_json_schema={"const": False})] = False


class WatchParams(Params, frozen=True):
    gateway_access: Annotated[CreditAccess, msgspec.Meta(title="网关访问范围", description="只读，不能交易")]
    min_year_rate: Annotated[
        float, msgspec.Meta(title="年利率阈值", description="小数，0.05 表示 5%；严格高于它的合约才通知", ge=0, le=1)
    ] = 0.05


class CreditRateWatch(Worker):
    """信用账户高利率合约巡检

    逐个查询信用账户的未了结合约，年利率高于阈值的逐笔通知。通知系统尚未接入，目前以 WARNING 日志代替。
    """

    Params = WatchParams
    params: WatchParams

    @task(title="检查合约年利率", triggers=[times("15:45", days="trading")])
    async def check(self, run: Run) -> Result:
        """某个账户查询失败不影响其余账户，但本次运行记为失败。"""
        accounts = tuple(dict.fromkeys(self.params.gateway_access.accounts))
        types = {s.account_id: s.account_type for s in await self.gateway.get_account_status()}
        total = 0
        unknown = 0
        high: list[Debt] = []
        failed: dict[str, str] = {}
        for i, account in enumerate(accounts, start=1):
            run.check_cancelled()
            try:
                # 普通账户的查询会成功并返回空列表，看起来像是没有高利率合约。
                if types.get(account) != "CREDIT":
                    raise ValueError("不是信用账户")
                debts = await self.gateway.get_debts(account)
            except (GatewayQueryError, ValueError) as exc:
                failed[account] = str(exc)[:200]
                self.log.error(f"账户 {account} 的合约查询失败：{failed[account]}", account_id=account)
            else:
                total += len(debts)
                found = [d for d in debts if d.year_rate is not None and d.year_rate > self.params.min_year_rate]
                for debt in found:
                    self._notify(debt)
                high += found
                without_rate = sum(d.year_rate is None for d in debts)
                if without_rate:
                    unknown += without_rate
                    self.log.warning(f"账户 {account} 有 {without_rate} 笔合约没有年利率，无法判断", account_id=account)
            run.progress(account, current=i, total=len(accounts))

        summary = f"检查 {len(accounts) - len(failed)}/{len(accounts)} 个账户、{total} 笔合约，"
        summary += f"{len(high)} 笔年利率高于 {_percent(self.params.min_year_rate)}"
        if unknown:
            summary += f"；{unknown} 笔没有年利率"
        if failed:
            summary += f"；失败：{'、'.join(failed)}"
        data = {
            "accounts_checked": len(accounts) - len(failed),
            "total_compacts": total,
            "high_rate_count": len(high),
            "high_rate_compacts": [_brief(d) for d in high[:MAX_LISTED]],
            "unknown_rate_count": unknown,
            "failed_accounts": failed,
        }
        return Result(summary, data, ok=not failed)

    def _notify(self, debt: Debt) -> None:
        """通知系统接入后，只需替换这里。"""
        assert debt.year_rate is not None
        name = " ".join(part for part in (debt.symbol, debt.name) if part) or "（无证券）"
        self.log.warning(
            f"[通知占位，待接入通知系统] 信用账户 {debt.account_id} 的合约 {debt.compact_id or '（无编号）'} {name}："
            f"年利率 {_percent(debt.year_rate)}，高于 {_percent(self.params.min_year_rate)}；"
            f"未还本金 {_yuan(debt.remaining_amount)}，未还利息 {_yuan(debt.interest)}",
            kind=debt.kind,
            open_date=debt.open_date,
            due_date=debt.due_date,
            **_brief(debt),
        )


def _brief(debt: Debt) -> dict[str, Any]:
    return {
        "account_id": debt.account_id,
        "compact_id": debt.compact_id,
        "symbol": debt.symbol,
        "name": debt.name,
        "year_rate": debt.year_rate,
        "real_compact_balance": debt.remaining_amount,
        "real_compact_interest": debt.interest,
    }


def _percent(rate: float) -> str:
    return f"{rate * 100:.4f}".rstrip("0").rstrip(".") + "%"


def _yuan(amount: float | None) -> str:
    return "未知" if amount is None else f"{amount:,.2f} 元"
