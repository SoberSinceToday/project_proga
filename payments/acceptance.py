"""Run two-store YooKassa payment acceptance without a running cabinet."""

import argparse
import asyncio
import json
import os
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from filelock import AsyncFileLock
from sqlalchemy.engine import URL
from sqlalchemy.exc import SQLAlchemyError

from .mcp_gateway import YooKassa
from .service import Gateway, Offer, PaymentError, Payments, Scope, Shop

TOKEN_NAMES = ("YOOKASSA_TEST_TOKEN_A", "YOOKASSA_TEST_TOKEN_B")
REQUEST_KEY = "two-store-acceptance"
Prompt = Callable[[str, str], Awaitable[None]]


@dataclass(frozen=True)
class Scenario:
    """One business, catalog position and verified test shop for acceptance."""

    label: str
    shop_id: str
    sku: str
    offer: Offer

    def scope(self, role: str) -> Scope:
        """Resolve the fixed project and role for this isolated run."""
        return Scope(self.label, "payments-acceptance", "acceptance", role)

    @property
    def shop(self) -> Shop:
        """Expose a stable shop binding and the resolver's local reference."""
        return Shop(self.shop_id, self.label, True)


class TestCatalog:
    """Supply two isolated offers to the same payment service used by the cabinet."""

    def __init__(self, scenarios: tuple[Scenario, Scenario]) -> None:
        """Index fixture data by the verified business."""
        self.scenarios = {item.label: item for item in scenarios}

    async def offer(self, scope: Scope, sku: str) -> Offer:
        """Expose only the fixture offer for the given business."""
        scenario = self.scenarios[scope.business]
        if sku != scenario.sku:
            raise LookupError("Позиция не найдена")
        return scenario.offer

    async def shop(self, scope: Scope) -> Shop:
        """Return the declared shop for the verified business."""
        return self.scenarios[scope.business].shop


def scenarios(first: str, second: str) -> tuple[Scenario, Scenario]:
    """Build two catalogs with independently identifiable products and prices."""
    if (
        not first.isascii()
        or not first.isdecimal()
        or not second.isascii()
        or not second.isdecimal()
    ):
        raise ValueError("ID обоих магазинов должны состоять из цифр")
    if first == second:
        raise ValueError("Укажи ID двух разных тестовых магазинов")
    return (
        Scenario(
            "business-a", first, "gift-a", Offer(Decimal("100.00"), "RUB", "AC-07")
        ),
        Scenario(
            "business-b", second, "gift-b", Offer(Decimal("200.00"), "RUB", "AC-11")
        ),
    )


def write_report(path: Path, report: dict) -> None:
    """Atomically save only the explicit, sanitized evidence produced by this runner."""
    temporary = path.with_suffix(".tmp")
    temporary.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    temporary.replace(path)


async def cross_access_denied(
    service: Payments, other: Scenario, order_id: str
) -> bool:
    """Check that the other buyer can neither read nor reconcile this order."""
    scope = other.scope("buyer")
    trace_id = uuid4()
    for action in (
        service.status,
        lambda who, order: service.reconcile(who, order, trace_id),
    ):
        try:
            await action(scope, order_id)
        except LookupError:
            continue
        return False
    return True


async def payment_metadata(service: Payments, owner: Scope, order_id: str) -> dict:
    """Select the reportable owner fields without checkout or certificate data."""
    details = await service.status(owner, order_id)
    return {
        key: details[key] for key in ("payment_id", "call_id", "trace_id", "status")
    }


async def run(
    directory: Path,
    pair: tuple[Scenario, Scenario],
    gateway: Gateway,
    prompt: Prompt,
    *,
    mode: str,
) -> dict:
    """Run both shops, checkpointing IDs and outcomes even if checkout is interrupted."""
    directory.mkdir(parents=True, exist_ok=True)
    async with AsyncFileLock(directory / "acceptance.lock", timeout=0):
        path = directory / "report.json"
        db_url = URL.create(
            "sqlite+aiosqlite", database=str(directory / "state.sqlite3")
        )
        service = Payments(db_url, TestCatalog(pair), gateway)
        report = {
            "mode": mode,
            "started_at": datetime.now(UTC).isoformat(),
            "result": "in_progress",
            "stores": [],
        }
        write_report(path, report)
        try:
            await service.migrate()
            for current, other in (pair, pair[::-1]):
                trace_id = uuid4()
                scope = current.scope("buyer")
                owner = current.scope("owner")
                evidence = {
                    "criterion": current.offer.terms,
                    "business": current.label,
                    "shop_id": current.shop_id,
                    "sku": current.sku,
                    "amount": format(current.offer.amount, ".2f"),
                    "currency": current.offer.currency,
                    "order_id": None,
                    "payment_id": None,
                    "call_id": None,
                    "trace_id": trace_id.hex,
                    "status": "not_started",
                    "same_certificate_on_retry": None,
                    "other_business_access_denied": None,
                }
                report["stores"].append(evidence)
                write_report(path, report)

                try:
                    order = await service.create(
                        scope, current.sku, REQUEST_KEY, trace_id
                    )
                    order_id = order["id"]
                    evidence["order_id"] = order_id
                    details = await service.status(owner, order_id)
                    if (
                        details["shop"],
                        details["sku"],
                        details["amount"],
                        details["currency"],
                    ) != (
                        current.shop_id,
                        current.sku,
                        evidence["amount"],
                        evidence["currency"],
                    ):
                        evidence["status"] = "scenario_mismatch"
                        continue
                    evidence.update(await payment_metadata(service, owner, order_id))
                    evidence[
                        "other_business_access_denied"
                    ] = await cross_access_denied(service, other, order_id)
                    write_report(path, report)
                    if order["status"] == "review":
                        # Recover the original payment before deciding whether checkout is possible.
                        order = await service.reconcile(scope, order_id, trace_id)
                        evidence.update(
                            await payment_metadata(service, owner, order_id)
                        )
                    write_report(path, report)
                    if order.get("payment_url"):
                        await prompt(current.label, order["payment_url"])
                        order = await service.reconcile(scope, order_id, trace_id)
                        evidence.update(
                            await payment_metadata(service, owner, order_id)
                        )
                    if order["status"] == "issued":
                        repeated = await service.reconcile(scope, order_id, trace_id)
                        code = order.get("certificate")
                        evidence["same_certificate_on_retry"] = bool(
                            code and repeated.get("certificate") == code
                        )
                except PaymentError:
                    evidence["status"] = "payment_error"
                finally:
                    write_report(path, report)
            report["result"] = (
                "passed"
                if all(
                    item["status"] == "issued"
                    and item["same_certificate_on_retry"]
                    and item["other_business_access_denied"]
                    for item in report["stores"]
                )
                else "incomplete"
            )
        except (EOFError, KeyboardInterrupt, asyncio.CancelledError):
            report["result"] = "interrupted"
            raise
        except Exception:
            # Keep the previously recorded checkpoints and propagate the failure to the CLI.
            report["result"] = "error"
            raise
        finally:
            report["finished_at"] = datetime.now(UTC).isoformat()
            try:
                write_report(path, report)
            finally:
                await service.close()
        return report


async def manual_payment(label: str, url: str) -> None:
    """Display the checkout URL to the operator and wait for manual payment."""
    print(f"\n{label} — ссылка для тестовой оплаты\n{url}", flush=True)
    input("Нажми Enter после оплаты. Ctrl+C прервёт прогон. ")


def main() -> int:
    """Validate local inputs and start the real two-shop acceptance command."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", required=True, type=Path)
    parser.add_argument("--shop-a-id", required=True)
    parser.add_argument("--shop-b-id", required=True)
    options = parser.parse_args()
    try:
        pair = scenarios(options.shop_a_id, options.shop_b_id)
    except ValueError as error:
        parser.error(str(error))
    tokens = tuple(os.environ.get(name, "").strip() for name in TOKEN_NAMES)
    missing = [
        name for name, token in zip(TOKEN_NAMES, tokens, strict=True) if not token
    ]
    if missing:
        parser.error("Нужны переменные окружения: " + ", ".join(missing))
    if tokens[0] == tokens[1]:
        parser.error("Требуются разные токены тестовых магазинов")
    configured = {
        item.label: (item.shop_id, token)
        for item, token in zip(pair, tokens, strict=True)
    }

    async def resolve_secret(shop: Shop) -> str:
        """Return the token bound to the selected test-shop ID."""
        shop_id, token = configured[shop.connection]
        if shop_id != shop.id:
            raise PaymentError("Магазин не совпадает с заданным подключением")
        return token

    try:
        report = asyncio.run(
            run(
                options.state_dir.resolve(),
                pair,
                YooKassa(resolve_secret),
                manual_payment,
                mode="live",
            )
        )
    except (EOFError, KeyboardInterrupt):
        print("Прогон прерван. Можно повторить команду с прежней папкой состояния.")
        return 130
    except (OSError, SQLAlchemyError, PaymentError):
        # Do not expose a provider response, an authorization header or a payment URL.
        print("Прогон завершился ошибкой. Проверь report.json в папке состояния.")
        return 1
    print(
        f"Результат: {report['result']}. Отчёт: {options.state_dir.resolve() / 'report.json'}"
    )
    return 0 if report["result"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
