"""Verify cabinet settings, orders and role transitions in a real browser."""

import asyncio
import os
import socket
from pathlib import Path
from uuid import UUID

import pytest
import uvicorn

from cabinet.tests.demo import EMAIL, PASSWORD, demo
from orchestrator.models import Event, Task, TestReport as StageTestReport
from orchestrator.store import Store as OrchestratorStore, event


def test_two_businesses_in_browser(tmp_path: Path) -> None:
    """Use the same demo available for manual testing and keep its state isolated."""
    if os.environ.get("CABINET_TEST_BROWSER") != "1":
        pytest.skip("Set CABINET_TEST_BROWSER=1 to run the browser test")
    from playwright.async_api import Page, Route, async_playwright, expect

    async def open_role(page: Page, email: str) -> None:
        """Enter a test role using the membership row in the cabinet."""
        await page.locator("#members li", has_text=email).get_by_role("button", name="Открыть в тестовой роли").click()

    businesses = {1: ("Цветочная студия «Букет»", "Подарочный сертификат на букет"),
                  2: ("Керамическая студия «Глина»", "Подарочный сертификат на мастер-класс")}

    async def fill_step(page: Page, kind: str, title: str, content: str, price: str) -> None:
        """Save one source after the wizard selects its corresponding type."""
        await page.locator("#setup-next").click()
        form = page.locator("#source")
        await expect(form.locator("[name=kind]")).to_have_value(kind)
        await form.locator("[name=title]").fill(title)
        if kind == "document":
            await form.locator("#file").set_input_files({"name": "about.md", "mimeType": "text/markdown",
                                                        "buffer": content.encode()})
            await expect(form.locator("[name=content]")).to_have_value(content)
        else:
            await form.locator("[name=content]").fill(content)
        if kind == "catalogue":
            await form.locator("[name=price]").fill(price)
        submit = form.get_by_role("button", name="Сохранить запись")
        await submit.evaluate("button => button.scrollIntoView({ block: 'center' })")
        position = await page.evaluate("scrollY")
        assert position > 0
        await submit.click()
        list_id = {"document": "documents", "catalogue": "catalogue", "rule": "rules"}[kind]
        await expect(page.locator(f"#{list_id}")).to_contain_text(title)
        await expect(submit).to_be_enabled()
        assert abs(await page.evaluate("scrollY") - position) <= 1

    async def setup_business(page: Page, index: int, price: str) -> tuple[str, str, str]:
        """Create all settings and both test roles through the normal owner interface."""
        label, product = businesses[index]
        form = page.locator("#new-business")
        await form.locator("[name=name]").fill(label)
        await form.get_by_role("button", name="Добавить бизнес").click()
        await expect(page.locator("#business-title")).to_contain_text(label)
        await page.locator("#setup-next").click()
        await expect(page.locator("#model [name=model]")).to_be_focused()
        await page.locator("#model [name=model]").fill("fixture/model")
        await page.locator("#model [name=api_key]").fill("fake-model-key")
        await page.get_by_role("button", name="Сохранить модель").click()
        await expect(page.locator("#model-state")).to_contain_text("fixture/model")
        await page.locator("#setup-next").click()
        await expect(page.locator("#shop [name=shop_id]")).to_be_focused()
        await page.locator("#shop [name=shop_id]").fill(f"fixture-{index}")
        await page.locator("#shop [name=secret_key]").fill("fake-shop-key")
        await page.get_by_role("button", name="Сохранить магазин").click()
        await expect(page.locator("#shop-state")).to_contain_text(f"fixture-{index}")
        await fill_step(page, "document", "О студии", f"{label}. Подарочные сертификаты продаются онлайн.", price)
        await fill_step(page, "catalogue", product, "Электронный сертификат. Код появляется в заказе после оплаты.", price)
        await fill_step(page, "rule", "Условия использования", "Сертификат можно использовать в течение года.", price)
        await expect(page.locator("#setup-steps li", has_text="Сохранено")).to_have_count(5)
        await expect(page.locator("#setup-next")).to_be_hidden()
        form = page.locator("#new-member")
        buyer, employee = f"buyer{index}@demo.test", f"employee{index}@demo.test"
        for role, email in (("buyer", buyer), ("employee", employee)):
            await form.locator("[name=email]").fill(email)
            await form.locator("[name=password]").fill(PASSWORD)
            await form.locator("[name=role]").select_option(role)
            await form.get_by_role("button", name="Создать учётную запись").click()
            await expect(page.locator("#members")).to_contain_text(email)
        return label, buyer, employee

    async def buy_and_assign(page: Page, index: int, buyer: str, employee: str, price: int) -> str:
        """Complete test payment, assign the order and inspect the owner trace."""
        await open_role(page, buyer)
        await expect(page.locator("#commerce-title")).to_have_text("Магазин")
        await expect(page.locator("#installation-link")).to_be_hidden()
        await expect(page.locator("#commerce-project-field")).to_be_hidden()
        label, product = businesses[index]
        await expect(page.locator("#business-title")).to_have_text(label)
        catalogue = page.locator("#commerce-catalogue")
        await expect(catalogue.locator("button")).to_have_count(1)
        await expect(catalogue).to_contain_text(product)
        async with page.expect_response(lambda response: response.request.method == "POST"
                                        and response.url.endswith("/orders")) as created:
            await catalogue.get_by_role("button", name="Оформить заказ").click()
        response = await created.value
        assert response.status == 201
        order = await response.json()
        assert order["amount_minor"] == price and order["test"] is True
        path = f"{response.url}/{order['id']}"
        await page.get_by_role("button", name="Начать тестовую оплату").click()
        await expect(page.get_by_role("link", name="Перейти к оплате")).to_be_hidden()
        await page.get_by_role("button", name="Подтвердить тестовую оплату").click()
        await expect(page.locator("#order-summary")).to_contain_text("FIXTURE-CERTIFICATE")
        await page.locator("#exit-test").click()
        await expect(page.locator("#commerce-title")).to_have_text("Заказы и платежи")
        await page.locator("#order-list").get_by_role("button", name="Открыть заказ").click()
        team = page.locator("#order-summary select")
        selected = await team.select_option(label=employee)
        async with page.expect_response(lambda response: response.request.method == "PUT"
                                        and response.url.endswith("/assignee")) as assignment:
            await page.get_by_role("button", name="Сохранить назначение").click()
        assert (await assignment.value).status == 200
        await expect(team).to_have_value(selected[0])
        await page.get_by_role("button", name="Открыть трейс платежа").click()
        await expect(page.locator("#trace-result")).to_contain_text("payment.check · paid")
        await expect(page.locator("#order-summary")).not_to_contain_text("FIXTURE-CERTIFICATE")
        await open_role(page, employee)
        await expect(page.locator("#orders-title")).to_have_text("Назначенные заказы")
        await page.locator("#order-list").get_by_role("button", name="Открыть заказ").click()
        await expect(page.locator("#order-summary")).to_contain_text(product)
        await expect(page.get_by_role("button", name="Открыть трейс платежа")).to_be_hidden()
        if index == 2:
            await page.reload()
            await expect(page.locator("#commerce-title")).to_have_text("Очередь сотрудника")
        await page.locator("#exit-test").click()
        await page.locator("#business-audit summary").click()
        await expect(page.locator("#audit-list")).to_contain_text("Создан заказ")
        await expect(page.locator("#audit-list")).to_contain_text(employee)
        return path

    async def check_installation(page: Page) -> None:
        """Check real demo health and the browser fallback for a non-JSON proxy error."""
        route = "**/api/installation/health"
        panel = page.locator("#installation")
        await expect(page.locator("#demo-mode")).to_be_visible()
        await page.locator("#installation-link").click()
        await expect(panel.locator("#installation-services li")).to_have_count(5)
        await expect(panel).to_contain_text("Заказы и платежи · Доступно")
        await expect(panel).to_contain_text("Публикация проектов · Нет ответа")
        async def fail_health(request: Route) -> None:
            """Stand in for an upstream proxy that returns plain text on failure."""
            await request.fulfill(status=500, content_type="text/plain", body="Internal Server Error")

        await page.route(route, fail_health)
        await panel.get_by_role("button", name="Обновить состояние служб").click()
        await expect(panel).to_contain_text("Не удалось проверить состояние служб.")
        await expect(panel).not_to_contain_text("Internal Server Error")
        await page.unroute(route)
        await panel.get_by_role("button", name="Обновить состояние служб").click()
        await expect(panel.locator("#installation-services li")).to_have_count(5)

    async def check_heading_help(page: Page) -> None:
        """Check the tooltip's placement, keyboard dismissal and disclosure independence."""
        row = page.locator(".heading-help-row", has=page.locator("#materials-title"))
        button = row.get_by_role("button", name="Подсказка")
        tip = row.get_by_role("tooltip", include_hidden=True)
        await expect(tip).to_be_hidden()
        await button.hover()
        await expect(tip).to_have_text("Добавьте документы для агента, сертификаты для витрины и правила продажи или использования.")
        await expect(tip).to_be_visible()
        assert await button.evaluate("button => button.offsetLeft > button.parentElement.previousElementSibling.offsetLeft")
        await page.keyboard.press("Escape")
        await expect(tip).to_be_hidden()
        await page.locator("#materials-title").click()
        await page.keyboard.press("Tab")
        await expect(button).to_be_focused()
        await expect(tip).to_be_visible()
        await page.keyboard.press("Escape")
        await expect(tip).to_be_hidden()

        await page.set_viewport_size({"width": 390, "height": 844})
        disclosure = page.locator("#business-audit")
        await disclosure.locator("summary button").click()
        await expect(disclosure.get_by_role("tooltip")).to_be_visible()
        assert not await disclosure.evaluate("details => details.open")
        box = await disclosure.get_by_role("tooltip").bounding_box()
        assert box and 0 <= box["x"] < box["x"] + box["width"] <= 390
        await disclosure.locator("summary button").click()
        await page.mouse.move(0, 0)
        await expect(disclosure.get_by_role("tooltip", include_hidden=True)).to_be_hidden()
        await page.set_viewport_size({"width": 1280, "height": 720})

    async def run() -> None:
        """Run an ephemeral loopback server and exercise it using Chromium."""
        async with demo(tmp_path) as app:
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                base_url = f"http://127.0.0.1:{listener.getsockname()[1]}"
                server = uvicorn.Server(uvicorn.Config(app, log_level="warning", access_log=False))
                serving = asyncio.create_task(server.serve(sockets=[listener]))
                try:
                    for _ in range(100):
                        if server.started or serving.done():
                            break
                        await asyncio.sleep(0.05)
                    assert server.started
                    async with async_playwright() as playwright:
                        browser = await playwright.chromium.launch(channel=os.environ.get("CABINET_TEST_BROWSER_CHANNEL"))
                        try:
                            page = await browser.new_page()
                            page.set_default_timeout(8000)
                            errors = []
                            page.on("pageerror", lambda error: errors.append(str(error)))
                            await page.goto(base_url)
                            await page.locator("#login [name=email]").fill(EMAIL)
                            await page.locator("#login [name=password]").fill(PASSWORD)
                            await page.locator("#login button").click()
                            await check_installation(page)
                            _, first_buyer, first_employee = await setup_business(page, 1, "200")
                            await check_heading_help(page)
                            first_order = await buy_and_assign(page, 1, first_buyer, first_employee, 20000)
                            second_label, second_buyer, second_employee = await setup_business(page, 2, "450")
                            second_order = await buy_and_assign(page, 2, second_buyer, second_employee, 45000)
                            assert (await page.request.get(f"{second_order.rsplit('/', 1)[0]}/{first_order.rsplit('/', 1)[1]}")).status == 404
                            await page.locator("#businesses").get_by_role("button", name=second_label).click()
                            await open_role(page, second_buyer)
                            await expect(page.locator("#commerce-title")).to_have_text("Магазин")
                            assert (await page.request.get(first_order)).status == 404
                            await page.locator("#exit-test").click()
                            await page.locator("#chat-create [name=request]").fill("Подключить магазин")
                            await page.get_by_role("button", name="Запустить задачу").click()
                            inputs = page.locator("#task-inputs")
                            await expect(inputs).to_contain_text("Укажите тестовый магазин")
                            await expect(page.locator("#task-plan")).to_contain_text(second_label)
                            await inputs.get_by_text("Ввести новое подключение").click()
                            await inputs.get_by_label("ID магазина").fill("fixture-replacement")
                            await inputs.get_by_label("Секретный ключ").fill("fake-replacement-key")
                            await inputs.get_by_role("button", name="Сохранить ключ и продолжить").click()
                            await expect(inputs).not_to_contain_text("Укажите тестовый магазин")
                            await page.reload()
                            await expect(page.locator("#shop-state")).to_contain_text("fixture-replacement")
                            await expect(page.locator("#chat-messages")).to_contain_text("Подключить магазин")
                            business = (await (await page.request.get(f"{base_url}/api/session")).json())["businesses"]
                            scope = next(item["id"] for item in business if item["name"] == second_label)
                            threads = await page.request.get(f"{base_url}/api/businesses/{scope}/chats")
                            task_id = UUID((await threads.json())[0]["task_id"])

                            def accept_stage(task: Task) -> Event:
                                """Record an accepted criterion with a retrievable local receipt."""
                                stage = task.stages["store"]
                                stage.phase = "accepted"
                                stage.test = StageTestReport.model_validate({"revision": "browser-fixture", "checks": [{
                                    "criterion_id": "AC", "passed": True, "reference": f"{base_url}/health",
                                    "observed": "Контрольный ответ доступен"}]})
                                task.status = "accepted"
                                return event(task, "stage_accepted", stage=stage)

                            tasks = OrchestratorStore(f"sqlite+aiosqlite:///{(tmp_path / 'tasks.db').as_posix()}")
                            try:
                                await tasks.change(task_id, scope, accept_stage)
                            finally:
                                await tasks.engine.dispose()
                            await page.locator("#task-plan summary").click()
                            receipt = page.get_by_role("link", name="Открыть доказательство")
                            async with page.expect_popup() as evidence:
                                await receipt.click()
                            proof = await evidence.value
                            await expect(proof.locator("body")).to_contain_text('"status":"ok"')
                            await proof.close()
                            assert not errors, errors
                        finally:
                            await browser.close()
                finally:
                    server.should_exit = True
                    await asyncio.wait_for(serving, timeout=10)

    asyncio.run(run())
