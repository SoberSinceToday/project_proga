"""Adapter for the official YooKassa Streamable HTTP MCP endpoint."""

import json
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

from httpx import AsyncClient, HTTPError
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.shared.exceptions import McpError
from mcp.types import PaginatedRequestParams

from .service import REQUIRED, PaymentError, Shop


class YooKassa:
    """Resolve the shop's secret reference for every isolated MCP session."""

    def __init__(self, secret: Callable[[Shop], Awaitable[str]]) -> None:
        """Accept a trusted secret resolver that validates the shop binding."""
        self.secret = secret

    @asynccontextmanager
    async def _session(self, shop: Shop) -> AsyncIterator[ClientSession]:
        """Open an authenticated session for a test shop only."""
        if not shop.test:
            raise PaymentError("Требуется тестовый магазин")
        try:
            token = await self.secret(shop)
            async with (
                AsyncClient(headers={"Authorization": f"Bearer {token}"}) as client,
                streamable_http_client(
                    "https://mcp.yookassa.ru", http_client=client
                ) as (
                    read,
                    write,
                    _,
                ),
                ClientSession(read, write) as session,
            ):
                await session.initialize()
                yield session
        except (McpError, HTTPError, OSError, ExceptionGroup):
            # SDK task groups may include response or connection details.
            raise PaymentError("Ошибка вызова MCP ЮKassa") from None

    async def tools(self, shop: Shop) -> set[str]:
        """Read the advertised capabilities without making a payment."""
        names: set[str] = set()
        async with self._session(shop) as session:
            cursor = None
            while True:
                page = await session.list_tools(
                    params=PaginatedRequestParams(cursor=cursor)
                )
                names.update(tool.name for tool in page.tools)
                cursor = page.nextCursor
                if REQUIRED <= names or not cursor:
                    return names

    async def call(self, shop: Shop, name: str, args: dict) -> dict:
        """Call an allowed payment tool and extract its JSON object."""
        if name not in REQUIRED:
            raise PaymentError("Операция MCP запрещена")
        async with self._session(shop) as session:
            result = await session.call_tool(name, arguments=args)
        if result.isError:
            raise PaymentError("Ошибка вызова MCP ЮKassa")
        data = result.structuredContent
        if (
            data is None
            and len(result.content) == 1
            and result.content[0].type == "text"
        ):
            data = json.loads(result.content[0].text)
        if not isinstance(data, dict):
            raise PaymentError("Некорректный ответ MCP")
        return data
