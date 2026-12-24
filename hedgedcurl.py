#!/usr/bin/env python3
"""CLI-утилита для хеджированных HTTP GET-запросов."""

import argparse
import asyncio
import math
import socket
import sys
import threading
from concurrent.futures import Future

import aiohttp
from aiohttp.abc import AbstractResolver

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_TIMEOUT = 228


class DNSResolver(AbstractResolver):
    """Выполняет системный DNS в фоновых потоках, которые не задерживают выход."""

    async def resolve(self, host: str, port: int = 0, family: int = socket.AF_INET) -> list:
        resolution = Future()

        def lookup() -> None:
            if not resolution.set_running_or_notify_cancel():
                return
            try:
                addresses = socket.getaddrinfo(host, port, family, socket.SOCK_STREAM)
            except Exception as error:
                resolution.set_exception(error)
            else:
                resolution.set_result(addresses)

        threading.Thread(target=lookup, daemon=True).start()
        hosts = []
        flags = socket.NI_NUMERICHOST | socket.NI_NUMERICSERV
        for resolved_family, _, protocol, _, address in await asyncio.wrap_future(resolution):
            address_host, address_port = socket.getnameinfo(address, flags)
            hosts.append({
                "hostname": host,
                "host": address_host,
                "port": int(address_port),
                "family": resolved_family,
                "proto": protocol,
                "flags": socket.AI_NUMERICHOST | socket.AI_NUMERICSERV,
            })
        return hosts

    async def close(self) -> None:
        """Потоки с выполняющимися DNS-вызовами завершаются вместе с процессом."""


async def get_url(session: aiohttp.ClientSession, url: str) -> dict:
    """Читает полный ответ или сохраняет ошибку запроса."""
    try:
        async with session.get(url, allow_redirects=False) as response:
            body = await response.read()
            return {
                "version": response.version,
                "status": response.status,
                "reason": response.reason,
                "headers": response.raw_headers,
                "body": body,
            }
    except asyncio.TimeoutError:
        return {"error": f"{url}: timeout", "is_timeout": True}
    except (aiohttp.ClientError, OSError, ValueError) as error:
        return {"error": f"{url}: {error}", "is_timeout": False}


async def first_response(
    session: aiohttp.ClientSession, urls: list[str], timeout: float
) -> dict:
    """Возвращает первый полный HTTP-ответ до общего дедлайна."""
    tasks = [asyncio.create_task(get_url(session, url)) for url in urls]
    errors = []
    timed_out = False

    try:
        for completed in asyncio.as_completed(tasks, timeout=timeout):
            result = await completed
            if "error" not in result:
                return result
            errors.append(result["error"])
            timed_out |= result["is_timeout"]
    except asyncio.TimeoutError:
        errors.append(f"timeout ({timeout:g} с)")
        timed_out = True
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    return {"error": " | ".join(errors), "is_timeout": timed_out}


async def hedged_get(urls: list[str], timeout: float) -> dict:
    async with aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(limit=0, resolver=DNSResolver()),
        timeout=aiohttp.ClientTimeout(total=None),
        auto_decompress=False,
    ) as session:
        return await first_response(session, urls, timeout)


def print_result(result: dict) -> None:
    """Записывает заголовки и тело без перекодирования."""
    version = result["version"]
    status_line = f"HTTP/{version.major}.{version.minor} {result['status']}"
    if result["reason"]:
        status_line += f" {result['reason']}"

    output = sys.stdout.buffer
    output.write(status_line.encode("utf-8", errors="surrogateescape") + b"\r\n")
    for key, value in result["headers"]:
        output.write(key + b": " + value + b"\r\n")
    output.write(b"\r\n")
    output.write(result["body"])


def main() -> int:
    parser = argparse.ArgumentParser(
        prog="hedgedcurl",
        description="Отправляет параллельные HTTP GET-запросы и выводит первый ответ.",
    )
    parser.add_argument(
        "-t", "--timeout",
        type=float,
        default=15,
        metavar="SECONDS",
        help="Таймаут в секундах (по умолчанию 15)",
    )
    parser.add_argument(
        "urls",
        nargs="+",
        metavar="URL",
        help="Один или несколько URL для запроса",
    )
    args = parser.parse_intermixed_args()

    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("timeout должен быть конечным положительным числом")

    result = asyncio.run(hedged_get(args.urls, args.timeout))
    if "error" in result:
        print(f"Ошибка: {result['error']}", file=sys.stderr)
        return EXIT_TIMEOUT if result["is_timeout"] else EXIT_ERROR

    print_result(result)
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
