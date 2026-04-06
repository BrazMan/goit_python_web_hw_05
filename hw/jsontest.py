import asyncio
import json
import logging
from datetime import date, timedelta
from typing import AsyncIterator, Any

import aiohttp
import websockets
from websockets.legacy.server import WebSocketServerProtocol
from websockets.exceptions import ConnectionClosedOK

import names

logging.basicConfig(level=logging.INFO)


class HttpError(Exception):
    pass


class DateGetter:
    def __init__(self):
        self.date_format = "%d.%m.%Y"
        self.today = date.today()
        self.max_days_diff = 10

    def pick_day(self, picked_diff: int) -> str:
        picked_diff = min(picked_diff, self.max_days_diff)
        day = self.today - timedelta(days=picked_diff)
        return day.strftime(self.date_format)


async def request(url: str):
    async with aiohttp.ClientSession() as session:
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    return await resp.text()  # рядок JSON
                else:
                    raise HttpError(f"Error status: {resp.status} for {url}")
        except (aiohttp.ClientConnectorError, aiohttp.InvalidURL) as err:
            raise HttpError(f'Connection error: {url} {err}')


async def get_exchange(picked_diff_for_url=0):
    try:
        bank_url = f'https://api.privatbank.ua/p24api/exchange_rates?date={DateGetter().pick_day(picked_diff_for_url)}'
        response_str = await request(bank_url)
        # перетворюємо рядок JSON у словник
        response_data = json.loads(response_str)
        return response_data
    except HttpError as e:
        return e


def parse_exchange_for_server(raw_input):
    # завжди робимо список для циклу
    if isinstance(raw_input, dict):
        raw_list = [raw_input]
    elif isinstance(raw_input, list):
        raw_list = raw_input
    else:
        return []

    result = []
    for day_data in raw_list:
        date_str = day_data.get("date")
        rates = day_data.get("exchangeRate", [])

        filtered = {}
        for rate in rates:
            if rate.get("currency") in ("USD", "EUR"):
                filtered[rate["currency"]] = {
                    "sale": rate.get("saleRate") or rate.get("saleRateNB"),
                    "purchase": rate.get("purchaseRate") or rate.get("purchaseRateNB")
                }

        if date_str and filtered:
            result.append({date_str: filtered})

    return result


class Server:
    clients = set()

    async def register(self, ws: WebSocketServerProtocol):
        ws.name = names.get_full_name()
        self.clients.add(ws)
        logging.info(f'{ws.remote_address} connects')

    async def unregister(self, ws: WebSocketServerProtocol):
        self.clients.remove(ws)
        logging.info(f'{ws.remote_address} disconnects')

    async def send_to_clients(self, message: str):
        if self.clients:
            await asyncio.gather(*(client.send(message) for client in self.clients))

    async def ws_handler(self, ws: WebSocketServerProtocol):
        await self.register(ws)
        try:
            await self.distribute(ws)
        except ConnectionClosedOK:
            pass
        finally:
            await self.unregister(ws)

    async def distribute(self, ws: WebSocketServerProtocol):
        async for message in ws:
            if message == 'hello':
                await self.send_to_clients('SUP')
            command, *days = message.split()
            if command == 'exchange':
                if days:
                    for d in range(int(days[0])):
                        day = int(days[0])
                        exchange = await get_exchange(day)
                        parsed_exchange = parse_exchange_for_server(exchange)
                        new_message = json.dumps(parsed_exchange, indent=2)
                        await self.send_to_clients(str(new_message))
                else:
                    exchange = await get_exchange()
                    parsed_exchange = parse_exchange_for_server(exchange)
                    new_message = json.dumps(parsed_exchange, indent=2)
                    await self.send_to_clients(str(new_message))
            await self.send_to_clients(f"{ws.name}: {message}")


async def main():
    server = Server()
    async with websockets.serve(server.ws_handler, "localhost", 8080):
        await asyncio.Future()  # run forever


if __name__ == "__main__":
    asyncio.run(main())
