import asyncio
import logging
import sys

import websockets
import aiohttp
from datetime import date, timedelta
import json
from typing import AsyncIterator

import names
from websockets.legacy.server import WebSocketServerProtocol
from websockets.exceptions import ConnectionClosedOK

logging.basicConfig(level=logging.INFO)


class HttpError(Exception):
    pass


class DateGetter:
    def __init__(self):
        self.date_format = "%d.%m.%Y"
        self.picked_diff = 0
        self.today = date.today()
        self.max_days_diff = 10
        self.days_diff = None

    def pick_day(self, picked_diff: int) -> str:
        self.picked_diff = picked_diff
        self.days_diff = self.today - timedelta(days=self.picked_diff)
        if self.picked_diff <= self.max_days_diff:
            return self.days_diff.strftime(self.date_format)
        else:
            self.picked_diff = self.max_days_diff
            self.days_diff = self.today - timedelta(days=self.picked_diff)
            return self.days_diff.strftime(self.date_format)

def parse_exchange_for_server(raw_resp):
    if isinstance(raw_resp, dict):
        raw_list = [raw_resp]
    elif isinstance(raw_resp, list):
        raw_list = raw_resp
    else:
        return {}
    for day_data in raw_list:
        date_str = day_data.get("date")
        rates = day_data.get("exchangeRate")

        filtered = {}
        for rate in rates:
            if rate['currency'] in ("USD", "EUR"):
                filtered[rate["currency"]] = {'sale': rate.get("saleRateNB"), "purchase": rate.get("purchaseRateNB")}

        if date_str and filtered:
            return {date_str: filtered}
    return {}



async def get_exchange(picked_diff_for_url=0):
    try:
        bank_url = f'https://api.privatbank.ua/p24api/exchange_rates?date={DateGetter().pick_day(picked_diff_for_url)}'
        response_str = await request(bank_url)
        response_data = json.loads(response_str)
        return response_data
    except HttpError as e:
        return e

async def multiple_requests(days):
    dg = DateGetter()
    if days > dg.max_days_diff:
        days = dg.max_days_diff

    exchange_result = [get_exchange(day) for day in range(days-1, -1, -1)]
    exchanges = await asyncio.gather(*exchange_result)

    result = []
    for exchange in exchanges:
        result.append(parse_exchange_for_server(exchange))

    return result

async def request(url: str):
    async with aiohttp.ClientSession() as session:
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    result = await resp.text()
                    return result
                else:
                    raise HttpError(f"Error status: {resp.status} for {url}")
        except (aiohttp.ClientConnectorError, aiohttp.InvalidURL) as err:
            raise HttpError(f'Connection error: {url}', str(err))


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
            [await client.send(message) for client in self.clients]

    async def ws_handler(self, ws: WebSocketServerProtocol):
        await self.register(ws)
        try:
            await self.distrubute(ws)
        except ConnectionClosedOK:
            pass
        finally:
            await self.unregister(ws)



    async def distrubute(self, ws: WebSocketServerProtocol):
        async for message in ws:
            if message == 'hello':
                await self.send_to_clients('SUP')
            command, *days = message.split()
            if command == 'exchange':
                if days:
                    new_message = await multiple_requests(int(days[0]))
                    result = json.dumps(new_message, indent=2)
                    await self.send_to_clients(str(result))
                else:
                    exchange = await get_exchange()
                    parsed_exchange = parse_exchange_for_server(exchange)
                    new_message = json.dumps(parsed_exchange, indent=2)
                    await self.send_to_clients(str(new_message))
            await self.send_to_clients(f"{ws.name}: {message}")


async def main():
    server = Server()
    async with websockets.serve(server.ws_handler, 'localhost', 8080):
        await asyncio.Future()  # run forever


if __name__ == '__main__':
    asyncio.run(main())
