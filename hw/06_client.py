from time import strptime

import aiohttp
import asyncio
import platform
from datetime import date, timedelta, datetime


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

picked_diff_for_url = 9
url = f'https://api.privatbank.ua/p24api/exchange_rates?date={DateGetter().pick_day(picked_diff_for_url)}'

class HttpError(Exception):
    pass

async def request(url: str):
    async with aiohttp.ClientSession() as session:
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    result = await resp.json()
                    return result
                else:
                    raise HttpError(f"Error status: {resp.status} for {url}")
        except (aiohttp.ClientConnectorError, aiohttp.InvalidURL) as err:
            raise HttpError(f'Connection error: {url}', str(err))


async def main():
    try:
        response = await request(url)
        return response
    except HttpError as e:
        print(e)


if __name__ == '__main__':
    if platform.system() == 'Windows':
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    r = asyncio.run(main())
    print(r)
# get_date_from_class = DateGetter()
#
# ss = get_date_from_class.pick_day(picked_diff_for_url)
# print(ss)
# print(url)