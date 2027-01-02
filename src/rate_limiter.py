"""Ограничение скорости запросов."""

import asyncio
import random
import time
from collections import defaultdict, deque


class RateLimiter:
    """Следит, чтобы между запросами проходило достаточно времени.

    per_domain=True: у каждого сайта свой счётчик времени.
    per_domain=False: один счётчик на все сайты.
    """

    def __init__(
        self,
        requests_per_second: float = 1.0,
        per_domain: bool = True,
        min_delay: float = 0.0,
        jitter: float = 0.0,
        backoff_base: float = 1.0,
        backoff_max: float = 60.0,
    ) -> None:
        if requests_per_second <= 0:
            raise ValueError("requests_per_second должен быть больше 0")
        self.per_domain = per_domain
        self.jitter = jitter
        self.backoff_base = backoff_base
        self.backoff_max = backoff_max
        self._interval = max(1 / requests_per_second, min_delay)

        self._last_request: dict[str, float] = {}
        self._extra_delay: dict[str, float] = {}  # случайная добавка
        self._site_delays: dict[str, float] = {}  # Crawl-delay сайтов
        self._errors_in_row: defaultdict[str, int] = defaultdict(int)
        self._blocked_until: dict[str, float] = {}

        self._recent: deque[float] = deque(maxlen=20)  # для текущей скорости
        self._delays_sum = 0.0
        self._delays_count = 0

    async def acquire(self, domain: str | None = None) -> None:
        """Дождаться, когда можно отправить запрос."""
        domain = domain or ""
        key = domain if self.per_domain else ""
        # После сна проверяем снова: место мог занять другой запрос.
        while (wait := self._get_ready_time(key, domain) - time.monotonic()) > 0:
            await asyncio.sleep(wait)

        now = time.monotonic()
        if key in self._last_request:
            self._delays_sum += now - self._last_request[key]
            self._delays_count += 1
        self._last_request[key] = now
        self._extra_delay[key] = random.uniform(0, self.jitter)
        self._recent.append(now)

    def set_delay(self, domain: str, delay: float) -> None:
        """Задать сайту собственную задержку, например из robots.txt."""
        self._site_delays[domain] = delay

    def report_error(self, domain: str) -> float:
        """Сделать паузу после ошибки: 1, 2, 4, 8... секунд подряд."""
        pause = self.backoff_base * 2 ** self._errors_in_row[domain]
        pause = min(pause, self.backoff_max)
        self._errors_in_row[domain] += 1
        self._blocked_until[domain] = time.monotonic() + pause
        return pause

    def report_success(self, domain: str) -> None:
        """Сайт снова отвечает: следующая пауза начнётся с начала."""
        self._errors_in_row[domain] = 0

    def get_stats(self) -> dict[str, float]:
        """Вернуть текущую скорость и среднюю задержку между запросами."""
        speed = 0.0
        if len(self._recent) > 1 and self._recent[-1] > self._recent[0]:
            speed = (len(self._recent) - 1) / (self._recent[-1] - self._recent[0])
        average = self._delays_sum / self._delays_count if self._delays_count else 0.0
        return {"requests_per_second": speed, "average_delay": average}

    def _get_ready_time(self, key: str, domain: str) -> float:
        """Вернуть момент, раньше которого запрос отправлять нельзя."""
        ready = self._blocked_until.get(domain, 0.0)
        if key in self._last_request:
            interval = max(self._interval, self._site_delays.get(domain, 0.0))
            next_time = self._last_request[key] + interval + self._extra_delay[key]
            ready = max(ready, next_time)
        return ready
