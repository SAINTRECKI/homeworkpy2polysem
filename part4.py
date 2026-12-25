import asyncio
import time
from concurrent.futures import ThreadPoolExecutor
from time import perf_counter

from common import measure, run, timeline
from part1 import start_threads
from part2 import process_map


def thread_map(func, values):
    results = [None] * len(values)

    def work(i, value):
        results[i] = func(value)

    start_threads([(work, (i, value)) for i, value in enumerate(values)])
    return results


def task21():
    numbers = range(1, 11)

    def request(i):
        begin = perf_counter() - start
        time.sleep(2)
        return i, begin, perf_counter() - start

    async def async_request(i):
        begin = perf_counter() - start
        await asyncio.sleep(2)
        return i, begin, perf_counter() - start

    async def gather_all():
        return await asyncio.gather(*(async_request(i) for i in numbers))

    def experiment(mode):
        nonlocal start
        start = perf_counter()
        if mode == "Последовательно":
            result = [request(i) for i in numbers]
        elif mode == "threading":
            result = thread_map(request, numbers)
        elif mode == "ThreadPoolExecutor":
            with ThreadPoolExecutor(max_workers=10) as pool:
                result = list(pool.map(request, numbers))
        else:
            result = asyncio.run(gather_all())
        assert [i for i, _, _ in result] == list(numbers)
        assert all(end - begin >= 1.98 for _, begin, end in result)
        return result

    start = 0
    times = {}
    for mode in ("Последовательно", "threading", "ThreadPoolExecutor", "asyncio"):
        result, times[mode] = measure(mode, experiment, mode)
        timeline(result)
    print("Способ выполнения  | Среднее, с")
    for mode, seconds in times.items():
        print(f"{mode:18} | {seconds:10.2f}")
    print("По очереди удобно выполнять зависимые запросы. Отдельные потоки подходят "
          "для нескольких блокирующих вызовов, пул ограничивает их число. "
          "asyncio подходит для множества запросов с асинхронным API.")


def calculate(number):
    total = 0
    for i in range(1, number + 1):
        total += i * i + i * i * i
    return total


async def async_calculate(number):
    return calculate(number)


async def async_map(numbers):
    return await asyncio.gather(*(async_calculate(n) for n in numbers))


def task22():
    numbers = [1_000_000, 1_100_000, 1_200_000, 1_300_000]
    expected = [n * (n + 1) * (2 * n + 1) // 6 + (n * (n + 1) // 2) ** 2 for n in numbers]
    methods = {
        "Последовательно": lambda: [calculate(n) for n in numbers],
        "threading": lambda: thread_map(calculate, numbers),
        "multiprocessing": lambda: process_map(calculate, numbers),
        "asyncio": lambda: asyncio.run(async_map(numbers)),
    }
    times = {}
    for name, method in methods.items():
        result, times[name] = measure(name, method)
        print(result)
        assert result == expected
    print("Быстрее в этом запуске:", min(times, key=times.get))
    print("Процессы могут считать на разных ядрах, но их запуск требует времени. "
          "В CPython с GIL потоки по очереди исполняют Python-код. "
          "Без точек ожидания asyncio выполняет вычисления по очереди. "
          "Потоки и корутины полезны при ожидании ввода-вывода.")


if __name__ == "__main__":
    run(21, task21, task22)
