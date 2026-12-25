import asyncio
import random
import time
from statistics import mean
from time import perf_counter

from common import REPEATS, run, timeline


async def compare(name, experiment, *args):
    print(f"\n{name}")
    times = []
    for _ in range(REPEATS):
        start = perf_counter()
        result = await experiment(*args)
        times.append(perf_counter() - start)
    print(f"Среднее за {REPEATS} запуска: {mean(times):.2f} с")
    return result, mean(times)


async def task15():
    async def wait(name, seconds):
        begin = perf_counter() - start
        print(f"{name}: начало {begin:.2f} с")
        await asyncio.sleep(seconds)
        end = perf_counter() - start
        print(f"{name}: конец {end:.2f} с")
        return name, begin, end

    async def task_a():
        return await wait("task_a", 3)

    async def task_b():
        return await wait("task_b", 5)

    async def experiment(together):
        nonlocal start
        start = perf_counter()
        if together:
            result = await asyncio.gather(task_a(), task_b())
        else:
            result = [await task_a(), await task_b()]
        assert all(end - begin >= seconds - 0.02
                   for (_, begin, end), seconds in zip(result, (3, 5)))
        return result

    start = 0
    for together, name in [(False, "По очереди"), (True, "Вместе")]:
        result, _ = await compare(name, experiment, together)
        timeline(result)
    print("Как в задаче 1, ожидания перекрываются: около 5 с вместо 8. "
          "При await цикл событий переключается между корутинами в одном потоке.")


async def task16():
    delays = {i: random.uniform(1, 4) for i in range(1, 11)}

    async def process_order(order_id):
        started.append(order_id)
        print(f"Заказ {order_id}: начало")
        await asyncio.sleep(delays[order_id])
        finished.append(order_id)
        return order_id, "готов"

    async def experiment(together):
        started.clear()
        finished.clear()
        if together:
            results = await asyncio.gather(*(process_order(i) for i in delays))
        else:
            results = [await process_order(i) for i in delays]
        assert results == [(i, "готов") for i in delays]
        assert sorted(finished) == list(delays)
        return results

    started, finished = [], []
    for together, name in [(False, "Последовательно"), (True, "gather")]:
        results, _ = await compare(name, experiment, together)
        print("Начало:", started, "\nЗавершение:", finished)
        print("Результаты:", results)
    print("Короткие заказы могут закончиться раньше. gather выдаёт ответы в порядке запуска.")


async def task17():
    delays = {i: random.uniform(1, 4) for i in range(1, 16)}

    async def experiment(limit):
        semaphore = asyncio.Semaphore(limit)
        active = peak = 0

        async def process_order(order_id):
            nonlocal active, peak
            async with semaphore:
                active += 1
                peak = max(peak, active)
                print(f"Заказ {order_id}, в работе: {active}")
                try:
                    await asyncio.sleep(delays[order_id])
                    return order_id, "готов"
                finally:
                    active -= 1

        results = await asyncio.gather(*(process_order(i) for i in delays))
        assert results == [(i, "готов") for i in delays]
        assert peak == limit and active == 0
        return peak

    table = []
    for limit in (1, 3, 5, 15):
        peak, seconds = await compare(f"Лимит {limit}", experiment, limit)
        table.append((limit, peak, seconds))
    print("Лимит | Максимум | Среднее, с")
    for limit, peak, seconds in table:
        print(f"{limit:5} | {peak:8} | {seconds:10.2f}")
    print("Семафор ограничивает нагрузку. При малом лимите заказы дольше ждут своей очереди.")


async def fetch_data(source_id):
    print("Запрос к источнику", source_id)
    await asyncio.sleep(random.uniform(1, 5))
    if random.random() < 0.25:
        raise ConnectionError("источник недоступен")
    return source_id, f"Данные источника {source_id}"


async def task18():
    semaphore = asyncio.Semaphore(4)

    async def request(i):
        async with semaphore:
            return await fetch_data(i)

    start = perf_counter()
    ids = range(1, 11)
    results = await asyncio.gather(*(request(i) for i in ids), return_exceptions=True)
    elapsed = perf_counter() - start
    errors = []
    for i, result in zip(ids, results):
        if isinstance(result, Exception):
            errors.append(i)
        else:
            assert result[0] == i
            print(*result)
    assert len(results) == len(ids)
    print("Ошибки у источников:", errors)
    print(f"Общее время: {elapsed:.2f} с")


async def worker(number):
    print(f"Задача {number} выполняется")
    try:
        await asyncio.sleep(10)
    except asyncio.CancelledError:
        print(f"Задача {number} отменена")
        raise
    print(f"Задача {number} завершена")
    return number


async def task19():
    tasks = []
    for i in range(1, 6):
        tasks.append(asyncio.create_task(worker(i)))
        print(f"Задача {i} создана")
    await asyncio.sleep(3)
    for task in tasks[:2]:
        task.cancel()
    results = await asyncio.gather(*tasks, return_exceptions=True)
    assert [task.cancelled() for task in tasks] == [True, True, False, False, False]
    assert results[2:] == [3, 4, 5]
    print("cancel() запрашивает отмену. В точке ожидания возникает CancelledError. "
          "После очистки ресурсов исключение нужно передать дальше.")


async def task20():
    async def work(name, blocking):
        print(name, "начало")
        if blocking:
            time.sleep(3)
        else:
            await asyncio.sleep(3)
        print(name, "конец")
        return name

    async def worker_a(blocking):
        return await work("A", blocking)

    async def worker_b(blocking):
        return await work("B", blocking)

    async def experiment(blocking):
        result = await asyncio.gather(worker_a(blocking), worker_b(blocking))
        assert result == ["A", "B"]

    await compare("time.sleep", experiment, True)
    await compare("asyncio.sleep", experiment, False)
    print("time.sleep останавливает поток цикла событий, B стартует после A. "
          "При await обе корутины успевают начать работу до первого завершения.")


if __name__ == "__main__":
    run(15, task15, task16, task17, task18, task19, task20)
