import asyncio
import sys
from statistics import mean
from time import perf_counter


REPEATS = 3


def run(first, *tasks):
    numbers = range(first, first + len(tasks))
    for number in map(int, sys.argv[1:]) if sys.argv[1:] else numbers:
        if number not in numbers:
            raise SystemExit(f"В этом файле задачи {first}–{numbers[-1]}")
        print(f"\nЗадача {number}")
        task = tasks[number - first]
        if asyncio.iscoroutinefunction(task):
            asyncio.run(task())
        else:
            task()


def measure(name, function, *args):
    times = []
    for _ in range(REPEATS):
        start = perf_counter()
        result = function(*args)
        times.append(perf_counter() - start)
    print(f"{name}, среднее за {REPEATS} запуска: {mean(times):.5f} с")
    return result, mean(times)


def timeline(intervals):
    print("Задача     Начало   Конец   Диаграмма (с)")
    for name, start, end in intervals:
        space = " " * round(start * 3)
        bar = "=" * max(1, round(end * 3) - round(start * 3) - 2)
        print(f"{name:<10} {start:6.2f}  {end:6.2f}   {space}[{bar}]")
