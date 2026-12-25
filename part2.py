import math
import multiprocessing as mp
import random
import time
from concurrent.futures import ProcessPoolExecutor
from contextlib import nullcontext
from statistics import mean

from common import measure, run


def send_result(func, index, value, queue):
    try:
        queue.put((index, func(value), None))
    except Exception as error:
        queue.put((index, None, str(error)))


def process_map(func, values):
    queue = mp.Queue()
    processes = [
        mp.Process(target=send_result, args=(func, i, value, queue))
        for i, value in enumerate(values)
    ]
    for process in processes:
        process.start()
    results = [None] * len(processes)
    errors = []
    for _ in processes:
        index, result, error = queue.get()
        results[index] = result
        if error is not None:
            errors.append((index, error))
    for process in processes:
        process.join()
        assert process.exitcode == 0
    queue.close()
    if errors:
        raise RuntimeError(errors)
    return results


def calculate(number):
    return sum(i * i for i in range(1, number + 1))


def task9():
    numbers = [500_000, 1_000_000, 1_500_000, 2_000_000]
    seq, t1 = measure("Последовательно", lambda: [calculate(n) for n in numbers])
    par, t2 = measure("Процессы", process_map, calculate, numbers)
    assert seq == par == [n * (n + 1) * (2 * n + 1) // 6 for n in numbers]
    for n, a, b in zip(numbers, seq, par):
        print(f"До {n}: {a} и {b}")
    print(f"Ускорение: {t1 / t2:.2f} раза. Для малых задач затраты на запуск "
          "процессов и передачу данных могут превысить выигрыш от распараллеливания.")


def process_chunk(data):
    return min(data), max(data), sum(data)


def combine(results):
    mins, maxs, sums = zip(*results)
    return min(mins), max(maxs), sum(sums)


def task10():
    data = [random.randint(0, 255) for _ in range(10_000_000)]
    size = len(data) // 4
    chunks = [data[i * size:(i + 1) * size] for i in range(4)]
    seq, t1 = measure("По очереди", lambda: [process_chunk(c) for c in chunks])
    par, t2 = measure("Процессы", process_map, process_chunk, chunks)
    assert seq == par and combine(par) == process_chunk(data)
    print("Минимум, максимум, сумма")
    print("Последовательно:", combine(seq))
    print("В процессах:", combine(par))
    print(f"Ускорение: {t1 / t2:.2f} раза")


def calculate_factorial(number):
    return math.factorial(number)


def pool_factorials(numbers):
    with ProcessPoolExecutor(max_workers=4) as pool:
        return list(pool.map(calculate_factorial, numbers))


def task11():
    numbers = list(range(2000, 12000, 500))
    try:
        seq, _ = measure("По очереди", lambda: [calculate_factorial(n) for n in numbers])
        par, t2 = measure("20 процессов", process_map, calculate_factorial, numbers)
        pooled, t3 = measure("Пул из 4 процессов", pool_factorials, numbers)
    except (ValueError, RuntimeError, OverflowError) as error:
        print("Ошибка вычисления:", error)
        return
    assert seq == par == pooled
    for n, result in zip(numbers, pooled):
        print(f"{n}! занимает {result.bit_length()} бит, все три результата совпали")
    print(f"Время отдельных процессов / время пула: {t2 / t3:.2f}. "
          "Пул запускает четыре процесса и раздаёт им следующие задачи по мере готовности.")


def simulate(town):
    population, infected = town
    for _ in range(1000):
        infected += 0.005 * infected * (1 - infected / population)
    return round(infected)


def simulate_parallel(towns):
    with ProcessPoolExecutor(max_workers=4) as pool:
        return list(pool.map(simulate, towns, chunksize=10))


def task12():
    times = []
    for count in (4, 40, 400):
        towns = [(10_000 + i * 100, 5 + i % 20) for i in range(count)]
        print("Населённых пунктов:", count)
        seq, t1 = measure("Последовательно", lambda: [simulate(town) for town in towns])
        par, t2 = measure("Пул", simulate_parallel, towns)
        assert seq == par and len(par) == count
        assert all(start <= end <= pop for (pop, start), end in zip(towns, par))
        print("Первые 4 пункта (население, было, стало):")
        for (pop, start), end in zip(towns[:4], par):
            print(pop, start, end)
        print("Всего в конце:", sum(par))
        times.append((t1, t2))
    print(f"При увеличении с 4 до 400 время изменилось в {times[-1][0] / times[0][0]:.2f} "
          f"раза по очереди и в {times[-1][1] / times[0][1]:.2f} раза в пуле.")


def statistics(values):
    return sum(values), mean(values), min(values), max(values)


def first_pipe(connection):
    numbers = random.Random(42).sample(range(1000), 100)
    connection.send(numbers)
    result = connection.recv()
    connection.close()
    assert result == statistics(numbers)
    print("Pipe (сумма, среднее, min, max):", result)


def second_pipe(connection):
    numbers = connection.recv()
    connection.send(statistics(numbers))
    connection.close()


def first_queue(requests, responses):
    numbers = random.Random(42).sample(range(1000), 100)
    requests.put(numbers)
    result = responses.get()
    assert result == statistics(numbers)
    print("Queue (сумма, среднее, min, max):", result)


def second_queue(requests, responses):
    responses.put(statistics(requests.get()))


def task13():
    a, b = mp.Pipe()
    requests, responses = mp.Queue(), mp.Queue()
    for pair in [
        [(first_pipe, (a,)), (second_pipe, (b,))],
        [(first_queue, (requests, responses)), (second_queue, (requests, responses))]
    ]:
        processes = [mp.Process(target=func, args=args) for func, args in pair]
        for process in processes:
            process.start()
        for process in processes:
            process.join()
            assert process.exitcode == 0
    a.close()
    b.close()
    requests.close()
    responses.close()
    print("Pipe соединяет две стороны напрямую. У Queue может быть много отправителей "
          "и получателей. Две очереди разделяют запросы и ответы.")


def withdraw(balance, protected, barrier, results):
    successful = 0
    barrier.wait()
    for _ in range(100):
        with balance.get_lock() if protected else nullcontext():
            before = balance.value
            if before >= 100:
                if not protected:
                    time.sleep(0.0001)
                balance.value = before - 100
                successful += 1
    results.put(successful)


def task14():
    for protected in (False, True):
        initial = 100_000
        balance = mp.Value("i", initial, lock=protected)
        barrier = mp.Barrier(10)
        results = mp.Queue()
        processes = [mp.Process(target=withdraw, args=(balance, protected, barrier, results))
                     for _ in range(10)]
        for process in processes:
            process.start()
        successful = sum(results.get() for _ in processes)
        for process in processes:
            process.join()
            assert process.exitcode == 0
        results.close()
        expected = initial - successful * 100
        print("С блокировкой" if protected else "Без блокировки")
        print(f"Успешно: {successful}, отказов: {1000 - successful}")
        print(f"Остаток: {balance.value}, ожидалось: {expected}, совпало: {balance.value == expected}")
        if protected:
            assert balance.value == expected == 0 and successful == 1000
    print("Без общей блокировки процессы могут записать остаток по устаревшим данным.")


if __name__ == "__main__":
    run(9, task9, task10, task11, task12, task13, task14)
