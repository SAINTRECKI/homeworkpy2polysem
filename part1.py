import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from queue import Queue
from time import perf_counter

from common import REPEATS, measure, run, timeline


output_lock = threading.Lock()


def report(message):
    with output_lock:
        print(message)


def start_threads(jobs):
    threads = [threading.Thread(target=func, args=args) for func, args in jobs]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()


def task1():
    def work(name, seconds):
        begin = perf_counter() - start
        report(f"{name}: начало {begin:.2f} с")
        time.sleep(seconds)
        end = perf_counter() - start
        report(f"{name}: конец {end:.2f} с")
        intervals[name] = (begin, end)

    def task_a():
        work("task_a", 3)

    def task_b():
        work("task_b", 5)

    def experiment(together):
        nonlocal start
        intervals.clear()
        start = perf_counter()
        if together:
            start_threads([(task_a, ()), (task_b, ())])
        else:
            task_a()
            task_b()
        assert len(intervals) == 2
        for name, seconds in [("task_a", 3), ("task_b", 5)]:
            begin, end = intervals[name]
            assert end - begin >= seconds - 0.02
        print(f"Всего: {perf_counter() - start:.2f} с")

    intervals = {}
    start = 0
    for together, name in [(False, "Последовательно"), (True, "В потоках")]:
        print(name)
        measure(name, experiment, together)
        rows = {}
        for i, key in enumerate(("task_a", "task_b")):
            begin, end = intervals[key]
            for t, event in [(begin, "START"), (end, "END")]:
                rows.setdefault(round(t, 1), ["", ""])[i] = event
        print("Время | task_a | task_b")
        for t, (a, b) in sorted(rows.items()):
            print(f"{t:5.1f} | {a:6} | {b:6}")
        timeline([(name, *intervals[name]) for name in sorted(intervals)])
    print("По очереди ожидания складываются (8 с), в потоках они перекрываются (5 с).")


def task2():
    delays = {n: random.uniform(0.1, 0.5) for n in range(1, 11)}
    lock = threading.Lock()

    def download(n):
        nonlocal active, peak
        name = f"file_{n}.txt"
        with lock:
            active += 1
            peak = max(peak, active)
        start = perf_counter()
        report(f"{name}: начало загрузки")
        time.sleep(delays[n])
        elapsed = perf_counter() - start
        with lock:
            active -= 1
        report(f"{name}: загружен")
        return name, elapsed

    def save(n):
        result = download(n)
        with lock:
            results[n] = result

    def experiment(mode):
        nonlocal active, peak
        active = peak = 0
        results.clear()
        if mode == "Последовательно":
            for n in delays:
                save(n)
        elif mode == "Thread":
            start_threads([(save, (n,)) for n in delays])
        else:
            with ThreadPoolExecutor(max_workers=3) as pool:
                list(pool.map(save, delays))
        assert results.keys() == delays.keys() and active == 0
        assert peak <= {"Последовательно": 1, "Thread": 10, "Пул": 3}[mode]

    active = peak = 0
    results = {}
    for mode in ("Последовательно", "Thread", "Пул"):
        print(mode)
        measure(mode, experiment, mode)
        for n in delays:
            name, elapsed = results[n]
            print(f"{name}: {elapsed:.3f} с")
        print("Максимум одновременных загрузок:", peak)
    print("Пул переиспользует три потока, остальные загрузки ждут свободного потока.")


counter = 0
counter_lock = threading.Lock()


def increment(delay=False, protected=False):
    global counter
    lock = counter_lock if protected else nullcontext()
    for i in range(100_000):
        with lock:
            old = counter
            if delay and i % 1000 == 0:
                time.sleep(0.0001)
            counter = old + 1


def count(delay, protected):
    global counter
    counter = 0
    start_threads([(increment, (delay, protected)) for _ in range(5)])
    print(f"Получено {counter}, ожидалось 500000, разница {500_000 - counter}")
    if protected:
        assert counter == 500_000
    return counter


def task3():
    for delay in (False, True):
        print("С задержкой" if delay else "Без задержки")
        for _ in range(REPEATS):
            count(delay, False)
    print("Если два потока прочитали одно значение, одна прибавка может потеряться. "
          "Критическая секция включает чтение, прибавление и запись.")


def task4():
    for delay in (False, True):
        print("С задержкой" if delay else "Без задержки")
        measure("Без Lock", count, delay, False)
        measure("С Lock", count, delay, True)
    print("Пока поток держит Lock, другие потоки ждут. with освобождает Lock и при ошибке.")


class BankAccount:
    def __init__(self, balance, protected=True):
        self.balance = balance
        self.lock = threading.Lock()
        self.protected = protected
        self.log = []

    def change(self, amount):
        with self.lock if self.protected else nullcontext():
            before = self.balance
            success = before + amount >= 0
            if success:
                if not self.protected:
                    time.sleep(0.002)
                self.balance = before + amount
            self.log.append((amount, success, self.balance))
            status = "выполнено" if success else "отказ"
            report(f"{amount:+} руб., {status}, остаток {self.balance} руб.")
            return success

    def withdraw(self, amount):
        return self.change(-amount)

    def deposit(self, amount):
        return self.change(amount)


def bank_test(changes, protected):
    print("С Lock" if protected else "Без Lock")
    initial = 10_000
    account = BankAccount(initial, protected)
    jobs = []
    for amount in changes:
        action = account.deposit if amount > 0 else account.withdraw
        jobs.append((action, (abs(amount),)))
    start_threads(jobs)
    assert len(account.log) == len(changes)
    successful = sum(ok for _, ok, _ in account.log)
    expected = initial
    correct = True
    for amount, ok, balance in account.log:
        if ok:
            expected += amount
        correct &= balance == expected and balance >= 0
    correct &= account.balance == expected
    print(f"Начальный баланс: {initial}, успешно: {successful}, отказов: {len(changes) - successful}")
    print(f"Остаток: {account.balance}, по журналу: {expected}, всё совпало: {correct}")
    if protected:
        assert correct
    return successful, account.balance


def task5():
    amounts = [-1000] * 20
    bank_test(amounts, False)
    result = bank_test(amounts, True)
    assert result == (10, 0)
    print("Без Lock несколько потоков могут снять деньги с одного и того же остатка.")


def task6():
    amounts = [500] * 5 + [-700] * 10 + [-300] * 5
    random.shuffle(amounts)
    bank_test(amounts, False)
    result = bank_test(amounts, True)
    assert result == (20, 4000)
    print("Под общей блокировкой проверка, изменение баланса и запись в журнал согласованы.")


def task7():
    class BankAccount:
        def __init__(self, balance):
            self.balance = balance
            self.lock = threading.RLock()

        def get_balance(self):
            with self.lock:
                return self.balance

        def withdraw(self, amount):
            if not self.lock.acquire(timeout=0.3):
                raise TimeoutError("Повторный захват Lock заблокирован")
            try:
                if amount > self.balance:
                    return False
                self.balance -= amount
                return True
            finally:
                self.lock.release()

        def withdraw_with_report(self, amount):
            with self.lock:
                before = self.balance
                ok = self.withdraw(amount)
                after = self.get_balance()
                print(f"Было {before}, запрос {amount}, успех: {ok}, осталось {after}")
                return ok, after

    account = BankAccount(1000)
    report = account.withdraw_with_report(700)
    assert report == (True, 300)
    account.lock = threading.Lock()
    try:
        account.withdraw_with_report(100)
    except TimeoutError as error:
        print(error)
    assert account.get_balance() == 300
    print("RLock разрешает владельцу захватить блокировку повторно. "
          "С Lock без тайм-аута поток ждал бы сам себя.")


def task8():
    orders = Queue()
    products = ["тетрадь", "ручка", "карандаш"]
    completed = []
    lock = threading.Lock()

    def produce(first):
        for i in range(first, first + 5):
            orders.put((i, random.choice(products), random.randint(1, 5)))

    def consume(number):
        while True:
            order = orders.get()
            try:
                if order is None:
                    return
                i, name, qty = order
                time.sleep(random.uniform(0.05, 0.15))
                report(f"Поток {number} выполнил заказ {i}: {name}, {qty} шт.")
                with lock:
                    completed.append(i)
            finally:
                orders.task_done()

    consumers = [threading.Thread(target=consume, args=(i,)) for i in range(1, 4)]
    for thread in consumers:
        thread.start()
    start_threads([(produce, (1,)), (produce, (6,))])
    for _ in consumers:
        orders.put(None)
    orders.join()
    for thread in consumers:
        thread.join()
    assert sorted(completed) == list(range(1, 11))
    print("Queue синхронизирует put и get, а join ждёт task_done для каждого элемента.")


if __name__ == "__main__":
    run(1, task1, task2, task3, task4, task5, task6, task7, task8)
