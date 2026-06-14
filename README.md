# Мини-RxJava — Курсовая работа

## Структура проекта

```
rxjava/
├── src/main/java/rx/
│   ├── core/
│   │   ├── Observer.java              # Интерфейс наблюдателя
│   │   ├── Observable.java            # Центральный класс потока
│   │   ├── ObservableOnSubscribe.java # Источник данных (лямбда)
│   │   ├── Emitter.java               # Интерфейс эмиттера
│   │   └── SafeEmitter.java           # Защищённая реализация эмиттера
│   ├── schedulers/
│   │   ├── Scheduler.java             # Интерфейс планировщика
│   │   ├── Schedulers.java            # Фабрика (io/computation/single)
│   │   ├── IOThreadScheduler.java     # CachedThreadPool
│   │   ├── ComputationScheduler.java  # FixedThreadPool(N_CPU)
│   │   └── SingleThreadScheduler.java # SingleThreadExecutor
│   └── disposable/
│       ├── Disposable.java            # Интерфейс отмены
│       └── DefaultDisposable.java     # Реализация на AtomicBoolean
├── src/test/java/rx/
│   └── ObservableTest.java            # 29 unit-тестов (без внешних зависимостей)
└── README.md
```

---

## Как запустить

### Требования
- JDK 11 или выше

### Компиляция

```bash
cd rxjava
mkdir -p out/main out/test

# Компиляция основного кода
javac -d out/main $(find src/main -name "*.java")

# Компиляция тестов
javac -cp out/main -d out/test $(find src/test -name "*.java")
```

### Запуск тестов

```bash
java -cp out/main:out/test rx.ObservableTest
```

Ожидаемый результат: `RESULTS: 29 passed, 0 failed`

---

## Примеры использования

### Базовый поток

```java
Observable.just(1, 2, 3)
    .map(x -> x * 2)
    .filter(x -> x > 3)
    .subscribe(
        item    -> System.out.println("Got: " + item),
        error   -> System.err.println("Error: " + error),
        ()      -> System.out.println("Done")
    );
// Got: 4
// Got: 6
// Done
```

### Асинхронный поток с Schedulers

```java
Observable.create(emitter -> {
        // выполняется на IO-потоке
        String data = httpGet("https://api.example.com/data");
        emitter.onNext(data);
        emitter.onComplete();
    })
    .subscribeOn(Schedulers.io())         // источник — IO-поток
    .map(json -> parseJson(json))
    .observeOn(Schedulers.single())       // observer — один поток
    .subscribe(result -> updateUI(result));
```

### flatMap

```java
Observable.just("user1", "user2")
    .flatMap(userId -> Observable.create(emitter -> {
        emitter.onNext(loadProfile(userId));
        emitter.onComplete();
    }).subscribeOn(Schedulers.io()))
    .subscribe(profile -> System.out.println(profile));
```

### Отмена подписки

```java
Disposable d = Observable.create(emitter -> {
        while (!emitter.isDisposed()) {
            emitter.onNext(System.currentTimeMillis());
            Thread.sleep(100);
        }
    })
    .subscribeOn(Schedulers.io())
    .subscribe(ts -> System.out.println(ts));

Thread.sleep(500);
d.dispose(); // останавливает поток
```

---

## Архитектура системы

### Паттерн Observer

Система построена на паттерне «Наблюдатель»:
- **Observable** — источник событий (subject/producer).
- **Observer** — потребитель (observer/consumer).
- Связь устанавливается через `subscribe()`.

Observable является **ленивым (lazy)**: источник данных (`ObservableOnSubscribe`) вызывается только при подписке. Каждая подписка — независимое выполнение.

### Цепочка операторов

Каждый оператор (`map`, `filter`, `flatMap`, `subscribeOn`, `observeOn`) создаёт **новый Observable**, который при подписке подписывается на предыдущий и трансформирует события. Это паттерн **Decorator**:

```
источник → map → filter → observeOn → observer
           ↑                ↑
        новый Observable  новый Observable
```

### SafeEmitter

`SafeEmitter` оборачивает Observer и обеспечивает:
1. **Terminal-state protection**: после `onError` или `onComplete` последующие вызовы игнорируются (`AtomicBoolean terminated`).
2. **Disposal check**: после `dispose()` события не доставляются.
3. **Exception safety**: исключения из `onNext` перехватываются и маршрутизируются в `onError`.

---

## Schedulers: принципы и различия

### Зачем нужны Schedulers

В реактивном программировании операции должны выполняться на правильном потоке:
- Источник данных (HTTP, файл) — на IO-потоке, чтобы не блокировать основной поток.
- Вычисления — на пуле CPU-потоков.
- UI-обновления — строго на главном/одном потоке.

`subscribeOn` и `observeOn` разделяют эти ответственности.

### Три реализации

| Scheduler | Пул | Потоков | Применение |
|---|---|---|---|
| `IOThreadScheduler` | `CachedThreadPool` | Динамически до max | Сеть, файлы, БД — долгие IO-bound задачи |
| `ComputationScheduler` | `FixedThreadPool(N_CPU)` | = кол-во ядер | Математика, обработка данных — CPU-bound задачи |
| `SingleThreadScheduler` | `SingleThreadExecutor` | 1 | Последовательные операции, UI-обновления |

### subscribeOn vs observeOn

**`subscribeOn(scheduler)`** — определяет, на каком потоке выполняется **источник** (генерация данных). Влияет на весь upstream. При нескольких вызовах в цепочке учитывается только первый (ближайший к источнику).

**`observeOn(scheduler)`** — определяет, на каком потоке вызываются **onNext/onError/onComplete** нижестоящего оператора. Может вызываться несколько раз — каждый вызов переключает поток для следующего сегмента цепочки.

```
источник              map               observer
[IO-поток]  ──>  [IO-поток]  ──>  [Single-поток]
     ↑                                   ↑
subscribeOn(io)                  observeOn(single)
```

---

## Реализованные операторы

| Оператор | Описание |
|---|---|
| `Observable.create(source)` | Произвольный источник через лямбду |
| `Observable.just(items...)` | Эмитировать переданные значения |
| `Observable.fromIterable(it)` | Эмитировать элементы коллекции |
| `Observable.empty()` | Сразу onComplete, без элементов |
| `Observable.error(t)` | Сразу onError |
| `.map(fn)` | Трансформация каждого элемента |
| `.filter(predicate)` | Пропустить только подходящие элементы |
| `.flatMap(fn)` | Элемент → Observable, слияние потоков |
| `.subscribeOn(scheduler)` | Поток выполнения источника |
| `.observeOn(scheduler)` | Поток доставки событий |

---

## Тестирование

### Категории тестов (29 штук)

**1. Базовые компоненты (6 тестов)**
- `create` эмитирует элементы и вызывает `onComplete`
- `just` с одним и несколькими элементами
- `empty` сразу завершается
- `error` сразу вызывает `onError`
- `fromIterable` обходит коллекцию

**2. map и filter (7 тестов)**
- Корректное преобразование элементов
- Цепочка двух map
- Исключение из mapper → onError
- Фильтрация: оставить часть / все / ничего
- Цепочка map + filter

**3. flatMap (3 теста)**
- Разворачивание элементов в несколько
- flatMap с пустым inner Observable
- Ошибка в mapper → onError

**4. Schedulers (6 тестов)**
- subscribeOn выполняется на отличном от main потоке
- observeOn доставляет на отличном от main потоке
- IOThreadScheduler, ComputationScheduler, SingleThreadScheduler — задачи выполняются
- Все задачи на SingleThreadScheduler идут в одном потоке
- observeOn сохраняет порядок элементов

**5. Disposable (3 теста)**
- Observer самостоятельно останавливает приём
- `isDisposed()` возвращает true после `dispose()`
- dispose до начала доставки (асинхронный сценарий)

**6. Обработка ошибок (4 теста)**
- `onError` не вызывается после `onComplete`
- `onNext` не вызывается после `onError`
- Двойной `onComplete` — только один раз
- Исключение из источника → `onError`

### Запуск

```bash
java -cp out/main:out/test rx.ObservableTest
```

Тесты написаны без внешних зависимостей: используются только `java.util.*`, `java.util.concurrent.*` и `java.util.function.*`. Каждый тест изолирован и независим.
