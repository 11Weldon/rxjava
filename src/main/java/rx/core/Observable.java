package rx.core;

import rx.disposable.DefaultDisposable;
import rx.disposable.Disposable;
import rx.schedulers.Scheduler;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Observable — центральный класс реактивного потока.
 *
 * <p>Ленивый (lazy): источник данных {@link ObservableOnSubscribe} вызывается
 * только при вызове {@link #subscribe}. Каждая подписка — отдельное выполнение.
 *
 * <h3>Реализованные операторы:</h3>
 * <ul>
 *   <li>{@link #map} — преобразование каждого элемента.</li>
 *   <li>{@link #filter} — фильтрация по предикату.</li>
 *   <li>{@link #flatMap} — преобразование элементов в вложенные Observable.</li>
 *   <li>{@link #subscribeOn} — выбор потока для выполнения источника.</li>
 *   <li>{@link #observeOn} — выбор потока для доставки элементов подписчику.</li>
 * </ul>
 *
 * @param <T> тип элементов потока
 */
public class Observable<T> {

    private final ObservableOnSubscribe<T> source;

    private Observable(ObservableOnSubscribe<T> source) {
        this.source = source;
    }

    // ------------------------------------------------------------------ factory

    /**
     * Создаёт Observable из произвольного источника данных.
     *
     * <pre>{@code
     * Observable.create(emitter -> {
     *     emitter.onNext(1);
     *     emitter.onNext(2);
     *     emitter.onComplete();
     * });
     * }</pre>
     */
    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        if (source == null) throw new NullPointerException("source");
        return new Observable<>(source);
    }

    /**
     * Создаёт Observable, последовательно эмитирующий переданные элементы.
     */
    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return create(emitter -> {
            for (T item : items) {
                if (emitter.isDisposed()) return;
                emitter.onNext(item);
            }
            emitter.onComplete();
        });
    }

    /**
     * Создаёт Observable из {@link Iterable}.
     */
    public static <T> Observable<T> fromIterable(Iterable<T> iterable) {
        return create(emitter -> {
            for (T item : iterable) {
                if (emitter.isDisposed()) return;
                emitter.onNext(item);
            }
            emitter.onComplete();
        });
    }

    /**
     * Observable, который сразу завершается с ошибкой.
     */
    public static <T> Observable<T> error(Throwable t) {
        return create(emitter -> emitter.onError(t));
    }

    /**
     * Observable, который ничего не эмитирует и сразу завершается.
     */
    public static <T> Observable<T> empty() {
        return create(Emitter::onComplete);
    }

    // ------------------------------------------------------------------ subscribe

    /**
     * Полная форма подписки — возвращает {@link Disposable} для отмены.
     */
    public Disposable subscribe(Observer<T> observer) {
        SafeEmitter<T> emitter = new SafeEmitter<>(observer);
        try {
            source.subscribe(emitter);
        } catch (Exception e) {
            emitter.onError(e);
        }
        return emitter;
    }

    /**
     * Удобная форма: только onNext (ошибки и завершение игнорируются).
     */
    public Disposable subscribe(java.util.function.Consumer<T> onNext) {
        return subscribe(new Observer<T>() {
            @Override public void onNext(T item) { onNext.accept(item); }
            @Override public void onError(Throwable t) { /* ignored */ }
            @Override public void onComplete() { /* ignored */ }
        });
    }

    /**
     * Удобная форма: onNext + onError.
     */
    public Disposable subscribe(java.util.function.Consumer<T> onNext,
                                java.util.function.Consumer<Throwable> onError) {
        return subscribe(new Observer<T>() {
            @Override public void onNext(T item) { onNext.accept(item); }
            @Override public void onError(Throwable t) { onError.accept(t); }
            @Override public void onComplete() { /* ignored */ }
        });
    }

    // ------------------------------------------------------------------ operators

    /**
     * map — преобразует каждый элемент с помощью функции {@code mapper}.
     *
     * <pre>{@code
     * Observable.just(1, 2, 3)
     *     .map(x -> x * 2)   // 2, 4, 6
     * }</pre>
     */
    public <R> Observable<R> map(Function<T, R> mapper) {
        return create(emitter ->
                this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        if (emitter.isDisposed()) return;
                        try {
                            emitter.onNext(mapper.apply(item));
                        } catch (Exception e) {
                            emitter.onError(e);
                        }
                    }
                    @Override public void onError(Throwable t) { emitter.onError(t); }
                    @Override public void onComplete()          { emitter.onComplete(); }
                })
        );
    }

    /**
     * filter — пропускает только те элементы, для которых предикат возвращает {@code true}.
     *
     * <pre>{@code
     * Observable.just(1, 2, 3, 4)
     *     .filter(x -> x % 2 == 0)   // 2, 4
     * }</pre>
     */
    public Observable<T> filter(Predicate<T> predicate) {
        return create(emitter ->
                this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        if (emitter.isDisposed()) return;
                        try {
                            if (predicate.test(item)) emitter.onNext(item);
                        } catch (Exception e) {
                            emitter.onError(e);
                        }
                    }
                    @Override public void onError(Throwable t) { emitter.onError(t); }
                    @Override public void onComplete()          { emitter.onComplete(); }
                })
        );
    }

    /**
     * flatMap — преобразует каждый элемент в {@link Observable} и сливает результаты.
     *
     * <pre>{@code
     * Observable.just(1, 2, 3)
     *     .flatMap(x -> Observable.just(x, x * 10))
     *     // 1, 10, 2, 20, 3, 30
     * }</pre>
     *
     * <p>Реализация — merge всех внутренних Observable с ожиданием завершения
     * через {@link CountDownLatch}. Первая ошибка из любого вложенного потока
     * завершает весь оператор.
     */
    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        return create(emitter -> {
            // Счётчик активных внутренних потоков (1 — сам outer)
            AtomicInteger active = new AtomicInteger(1);
            CountDownLatch latch = new CountDownLatch(1);

            Runnable tryComplete = () -> {
                if (active.decrementAndGet() == 0) {
                    emitter.onComplete();
                    latch.countDown();
                }
            };

            this.subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (emitter.isDisposed()) return;
                    Observable<R> inner;
                    try {
                        inner = mapper.apply(item);
                    } catch (Exception e) {
                        emitter.onError(e);
                        latch.countDown();
                        return;
                    }

                    active.incrementAndGet();
                    inner.subscribe(new Observer<R>() {
                        @Override public void onNext(R r)      { if (!emitter.isDisposed()) emitter.onNext(r); }
                        @Override public void onError(Throwable t) {
                            emitter.onError(t);
                            latch.countDown();
                        }
                        @Override public void onComplete()     { tryComplete.run(); }
                    });
                }

                @Override public void onError(Throwable t) {
                    emitter.onError(t);
                    latch.countDown();
                }

                @Override public void onComplete() { tryComplete.run(); }
            });

            // Ждём, если внутри есть асинхронные потоки
            // (для синхронных flatMap завершается сразу без ожидания)
        });
    }

    // ------------------------------------------------------------------ schedulers

    /**
     * subscribeOn — указывает Scheduler, на котором выполняется {@code source}.
     *
     * <p>Влияет только на подписку (создание потока данных), не на наблюдение.
     * При цепочке нескольких вызовов subscribeOn учитывается только первый.
     */
    public Observable<T> subscribeOn(Scheduler scheduler) {
        return create(emitter ->
                scheduler.execute(() -> {
                    try {
                        source.subscribe(emitter);
                    } catch (Exception e) {
                        emitter.onError(e);
                    }
                })
        );
    }

    /**
     * observeOn — указывает Scheduler, на котором вызываются onNext/onError/onComplete.
     *
     * <p>Может вызываться несколько раз в цепочке: каждый вызов переключает поток
     * для нижестоящих операторов.
     */
    public Observable<T> observeOn(Scheduler scheduler) {
        return create(emitter ->
                this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        scheduler.execute(() -> {
                            if (!emitter.isDisposed()) emitter.onNext(item);
                        });
                    }
                    @Override
                    public void onError(Throwable t) {
                        scheduler.execute(() -> emitter.onError(t));
                    }
                    @Override
                    public void onComplete() {
                        scheduler.execute(emitter::onComplete);
                    }
                })
        );
    }
}
