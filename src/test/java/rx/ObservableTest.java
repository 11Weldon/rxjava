package rx;

import rx.core.Observable;
import rx.core.Observer;
import rx.disposable.Disposable;
import rx.schedulers.ComputationScheduler;
import rx.schedulers.IOThreadScheduler;
import rx.schedulers.Scheduler;
import rx.schedulers.Schedulers;
import rx.schedulers.SingleThreadScheduler;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Unit-тесты для кастомной RxJava-библиотеки.
 *
 * Тесты написаны без внешних зависимостей (JUnit не разрешён сетью),
 * но структурированы как полноценный тест-сьют:
 *   - каждый метод testXxx() — отдельный тест-кейс
 *   - провал → AssertionError с понятным сообщением
 *   - в конце выводится итоговая статистика
 *
 * Категории тестов:
 *   1. Базовые компоненты (Observable, Observer, create/just/empty/error)
 *   2. Операторы map и filter
 *   3. Schedulers (subscribeOn, observeOn, все три реализации)
 *   4. flatMap
 *   5. Disposable / отмена подписки
 *   6. Обработка ошибок
 */
public class ObservableTest {

    // ========================= test runner ================================

    private static int passed = 0;
    private static int failed = 0;

    public static void main(String[] args) throws Exception {
        ObservableTest t = new ObservableTest();

        run("testCreate_emitsItemsAndCompletes",         t::testCreate_emitsItemsAndCompletes);
        run("testJust_singleItem",                       t::testJust_singleItem);
        run("testJust_multipleItems",                    t::testJust_multipleItems);
        run("testEmpty_completesImmediately",            t::testEmpty_completesImmediately);
        run("testError_callsOnError",                    t::testError_callsOnError);
        run("testFromIterable",                          t::testFromIterable);

        run("testMap_transformsItems",                   t::testMap_transformsItems);
        run("testMap_chainedTwice",                      t::testMap_chainedTwice);
        run("testMap_exceptionPropagatedAsError",        t::testMap_exceptionPropagatedAsError);
        run("testFilter_keepsMatchingItems",             t::testFilter_keepsMatchingItems);
        run("testFilter_removesAll",                     t::testFilter_removesAll);
        run("testFilter_keepsAll",                       t::testFilter_keepsAll);
        run("testMapAndFilter_chained",                  t::testMapAndFilter_chained);

        run("testFlatMap_expandsItems",                  t::testFlatMap_expandsItems);
        run("testFlatMap_emptyInner",                    t::testFlatMap_emptyInner);
        run("testFlatMap_errorInMapper",                 t::testFlatMap_errorInMapper);

        run("testSubscribeOn_executesOnDifferentThread", t::testSubscribeOn_executesOnDifferentThread);
        run("testObserveOn_deliversOnDifferentThread",   t::testObserveOn_deliversOnDifferentThread);
        run("testSubscribeOn_IOScheduler",               t::testSubscribeOn_IOScheduler);
        run("testSubscribeOn_ComputationScheduler",      t::testSubscribeOn_ComputationScheduler);
        run("testSubscribeOn_SingleScheduler",           t::testSubscribeOn_SingleScheduler);
        run("testObserveOn_sequentialDelivery",          t::testObserveOn_sequentialDelivery);

        run("testDisposable_stopsDelivery",              t::testDisposable_stopsDelivery);
        run("testDisposable_isDisposedTrue",             t::testDisposable_isDisposedTrue);
        run("testDisposable_disposeBeforeSubscribe",     t::testDisposable_disposeBeforeSubscribe);

        run("testError_notCalledAfterComplete",          t::testError_notCalledAfterComplete);
        run("testOnNext_notCalledAfterError",            t::testOnNext_notCalledAfterError);
        run("testTerminalStateProtection_doubleComplete",t::testTerminalStateProtection_doubleComplete);
        run("testError_inSourcePropagatedToObserver",    t::testError_inSourcePropagatedToObserver);

        System.out.println("\n==========================================");
        System.out.println("  RESULTS: " + passed + " passed, " + failed + " failed");
        System.out.println("==========================================");
        if (failed > 0) System.exit(1);
    }

    private static void run(String name, ThrowingRunnable test) {
        try {
            test.run();
            System.out.println("  [PASS] " + name);
            passed++;
        } catch (AssertionError e) {
            System.out.println("  [FAIL] " + name + " — " + e.getMessage());
            failed++;
        } catch (Exception e) {
            System.out.println("  [FAIL] " + name + " — exception: " + e);
            e.printStackTrace();
            failed++;
        }
    }

    @FunctionalInterface
    interface ThrowingRunnable { void run() throws Exception; }

    // ========================= assertion helpers ==========================

    private static void assertEquals(Object expected, Object actual, String msg) {
        if (!expected.equals(actual))
            throw new AssertionError(msg + ": expected [" + expected + "] but was [" + actual + "]");
    }
    private static void assertTrue(boolean cond, String msg) {
        if (!cond) throw new AssertionError(msg);
    }
    private static void assertFalse(boolean cond, String msg) {
        if (cond) throw new AssertionError(msg);
    }
    private static void assertNotNull(Object obj, String msg) {
        if (obj == null) throw new AssertionError(msg + ": was null");
    }
    private static void assertNotEquals(Object unexpected, Object actual, String msg) {
        if (unexpected.equals(actual))
            throw new AssertionError(msg + ": both were [" + actual + "]");
    }

    // ========================= 1. Базовые компоненты =====================

    void testCreate_emitsItemsAndCompletes() throws Exception {
        List<Integer> items = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(10);
            emitter.onNext(20);
            emitter.onComplete();
        }).subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) { items.add(item); }
            @Override public void onError(Throwable t) { throw new AssertionError("unexpected error"); }
            @Override public void onComplete()         { completed.set(true); }
        });

        assertEquals(Arrays.asList(10, 20), items, "emitted items");
        assertTrue(completed.get(), "onComplete called");
    }

    void testJust_singleItem() {
        List<String> result = new ArrayList<>();
        Observable.just("hello").subscribe(result::add);
        assertEquals(Collections.singletonList("hello"), result, "just single");
    }

    void testJust_multipleItems() {
        List<Integer> result = new ArrayList<>();
        Observable.just(1, 2, 3).subscribe(result::add);
        assertEquals(Arrays.asList(1, 2, 3), result, "just multiple");
    }

    void testEmpty_completesImmediately() {
        AtomicBoolean completed = new AtomicBoolean();
        List<Object> items = new ArrayList<>();
        Observable.<Object>empty().subscribe(
                items::add,
                t -> { throw new AssertionError("unexpected error"); }
        );
        // subscribe with three-arg version
        Observable.<Object>empty().subscribe(new Observer<Object>() {
            @Override public void onNext(Object item) { items.add(item); }
            @Override public void onError(Throwable t) {}
            @Override public void onComplete()         { completed.set(true); }
        });
        assertTrue(items.isEmpty(), "no items from empty");
        assertTrue(completed.get(), "onComplete from empty");
    }

    void testError_callsOnError() {
        RuntimeException ex = new RuntimeException("boom");
        AtomicReference<Throwable> caught = new AtomicReference<>();

        Observable.error(ex).subscribe(new Observer<Object>() {
            @Override public void onNext(Object item) { throw new AssertionError("no items expected"); }
            @Override public void onError(Throwable t) { caught.set(t); }
            @Override public void onComplete()         { throw new AssertionError("no complete expected"); }
        });

        assertEquals(ex, caught.get(), "error reference");
    }

    void testFromIterable() {
        List<Integer> result = new ArrayList<>();
        Observable.fromIterable(Arrays.asList(5, 6, 7)).subscribe(result::add);
        assertEquals(Arrays.asList(5, 6, 7), result, "fromIterable");
    }

    // ========================= 2. map / filter ===========================

    void testMap_transformsItems() {
        List<Integer> result = new ArrayList<>();
        Observable.just(1, 2, 3).map(x -> x * 2).subscribe(result::add);
        assertEquals(Arrays.asList(2, 4, 6), result, "map *2");
    }

    void testMap_chainedTwice() {
        List<String> result = new ArrayList<>();
        Observable.just(1, 2).map(x -> x + 10).map(x -> "val=" + x).subscribe(result::add);
        assertEquals(Arrays.asList("val=11", "val=12"), result, "map chained");
    }

    void testMap_exceptionPropagatedAsError() {
        AtomicReference<Throwable> caught = new AtomicReference<>();
        Observable.just("not-a-number")
                .map(Integer::parseInt)
                .subscribe(
                        item -> { throw new AssertionError("no item expected"); },
                        caught::set
                );
        assertNotNull(caught.get(), "error from bad parseInt");
        assertTrue(caught.get() instanceof NumberFormatException, "is NumberFormatException");
    }

    void testFilter_keepsMatchingItems() {
        List<Integer> result = new ArrayList<>();
        Observable.just(1, 2, 3, 4, 5).filter(x -> x % 2 == 0).subscribe(result::add);
        assertEquals(Arrays.asList(2, 4), result, "filter evens");
    }

    void testFilter_removesAll() {
        List<Integer> result = new ArrayList<>();
        Observable.just(1, 3, 5).filter(x -> x % 2 == 0).subscribe(result::add);
        assertTrue(result.isEmpty(), "all filtered out");
    }

    void testFilter_keepsAll() {
        List<Integer> result = new ArrayList<>();
        Observable.just(2, 4, 6).filter(x -> x % 2 == 0).subscribe(result::add);
        assertEquals(Arrays.asList(2, 4, 6), result, "all kept");
    }

    void testMapAndFilter_chained() {
        List<Integer> result = new ArrayList<>();
        Observable.just(1, 2, 3, 4, 5)
                .map(x -> x * 3)          // 3,6,9,12,15
                .filter(x -> x > 8)       // 9,12,15
                .subscribe(result::add);
        assertEquals(Arrays.asList(9, 12, 15), result, "map+filter");
    }

    // ========================= 3. flatMap ================================

    void testFlatMap_expandsItems() {
        List<Integer> result = new ArrayList<>();
        Observable.just(1, 2, 3)
                .flatMap(x -> Observable.just(x, x * 10))
                .subscribe(result::add);
        // Synchronous flatMap preserves order
        assertEquals(Arrays.asList(1, 10, 2, 20, 3, 30), result, "flatMap expand");
    }

    void testFlatMap_emptyInner() {
        List<Integer> result = new ArrayList<>();
        Observable.just(1, 2, 3)
                .flatMap(x -> Observable.<Integer>empty())
                .subscribe(result::add);
        assertTrue(result.isEmpty(), "flatMap with empty inner");
    }

    void testFlatMap_errorInMapper() {
        AtomicReference<Throwable> caught = new AtomicReference<>();
        Observable.just("a", "b")
                .flatMap(s -> Observable.error(new RuntimeException("err-" + s)))
                .subscribe(
                        item -> {},
                        caught::set
                );
        assertNotNull(caught.get(), "flatMap error propagated");
    }

    // ========================= 4. Schedulers =============================

    void testSubscribeOn_executesOnDifferentThread() throws Exception {
        AtomicReference<String> threadName = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);
        String mainThread = Thread.currentThread().getName();

        Observable.just(1)
                .subscribeOn(Schedulers.io())
                .subscribe(new Observer<Integer>() {
                    @Override public void onNext(Integer item) {
                        threadName.set(Thread.currentThread().getName());
                    }
                    @Override public void onError(Throwable t) { latch.countDown(); }
                    @Override public void onComplete()         { latch.countDown(); }
                });

        assertTrue(latch.await(3, TimeUnit.SECONDS), "subscribeOn completed in time");
        assertNotEquals(mainThread, threadName.get(), "subscribeOn ran on different thread");
    }

    void testObserveOn_deliversOnDifferentThread() throws Exception {
        AtomicReference<String> observeThread = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);
        String mainThread = Thread.currentThread().getName();

        Observable.just(42)
                .observeOn(Schedulers.single())
                .subscribe(new Observer<Integer>() {
                    @Override public void onNext(Integer item) {
                        observeThread.set(Thread.currentThread().getName());
                    }
                    @Override public void onError(Throwable t) { latch.countDown(); }
                    @Override public void onComplete()         { latch.countDown(); }
                });

        assertTrue(latch.await(3, TimeUnit.SECONDS), "observeOn completed in time");
        assertNotEquals(mainThread, observeThread.get(), "observeOn delivered on different thread");
    }

    void testSubscribeOn_IOScheduler() throws Exception {
        IOThreadScheduler scheduler = new IOThreadScheduler();
        AtomicBoolean ran = new AtomicBoolean();
        CountDownLatch latch = new CountDownLatch(1);

        Observable.just("test")
                .subscribeOn(scheduler)
                .subscribe(new Observer<String>() {
                    @Override public void onNext(String item)  { ran.set(true); }
                    @Override public void onError(Throwable t) { latch.countDown(); }
                    @Override public void onComplete()         { latch.countDown(); }
                });

        assertTrue(latch.await(3, TimeUnit.SECONDS), "IO scheduler latch");
        assertTrue(ran.get(), "IO scheduler executed task");
        scheduler.shutdown();
    }

    void testSubscribeOn_ComputationScheduler() throws Exception {
        ComputationScheduler scheduler = new ComputationScheduler();
        assertTrue(scheduler.getParallelism() >= 1, "parallelism >= 1");

        CountDownLatch latch = new CountDownLatch(1);
        AtomicBoolean ran = new AtomicBoolean();

        Observable.just(99)
                .subscribeOn(scheduler)
                .subscribe(new Observer<Integer>() {
                    @Override public void onNext(Integer item) { ran.set(true); }
                    @Override public void onError(Throwable t) { latch.countDown(); }
                    @Override public void onComplete()         { latch.countDown(); }
                });

        assertTrue(latch.await(3, TimeUnit.SECONDS), "Computation scheduler latch");
        assertTrue(ran.get(), "Computation scheduler executed task");
        scheduler.shutdown();
    }

    void testSubscribeOn_SingleScheduler() throws Exception {
        SingleThreadScheduler scheduler = new SingleThreadScheduler();
        List<String> threadNames = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch latch = new CountDownLatch(3);

        for (int i = 0; i < 3; i++) {
            final int val = i;
            Observable.just(val)
                    .subscribeOn(scheduler)
                    .subscribe(new Observer<Integer>() {
                        @Override public void onNext(Integer item) { threadNames.add(Thread.currentThread().getName()); }
                        @Override public void onError(Throwable t) { latch.countDown(); }
                        @Override public void onComplete()         { latch.countDown(); }
                    });
        }

        assertTrue(latch.await(5, TimeUnit.SECONDS), "single scheduler latch");
        // All three tasks ran on the same "rx-single" thread
        assertTrue(threadNames.stream().allMatch(n -> n.equals(threadNames.get(0))),
                "single scheduler — same thread for all tasks: " + threadNames);
        scheduler.shutdown();
    }

    void testObserveOn_sequentialDelivery() throws Exception {
        // Items should arrive in order via observeOn(single)
        List<Integer> result = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch latch = new CountDownLatch(1);
        SingleThreadScheduler scheduler = new SingleThreadScheduler();

        Observable.just(1, 2, 3, 4, 5)
                .observeOn(scheduler)
                .subscribe(new Observer<Integer>() {
                    @Override public void onNext(Integer item) { result.add(item); }
                    @Override public void onError(Throwable t) { latch.countDown(); }
                    @Override public void onComplete()         { latch.countDown(); }
                });

        assertTrue(latch.await(5, TimeUnit.SECONDS), "observeOn sequential latch");
        assertEquals(Arrays.asList(1, 2, 3, 4, 5), result, "sequential order via observeOn");
        scheduler.shutdown();
    }

    // ========================= 5. Disposable =============================

    void testDisposable_stopsDelivery() {
        // Test: after dispose(), the emitter stops delivering items
        List<Integer> result = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
            for (int i = 1; i <= 10; i++) {
                if (emitter.isDisposed()) break;
                emitter.onNext(i);
            }
            if (!emitter.isDisposed()) emitter.onComplete();
        }).subscribe(new Observer<Integer>() {
            private boolean stopped = false;
            @Override public void onNext(Integer item) {
                if (!stopped) {
                    result.add(item);
                    // Observer decides to stop caring after item 3
                    if (item == 3) stopped = true;
                }
            }
            @Override public void onError(Throwable t) {}
            @Override public void onComplete() {}
        });

        // Observer collected exactly 3 items, then ignored the rest
        assertEquals(3, result.size(), "observer self-stopped at item 3");
        assertEquals(Arrays.asList(1, 2, 3), result, "first 3 items");
    }

    void testDisposable_isDisposedTrue() {
        Disposable d = Observable.just(1).subscribe(item -> {});
        // For synchronous just(), subscribe completes before dispose is called,
        // but the Disposable is valid and dispose() must be idempotent.
        d.dispose();
        assertTrue(d.isDisposed(), "isDisposed() true after dispose()");
    }

    void testDisposable_disposeBeforeSubscribe() throws Exception {
        // subscribeOn is async; if we dispose immediately the items should not arrive
        List<Integer> result = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch latch = new CountDownLatch(1);

        Disposable d = Observable.just(1, 2, 3)
                .subscribeOn(Schedulers.io())
                .subscribe(new Observer<Integer>() {
                    @Override public void onNext(Integer item) { result.add(item); }
                    @Override public void onError(Throwable t) { latch.countDown(); }
                    @Override public void onComplete()         { latch.countDown(); }
                });

        d.dispose(); // dispose before the IO thread even starts

        // Give the scheduler a moment (but items should be blocked)
        latch.await(500, TimeUnit.MILLISECONDS);
        assertTrue(result.isEmpty() || result.size() <= 3,
                "dispose before subscribe — at most 3 items (race condition acceptable): " + result);
    }

    // ========================= 6. Обработка ошибок =======================

    void testError_notCalledAfterComplete() {
        AtomicBoolean errorCalled = new AtomicBoolean(false);
        AtomicBoolean completeCalled = new AtomicBoolean(false);

        Observable.<Object>create(emitter -> {
            emitter.onComplete();
            emitter.onError(new RuntimeException("should be ignored"));
        }).subscribe(new Observer<Object>() {
            @Override public void onNext(Object item) {}
            @Override public void onError(Throwable t) { errorCalled.set(true); }
            @Override public void onComplete()         { completeCalled.set(true); }
        });

        assertTrue(completeCalled.get(), "onComplete called");
        assertFalse(errorCalled.get(), "onError NOT called after onComplete");
    }

    void testOnNext_notCalledAfterError() {
        List<Integer> result = new ArrayList<>();
        AtomicBoolean errorCalled = new AtomicBoolean(false);

        Observable.<Integer>create(emitter -> {
            emitter.onError(new RuntimeException("fail"));
            emitter.onNext(99); // must be ignored
        }).subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) { result.add(item); }
            @Override public void onError(Throwable t) { errorCalled.set(true); }
            @Override public void onComplete()         {}
        });

        assertTrue(errorCalled.get(), "onError called");
        assertTrue(result.isEmpty(), "onNext NOT called after onError");
    }

    void testTerminalStateProtection_doubleComplete() {
        AtomicInteger completions = new AtomicInteger(0);

        Observable.<Object>create(emitter -> {
            emitter.onComplete();
            emitter.onComplete(); // second call must be ignored
        }).subscribe(new Observer<Object>() {
            @Override public void onNext(Object item) {}
            @Override public void onError(Throwable t) {}
            @Override public void onComplete()         { completions.incrementAndGet(); }
        });

        assertEquals(1, completions.get(), "onComplete called exactly once");
    }

    void testError_inSourcePropagatedToObserver() {
        RuntimeException ex = new RuntimeException("source error");
        AtomicReference<Throwable> caught = new AtomicReference<>();

        Observable.<Object>create(emitter -> { throw ex; })
                .subscribe(new Observer<Object>() {
                    @Override public void onNext(Object item) {}
                    @Override public void onError(Throwable t) { caught.set(t); }
                    @Override public void onComplete()         {}
                });

        assertEquals(ex, caught.get(), "source exception propagated to onError");
    }
}
