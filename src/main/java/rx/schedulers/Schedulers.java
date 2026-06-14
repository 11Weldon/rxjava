package rx.schedulers;

/**
 * Фабричный класс для получения стандартных Scheduler'ов.
 * Аналог {@code io.reactivex.schedulers.Schedulers}.
 */
public final class Schedulers {

    private Schedulers() {}

    /** Scheduler для IO-bound задач (CachedThreadPool). */
    public static Scheduler io() {
        return new IOThreadScheduler();
    }

    /** Scheduler для CPU-bound вычислений (FixedThreadPool = N_CPU). */
    public static Scheduler computation() {
        return new ComputationScheduler();
    }

    /** Scheduler с одним потоком — строго последовательное выполнение. */
    public static Scheduler single() {
        return new SingleThreadScheduler();
    }
}
