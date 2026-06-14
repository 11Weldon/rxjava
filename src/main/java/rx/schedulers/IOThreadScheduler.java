package rx.schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * IOThreadScheduler — аналог {@code Schedulers.io()}.
 *
 * <p>Использует {@link Executors#newCachedThreadPool()}:
 * потоки создаются по требованию и кэшируются на 60 секунд.
 * Идеален для IO-bound задач: сетевые запросы, чтение файлов, обращения к БД.
 * При большой нагрузке пул динамически расширяется, что даёт высокую пропускную способность,
 * но потенциально может создать очень много потоков.
 */
public class IOThreadScheduler implements Scheduler {

    private final ExecutorService executor = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "rx-io-" + System.nanoTime());
        t.setDaemon(true);
        return t;
    });

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }

    @Override
    public void shutdown() {
        executor.shutdown();
    }
}
