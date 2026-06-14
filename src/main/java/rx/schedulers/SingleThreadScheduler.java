package rx.schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * SingleThreadScheduler — аналог {@code Schedulers.single()}.
 *
 * <p>Использует {@link Executors#newSingleThreadExecutor()}.
 * Все задачи выполняются строго последовательно в одном потоке.
 * Применяется, когда нужна гарантия последовательности обработки
 * (например, запись в файл, обновление UI).
 */
public class SingleThreadScheduler implements Scheduler {

    private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "rx-single");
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
