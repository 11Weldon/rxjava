package rx.schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * ComputationScheduler — аналог {@code Schedulers.computation()}.
 *
 * <p>Использует {@link Executors#newFixedThreadPool(int)} с числом потоков,
 * равным {@code Runtime.availableProcessors()}.
 * Оптимален для CPU-bound задач: вычисления, обработка данных в памяти.
 * Фиксированный пул не допускает перегрузки CPU созданием лишних потоков.
 */
public class ComputationScheduler implements Scheduler {

    private final int parallelism = Runtime.getRuntime().availableProcessors();
    private final ExecutorService executor = Executors.newFixedThreadPool(parallelism, r -> {
        Thread t = new Thread(r, "rx-computation-" + System.nanoTime());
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

    public int getParallelism() {
        return parallelism;
    }
}
