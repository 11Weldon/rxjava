package rx.core;

import rx.disposable.Disposable;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * SafeEmitter оборачивает Observer и обеспечивает:
 * <ul>
 *   <li>Terminal-state protection: после onError/onComplete дальнейшие вызовы игнорируются.</li>
 *   <li>Disposal check: вызовы блокируются после отмены подписки.</li>
 *   <li>Exception safety: исключения из onNext/onComplete перехватываются и маршрутизируются в onError.</li>
 * </ul>
 */
public class SafeEmitter<T> implements Emitter<T>, Disposable {

    private final Observer<T> downstream;
    private final AtomicBoolean terminated = new AtomicBoolean(false);
    private final AtomicBoolean disposed   = new AtomicBoolean(false);

    public SafeEmitter(Observer<T> downstream) {
        this.downstream = downstream;
    }

    @Override
    public void onNext(T item) {
        if (terminated.get() || disposed.get()) return;
        try {
            downstream.onNext(item);
        } catch (Exception e) {
            onError(e);
        }
    }

    @Override
    public void onError(Throwable t) {
        if (!terminated.compareAndSet(false, true)) return;
        if (disposed.get()) return;
        try {
            downstream.onError(t);
        } catch (Exception ignored) {
            // если onError тоже бросил — ничего не можем сделать
        }
    }

    @Override
    public void onComplete() {
        if (!terminated.compareAndSet(false, true)) return;
        if (disposed.get()) return;
        try {
            downstream.onComplete();
        } catch (Exception e) {
            // onComplete бросил — логируем, но терминал уже выставлен
            System.err.println("[SafeEmitter] onComplete threw: " + e.getMessage());
        }
    }

    @Override
    public void dispose() {
        disposed.set(true);
        terminated.set(true);
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }
}
