package rx.disposable;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Потокобезопасная реализация {@link Disposable} на основе {@link AtomicBoolean}.
 */
public class DefaultDisposable implements Disposable {

    private final AtomicBoolean disposed = new AtomicBoolean(false);

    @Override
    public void dispose() {
        disposed.set(true);
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }
}
