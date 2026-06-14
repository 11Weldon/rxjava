package rx.disposable;

/**
 * Disposable позволяет отменить подписку на Observable.
 * После вызова {@link #dispose()} Observer не будет получать новые события.
 */
public interface Disposable {

    /** Отменяет подписку. Идемпотентный — повторный вызов безопасен. */
    void dispose();

    /** Возвращает {@code true}, если подписка уже отменена. */
    boolean isDisposed();
}
