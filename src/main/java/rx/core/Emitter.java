package rx.core;

/**
 * Интерфейс эмиттера: источник вызывает эти методы для передачи данных в Observer.
 * Реализация гарантирует, что после {@link #onError} или {@link #onComplete}
 * последующие вызовы игнорируются (terminal-state protection).
 *
 * @param <T> тип элементов
 */
public interface Emitter<T> {
    void onNext(T item);
    void onError(Throwable t);
    void onComplete();

    /** Проверяет, была ли отменена подписка или достигнуто терминальное состояние. */
    boolean isDisposed();
}
