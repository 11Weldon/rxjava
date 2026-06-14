package rx.core;

/**
 * Observer — потребитель реактивного потока.
 *
 * <p>Контракт (аналогичен Reactive Streams):
 * <ul>
 *   <li>{@link #onNext} вызывается 0..N раз, пока поток не завершён.</li>
 *   <li>После {@link #onError} или {@link #onComplete} больше никаких вызовов.</li>
 * </ul>
 *
 * @param <T> тип элементов потока
 */
public interface Observer<T> {

    /** Получает очередной элемент потока. */
    void onNext(T item);

    /** Получает терминальное событие — ошибку. */
    void onError(Throwable t);

    /** Получает терминальное событие — успешное завершение. */
    void onComplete();
}
