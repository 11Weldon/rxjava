package rx.core;

/**
 * Функциональный интерфейс, описывающий «источник» Observable.
 * Передаётся в {@link Observable#create(ObservableOnSubscribe)}.
 *
 * @param <T> тип эмитируемых элементов
 */
@FunctionalInterface
public interface ObservableOnSubscribe<T> {

    /**
     * Вызывается при каждой подписке.
     * Реализация должна вызывать методы {@code emitter} для передачи данных.
     */
    void subscribe(Emitter<T> emitter) throws Exception;
}
