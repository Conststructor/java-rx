# RxJava - Реактивная библиотека для Java

## Архитектура системы

### Структура проекта

```
org.application/
├── core/                    # Ядро реактивной библиотеки
│   ├── Observable.java      # Основной класс для представления потока данных
│   ├── Emitter.java         # Интерфейс эмиттера (отправителя) данных
│   ├── Observer.java        # Интерфейс наблюдателя (подписчика)
│   └── Disposable.java      # Интерфейс для управления подпиской
├── functions/               # Функциональные интерфейсы
│   ├── Consumer.java        # Потребитель (void accept(T))
│   ├── Function.java        # Функция (R apply(T))
│   └── Predicate.java       # Предикат (boolean test(T))
└── schedulers/              # Система планировщиков
    ├── Scheduler.java       # Базовый интерфейс планировщика
    ├── Schedulers.java      # Фабрика планировщиков
    ├── IOThreadScheduler.java   # Планировщик для I/O операций
    ├── ComputationScheduler.java # Планировщик для вычислений
    └── SingleThreadScheduler.java # Одиночный потоковый планировщик
```

### Основные компоненты

#### Observable<T>
Центральный класс библиотеки, представляющий поток данных. Реализует паттерн **Observer** и поддерживает реактивный стиль программирования.

**Ключевые возможности:**
- Статические методы для создания потоков: `just()`, `range()`
- Операторы трансформации: `map()`, `filter()`
- Плоские операторы: `flatMap()`, `flatMapWithWildcard()`
- Управление потоком: `subscribeOn()`, `observeOn()`
- Поддержка нескольких подписчиков

#### Observer<T>
Интерфейс для обработки событий потока данных:
```java
void onNext(T item)      // Получение элемента
void onError(Throwable t) // Обработка ошибки
void onComplete()        // Завершение потока
```

#### Emitter<T>
Интерфейс для отправки данных в подписчика:
```java
void onNext(T item)
void onError(Throwable t)
void onComplete()
boolean isDisposed()
```

#### Disposable
Механизм управления жизненным циклом подписки:
```java
void dispose()           // Отписка
boolean isDisposed()     // Проверка состояния
```

## Schedulers — Система планировщиков

Schedulers отвечают за **асинхронное выполнение** задач в потоках. Это позволяет разделять вычисления между разными потоками, избегать блокировки основного потока и контролировать порядок выполнения операций.

### Типы планировщиков

#### 1. IOThreadScheduler
**Назначение:** Выполнение операций ввода-вывода (сетевые запросы, чтение файлов и т.д.)

```java
public class IOThreadScheduler implements Scheduler {
    private final ExecutorService executor = Executors.newCachedThreadPool(...);
    
    @Override
    public void execute(Runnable task) {
        executor.execute(task);  // Безлимитный пул потоков
    }
}
```

**Особенности:**
- Использует `CachedThreadPool` (динамический пул)
- Подходит для операций, которые могут выполняться параллельно
- Автоматически создаёт новые потоки при необходимости

**Область применения:**
- Сетевые запросы
- Чтение/запись файлов
- Операции с БД

---

#### 2. ComputationScheduler
**Назначение:** Выполнение вычислительных задач

```java
public class ComputationScheduler implements Scheduler {
    private final ExecutorService executor;
    
    public ComputationScheduler() {
        int processors = Runtime.getRuntime().availableProcessors();
        this.executor = Executors.newFixedThreadPool(processors, ...);
    }
}
```

**Особенности:**
- Использует `FixedThreadPool` с количеством потоков = CPU ядер
- Назначает уникальные имена потокам (`computation-thread-N`)
- Предназначен для CPU-интенсивных задач

**Область применения:**
- Математические вычисления
- Обработка данных
- Шифрование/дешифрование

---

#### 3. SingleThreadScheduler
**Назначение:** Последовательное выполнение задач в одном потоке

```java
public class SingleThreadScheduler implements Scheduler {
    private final ExecutorService executor = Executors.newSingleThreadExecutor(...);
    
    @Override
    public void execute(Runnable task) {
        executor.execute(task);  // Один поток
    }
}
```

**Особенности:**
- Использует `SingleThreadExecutor` (один поток)
- Гарантирует порядок выполнения задач
- Предотвращает гонки данных

**Область применения:**
- Обновление UI
- Синхронизация состояния
- Обработка событий в одном контексте

---

### Сравнительная таблица Schedulers

| Характеристика | IOThreadScheduler | ComputationScheduler | SingleThreadScheduler |
|----------------|-------------------|----------------------|-----------------------|
| Тип пула | CachedThreadPool | FixedThreadPool | SingleThreadExecutor |
| Количество потоков | Безлимитный | = CPU ядер | 1 |
| Параллелизм | Высокий | Средний | Низкий |
| Гарантии порядка | Нет | Нет | Да |
| Назначение | I/O операции | Вычисления | Синхронизация |

---

### Механизм subscribeOn и observeOn

```java
Observable.just(1, 2, 3)
    .subscribeOn(Schedulers.computation())   // Подписка на вычислительный поток
    .map(i -> i * 2)                         // Выполняется на вычислительном потоке
    .observeOn(Schedulers.single())          // Переключение на одиночный поток
    .subscribe(...)                          // Подписка обрабатывается в одиночном потоке
```

**subscribeOn:** Определяет, где выполняется **подписка** (источник данных)  
**observeOn:** Определяет, где выполняются **операторы** после подписки

## Тестирование

### Структура тестов

Проект использует **JUnit 4 и JUnit 5** для тестирования.

#### Файлы тестов

| Файл | Описание |
|------|----------|
| `ObservableTest.java` | 17 тестов для Observable |
| `SchedulersTest.java` | 4 теста для планировщиков |
| `PerformanceTest.java` | Тест производительности |
| `DisposableTest.java` | Тесты управления подпиской |

#### Основные сценарии тестирования

1. **Базовые операции Observable** — проверка цепочки операторов
2. **Обработка ошибок** — корректная передача ошибок через цепочку операторов
3. **Оператор flatMap** — плоское объединение потоков
4. **Асинхронность и планировщики** — переключение между потоками
5. **Управление подпиской (Disposable)** — корректная отписка и остановка потока
6. **Производительность** — обработка большого количества элементов

### Запуск тестов

```bash
# Сборка проекта с запуском тестов
mvn clean test

# Запуск только конкретных тестов
mvn test -Dtest=ObservableTest

# Генерация отчёта о тестах
mvn test -Dsurefire.failIfNoSpecifiedTests=false
```

## Примеры использования

### Пример 1: Обработка списка данных с фильтрацией и трансформацией

```java
List<String> results = new ArrayList<>();

Observable.just(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
    .filter(i -> i % 2 == 0)           // Фильтр чётных чисел
    .map(i -> "Number: " + i)          // Трансформация в строку
    .subscribe(
        results::add,                  // onNext
        error -> System.err.println(error),  // onError
        () -> System.out.println("Complete") // onComplete
    );

// Результат: ["Number: 2", "Number: 4", "Number: 6", "Number: 8", "Number: 10"]
```

### Пример 2: Генерация диапазона чисел

```java
List<Integer> numbers = new ArrayList<>();

Observable.range(5, 5)  // От 5 до 9 (включительно)
    .subscribe(numbers::add);

// Результат: [5, 6, 7, 8, 9]
```

### Пример 3: Плоское объединение потоков (flatMap)

```java
List<Integer> results = new ArrayList<>();

Observable.just(1, 2, 3)
    .flatMap(i -> Observable.range(i, 2))  // Для каждого i создаём диапазон [i, i+1]
    .subscribe(results::add);

// Результат: [1, 2, 2, 3, 3, 4]
```

### Пример 4: Асинхронная обработка с переключением потоков

```java
CountDownLatch latch = new CountDownLatch(1);

Observable.just("data")
    .subscribeOn(Schedulers.computation())   // Вычисления на вычислительном потоке
    .map(data -> {
        // CPU-интенсивные операции
        return processComputationally(data);
    })
    .observeOn(Schedulers.single())          // Результат в одиночном потоке
    .subscribe(
        result -> {
            // Безопасное обновление UI или состояния
            updateUI(result);
            latch.countDown();
        },
        error -> handleError(error),
        () -> System.out.println("Processing complete")
    );

latch.await(5, TimeUnit.SECONDS);
```

### Пример 5: Обработка с возможностью отписки

```java
List<Integer> results = new ArrayList<>();
Disposable disposable;

Observable.create(emitter -> {
    for (int i = 1; i <= 100; i++) {
        emitter.onNext(i);
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            return;
        }
    }
    emitter.onComplete();
})
.subscribeOn(Schedulers.io())
.subscribe(
    results::add,
    error -> System.err.println(error),
    () -> System.out.println("Stream completed")
);

// Через 300мс отписываемся
Thread.sleep(300);
disposable.dispose();  // Останавливаем поток
```

### Пример 6: Обработка ошибок в цепочке операторов

```java
List<Integer> results = new ArrayList<>();

Observable.just(1, 2, 3, 4, 5)
    .filter(i -> i > 0)
    .map(i -> {
        if (i == 3) throw new RuntimeException("Ошибка на элементе 3");
        return i * 10;
    })
    .subscribe(
        results::add,
        error -> System.err.println("Error caught: " + error.getMessage()),
        () -> System.out.println("Complete")  // Не выполнится из-за ошибки
    );

// Результат: [10, 20], ошибка перехвачена, onComplete не вызывается
```

### Пример 7: Множественные подписчики

```java
List<Integer> subscriber1 = new ArrayList<>();
List<Integer> subscriber2 = new ArrayList<>();

Observable.range(1, 3)
    .subscribe(subscriber1::add);
    
Observable.range(1, 3)
    .subscribe(subscriber2::add);

// Оба подписчика получают одинаковые данные независимо
```

## Сборка и запуск

### Требования

- Java 19+
- Maven 3.6+

### Команды

```bash
# Чистая сборка проекта
mvn clean

# Сборка с тестами
mvn clean test

# Сборка без тестов
mvn clean compile

# Запуск приложения (если есть main)
mvn exec:java -Dexec.mainClass="org.application.Main"
```