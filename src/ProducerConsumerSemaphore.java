import java.util.LinkedList;
import java.util.Queue;
import java.util.Scanner;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;

public class ProducerConsumerSemaphore {

    static class Storage {
        private final Queue<Integer> buffer = new LinkedList<>();
        private final int capacity;

        private final Semaphore empty;
        private final Semaphore full;
        private final Semaphore mutex;

        public Storage(int capacity) {
            this.capacity = capacity;
            this.empty = new Semaphore(capacity);
            this.full = new Semaphore(0);
            this.mutex = new Semaphore(1);
        }

        public void put(int item, int producerId) throws InterruptedException {
            empty.acquire();
            mutex.acquire();

            try {
                buffer.add(item);
                System.out.printf("Producer-%d produced: %d | buffer size = %d%n",
                        producerId, item, buffer.size());
            } finally {
                mutex.release();
                full.release();
            }
        }

        public int take(int consumerId) throws InterruptedException {
            full.acquire();
            mutex.acquire();

            try {
                int item = buffer.remove();
                System.out.printf("Consumer-%d consumed: %d | buffer size = %d%n",
                        consumerId, item, buffer.size());
                return item;
            } finally {
                mutex.release();
                empty.release();
            }
        }
    }

    static class Producer extends Thread {
        private final int id;
        private final Storage storage;
        private final AtomicInteger producedCounter;
        private final int totalItems;

        public Producer(int id, Storage storage, AtomicInteger producedCounter, int totalItems) {
            this.id = id;
            this.storage = storage;
            this.producedCounter = producedCounter;
            this.totalItems = totalItems;
        }

        @Override
        public void run() {
            try {
                while (true) {
                    int next = producedCounter.getAndIncrement();
                    if (next >= totalItems) {
                        break;
                    }

                    int item = next + 1;
                    storage.put(item, id);
                    Thread.sleep(100);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            System.out.println("Producer-" + id + " finished.");
        }
    }

    static class Consumer extends Thread {
        private final int id;
        private final Storage storage;
        public static final int POISON_PILL = -1;

        public Consumer(int id, Storage storage) {
            this.id = id;
            this.storage = storage;
        }

        @Override
        public void run() {
            try {
                while (true) {
                    int item = storage.take(id);
                    if (item == POISON_PILL) {
                        break;
                    }
                    Thread.sleep(150);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            System.out.println("Consumer-" + id + " finished.");
        }
    }

    public static void main(String[] args) throws InterruptedException {
        Scanner scanner = new Scanner(System.in);

        System.out.print("Введіть обсяг пам'яті: ");
        int capacity = scanner.nextInt();

        System.out.print("Введіть загальну кількість товарів: ");
        int totalItems = scanner.nextInt();

        System.out.print("Введіть кількість виробників: ");
        int producerCount = scanner.nextInt();

        System.out.print("Введіть кількість споживачів: ");
        int consumerCount = scanner.nextInt();

        Storage storage = new Storage(capacity);
        AtomicInteger producedCounter = new AtomicInteger(0);

        Producer[] producers = new Producer[producerCount];
        Consumer[] consumers = new Consumer[consumerCount];

        for (int i = 0; i < consumerCount; i++) {
            consumers[i] = new Consumer(i + 1, storage);
            consumers[i].start();
        }

        for (int i = 0; i < producerCount; i++) {
            producers[i] = new Producer(i + 1, storage, producedCounter, totalItems);
            producers[i].start();
        }

        for (Producer producer : producers) {
            producer.join();
        }

        for (int i = 0; i < consumerCount; i++) {
            storage.put(Consumer.POISON_PILL, 0);
        }

        for (Consumer consumer : consumers) {
            consumer.join();
        }

        System.out.println("Program finished successfully.");
    }
}
