import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class RingBufferProducerConsumer {

    public static class CircularBuffer<T> {
        private static class Node<E> {
            E value;
            Node<E> next;

            Node(E value) {
                this.value = value;
            }
        }

        private final int capacity;
        private Node<T> head;
        private Node<T> tail;
        private int count = 0;

        private final ReentrantLock lock = new ReentrantLock();
        private final Condition notFull = lock.newCondition();
        private final Condition notEmpty = lock.newCondition();

        public CircularBuffer(int capacity) {
            if (capacity <= 0) {
                throw new IllegalArgumentException("Ємність буфера має бути додатньою");
            }
            this.capacity = capacity;

            Node<T> first = new Node<>(null);
            Node<T> current = first;
            for (int i = 1; i < capacity; i++) {
                Node<T> nextNode = new Node<>(null);
                current.next = nextNode;
                current = nextNode;
            }
            current.next = first;

            this.head = first;
            this.tail = first;
        }

        public void put(T item) throws InterruptedException {
            lock.lock();
            try {
                while (count == capacity) {
                    notFull.await();
                }
                tail.value = item;
                tail = tail.next;
                count++;
                notEmpty.signal();
            } finally {
                lock.unlock();
            }
        }

        public T take() throws InterruptedException {
            lock.lock();
            try {
                while (count == 0) {
                    notEmpty.await();
                }
                T item = head.value;
                head.value = null;
                head = head.next;
                count--;
                notFull.signal();
                return item;
            } finally {
                lock.unlock();
            }
        }
    }

    public static void main(String[] args) throws InterruptedException {
        CircularBuffer<String> buffer1 = new CircularBuffer<>(10);
        CircularBuffer<String> buffer2 = new CircularBuffer<>(10);

        for (int i = 1; i <= 5; i++) {
            final int threadNum = i;
            Thread producer = new Thread(() -> {
                int msgCounter = 1;
                try {
                    while (true) {
                        String message = "Потік No " + threadNum + " згенерував повідомлення " + msgCounter++;
                        buffer1.put(message);
                        Thread.sleep(15);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "Producer-" + i);
            producer.setDaemon(true);
            producer.start();
        }

        for (int i = 1; i <= 2; i++) {
            final int translatorNum = i;
            Thread translator = new Thread(() -> {
                try {
                    while (true) {
                        String rawMessage = buffer1.take();
                        String translated = "Потік No " + translatorNum + " переклав повідомлення [" + rawMessage + "]";
                        buffer2.put(translated);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "Translator-" + i);
            translator.setDaemon(true);
            translator.start();
        }

        for (int i = 1; i <= 100; i++) {
            String finalMessage = buffer2.take();
            System.out.println(i + ": " + finalMessage);
        }

        System.out.println("Вичитано 100 повідомлень. Завершення роботи головного потоку.");
    }
}