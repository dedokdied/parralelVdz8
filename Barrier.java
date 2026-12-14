import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

public class Barrier {

    private static class Waiter { // ожидающий
        final Thread thread; // поток кого будить
        volatile boolean released; // флаг, отпущен ли далее поток

        Waiter(Thread thread) {
            this.thread = thread; // запоминаем чей флаг
        }
    }

    public static class SimpleBarrier {

        private final int parties; // сколько потоков должно добраться, чтобы открыть барьер
        private final Queue<Waiter> waiters = new ArrayDeque<>(); // кто спит и ждет открытия барьера
        private final Object lock = new Object(); // замок

        public SimpleBarrier(int parties) { // создать барьер на N потоков
            if (parties <= 0) { // барьера на 0 быть не может
                throw new IllegalArgumentException("parties > 0");
            }
            this.parties = parties; // запоминаем
        }

        public void await() { // ожидание у барьера
            if (parties == 1) { // если для открытия должен быть 1 поток
                return;
            }

            Thread me = Thread.currentThread(); // поток запоминает себя

            List<Thread> toWake = null; // кого будить если последний
            Waiter mine = new Waiter(me); // записываем в очередь себя

            synchronized (lock) {
                if (waiters.size() == parties - 1) { // если в очереди на 1 меньше чем надо, то я последний
                    toWake = new ArrayList<>(); // создаем список для пробуждений
                    Waiter w;
                    while ((w = waiters.poll()) != null) { // пока очередь е пустая - будим
                        w.released = true; // галочка в личные флаги каждого потока
                        toWake.add(w.thread);
                    }
                } else {
                    waiters.add(mine); // становимся последним спящим
                }
            }

            if (toWake != null) { // если список не пуст, то мы были послежним
                for (Thread thread : toWake) { // идем по всем
                    LockSupport.unpark(thread); // будим каждого
                }
                return;
            }

            while (!mine.released) { // спим пока в нашем флажке нет тру
                LockSupport.park(); // засыпаем
            }
        }

        public int waiting() { // сколько потоков спи сейчас
            synchronized (lock) {
                return waiters.size(); // число
            }
        }
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void testBarrier() throws Exception {
        new SimpleBarrier(1).await(); // барьер на 1

        final int parties = 4; // сколько потоков в тесте
        final int rounds = 3; // сколько раз смотрим
        final SimpleBarrier barrier = new SimpleBarrier(parties); // барьер

        // счетчик на раунд
        final AtomicInteger[] arrived = new AtomicInteger[rounds];
        for (int r = 0; r < rounds; r++) { // идем по раундам
            arrived[r] = new AtomicInteger(0);
        }
        final AtomicInteger errors = new AtomicInteger(0); // счетчик потоков, которые пропустили или обошли барьер

        List<Thread> threads = new ArrayList<>(); // кладем рабочие потоки
        for (int t = 0; t < parties; t++) { // идем все раунды
            Thread thread = new Thread(new Runnable() { // новый поток
                public void run() { // что делает поток
                    for (int round = 0; round < rounds; round++) {
                        arrived[round].incrementAndGet(); // я дошел, +1 к счетчику
                        barrier.await(); // ждем

                        if (arrived[round].get() != parties) { // если счетчик неполный
                            errors.incrementAndGet(); // кто-то проскочил, фиксируем
                        }
                    }
                }
            });
            threads.add(thread);
            thread.start();
        }

        for (Thread thread : threads) { // ждем потоки
            thread.join(5000);
            check(!thread.isAlive(), "поток где-то застрял"); // для багов в логике
        }

        check(errors.get() == 0, "кто-то прошёл раньше последнего");

        check(barrier.waiting() == 0, "после всех раундов ожидающих быть не должно"); 

        System.out.println("барьер на " + parties + " потока, " + rounds + " раунда");
    }

    public static void main(String[] args) throws Exception {
        testBarrier();

        System.out.println();
        System.out.println("все проверки прошли");
    }
}
