import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class BankTransfer{

    public static class Account {
        private static final AtomicInteger ID_GENERATOR = new AtomicInteger(0);

        private final int id;
        private int balance;
        private final ReentrantLock lock = new ReentrantLock();

        public Account(int initialBalance) {
            if (initialBalance < 0) {
                throw new IllegalArgumentException("Початковий баланс не може бути від'ємним");
            }
            this.id = ID_GENERATOR.incrementAndGet();
            this.balance = initialBalance;
        }

        public int getId() {
            return id;
        }

        public int getBalance() {
            return balance;
        }

        public void withdraw(int amount) {
            if (amount < 0) {
                throw new IllegalArgumentException("Сума списання не може бути від'ємною");
            }
            if (balance < amount) {
                throw new IllegalStateException("Недостатньо коштів на рахунку #" + id);
            }
            balance -= amount;
        }

        public void deposit(int amount) {
            if (amount < 0) {
                throw new IllegalArgumentException("Сума зарахування не може бути від'ємною");
            }
            balance += amount;
        }

        public ReentrantLock getLock() {
            return lock;
        }
    }

    public static class Bank {
        public boolean transfer(Account from, Account to, int amount) {
            if (from == null || to == null || from == to || amount <= 0) {
                return false;
            }

            Account firstLock = from.getId() < to.getId() ? from : to;
            Account secondLock = from.getId() < to.getId() ? to : from;

            firstLock.getLock().lock();
            try {
                secondLock.getLock().lock();
                try {
                    if (from.getBalance() < amount) {
                        return false;
                    }
                    from.withdraw(amount);
                    to.deposit(amount);
                    return true;
                } finally {
                    secondLock.getLock().unlock();
                }
            } finally {
                firstLock.getLock().unlock();
            }
        }

        public long getTotalBalance(List<Account> accounts) {
            long total = 0;
            for (Account acc : accounts) {
                acc.getLock().lock();
            }
            try {
                for (Account acc : accounts) {
                    total += acc.getBalance();
                }
            } finally {
                for (int i = accounts.size() - 1; i >= 0; i--) {
                    accounts.get(i).getLock().unlock();
                }
            }
            return total;
        }
    }

    public static void main(String[] args) throws InterruptedException, ExecutionException {
        final int accountCount = 100;
        final int transferTasksCount = 10_000;
        final int poolSize = 64;

        Bank bank = new Bank();
        List<Account> accounts = new ArrayList<>(accountCount);

        for (int i = 0; i < accountCount; i++) {
            int initialAmount = ThreadLocalRandom.current().nextInt(1_000, 10_001);
            accounts.add(new Account(initialAmount));
        }

        long totalBefore = bank.getTotalBalance(accounts);
        System.out.println("Загальна сума в банку ДО переказів:    " + totalBefore);

        ExecutorService pool = Executors.newFixedThreadPool(poolSize);
        List<Callable<Boolean>> tasks = new ArrayList<>(transferTasksCount);

        for (int i = 0; i < transferTasksCount; i++) {
            tasks.add(() -> {
                ThreadLocalRandom rnd = ThreadLocalRandom.current();
                int fromIdx = rnd.nextInt(accountCount);
                int toIdx = rnd.nextInt(accountCount);
                while (toIdx == fromIdx) {
                    toIdx = rnd.nextInt(accountCount);
                }

                Account from = accounts.get(fromIdx);
                Account to = accounts.get(toIdx);
                int amount = rnd.nextInt(1, 501);

                return bank.transfer(from, to, amount);
            });
        }

        List<Future<Boolean>> futures = pool.invokeAll(tasks);
        pool.shutdown();

        int successfulTransfers = 0;
        for (Future<Boolean> future : futures) {
            if (future.get()) {
                successfulTransfers++;
            }
        }

        long totalAfter = bank.getTotalBalance(accounts);
        boolean hasNegative = accounts.stream().anyMatch(a -> a.getBalance() < 0);

        System.out.println("Успішних переказів: " + successfulTransfers + " з " + transferTasksCount);
        System.out.println("Загальна сума в банку ПІСЛЯ переказів: " + totalAfter);
        System.out.println("Чи є від'ємні баланси: " + hasNegative);
        System.out.println("Суми збігаються: " + (totalBefore == totalAfter));
    }
}