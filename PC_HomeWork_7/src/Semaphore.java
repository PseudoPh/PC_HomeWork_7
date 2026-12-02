import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.locks.LockSupport;

public class Semaphore {
    private final AtomicInteger permits;
    private final ConcurrentLinkedQueue<Thread> waiters =
            new ConcurrentLinkedQueue<>();

    public Semaphore(int permits) {
        if (permits < 0)
            throw new IllegalArgumentException();
        this.permits = new AtomicInteger(permits);
    }

    public void acquire(int n) {
        if (n < 0)
            throw new IllegalArgumentException();
        if (n == 0)
            return;
        Thread current = Thread.currentThread();
        waiters.add(current);
        boolean interrupted = false;

        while (true) {
            int p = permits.get();
            if (waiters.peek() == current && p >= n) {
                if (permits.compareAndSet(p, p - n))
                    break;
                continue;
            }

            LockSupport.park(this);
            if (Thread.interrupted())
                interrupted = true;
        }
        waiters.poll();
        LockSupport.unpark(waiters.peek());

        if (interrupted)
            current.interrupt();
    }

    public void release(int n) {
        if (n < 0)
            throw new IllegalArgumentException();
        permits.addAndGet(n);
        LockSupport.unpark(waiters.peek());
    }

    public static void main(String[] args) throws InterruptedException {
        Semaphore semaphore = new Semaphore(5);
        Thread[] threads = new Thread[5];

        for (int i = 0; i < threads.length; i++) {
            int n = i % 3 + 1;
            threads[i] = new Thread(() -> {
                semaphore.acquire(n);
                try {
                    System.out.println(Thread.currentThread().getName() + " entered, permits: " + n);
                    Thread.sleep(1000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    System.out.println(Thread.currentThread().getName() + " exited");
                    semaphore.release(n);
                }
            });
            threads[i].start();
        }

        for (Thread t : threads)
            t.join();
    }
}
