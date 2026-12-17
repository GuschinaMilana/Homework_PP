package promise;

public interface MyFuture<T> {

    T get() throws InterruptedException;

    boolean isDone();
}
