package promise;

public class MyPromise<T> {
    private T result;
    private boolean completed = false;

    public synchronized boolean success(T value) {
        if (completed) {
            return false;
        }
        result = value;
        completed = true;
        notifyAll();

        return true;
    }

    public MyFuture<T> toFuture() {
        return new MyFuture<T>() {

            @Override
            public T get() throws InterruptedException {
                synchronized (MyPromise.this) {

                    while (!completed) {
                        MyPromise.this.wait();
                    }

                    return result;
                }
            }
            @Override
            public boolean isDone() {

                synchronized (MyPromise.this) {
                    return completed;
                }
            }
        };
    }
}
