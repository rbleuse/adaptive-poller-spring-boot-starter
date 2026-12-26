package consumer;

import io.github.rbleuse.poller.handler.PollingHandler;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

public class JavaConsumer implements PollingHandler<String> {
    @Override
    public List<String> claim(int limit) throws IOException {
        return List.of("work");
    }

    @Override
    public void process(String item) throws IOException {}

    static final class ExplicitCallbacks extends JavaConsumer {
        @Override
        public List<String> claim(int limit) throws IOException {
            return super.claim(limit);
        }

        @Override
        public void process(String item) throws IOException {}

        @Override
        public void onProcessSuccess(String item) throws IOException {}

        @Override
        public void onProcessFailure(String item, Throwable cause) throws IOException {}
    }

    public static void main(String[] args) throws Exception {
        var methods = Arrays.stream(PollingHandler.class.getDeclaredMethods())
                .filter(method -> !method.isSynthetic()).toList();
        if (methods.size() != 4) throw new AssertionError(methods);
        for (var method : methods) {
            boolean callback = Set.of("onProcessSuccess", "onProcessFailure").contains(method.getName());
            if (method.isDefault() != callback ||
                    !Arrays.equals(method.getExceptionTypes(), new Class<?>[]{Exception.class})) {
                throw new AssertionError(method);
            }
        }
        for (PollingHandler<String> handler : List.of(new JavaConsumer(), new ExplicitCallbacks(), new KotlinConsumer())) {
            var item = handler.claim(1).get(0);
            handler.process(item);
            handler.onProcessSuccess(item);
            handler.onProcessFailure(item, new IOException());
        }
    }
}
