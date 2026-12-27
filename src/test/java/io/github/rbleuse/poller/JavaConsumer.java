package io.github.rbleuse.poller;

import io.github.rbleuse.poller.handler.PollingHandler;
import org.jspecify.annotations.NonNull;

import java.io.IOException;
import java.util.List;

class JavaConsumer implements PollingHandler<String> {
    @Override
    public @NonNull List<String> claim(int limit) throws IOException {
        return List.of("work");
    }

    @Override
    public void process(@NonNull String item) throws IOException {}

    static final class WithCallbacks extends JavaConsumer {
        @Override
        public void onProcessSuccess(@NonNull String item) throws IOException {}

        @Override
        public void onProcessFailure(@NonNull String item, @NonNull Throwable cause) throws IOException {}
    }
}
