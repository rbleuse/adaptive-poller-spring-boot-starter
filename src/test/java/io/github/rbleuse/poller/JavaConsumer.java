package io.github.rbleuse.poller;

import io.github.rbleuse.poller.handler.PollingHandler;
import java.io.IOException;
import java.util.List;

class JavaConsumer implements PollingHandler<String> {
    @Override
    public List<String> claim(int limit) throws IOException {
        return List.of("work");
    }

    @Override
    public void process(String item) throws IOException {}

    static final class WithCallbacks extends JavaConsumer {
        @Override
        public void onProcessSuccess(String item) throws IOException {}

        @Override
        public void onProcessFailure(String item, Throwable cause) throws IOException {}
    }
}
