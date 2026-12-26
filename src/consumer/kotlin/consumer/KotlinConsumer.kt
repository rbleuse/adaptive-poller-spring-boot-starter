package consumer

import io.github.rbleuse.poller.handler.PollingHandler

class KotlinConsumer : PollingHandler<String> {
    override fun claim(limit: Int) = listOf("work")

    override fun process(item: String) = Unit
}
