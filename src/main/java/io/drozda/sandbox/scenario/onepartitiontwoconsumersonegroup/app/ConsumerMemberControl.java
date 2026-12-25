package io.drozda.sandbox.scenario.onepartitiontwoconsumersonegroup.app;

import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

import io.drozda.sandbox.scenario.onepartitiontwoconsumersonegroup.consumer.ConsumerGroupMemberA;
import io.drozda.sandbox.scenario.onepartitiontwoconsumersonegroup.consumer.ConsumerGroupMemberB;

public class ConsumerMemberControl {
    private final KafkaListenerEndpointRegistry registry;

    public ConsumerMemberControl(KafkaListenerEndpointRegistry registry) {
        this.registry = registry;
    }

    public void stopBoth() {
        container(ConsumerGroupMemberA.ID).stop();
        container(ConsumerGroupMemberB.ID).stop();
    }

    public void startBoth() {
        container(ConsumerGroupMemberA.ID).start();
        container(ConsumerGroupMemberB.ID).start();
    }

    public void stop(String consumerId) {
        container(ConsumerGroupMemberA.LABEL.equals(consumerId)
                ? ConsumerGroupMemberA.ID : ConsumerGroupMemberB.ID).stop();
    }

    private MessageListenerContainer container(String id) {
        MessageListenerContainer container = registry.getListenerContainer(id);
        if (container == null) throw new IllegalStateException("Listener container not found: " + id);
        return container;
    }
}
