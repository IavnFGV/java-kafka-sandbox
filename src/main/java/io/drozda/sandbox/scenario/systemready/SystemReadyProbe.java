package io.drozda.sandbox.scenario.systemready;

import java.util.List;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import io.drozda.sandbox.scenario.systemready.consumer.TradeEventListener;
import io.drozda.sandbox.scenario.systemready.producer.TradeEventPublisher;
import io.drozda.sandbox.scenario.systemready.model.TradeEvent;

public class SystemReadyProbe {

    private final TradeEventPublisher tradeEventPublisher;
    private final TradeEventListener tradeEventListener;
    private final KafkaTemplate<String, TradeEvent> kafkaTemplate;
    private final KafkaListenerEndpointRegistry listenerRegistry;
    private final SystemReadyKafkaLogCapture logCapture;

    public SystemReadyProbe(
            TradeEventPublisher tradeEventPublisher,
            TradeEventListener tradeEventListener,
            KafkaTemplate<String, TradeEvent> kafkaTemplate,
            KafkaListenerEndpointRegistry listenerRegistry,
            SystemReadyKafkaLogCapture logCapture
    ) {
        this.tradeEventPublisher = tradeEventPublisher;
        this.tradeEventListener = tradeEventListener;
        this.kafkaTemplate = kafkaTemplate;
        this.listenerRegistry = listenerRegistry;
        this.logCapture = logCapture;
        logCapture.recordInjectedBean("TradeEventPublisher", "SystemReadyProbe");
        logCapture.recordInjectedBean("TradeEventListener", "SystemReadyProbe");
        logCapture.recordInjectedBean("KafkaTemplate", "SystemReadyProbe");
    }

    public boolean publisherReady() {
        return tradeEventPublisher != null;
    }

    public boolean listenerReady() {
        return tradeEventListener != null;
    }

    public boolean kafkaTemplateReady() {
        return kafkaTemplate != null;
    }

    public boolean listenerRunning() {
        var container = listenerRegistry.getListenerContainer("system-ready-listener");
        return container != null && container.isRunning();
    }

    public boolean brokerConnected() {
        var container = listenerRegistry.getListenerContainer("system-ready-listener");
        return container != null && container.getAssignedPartitions() != null
                && !container.getAssignedPartitions().isEmpty();
    }

    public List<String> kafkaLogs() {
        return logCapture.events();
    }
}
