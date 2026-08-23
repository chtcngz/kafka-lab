package com.example.kafkalab.application.support;

import com.example.kafkalab.domain.model.OrderEvent;

/**
 * Inbox kaydı ile business yan etkisini tek atomik işlemde uygular.
 */
public interface IdempotentOrderEventHandlerPort {

    /**
     * @return event ilk kez işlendiğinde {@code true}, duplicate ise
     *         {@code false}
     */
    boolean handleOnce(OrderEvent event, String consumerName);
}
