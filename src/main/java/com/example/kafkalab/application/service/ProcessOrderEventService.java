package com.example.kafkalab.application.service;

import com.example.kafkalab.application.port.in.ProcessOrderEventUseCase;
import com.example.kafkalab.domain.model.DeliveryAttempt;
import com.example.kafkalab.domain.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * {@link ProcessOrderEventUseCase} uygulaması.
 *
 * <p>Servis bilerek incedir: hangi eventin başarılı olacağına domain
 * modeli karar verir ({@link OrderEvent#ensureProcessable}). Buradaki iş,
 * akışı sürmek ve sonucu loglamaktır. Kural domain'de tek bir yerde
 * durduğu için Ders 7 ve Ders 8 listener'ları aynı davranışı paylaşır.
 */
@Service
@Slf4j
public class ProcessOrderEventService implements ProcessOrderEventUseCase {

    @Override
    public void process(OrderEvent event, DeliveryAttempt attempt) {

        event.ensureProcessable(attempt);

        log.info(
                "Event başarıyla işlendi. eventId={}, orderId={}, attempt={}",
                event.getEventId(),
                event.getOrderId(),
                attempt
        );
    }
}
