package com.example.kafkalab.application.port.out;

import com.example.kafkalab.domain.model.CustomerOrder;
import com.example.kafkalab.domain.model.OrderId;

import java.util.Optional;

/**
 * Outbound port — siparişin kalıcı iş durumu (Ders 9).
 *
 * <p>Uygulama katmanı yalnızca bu sözleşmeyi görür; JPA entity'si ve
 * Spring Data repository'si {@code adapter.out.persistence} altında durur.
 * Entity domain modeli <b>değildir</b>; çeviri adapter'da yapılır.
 */
public interface CustomerOrderRepositoryPort {

    Optional<CustomerOrder> findById(OrderId orderId);

    void save(CustomerOrder order);
}
