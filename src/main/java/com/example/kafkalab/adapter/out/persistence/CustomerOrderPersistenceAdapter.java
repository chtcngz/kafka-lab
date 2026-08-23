package com.example.kafkalab.adapter.out.persistence;

import com.example.kafkalab.application.port.out.CustomerOrderRepositoryPort;
import com.example.kafkalab.domain.model.CustomerOrder;
import com.example.kafkalab.domain.model.OrderId;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.Optional;

/**
 * {@link CustomerOrderRepositoryPort}'un PostgreSQL uygulaması (Ders 9).
 *
 * <p>Kendi transaction'ını açmaz: iş güncellemesi ile inbox damgasının
 * aynı transaction'da olması gerekir, o sınır use case'te çizilir.
 */
@Component
@RequiredArgsConstructor
public class CustomerOrderPersistenceAdapter
        implements CustomerOrderRepositoryPort {

    private final CustomerOrderJpaRepository repository;

    @Override
    public Optional<CustomerOrder> findById(OrderId orderId) {

        return repository.findById(orderId.getValue())
                .map(CustomerOrderEntity::toDomain);
    }

    @Override
    public void save(CustomerOrder order) {

        repository.findById(order.getOrderId().getValue())
                .ifPresentOrElse(
                        existing -> existing.update(order),
                        () -> repository.save(
                                CustomerOrderEntity.from(order)
                        )
                );
    }
}
