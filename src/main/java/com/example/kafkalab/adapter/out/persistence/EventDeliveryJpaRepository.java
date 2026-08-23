package com.example.kafkalab.adapter.out.persistence;

import org.springframework.data.jpa.repository.JpaRepository;

/**
 * Teslim sayacının Spring Data repository'si.
 */
interface EventDeliveryJpaRepository
        extends JpaRepository<EventDeliveryEntity, EventConsumerKey> {
}
