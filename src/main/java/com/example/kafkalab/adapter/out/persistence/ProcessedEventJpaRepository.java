package com.example.kafkalab.adapter.out.persistence;

import org.springframework.data.jpa.repository.JpaRepository;

/**
 * Inbox tablosunun Spring Data repository'si.
 *
 * <p>Paket dışına sızmaz: uygulama katmanı yalnızca
 * {@code ProcessedEventPort} sözleşmesini görür.
 */
interface ProcessedEventJpaRepository
        extends JpaRepository<ProcessedEventEntity, EventConsumerKey> {
}
