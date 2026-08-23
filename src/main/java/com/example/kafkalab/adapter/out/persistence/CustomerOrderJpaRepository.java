package com.example.kafkalab.adapter.out.persistence;

import org.springframework.data.jpa.repository.JpaRepository;

/**
 * Siparişin Spring Data repository'si.
 */
interface CustomerOrderJpaRepository
        extends JpaRepository<CustomerOrderEntity, String> {
}
