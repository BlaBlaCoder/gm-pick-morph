package com.temporallearn.spring_temporal.repository;

import com.temporallearn.spring_temporal.entity.OrderEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface OrderRepository extends JpaRepository<OrderEntity, Long> {
    boolean existsByOrderId(String orderId);
    Optional<OrderEntity> findByOrderId(String orderId);
}
