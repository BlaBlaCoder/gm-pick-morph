package com.temporallearn.spring_temporal.repository;

import com.temporallearn.spring_temporal.entity.OrderLineEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface OrderLineRepository extends JpaRepository<OrderLineEntity, Long> {
    boolean existsByPickInstructionId(String pickInstructionId);
}
