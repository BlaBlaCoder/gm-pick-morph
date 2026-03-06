package com.temporallearn.spring_temporal.repository;

import com.temporallearn.spring_temporal.entity.PickInstructionEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface PickInstructionRepository extends JpaRepository<PickInstructionEntity, Long> {
    boolean existsByPickId(String pickId);
}
