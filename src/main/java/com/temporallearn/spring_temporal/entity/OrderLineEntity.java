package com.temporallearn.spring_temporal.entity;

import com.temporallearn.spring_temporal.converter.JsonStringListConverter;
import jakarta.persistence.*;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.List;

@Data
@NoArgsConstructor
@Entity
@Table(name = "order_lines", indexes = @Index(name = "idx_order_lines_order_id", columnList = "order_id"))
public class OrderLineEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "order_id", nullable = false)
    private String orderId;

    @Column(name = "order_line_id", unique = true, nullable = false)
    private String orderLineId;

    @Column(name = "pick_instruction_id", nullable = false)
    private String pickInstructionId;

    @Column(name = "item")
    private String item;

    @Column(name = "tpid")
    private String tpid;

    @Column(name = "uom")
    private String uom;

    @Column(name = "qty")
    private int qty;

    @Convert(converter = JsonStringListConverter.class)
    @Column(name = "scannable_barcodes", columnDefinition = "TEXT")
    private List<String> scannableBarcodes;

    @Column(name = "pick_location")
    private String pickLocation;

    @Column(name = "drop_location")
    private String dropLocation;

    @Column(name = "failure_reason", columnDefinition = "TEXT")
    private String failureReason;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt = Instant.now();

    
}
