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
@Table(name = "pick_instructions")
public class PickInstructionEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "pick_id", unique = true, nullable = false)
    private String pickId;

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

    @Column(name = "pps_id")
    private int ppsId;

    @Column(name = "bin_id")
    private String binId;

    @Column(name = "pps_point")
    private String ppsPoint;

    @Column(name = "seat_name")
    private String seatName;

    @Column(name = "slotref")
    private String slotref;

    @Column(name = "user_logged_in")
    private String userLoggedIn;

    @Column(name = "marked_container_scanned")
    private boolean markedContainerScanned;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt = Instant.now();
}
