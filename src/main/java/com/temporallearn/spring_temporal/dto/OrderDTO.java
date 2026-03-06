package com.temporallearn.spring_temporal.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

/**
 * OrderDTO combines data from Order, OrderLine, and PickInstruction models.
 * This DTO is used for transferring complete order information across service boundaries,
 * combining order-level metadata with detailed pick instruction and order line information.
 * 
 * The structure allows for flexible handling of orders with multiple pick instructions
 * and order lines, while preserving all warehouse and PPS-related details.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderDTO {
    
    // ===== Order-level fields =====
    /**
     * Unique order identifier (typically the pick instruction ID).
     * Maps to Order.orderId and PickInstruction.pickId
     */
    private String orderId;
    
    /**
     * Additional order metadata (timestamps, priorities, customer info, etc.)
     */
    private Map<String, Object> metadata;
    
    // ===== Order Items (combination of OrderLine + PickInstruction details) =====
    /**
     * List of order items that combine OrderLine details with PickInstruction specifics.
     * Each item represents a single pick instruction with its inventory and PPS context.
     */
    private List<OrderItemDTO> orderItems;
    
    /**
     * Nested DTO representing a single item within an order.
     * Combines OrderLine product/inventory details with PickInstruction warehouse specifics.
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderItemDTO {
        
        // ===== OrderLine fields (Product & Inventory Details) =====
        /**
         * Unique identifier for this pick instruction / order line.
         * Maps to both PickInstruction.pickId and OrderLine.pickInstructionId
         */
        private String pickInstructionId;
        
        /**
         * Item description or name
         */
        private String item;
        
        /**
         * Temporal Product ID - unique product identifier
         */
        private String tpid;
        
        /**
         * Unit of measurement (e.g., PCS, KG, BOX)
         */
        private String uom;
        
        /**
         * Quantity to pick
         */
        private int qty;
        
        /**
         * List of scannable barcode identifiers for this item
         */
        private List<String> scannableBarcodes;
        
        /**
         * Source location where item is picked from (e.g., bin location)
         */
        private String pickLocation;
        
        /**
         * Destination location where item is dropped (e.g., packing station)
         */
        private String dropLocation;
        
        // ===== PickInstruction fields (PPS & Warehouse Context) =====
        /**
         * PPS (Pick Point Station) ID - identifies which station processes this pick
         */
        private int ppsId;
        
        /**
         * Bin ID within the PPS station
         */
        private String binId;
        
        /**
         * PPS point identifier for routing the pick
         */
        private String ppsPoint;
        
        /**
         * Seat/station name where pick operation is performed
         */
        private String seatName;
        
        /**
         * Slot reference within the warehouse grid
         */
        private String slotref;
        
        /**
         * Username of the operator logged in at the PPS terminal
         */
        private String userLoggedIn;
        
        /**
         * Whether the container was marked as scanned during pick operation
         */
        private boolean markedContainerScanned;
    }
    
    /**
     * Builder helper method to create OrderDTO from Order, OrderLine, and PickInstruction objects.
     * This method handles the data transformation and population.
     * 
     * @param order the Order object
     * @param orderLine the OrderLine object
     * @param pickInstruction the PickInstruction object
     * @return OrderDTO with all fields populated from the three source objects
     */
    public static OrderDTO fromModels(
            com.temporallearn.spring_temporal.models.Order order,
            com.temporallearn.spring_temporal.models.OrderLine orderLine,
            com.temporallearn.spring_temporal.models.PickInstruction pickInstruction) {
        
        OrderItemDTO itemDTO = OrderItemDTO.builder()
                // From OrderLine (Product & Inventory)
                .pickInstructionId(orderLine.getPickInstructionId())
                .item(orderLine.getItem())
                .tpid(orderLine.getTpid())
                .uom(orderLine.getUom())
                .qty(orderLine.getQty())
                .scannableBarcodes(orderLine.getScannableBarcodes())
                .pickLocation(orderLine.getPickLocation())
                .dropLocation(orderLine.getDropLocation())
                
                // From PickInstruction (PPS & Warehouse Context)
                .ppsId(pickInstruction.getPpsId())
                .binId(pickInstruction.getBinId())
                .ppsPoint(pickInstruction.getPpsPoint())
                .seatName(pickInstruction.getSeatName())
                .slotref(pickInstruction.getSlotref())
                .userLoggedIn(pickInstruction.getUserLoggedIn())
                .markedContainerScanned(pickInstruction.isMarkedContainerScanned())
                .build();
        
        return OrderDTO.builder()
                .orderId(order.getOrderId())
                .metadata(order.getMetadata())
                .orderItems(List.of(itemDTO))
                .build();
    }
    
    /**
     * Builder helper method for multiple order items.
     * This method creates an OrderDTO from an Order and multiple OrderLine/PickInstruction pairs.
     * 
     * @param order the Order object
     * @param orderLinePickInstructionPairs list of pairs (OrderLine, PickInstruction)
     * @return OrderDTO with all order items populated
     */
    public static OrderDTO fromModelsMultipleItems(
            com.temporallearn.spring_temporal.models.Order order,
            List<OrderLinePickInstructionPair> orderLinePickInstructionPairs) {
        
        List<OrderItemDTO> items = orderLinePickInstructionPairs.stream()
                .map(pair -> OrderItemDTO.builder()
                        // From OrderLine (Product & Inventory)
                        .pickInstructionId(pair.orderLine.getPickInstructionId())
                        .item(pair.orderLine.getItem())
                        .tpid(pair.orderLine.getTpid())
                        .uom(pair.orderLine.getUom())
                        .qty(pair.orderLine.getQty())
                        .scannableBarcodes(pair.orderLine.getScannableBarcodes())
                        .pickLocation(pair.orderLine.getPickLocation())
                        .dropLocation(pair.orderLine.getDropLocation())
                        
                        // From PickInstruction (PPS & Warehouse Context)
                        .ppsId(pair.pickInstruction.getPpsId())
                        .binId(pair.pickInstruction.getBinId())
                        .ppsPoint(pair.pickInstruction.getPpsPoint())
                        .seatName(pair.pickInstruction.getSeatName())
                        .slotref(pair.pickInstruction.getSlotref())
                        .userLoggedIn(pair.pickInstruction.getUserLoggedIn())
                        .markedContainerScanned(pair.pickInstruction.isMarkedContainerScanned())
                        .build())
                .toList();
        
        return OrderDTO.builder()
                .orderId(order.getOrderId())
                .metadata(order.getMetadata())
                .orderItems(items)
                .build();
    }
    
    /**
     * Helper class for pairing OrderLine with PickInstruction during bulk conversion
     */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderLinePickInstructionPair {
        private com.temporallearn.spring_temporal.models.OrderLine orderLine;
        private com.temporallearn.spring_temporal.models.PickInstruction pickInstruction;
    }
}
