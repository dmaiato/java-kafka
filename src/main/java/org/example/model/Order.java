package org.example.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

/**
 * Represents a purchase order event flowing through our Kafka topics.
 *
 * Fields:
 *   - orderId   : unique identifier (used in Pattern 4 for order tracking)
 *   - itemId    : which item is being ordered (used for grouping in Pattern 4)
 *   - quantity  : how many units
 *   - price     : may be null to simulate a "missing dependency" in Patterns 3 & 4
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class Order {

    private String orderId;
    private String itemId;
    private int quantity;
    private BigDecimal price;  // nullable — simulates missing dependency

    /** Returns true when the order JSON is considered valid for processing. */
    @JsonIgnore
    public boolean isValid() {
        return orderId == null || orderId.isBlank()
                || itemId == null || itemId.isBlank()
                || quantity <= 0;
    }

    /** Returns true when all data required to process the order is present. */
    @JsonIgnore
    public boolean hasDependenciesMet() {
        return price == null || price.compareTo(BigDecimal.ZERO) <= 0;
    }

    public double totalValue() {
        return price != null ? price.doubleValue() * quantity : 0;
    }
}
