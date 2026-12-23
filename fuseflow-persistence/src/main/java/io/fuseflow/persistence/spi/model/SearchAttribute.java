package io.fuseflow.persistence.spi.model;

import java.time.Instant;

/**
 * Cluster-level search attribute type registration.
 */
public record SearchAttribute(String name, SearchAttributeType type, Instant createdAt) {

    public enum SearchAttributeType {
        KEYWORD("Keyword"),
        KEYWORD_LIST("KeywordList"),
        TEXT("Text"),
        INT("Int"),
        DOUBLE("Double"),
        BOOL("Bool"),
        DATETIME("Datetime");

        private final String wireName;

        SearchAttributeType(String wireName) {
            this.wireName = wireName;
        }

        public String wireName() {
            return wireName;
        }

        public static SearchAttributeType fromWire(String value) {
            for (SearchAttributeType type : values()) {
                if (type.wireName.equals(value)) {
                    return type;
                }
            }
            throw new IllegalArgumentException("Unknown search attribute type: " + value);
        }
    }
}
