package io.fuseflow.persistence.spi.model;

import io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Typed value of a search attribute.
 */
public record AttributeValue(
        SearchAttributeType type,
        String textValue,
        Double numberValue,
        Boolean boolValue,
        Instant timeValue,
        List<String> listValues) {

    public AttributeValue {
        Objects.requireNonNull(type, "type");
        listValues = listValues == null ? List.of() : List.copyOf(listValues);
    }

    public static AttributeValue keyword(String value) {
        return new AttributeValue(SearchAttributeType.KEYWORD, value, null, null, null, List.of());
    }

    public static AttributeValue text(String value) {
        return new AttributeValue(SearchAttributeType.TEXT, value, null, null, null, List.of());
    }

    public static AttributeValue intValue(long value) {
        return new AttributeValue(SearchAttributeType.INT, null, (double) value, null, null, List.of());
    }

    public static AttributeValue doubleValue(double value) {
        return new AttributeValue(SearchAttributeType.DOUBLE, null, value, null, null, List.of());
    }

    public static AttributeValue bool(boolean value) {
        return new AttributeValue(SearchAttributeType.BOOL, null, null, value, null, List.of());
    }

    public static AttributeValue datetime(Instant value) {
        return new AttributeValue(SearchAttributeType.DATETIME, null, null, null, value, List.of());
    }

    public static AttributeValue keywordList(List<String> values) {
        return new AttributeValue(
                SearchAttributeType.KEYWORD_LIST,
                null,
                null,
                null,
                null,
                values == null ? List.of() : values);
    }
}
