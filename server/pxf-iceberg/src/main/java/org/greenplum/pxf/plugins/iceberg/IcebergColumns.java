package org.greenplum.pxf.plugins.iceberg;

import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;
import org.greenplum.pxf.api.error.PxfRuntimeException;
import org.greenplum.pxf.api.io.DataType;
import org.greenplum.pxf.api.utilities.ColumnDescriptor;
import org.greenplum.pxf.plugins.hdfs.utilities.PgArrayBuilder;
import org.greenplum.pxf.plugins.hdfs.utilities.PgUtilities;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Matches database columns with Iceberg columns and converts their values.
 */
final class IcebergColumns {

    private static final PgUtilities PG_UTILITIES = new PgUtilities();

    private IcebergColumns() {
    }

    /**
     * Returns the Iceberg column for each database column, or null where the
     * query does not need the column.
     */
    static List<Types.NestedField> resolve(List<ColumnDescriptor> descriptors, Schema schema) {
        List<Types.NestedField> columns = new ArrayList<>(descriptors.size());
        for (ColumnDescriptor descriptor : descriptors) {
            columns.add(descriptor.isProjected() ? find(descriptor, schema) : null);
        }
        return columns;
    }

    static Schema projection(List<ColumnDescriptor> descriptors, Schema schema) {
        return new Schema(resolve(descriptors, schema).stream()
                .filter(column -> column != null)
                .distinct()
                .collect(Collectors.toList()));
    }

    private static Types.NestedField find(ColumnDescriptor descriptor, Schema schema) {
        String name = descriptor.columnName();
        // top-level columns only: a name with a dot must not reach into a struct
        Types.NestedField column = schema.asStruct().field(name);
        if (column == null) {
            List<Types.NestedField> matches = schema.columns().stream()
                    .filter(c -> c.name().equalsIgnoreCase(name)).collect(Collectors.toList());
            if (matches.size() != 1) {
                throw new PxfRuntimeException(String.format(matches.isEmpty()
                        ? "Column '%s' does not exist in the Iceberg table."
                        : "Column '%s' matches several columns of the Iceberg table that differ only in case.", name));
            }
            column = matches.get(0);
        }
        if (!databaseTypes(column.type()).contains(descriptor.getDataType())) {
            throw new PxfRuntimeException(String.format(
                    "Column '%s' has Iceberg type %s, which cannot be read as %s.", name, column.type(), descriptor.columnTypeName()),
                    supportedHint(column.type()));
        }
        return column;
    }

    private static String supportedHint(Type type) {
        Set<DataType> supported = databaseTypes(type);
        return supported.isEmpty() ? "PXF does not support this Iceberg type. Leave the column out of the external table."
                : "Declare the column as one of: " + supported + ".";
    }

    private static Set<DataType> databaseTypes(Type type) {
        switch (type.typeId()) {
            case BOOLEAN:
                return EnumSet.of(DataType.BOOLEAN);
            case INTEGER:
                return EnumSet.of(DataType.INTEGER, DataType.BIGINT);
            case LONG:
                return EnumSet.of(DataType.BIGINT);
            case FLOAT:
                return EnumSet.of(DataType.REAL);
            case DOUBLE:
                return EnumSet.of(DataType.FLOAT8);
            case DECIMAL:
                return EnumSet.of(DataType.NUMERIC);
            case STRING:
                return EnumSet.of(DataType.TEXT, DataType.VARCHAR, DataType.BPCHAR);
            case UUID:
                return EnumSet.of(DataType.UUID, DataType.TEXT);
            case DATE:
                return EnumSet.of(DataType.DATE);
            case TIME:
                return EnumSet.of(DataType.TIME);
            case TIMESTAMP:
                return EnumSet.of(((Types.TimestampType) type).shouldAdjustToUTC()
                        ? DataType.TIMESTAMP_WITH_TIME_ZONE : DataType.TIMESTAMP);
            case BINARY:
            case FIXED:
                return EnumSet.of(DataType.BYTEA);
            case LIST:
                Type element = type.asListType().elementType();
                if (!element.isPrimitiveType()) {
                    return EnumSet.noneOf(DataType.class);
                }
                return databaseTypes(element).stream().map(DataType::getTypeArray)
                        .collect(Collectors.toCollection(() -> EnumSet.noneOf(DataType.class)));
            default:
                return EnumSet.noneOf(DataType.class);
        }
    }

    /**
     * Converts a non-null value to what PXF sends for the column: a Java
     * number, boolean or byte array, and text for every other type.
     */
    static Object convert(Object value, Type type) {
        switch (type.typeId()) {
            case BOOLEAN:
            case INTEGER:
            case LONG:
            case FLOAT:
            case DOUBLE:
                return value;
            case BINARY:
            case FIXED:
                return value instanceof ByteBuffer ? ByteBuffers.toByteArray((ByteBuffer) value) : value;
            case DECIMAL:
                return ((BigDecimal) value).toPlainString();
            case DATE:
                return date((LocalDate) value, "");
            case TIMESTAMP:
                if (value instanceof OffsetDateTime) {
                    return timestamp(((OffsetDateTime) value).withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime(), "+00");
                }
                return timestamp((LocalDateTime) value, "");
            case LIST:
                return array((List<?>) value, type.asListType().elementType());
            default:
                return value.toString();
        }
    }

    private static String array(List<?> values, Type elementType) {
        PgArrayBuilder builder = new PgArrayBuilder(PG_UTILITIES);
        builder.startArray();
        for (Object value : values) {
            Object element = value == null ? null : convert(value, elementType);
            if (element instanceof byte[]) {
                element = PG_UTILITIES.encodeByteaHex(ByteBuffer.wrap((byte[]) element));
            }
            builder.addElement(element == null ? null : element.toString());
        }
        builder.endArray();
        return builder.toString();
    }

    private static String timestamp(LocalDateTime value, String offset) {
        return date(value.toLocalDate(), " " + value.toLocalTime() + offset);
    }

    private static String date(LocalDate value, String suffix) {
        int year = value.getYear();
        if (year > 0 && year <= 9999) {
            return value + suffix;
        }
        // ISO-8601 puts a sign before longer years and has a year 0; the database accepts neither
        return String.format("%04d-%02d-%02d%s%s", year > 0 ? year : 1 - year, value.getMonthValue(), value.getDayOfMonth(),
                suffix, year > 0 ? "" : " BC");
    }
}
