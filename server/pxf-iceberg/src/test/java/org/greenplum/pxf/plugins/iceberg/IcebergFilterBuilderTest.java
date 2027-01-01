package org.greenplum.pxf.plugins.iceberg;

import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.greenplum.pxf.api.io.DataType;
import org.greenplum.pxf.api.utilities.ColumnDescriptor;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Arrays;
import java.util.List;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.junit.jupiter.api.Assertions.assertEquals;

class IcebergFilterBuilderTest {

    private static final Schema SCHEMA = new Schema(
            optional(1, "id", Types.IntegerType.get()), optional(2, "t", Types.StringType.get()), optional(3, "c", Types.StringType.get()),
            optional(4, "d", Types.DoubleType.get()), optional(5, "n", Types.DecimalType.of(10, 2)), optional(6, "dt", Types.DateType.get()),
            optional(7, "tz", Types.TimestampType.withZone()), optional(8, "ts", Types.TimestampType.withoutZone()));
    private static final List<ColumnDescriptor> COLUMNS = Arrays.asList(
            IcebergReadTest.column("id", 0, DataType.INTEGER), IcebergReadTest.column("t", 1, DataType.TEXT), IcebergReadTest.column("c", 2, DataType.BPCHAR),
            IcebergReadTest.column("d", 3, DataType.FLOAT8), IcebergReadTest.column("n", 4, DataType.NUMERIC), IcebergReadTest.column("dt", 5, DataType.DATE),
            IcebergReadTest.column("tz", 6, DataType.TIMESTAMP_WITH_TIME_ZONE), IcebergReadTest.column("ts", 7, DataType.TIMESTAMP));

    // operators: o1 <, o2 >, o3 <=, o4 >=, o5 =, o6 <>, o8 is null, o9 is not null; l0 and, l1 or, l2 not
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "a0c23s1d5o5                        | ref(name=\"id\") == 5",
            "a0c23s1d5o1                        | ref(name=\"id\") < 5",
            "a0o8                               | is_null(ref(name=\"id\"))",
            "a1c25s2dKRo5                       | ref(name=\"t\") == \"KR\"",
            "a4c1700s4d1.50o2                   | ref(name=\"n\") > 1.50",
            "a5c1082s10d2026-01-02o4            | ref(name=\"dt\") >= \"2026-01-02\"",
            "a7c1114s19d2026-01-02 03:04:05o1   | ref(name=\"ts\") < \"2026-01-02T03:04:05\"",
            // text order depends on the collation
            "a1c25s2dKRo1                       | true",
            // trailing blanks of CHAR, floating point, time zones
            "a2c1042s2dKRo5                     | true",
            "a3c701s3d1.5o2                     | true",
            "a6c1184s22d2026-01-02 03:04:05+09o1 | true",
            // more decimal places than the column can hold, infinity
            "a4c1700s5d1.505o2                  | true",
            "a5c1082s8dinfinityo1               | true",
            // one unusable side: AND keeps the other, OR and NOT keep nothing
            "a0c23s1d5o5a3c701s3d1.5o2l0        | ref(name=\"id\") == 5",
            "a0c23s1d5o5a3c701s3d1.5o2l1        | true",
            "a0c23s1d5o5a3c701s3d1.5o2l0l2      | true",
            "a0c23s1d5o5l2                      | not(ref(name=\"id\") == 5)",
            "a0c23s1d5o5a1c25s2dKRo5l1          | (ref(name=\"id\") == 5 or ref(name=\"t\") == \"KR\")",
    })
    void translatesOnlyWhatIsSafe(String filter, String expected) {
        assertEquals(expected, new IcebergFilterBuilder(COLUMNS, SCHEMA, SCHEMA).build(filter.trim()).toString());
    }
}
