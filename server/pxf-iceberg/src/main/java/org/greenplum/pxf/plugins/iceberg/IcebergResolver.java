package org.greenplum.pxf.plugins.iceberg;

import org.apache.commons.codec.binary.Hex;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;
import org.greenplum.pxf.api.OneField;
import org.greenplum.pxf.api.OneRow;
import org.greenplum.pxf.api.io.DataType;
import org.greenplum.pxf.api.model.BasePlugin;
import org.greenplum.pxf.api.model.OutputFormat;
import org.greenplum.pxf.api.model.Resolver;
import org.greenplum.pxf.api.utilities.ColumnDescriptor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Converts Iceberg records to database fields.
 */
public class IcebergResolver extends BasePlugin implements Resolver {

    // the Iceberg column behind each database column, null if not projected
    private List<Types.NestedField> columns;

    @Override
    public void afterPropertiesSet() {
        super.afterPropertiesSet();
        IcebergFragmentMetadata fragment = context.getFragmentMetadata();
        if (fragment == null) {
            return; // a write request, which the accessor rejects
        }
        columns = IcebergColumns.resolve(context.getTupleDescription(), fragment.getSchema());
    }

    @Override
    public List<OneField> getFields(OneRow row) {
        Record record = (Record) row.getData();
        List<ColumnDescriptor> descriptors = context.getTupleDescription();
        List<OneField> fields = new ArrayList<>(descriptors.size());
        for (int i = 0; i < descriptors.size(); i++) {
            Types.NestedField column = columns.get(i);
            Object value = column == null ? null : record.getField(column.name());
            if (value != null) {
                value = IcebergColumns.convert(value, column.type());
                if (value instanceof Integer && descriptors.get(i).getDataType() == DataType.BIGINT) {
                    value = ((Integer) value).longValue(); // the binary format casts to the declared type
                }
            }
            fields.add(new OneField(descriptors.get(i).columnTypeCode(), value));
        }
        if (fields.size() == 1 && context.getOutputFormat() == OutputFormat.TEXT) {
            return Collections.singletonList(line(fields.get(0)));
        }
        return fields;
    }

    /**
     * PXF sends the only field of a foreign table to the database as it is,
     * because for text files that is a whole line. Make it a valid CSV line.
     */
    private OneField line(OneField field) {
        String text;
        if (field.val == null) {
            text = context.getGreenplumCSV().getValueOfNull();
        } else if (field.val instanceof byte[]) {
            text = "\\x" + Hex.encodeHexString((byte[]) field.val);
        } else {
            // always quoted: an empty string is not null, and \\. alone would end the data
            text = context.getGreenplumCSV().toCsvField(field.val.toString(), true, true);
        }
        return new OneField(DataType.TEXT.getOID(), text);
    }

    @Override
    public OneRow setFields(List<OneField> record) {
        throw new UnsupportedOperationException("The iceberg profile is read-only.");
    }
}
