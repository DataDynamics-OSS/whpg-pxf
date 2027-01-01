package org.greenplum.pxf.plugins.iceberg;

import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;
import org.greenplum.pxf.api.OneField;
import org.greenplum.pxf.api.OneRow;
import org.greenplum.pxf.api.model.BasePlugin;
import org.greenplum.pxf.api.model.Resolver;
import org.greenplum.pxf.api.utilities.ColumnDescriptor;

import java.util.ArrayList;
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
            fields.add(new OneField(descriptors.get(i).columnTypeCode(),
                    value == null ? null : IcebergColumns.convert(value, column.type())));
        }
        return fields;
    }

    @Override
    public OneRow setFields(List<OneField> record) {
        throw new UnsupportedOperationException("The iceberg profile is read-only.");
    }
}
