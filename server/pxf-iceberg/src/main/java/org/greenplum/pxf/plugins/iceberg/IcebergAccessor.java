package org.greenplum.pxf.plugins.iceberg;

import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.DeleteFilter;
import org.apache.iceberg.data.GenericDeleteFilter;
import org.apache.iceberg.data.IdentityPartitionConverters;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.util.PartitionUtil;
import org.greenplum.pxf.api.OneRow;
import org.greenplum.pxf.api.model.Accessor;
import org.greenplum.pxf.api.model.BasePlugin;

import java.io.IOException;

/**
 * Reads the rows of one split and leaves out those removed by delete files.
 */
public class IcebergAccessor extends BasePlugin implements Accessor {

    private CloseableIterable<Record> records;
    private CloseableIterator<Record> iterator;

    @Override
    public boolean openForRead() {
        IcebergFragmentMetadata fragment = context.getFragmentMetadata();
        // PXF caches fragments by transaction and table, not by user
        if (!fragment.getCatalogProperties().equals(IcebergCatalogs.properties(configuration, context.getServerName()))) {
            throw new IllegalStateException("The Iceberg scan was planned with another catalog identity. Retry in a new transaction.");
        }

        FileScanTask task = fragment.getTask();
        FileIO io = fragment.getTable().io();
        // Computed here and not by the fragmenter: two scans of a table in one
        // transaction share cached fragments but may read different columns.
        Schema projection = IcebergColumns.projection(context.getTupleDescription(), fragment.getSchema());
        DeleteFilter<Record> deletes = new GenericDeleteFilter(io, task, fragment.getTable().schema(), projection);

        CloseableIterable<Record> rows = FormatModelRegistry
                .readBuilder(task.file().format(), Record.class, io.newInputFile(task.file()))
                .project(deletes.requiredSchema())
                .idToConstant(PartitionUtil.constantsMap(task, IdentityPartitionConverters::convertConstant))
                .split(task.start(), task.length())
                // skips row groups only; the database evaluates the whole predicate again
                .filter(task.residual())
                .build();
        records = deletes.filter(rows);
        iterator = records.iterator();
        return true;
    }

    @Override
    public OneRow readNextObject() {
        return iterator.hasNext() ? new OneRow(null, iterator.next()) : null;
    }

    @Override
    public void closeForRead() throws IOException {
        try {
            if (iterator != null) {
                iterator.close();
            }
        } finally {
            if (records != null) {
                records.close();
            }
        }
    }

    @Override
    public boolean openForWrite() {
        throw new UnsupportedOperationException("The iceberg profile is read-only.");
    }

    @Override
    public boolean writeNextObject(OneRow row) {
        throw new UnsupportedOperationException("The iceberg profile is read-only.");
    }

    @Override
    public void closeForWrite() {
        // nothing was opened
    }
}
