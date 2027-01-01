package org.greenplum.pxf.plugins.iceberg;

import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.TableScanUtil;
import org.greenplum.pxf.api.error.PxfRuntimeException;
import org.greenplum.pxf.api.model.BaseFragmenter;
import org.greenplum.pxf.api.model.Fragment;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Plans an Iceberg table scan and returns one fragment for each file split.
 */
public class IcebergFragmenter extends BaseFragmenter {

    static final String SNAPSHOT_ID_OPTION = "SNAPSHOT_ID";

    // Every PXF host plans the scan by itself, and PXF then assigns fragments
    // to segments by their position in the list. Iceberg plans in parallel and
    // in no particular order, so without a total order here segments would
    // read some splits twice and others never.
    private static final Comparator<FileScanTask> SPLIT_ORDER =
            Comparator.comparing((FileScanTask task) -> task.file().location()).thenComparingLong(FileScanTask::start);

    private final IcebergCatalogs catalogs;

    public IcebergFragmenter() {
        this(IcebergCatalogs.getInstance());
    }

    IcebergFragmenter(IcebergCatalogs catalogs) {
        this.catalogs = catalogs;
    }

    @Override
    public List<Fragment> getFragments() throws Exception {
        Map<String, String> properties = IcebergCatalogs.properties(configuration, context.getServerName());
        TableIdentifier name = tableName(context.getDataSource());
        Table table = catalogs.loadTable(properties, name);

        TableScan scan = table.newScan();
        String snapshotId = context.getOption(SNAPSHOT_ID_OPTION);
        if (StringUtils.isNotBlank(snapshotId)) {
            scan = scan.useSnapshot(parseSnapshotId(snapshotId, table, name));
        }
        // fails on missing columns and mismatched types before any file is read
        IcebergColumns.projection(context.getTupleDescription(), scan.schema());

        if (context.hasFilter()) {
            scan = scan.filter(new IcebergFilterBuilder(context.getTupleDescription(), scan.schema())
                    .build(context.getFilterString()));
        }

        List<FileScanTask> splits = new ArrayList<>();
        // closing the splits closes the plan; the plan must not be closed twice
        try (CloseableIterable<FileScanTask> tasks = TableScanUtil.splitFiles(scan.planFiles(), splitSize(table))) {
            tasks.forEach(splits::add);
        }
        splits.sort(SPLIT_ORDER);

        for (FileScanTask split : splits) {
            if (split.file().format() != FileFormat.PARQUET) {
                throw new PxfRuntimeException(String.format(
                        "Iceberg table '%s' has %s data files; PXF reads only Parquet.", name, split.file().format()));
            }
            fragments.add(new Fragment(split.file().location(),
                    new IcebergFragmentMetadata(table, scan.schema(), split, properties)));
        }
        LOG.debug("Planned {} splits for Iceberg table {} at snapshot {}", splits.size(), name,
                scan.snapshot() == null ? "none" : scan.snapshot().snapshotId());
        return fragments;
    }

    private static TableIdentifier tableName(String dataSource) {
        if (!dataSource.matches("[^.]+(\\.[^.]+)+")) {
            throw new PxfRuntimeException(String.format("'%s' is not an Iceberg table name.", dataSource),
                    "Use pxf://<namespace>.<table>?PROFILE=iceberg&SERVER=<server>.");
        }
        return TableIdentifier.parse(dataSource);
    }

    private static long parseSnapshotId(String value, Table table, TableIdentifier name) {
        try {
            long id = Long.parseLong(value.trim());
            if (table.snapshot(id) != null) {
                return id;
            }
        } catch (NumberFormatException ignored) {
            // reported below
        }
        throw new PxfRuntimeException(String.format("Iceberg table '%s' has no snapshot '%s'.", name, value));
    }

    private static long splitSize(Table table) {
        return PropertyUtil.propertyAsLong(table.properties(), TableProperties.SPLIT_SIZE, TableProperties.SPLIT_SIZE_DEFAULT);
    }
}
