package org.greenplum.pxf.plugins.iceberg;

import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.util.SnapshotUtil;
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
    private static final String LATEST = "latest";
    private static final long NO_SNAPSHOT = -1;

    // Not read.split.target-size of the table: that can change without a new
    // snapshot, and hosts that split files differently would lose rows.
    private static final long SPLIT_SIZE = TableProperties.SPLIT_SIZE_DEFAULT;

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

    /**
     * The snapshot and the schema to read. The schema is part of it because a
     * table can change its columns without a new snapshot.
     */
    @Override
    public String getReadVersion() {
        Table table = loadTable(IcebergCatalogs.properties(configuration, context.getServerName()));
        Long snapshotId = requestedSnapshot(table);
        if (snapshotId != null) {
            return version(snapshotId, SnapshotUtil.schemaFor(table, snapshotId));
        }
        return version(table.currentSnapshot() == null ? NO_SNAPSHOT : table.currentSnapshot().snapshotId(), table.schema());
    }

    private static String version(long snapshotId, Schema schema) {
        return snapshotId + ":" + schema.schemaId();
    }

    @Override
    public List<Fragment> getFragments() throws Exception {
        Map<String, String> properties = IcebergCatalogs.properties(configuration, context.getServerName());
        String version = context.getReadVersion();
        if (version == null && StringUtils.isBlank(context.getOption(SNAPSHOT_ID_OPTION))) {
            throw new PxfRuntimeException(
                    "An external table that reads an Iceberg table must say which snapshot to read.",
                    "Use a foreign table, for which the coordinator chooses the snapshot. Or add SNAPSHOT_ID=<id> to the LOCATION. "
                            + "SNAPSHOT_ID=latest is safe only if all segments are on one host or the table does not change during the query.");
        }
        Table table = loadTable(properties);

        TableScan scan = table.newScan();
        Schema schema;
        if (version != null) {
            String[] parts = version.split(":");
            long snapshotId = Long.parseLong(parts[0]);
            schema = table.schemas().get(Integer.parseInt(parts[1]));
            if (schema == null || snapshotId != NO_SNAPSHOT && table.snapshot(snapshotId) == null) {
                throw new PxfRuntimeException(String.format("The version of Iceberg table '%s' that this query reads no longer exists.",
                        context.getDataSource()), "Run the query again.");
            }
            if (snapshotId == NO_SNAPSHOT) {
                // the table had no data when the query started
                IcebergColumns.projection(context.getTupleDescription(), schema);
                return fragments;
            }
            scan = scan.useSnapshot(snapshotId);
        } else {
            Long snapshotId = requestedSnapshot(table);
            if (snapshotId != null) {
                scan = scan.useSnapshot(snapshotId);
            }
            schema = scan.schema();
        }
        // fails on missing columns and mismatched types before any file is read
        IcebergColumns.projection(context.getTupleDescription(), schema);

        if (context.hasFilter()) {
            scan = scan.filter(new IcebergFilterBuilder(context.getTupleDescription(), schema, table.schema())
                    .build(context.getFilterString()));
        }

        List<FileScanTask> splits = new ArrayList<>();
        // closing the splits closes the plan; the plan must not be closed twice
        try (CloseableIterable<FileScanTask> tasks = TableScanUtil.splitFiles(scan.planFiles(), SPLIT_SIZE)) {
            tasks.forEach(splits::add);
        }
        splits.sort(SPLIT_ORDER);

        for (FileScanTask split : splits) {
            if (split.file().format() != FileFormat.PARQUET) {
                throw new PxfRuntimeException(String.format(
                        "Iceberg table '%s' has %s data files; PXF reads only Parquet.", context.getDataSource(), split.file().format()));
            }
            fragments.add(new Fragment(split.file().location(),
                    new IcebergFragmentMetadata(table, schema, split, properties)));
        }
        LOG.debug("Planned {} splits for Iceberg table {} at snapshot {}", splits.size(), context.getDataSource(),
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

    private Table loadTable(Map<String, String> properties) {
        return catalogs.loadTable(properties, tableName(context.getDataSource()));
    }

    /**
     * @return the snapshot that the table definition names, or null for the latest
     */
    private Long requestedSnapshot(Table table) {
        String value = context.getOption(SNAPSHOT_ID_OPTION);
        if (StringUtils.isBlank(value) || LATEST.equalsIgnoreCase(value.trim())) {
            return null;
        }
        try {
            long id = Long.parseLong(value.trim());
            if (table.snapshot(id) != null) {
                return id;
            }
        } catch (NumberFormatException ignored) {
            // reported below
        }
        throw new PxfRuntimeException(String.format("Iceberg table '%s' has no snapshot '%s'.", context.getDataSource(), value));
    }
}
