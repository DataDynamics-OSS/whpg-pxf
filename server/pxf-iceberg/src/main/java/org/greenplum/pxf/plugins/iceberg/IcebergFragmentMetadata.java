package org.greenplum.pxf.plugins.iceberg;

import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.greenplum.pxf.api.utilities.FragmentMetadata;

import java.util.Map;

/**
 * One piece of a data file to read. It stays inside the PXF process that
 * planned it, together with the table's temporary storage credentials, and
 * deliberately has no toString().
 */
@Getter
@RequiredArgsConstructor
class IcebergFragmentMetadata implements FragmentMetadata {
    private final Table table;
    private final Schema schema;
    private final FileScanTask task;
    private final Map<String, String> catalogProperties;
}
