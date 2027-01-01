package org.greenplum.pxf.plugins.iceberg;

import com.sun.net.httpserver.HttpServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.types.Types;
import org.greenplum.pxf.api.OneRow;
import org.greenplum.pxf.api.error.PxfRuntimeException;
import org.greenplum.pxf.api.io.DataType;
import org.greenplum.pxf.api.model.Fragment;
import org.greenplum.pxf.api.model.OutputFormat;
import org.greenplum.pxf.api.model.RequestContext;
import org.greenplum.pxf.api.utilities.ColumnDescriptor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IcebergReadTest {

    private static final Schema ORDERS = new Schema(
            optional(1, "id", Types.IntegerType.get()), optional(2, "region", Types.StringType.get()));
    private static final List<ColumnDescriptor> ORDERS_COLUMNS = Arrays.asList(
            column("id", 0, DataType.INTEGER), column("region", 1, DataType.TEXT));

    private InMemoryCatalog catalog;
    private IcebergCatalogs catalogs;
    private Configuration configuration;
    private int fileCount;

    @BeforeEach
    void setup() {
        catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("sales"));
        catalogs = new IcebergCatalogs(properties -> catalog);
        configuration = new Configuration(false);
        configuration.set("pxf.iceberg.catalog.uri", "http://catalog");
    }

    @Test
    void readsEveryRowOnceAcrossSegments() throws Exception {
        Table table = orders();
        for (int i = 0; i < 20; i++) {
            append(table, null, order(i, "R" + i));
        }
        List<Object> ids = new ArrayList<>();
        for (int segment = 0; segment < 3; segment++) {
            // each segment host plans independently
            List<Fragment> plan = plan(context(ORDERS_COLUMNS));
            for (int i = segment; i < plan.size(); i += 3) {
                read(context(ORDERS_COLUMNS), plan.get(i)).forEach(row -> ids.add(row.get(0)));
            }
        }
        ids.sort(null);
        assertEquals(java.util.stream.IntStream.range(0, 20).boxed().collect(Collectors.toList()), ids);
    }

    @Test
    void splitsLargeFilesWithoutLosingRows() throws Exception {
        Table table = orders();
        table.updateProperties().set("write.parquet.row-group-size-bytes", "2000")
                .set("write.parquet.row-group-check-min-record-count", "50").set("write.parquet.row-group-check-max-record-count", "50").commit();
        Record[] rows = new Record[3000];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = order(i, UUID.randomUUID().toString());
        }
        append(table, null, rows);
        List<Fragment> plan = plan(context(ORDERS_COLUMNS));
        assertTrue(plan.size() > 3, "splits: " + plan.size());
        assertEquals(3000, readAll(context(ORDERS_COLUMNS)).stream().map(r -> r.get(0)).distinct().count());
        assertEquals(3000, readAll(context(ORDERS_COLUMNS)).size());
    }

    @Test
    void appliesPositionAndEqualityDeletes() throws Exception {
        Table table = orders();
        DataFile file = append(table, null, order(1, "KR"), order(2, "US"), order(3, "JP"), order(4, "KR"));
        PositionDeleteWriter<Record> positions = new GenericFileWriterFactory.Builder(table).build()
                .newPositionDeleteWriter(output(table), table.spec(), null);
        try (PositionDeleteWriter<Record> w = positions) {
            w.write(PositionDelete.<Record>create().set(file.location(), 1L));
        }
        Schema key = table.schema().select("region");
        EqualityDeleteWriter<Record> equality = new GenericFileWriterFactory.Builder(table)
                .equalityFieldIds(new int[]{2}).equalityDeleteRowSchema(key).build()
                .newEqualityDeleteWriter(output(table), table.spec(), null);
        try (EqualityDeleteWriter<Record> w = equality) {
            GenericRecord row = GenericRecord.create(key);
            row.setField("region", "JP");
            w.write(row);
        }
        commit(table, positions.toDeleteFile(), equality.toDeleteFile());
        assertEquals(Arrays.asList(1, 4), ids(readAll(context(ORDERS_COLUMNS))));

        // the delete column is not part of the query
        List<ColumnDescriptor> onlyId = Arrays.asList(column("id", 0, DataType.INTEGER), column("region", 1, DataType.TEXT));
        onlyId.get(1).setProjected(false);
        List<List<Object>> rows = readAll(context(onlyId));
        assertEquals(Arrays.asList(1, 4), ids(rows));
        assertNull(rows.get(0).get(1));
    }

    @Test
    void followsSchemaEvolutionById() throws Exception {
        Table table = orders();
        append(table, null, order(1, "KR"));
        table.updateSchema().renameColumn("region", "area").addColumn("note", Types.StringType.get()).commit();
        List<ColumnDescriptor> columns = Arrays.asList(column("area", 0, DataType.TEXT), column("note", 1, DataType.TEXT), column("id", 2, DataType.BIGINT));
        assertEquals(Collections.singletonList(Arrays.asList("KR", null, 1L)), readAll(context(columns)));
    }

    @Test
    void widensIntegersToBigint() throws Exception {
        append(orders(), null, order(Integer.MIN_VALUE, "KR"), order(null, "US"));
        List<ColumnDescriptor> columns = Collections.singletonList(column("id", 0, DataType.BIGINT));
        // the database gets binary rows from an external table, and a missing value stays null
        assertEquals(Arrays.asList((long) Integer.MIN_VALUE, null), ids(readAll(context(columns))));
    }

    @Test
    void readsPartitionedTablesAndSkipsPartitions() throws Exception {
        PartitionSpec spec = PartitionSpec.builderFor(ORDERS).identity("region").build();
        Table table = catalog.createTable(TableIdentifier.of("sales", "orders"), ORDERS, spec);
        for (String region : Arrays.asList("KR", "US", "JP")) {
            Record row = order(1, region);
            PartitionKey key = new PartitionKey(spec, ORDERS);
            key.partition(new InternalRecordWrapper(ORDERS.asStruct()).wrap(row));
            append(table, key, row);
        }
        RequestContext context = context(ORDERS_COLUMNS);
        context.setFilterString("a1c25s2dUSo5"); // region = 'US'
        assertEquals(1, plan(context).size());
        assertEquals(Collections.singletonList(Arrays.asList(1, "US")), readAll(context));
    }

    @Test
    void readsTheRequestedSnapshot() throws Exception {
        Table table = orders();
        append(table, null, order(1, "KR"));
        long first = table.currentSnapshot().snapshotId();
        append(table, null, order(2, "US"));
        RequestContext context = context(ORDERS_COLUMNS);
        context.addOption("SNAPSHOT_ID", String.valueOf(first));
        assertEquals(Collections.singletonList(1), ids(readAll(context)));
        context.addOption("SNAPSHOT_ID", "42");
        assertTrue(assertThrows(PxfRuntimeException.class, () -> plan(context)).getMessage().contains("no snapshot '42'"));
    }

    @Test
    void readsTheVersionThatTheCoordinatorChose() throws Exception {
        Table table = orders();
        String empty = version(context(ORDERS_COLUMNS));
        append(table, null, order(1, "KR"));
        String first = version(context(ORDERS_COLUMNS));
        append(table, null, order(2, "US"));
        table.updateProperties().set("read.split.target-size", "1").commit();

        assertTrue(plan(pinned(ORDERS_COLUMNS, empty)).isEmpty());
        assertEquals(Collections.singletonList(1), ids(readAll(pinned(ORDERS_COLUMNS, first))));
        assertEquals(Arrays.asList(1, 2), ids(readAll(pinned(ORDERS_COLUMNS, version(context(ORDERS_COLUMNS))))));

        // the snapshot named by the table definition
        RequestContext named = context(ORDERS_COLUMNS);
        named.addOption("SNAPSHOT_ID", first.split(":")[0]);
        assertEquals(first, version(named));

        table.expireSnapshots().expireSnapshotId(Long.parseLong(first.split(":")[0])).commit();
        assertTrue(assertThrows(PxfRuntimeException.class, () -> plan(pinned(ORDERS_COLUMNS, first))).getMessage().contains("no longer exists"));
    }

    @Test
    void keepsTheChosenSchemaWhenColumnsChange() throws Exception {
        PartitionSpec spec = PartitionSpec.builderFor(ORDERS).identity("region").build();
        Table table = catalog.createTable(TableIdentifier.of("sales", "orders"), ORDERS, spec);
        for (String region : Arrays.asList("KR", "US")) {
            PartitionKey key = new PartitionKey(spec, ORDERS);
            key.partition(new InternalRecordWrapper(ORDERS.asStruct()).wrap(order(1, region)));
            append(table, key, order(1, region));
        }
        // no new snapshot, so the snapshot still has the old column names
        table.updateSchema().renameColumn("region", "area").addColumn("note", Types.StringType.get()).commit();
        List<ColumnDescriptor> columns = Arrays.asList(column("note", 0, DataType.TEXT), column("area", 1, DataType.TEXT));
        RequestContext context = pinned(columns, version(context(columns)));
        context.setFilterString("a1c25s2dUSo5"); // area = 'US'
        assertEquals(1, plan(context).size());
        assertEquals(Collections.singletonList(Arrays.asList(null, "US")), readAll(context));
        // another program renames it again before this host plans: the database filters the rows
        table.updateSchema().renameColumn("area", "zone").commit();
        assertEquals(Arrays.asList(Arrays.asList(null, "KR"), Arrays.asList(null, "US")), readAll(context).stream()
                .sorted(java.util.Comparator.comparing(row -> row.get(1).toString())).collect(Collectors.toList()));
    }

    @Test
    void refusesToChooseASnapshotPerHostUnlessAsked() {
        orders();
        RequestContext context = context(ORDERS_COLUMNS);
        context.addOption("SNAPSHOT_ID", "");
        PxfRuntimeException e = assertThrows(PxfRuntimeException.class, () -> plan(context));
        assertTrue(e.getMessage().contains("must say which snapshot"));
        assertTrue(e.getHint().contains("foreign table"));
    }

    @Test
    void writesSingleColumnsAsCsvLines() throws Exception {
        Schema schema = new Schema(optional(1, "t", Types.StringType.get()), optional(2, "y", Types.BinaryType.get()));
        Table table = catalog.createTable(TableIdentifier.of("sales", "orders"), schema);
        GenericRecord row = GenericRecord.create(schema);
        row.set(0, "a,\"b\"");
        row.set(1, ByteBuffer.wrap(new byte[]{1, 10}));
        append(table, null, row, GenericRecord.create(schema));
        for (Object[] expected : new Object[][]{{"t", DataType.TEXT, "\"a,\"\"b\"\"\""}, {"y", DataType.BYTEA, "\\x010a"}}) {
            RequestContext context = context(Collections.singletonList(column((String) expected[0], 0, (DataType) expected[1])));
            context.setOutputFormat(OutputFormat.TEXT);
            context.getGreenplumCSV().withValueOfNull("");
            assertEquals(Arrays.asList(expected[2], ""), ids(readAll(context)));
        }
    }

    @Test
    void readsEmptyTable() throws Exception {
        orders();
        assertTrue(plan(context(ORDERS_COLUMNS)).isEmpty());
    }

    @Test
    void convertsEveryType() throws Exception {
        Schema schema = new Schema(
                optional(1, "b", Types.BooleanType.get()), optional(2, "l", Types.LongType.get()), optional(3, "f", Types.FloatType.get()),
                optional(4, "d", Types.DoubleType.get()), optional(5, "n", Types.DecimalType.of(18, 8)), optional(6, "dt", Types.DateType.get()),
                optional(7, "tm", Types.TimeType.get()), optional(8, "ts", Types.TimestampType.withoutZone()), optional(9, "tz", Types.TimestampType.withZone()),
                optional(10, "u", Types.UUIDType.get()), optional(11, "y", Types.BinaryType.get()), optional(12, "x", Types.FixedType.ofLength(2)),
                optional(13, "a", Types.ListType.ofOptional(14, Types.StringType.get())), optional(15, "old", Types.DateType.get()));
        Table table = catalog.createTable(TableIdentifier.of("sales", "orders"), schema);
        UUID uuid = UUID.randomUUID();
        Object[] values = {true, 3000000000L, 1.5f, 2.25d, new BigDecimal("0.00000001"), LocalDate.of(2026, 1, 2), LocalTime.of(3, 4),
                LocalDateTime.of(2026, 1, 2, 3, 4, 5, 123456000), OffsetDateTime.parse("2026-01-02T03:04:05+09:00"), uuid,
                ByteBuffer.wrap(new byte[]{1, 2}), new byte[]{3, 4}, Arrays.asList("a,b", null, "c\"d"), LocalDate.of(-43, 3, 15)};
        GenericRecord row = GenericRecord.create(schema);
        for (int i = 0; i < values.length; i++) {
            row.set(i, values[i]);
        }
        append(table, null, row, GenericRecord.create(schema));
        DataType[] types = {DataType.BOOLEAN, DataType.BIGINT, DataType.REAL, DataType.FLOAT8, DataType.NUMERIC, DataType.DATE, DataType.TIME,
                DataType.TIMESTAMP, DataType.TIMESTAMP_WITH_TIME_ZONE, DataType.UUID, DataType.BYTEA, DataType.BYTEA, DataType.TEXTARRAY, DataType.DATE};
        List<ColumnDescriptor> columns = new ArrayList<>();
        for (int i = 0; i < types.length; i++) {
            columns.add(column(schema.columns().get(i).name(), i, types[i]));
        }
        List<List<Object>> rows = readAll(context(columns));
        List<Object> first = rows.get(0);
        assertArrayEquals(new byte[]{1, 2}, (byte[]) first.set(10, null));
        assertArrayEquals(new byte[]{3, 4}, (byte[]) first.set(11, null));
        assertEquals(Arrays.asList(true, 3000000000L, 1.5f, 2.25d, "0.00000001", "2026-01-02", "03:04", "2026-01-02 03:04:05.123456",
                "2026-01-01 18:04:05+00", uuid.toString(), null, null, "{\"a,b\",NULL,\"c\\\"d\"}", "0044-03-15 BC"), first);
        assertEquals(Collections.nCopies(types.length, null), rows.get(1));
    }

    @Test
    void rejectsMissingAndMismatchedColumns() {
        orders();
        assertTrue(assertThrows(PxfRuntimeException.class, () -> plan(context(Collections.singletonList(column("nope", 0, DataType.TEXT)))))
                .getMessage().contains("'nope' does not exist"));
        assertTrue(assertThrows(PxfRuntimeException.class, () -> plan(context(Collections.singletonList(column("id", 0, DataType.TEXT)))))
                .getMessage().contains("cannot be read as"));
    }

    @Test
    void explainsDeniedTablesAndLogsInAgainWhenTheTokenExpired() throws Exception {
        orders();
        AtomicInteger logins = new AtomicInteger();
        catalogs = new IcebergCatalogs(properties -> logins.incrementAndGet() > 1 ? catalog : new InMemoryCatalog() {
            @Override
            public Table loadTable(TableIdentifier identifier) {
                throw new NotAuthorizedException("expired");
            }
        });
        plan(context(ORDERS_COLUMNS));
        plan(context(ORDERS_COLUMNS));
        assertEquals(2, logins.get());

        catalogs = new IcebergCatalogs(properties -> new InMemoryCatalog() {
            @Override
            public Table loadTable(TableIdentifier identifier) {
                throw new ForbiddenException("no");
            }
        });
        assertTrue(assertThrows(PxfRuntimeException.class, () -> plan(context(ORDERS_COLUMNS))).getMessage().contains("denied access to table 'sales.orders'"));
    }

    @Test
    void refusesFragmentsPlannedWithAnotherIdentity() throws Exception {
        Table table = orders();
        append(table, null, order(1, "KR"));
        Fragment fragment = plan(context(ORDERS_COLUMNS)).get(0);
        configuration = new Configuration(configuration);
        configuration.set("pxf.iceberg.catalog.credential", "other:secret");
        assertThrows(IllegalStateException.class, () -> read(context(ORDERS_COLUMNS), fragment));
    }

    @Test
    void takesCatalogPropertiesOnlyFromTheServerConfiguration() {
        Map<String, String> properties = IcebergCatalogs.properties(configuration, "lake");
        assertEquals("http://catalog", properties.get("uri"));
        assertEquals("vended-credentials", properties.get("header.X-Iceberg-Access-Delegation"));
        assertThrows(PxfRuntimeException.class, () -> IcebergCatalogs.properties(new Configuration(false), "lake"));
    }

    // the real client: fails to link if dependency management downgrades its HTTP library
    @Test
    void talksToARestCatalog() throws Exception {
        List<String> requests = Collections.synchronizedList(new ArrayList<>());
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            requests.add(path + " " + exchange.getRequestHeaders().getFirst("X-Iceberg-Access-Delegation"));
            boolean denied = path.endsWith("/orders");
            byte[] body = (path.endsWith("/tokens") ? "{\"access_token\":\"t\",\"token_type\":\"bearer\",\"expires_in\":3600}"
                    : denied ? "{\"error\":{\"message\":\"no\",\"type\":\"ForbiddenException\",\"code\":403}}"
                    : "{\"defaults\":{},\"overrides\":{}}").getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(denied ? 403 : 200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        try {
            String uri = "http://127.0.0.1:" + server.getAddress().getPort();
            configuration.set("pxf.iceberg.catalog.uri", uri);
            configuration.set("pxf.iceberg.catalog.oauth2-server-uri", uri + "/tokens");
            configuration.set("pxf.iceberg.catalog.credential", "id:secret");
            catalogs = IcebergCatalogs.getInstance();
            assertTrue(assertThrows(PxfRuntimeException.class, () -> plan(context(ORDERS_COLUMNS))).getMessage().contains("denied access"));
            assertTrue(requests.contains("/v1/namespaces/sales/tables/orders vended-credentials"), requests.toString());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void createsAStorageClientFromVendedCredentials() {
        try (S3FileIO io = new S3FileIO()) {
            Map<String, String> properties = new HashMap<>(IcebergCatalogs.properties(configuration, "lake"));
            properties.putAll(Map.of("s3.endpoint", "http://127.0.0.1:1", "client.region", "us-east-1",
                    "s3.access-key-id", "key", "s3.secret-access-key", "secret", "s3.session-token", "token"));
            io.initialize(properties);
            assertEquals("s3", io.client().serviceName());
        }
    }

    // ---------- helpers ----------

    private Table orders() {
        return catalog.createTable(TableIdentifier.of("sales", "orders"), ORDERS);
    }

    private static Record order(Integer id, String region) {
        GenericRecord row = GenericRecord.create(ORDERS);
        row.setField("id", id);
        row.setField("region", region);
        return row;
    }

    private EncryptedOutputFile output(Table table) {
        return EncryptedFiles.plainAsEncryptedOutput(table.io().newOutputFile(table.location() + "/data/" + fileCount++ + ".parquet"));
    }

    private DataFile append(Table table, StructLike partition, Record... rows) throws Exception {
        DataWriter<Record> writer = new GenericFileWriterFactory.Builder(table).build().newDataWriter(output(table), table.spec(), partition);
        try (DataWriter<Record> w = writer) {
            for (Record row : rows) {
                w.write(row);
            }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        return writer.toDataFile();
    }

    private static void commit(Table table, DeleteFile... files) {
        RowDelta delta = table.newRowDelta();
        Arrays.stream(files).forEach(delta::addDeletes);
        delta.commit();
    }

    static ColumnDescriptor column(String name, int index, DataType type) {
        return new ColumnDescriptor(name, type.getOID(), index, type.name().toLowerCase(), null);
    }

    private RequestContext context(List<ColumnDescriptor> columns) {
        RequestContext context = new RequestContext();
        context.setConfiguration(configuration);
        context.setServerName("lake");
        context.setDataSource("sales.orders");
        context.setTupleDescription(columns);
        context.addOption("SNAPSHOT_ID", "latest");
        return context;
    }

    private List<Fragment> plan(RequestContext context) throws Exception {
        IcebergFragmenter fragmenter = new IcebergFragmenter(catalogs);
        fragmenter.setRequestContext(context);
        fragmenter.afterPropertiesSet();
        return fragmenter.getFragments();
    }

    private String version(RequestContext context) {
        IcebergFragmenter fragmenter = new IcebergFragmenter(catalogs);
        fragmenter.setRequestContext(context);
        fragmenter.afterPropertiesSet();
        return fragmenter.getReadVersion();
    }

    private RequestContext pinned(List<ColumnDescriptor> columns, String version) {
        RequestContext context = context(columns);
        context.setReadVersion(version);
        return context;
    }

    private List<List<Object>> read(RequestContext context, Fragment fragment) throws Exception {
        context.setFragmentMetadata(fragment.getMetadata());
        IcebergAccessor accessor = new IcebergAccessor();
        IcebergResolver resolver = new IcebergResolver();
        accessor.setRequestContext(context);
        resolver.setRequestContext(context);
        accessor.afterPropertiesSet();
        resolver.afterPropertiesSet();
        List<List<Object>> rows = new ArrayList<>();
        accessor.openForRead();
        for (OneRow row = accessor.readNextObject(); row != null; row = accessor.readNextObject()) {
            rows.add(resolver.getFields(row).stream().map(field -> field.val).collect(Collectors.toCollection(ArrayList::new)));
        }
        accessor.closeForRead();
        return rows;
    }

    private List<List<Object>> readAll(RequestContext context) throws Exception {
        List<List<Object>> rows = new ArrayList<>();
        for (Fragment fragment : plan(context)) {
            rows.addAll(read(context, fragment));
        }
        return rows;
    }

    private static List<Object> ids(List<List<Object>> rows) {
        return rows.stream().map(row -> row.get(0)).collect(Collectors.toList());
    }
}
