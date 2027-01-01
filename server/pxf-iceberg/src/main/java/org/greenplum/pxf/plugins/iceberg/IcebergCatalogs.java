package org.greenplum.pxf.plugins.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import org.apache.iceberg.rest.RESTCatalog;
import org.greenplum.pxf.api.error.PxfRuntimeException;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Keeps one REST catalog client per distinct server configuration. Every
 * query still loads its table from the catalog, so the catalog authorizes
 * each query; only the HTTP client and its access token are reused.
 * <p>
 * Clients are never closed: closing one also closes the storage clients of
 * tables that running queries are still reading.
 */
class IcebergCatalogs {

    static final String PROPERTY_PREFIX = "pxf.iceberg.catalog.";

    private static final String DELEGATION_HEADER = "header.X-Iceberg-Access-Delegation";
    private static final IcebergCatalogs INSTANCE = new IcebergCatalogs(IcebergCatalogs::connect);

    private final Map<Map<String, String>, Catalog> catalogs = new ConcurrentHashMap<>();
    private final Function<Map<String, String>, Catalog> factory;

    IcebergCatalogs(Function<Map<String, String>, Catalog> factory) {
        this.factory = factory;
    }

    static IcebergCatalogs getInstance() {
        return INSTANCE;
    }

    /**
     * Collects the catalog properties of a server. They come only from the
     * server configuration files: nothing in the LOCATION of an external
     * table can point a query at another catalog or identity.
     */
    static Map<String, String> properties(Configuration configuration, String serverName) {
        Map<String, String> properties = new TreeMap<>();
        properties.put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO");
        properties.put(DELEGATION_HEADER, "vended-credentials");
        properties.put("rest.auth.type", "oauth2");
        // Iceberg's "apache" client needs the SDK's apache5-client module, which
        // does not exist for the SDK version that PXF shares with hadoop-aws
        properties.put("http-client.type", "urlconnection");
        // entry values are raw; get() expands variables
        for (Map.Entry<String, String> entry : configuration) {
            if (entry.getKey().startsWith(PROPERTY_PREFIX)) {
                properties.put(entry.getKey().substring(PROPERTY_PREFIX.length()), configuration.get(entry.getKey()));
            }
        }
        if (!properties.containsKey(CatalogProperties.URI)) {
            throw new PxfRuntimeException(
                    String.format("No Iceberg catalog is configured for server '%s'.", serverName),
                    String.format("Set %suri in a *-site.xml file in the server configuration directory.", PROPERTY_PREFIX));
        }
        return properties;
    }

    Table loadTable(Map<String, String> properties, TableIdentifier table) {
        Catalog catalog = catalogs.computeIfAbsent(properties, factory);
        try {
            try {
                return catalog.loadTable(table);
            } catch (NotAuthorizedException e) {
                // the access token expired and could not be renewed: log in again
                catalogs.remove(properties, catalog);
                return catalogs.computeIfAbsent(properties, factory).loadTable(table);
            }
        } catch (ForbiddenException e) {
            throw new PxfRuntimeException(
                    String.format("The Iceberg catalog denied access to table '%s'.", table),
                    "The catalog identity of this PXF server may lack the privilege, or the table may have row filters or column masks that direct file access cannot enforce.", e);
        } catch (NoSuchTableException e) {
            throw new PxfRuntimeException(String.format("Iceberg table '%s' does not exist.", table), e);
        }
    }

    private static Catalog connect(Map<String, String> properties) {
        RESTCatalog catalog = new RESTCatalog();
        catalog.initialize("pxf", properties);
        return catalog;
    }
}
