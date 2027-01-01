package org.greenplum.pxf.service.controller;

import org.greenplum.pxf.api.model.RequestContext;

import java.io.OutputStream;

/**
 * Service that reads data from external systems.
 */
public interface ReadService {

    /**
     * Reads data from the external system specified by the RequestContext.
     * The data is then written to the provided OutputStream.
     *
     * @param context      request context
     * @param outputStream output stream to write data to
     */
    void readData(RequestContext context, OutputStream outputStream);

    /**
     * Returns the version of the data that all segments should read.
     *
     * @param context request context
     * @return the version, or null if the data source has none
     * @throws Exception if the version cannot be determined
     */
    String getReadVersion(RequestContext context) throws Exception;
}
