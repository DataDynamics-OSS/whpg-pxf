package org.greenplum.pxf.service.rest;

import org.apache.commons.lang3.StringUtils;
import org.greenplum.pxf.api.model.RequestContext;
import org.greenplum.pxf.service.RequestParser;
import org.greenplum.pxf.service.controller.ReadService;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import javax.servlet.http.HttpServletRequest;

/**
 * PXF REST endpoint that tells the coordinator which version of the data all
 * segments should read.
 */
@RestController
@RequestMapping("/pxf")
public class PxfReadVersionResource extends PxfBaseResource<String> {

    private final ReadService readService;

    /**
     * Creates a new instance of the resource with Request parser and read service implementation.
     *
     * @param parser      http request parser
     * @param readService read service implementation
     */
    public PxfReadVersionResource(RequestParser<MultiValueMap<String, String>> parser,
                                  ReadService readService) {
        super(RequestContext.RequestType.READ_BRIDGE, parser);
        this.readService = readService;
    }

    /**
     * REST endpoint for the version to read. It takes the headers of a read request.
     *
     * @param headers http headers from request that carry all parameters
     * @return the version, empty if the data source has none
     */
    @GetMapping(value = "/read-version", produces = MediaType.TEXT_PLAIN_VALUE)
    public ResponseEntity<String> readVersion(@RequestHeader MultiValueMap<String, String> headers,
                                              HttpServletRequest request) {
        return processRequest(headers, request);
    }

    @Override
    protected String produceResponse(RequestContext context, HttpServletRequest request) throws Exception {
        return StringUtils.defaultString(readService.getReadVersion(context));
    }
}
