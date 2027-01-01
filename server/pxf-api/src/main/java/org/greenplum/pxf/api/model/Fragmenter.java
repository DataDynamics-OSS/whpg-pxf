package org.greenplum.pxf.api.model;

import java.util.List;

public interface Fragmenter extends Plugin {
    /**
     * Gets the fragments of a given path (source name and location of each
     * fragment). Used to get fragments of data that could be read in parallel
     * from the different segments.
     *
     * @return list of data fragments
     * @throws RuntimeException if fragment list could not be retrieved
     */
    List<Fragment> getFragments() throws Exception;

    /**
     * Returns the version of the data that a query should read, for sources
     * that change while they are read. The coordinator asks for it once per
     * query and sends it to every segment, where it is available from
     * {@link RequestContext#getReadVersion()}. Without it each segment host
     * would decide on its own, and fragments of different versions would be
     * mixed in one result.
     *
     * @return the version, or null if the source has none
     */
    default String getReadVersion() throws Exception {
        return null;
    }

    /**
     * Default implementation of statistics for fragments. The default is:
     * <ul>
     * <li>number of fragments - as gathered by {@link #getFragments()}</li>
     * <li>first fragment size - 64MB</li>
     * <li>total size - number of fragments times first fragment size</li>
     * </ul>
     * Each fragmenter implementation can override this method to better match
     * its fragments stats.
     *
     * @return default statistics
     * @throws RuntimeException if statistics cannot be gathered
     */
    FragmentStats getFragmentStats() throws Exception;
}
