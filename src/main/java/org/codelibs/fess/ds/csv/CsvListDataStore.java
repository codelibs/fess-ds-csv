/*
 * Copyright 2012-2025 CodeLibs Project and the Others.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied. See the License for the specific language
 * governing permissions and limitations under the License.
 */
package org.codelibs.fess.ds.csv;

import java.io.File;
import java.util.ArrayList;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.core.lang.StringUtil;
import org.codelibs.fess.Constants;
import org.codelibs.fess.crawler.client.CrawlerClientFactory;
import org.codelibs.fess.ds.callback.FileListIndexUpdateCallbackImpl;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.opensearch.client.BulkRejectedException;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.util.ComponentUtil;

import com.orangesignal.csv.CsvConfig;

/**
 * Enhanced CSV Data Store with multi-threading and automatic file cleanup.
 * Extends CsvDataStore with timestamp-based file filtering and processed file deletion.
 */
public class CsvListDataStore extends CsvDataStore {

    private static final Logger logger = LogManager.getLogger(CsvListDataStore.class);

    /** Parameter name for timestamp margin in milliseconds. */
    protected static final String TIMESTAMP_MARGIN = "timestamp_margin";

    /** Parameter name for deleting processed CSV files. */
    protected static final String DELETE_PROCESSED_FILE_PARAM = "delete_processed_file";

    /** Parameter name for ignoring data store exceptions. */
    protected static final String IGNORE_DATA_STORE_EXCEPTION_PARAM = "ignore_data_store_exception";

    /** Key of the holder that collects the processed files until their changes are in the index. */
    private static final String PROCESSED_FILES_PARAM = "csvlistdatastore.processed_files";

    /** Whether to delete processed CSV files. */
    public boolean deleteProcessedFile = true;

    /** Default timestamp margin for file filtering (10 seconds). */
    public long csvFileTimestampMargin = 10 * 1000L;

    /** Whether to ignore data store exceptions during processing. */
    public boolean ignoreDataStoreException = true;

    /**
     * Creates a new CSV List Data Store instance.
     */
    public CsvListDataStore() {
        super();
    }

    @Override
    protected String getName() {
        return this.getClass().getSimpleName();
    }

    @Override
    public void store(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams initParamMap) {
        try {
            super.store(dataConfig, callback, initParamMap);
        } finally {
            // a processed file is deleted, so a later crawl does not reach its documents although they are not removed
            if (isDeleteProcessedFile(initParamMap)) {
                final String value = initParamMap.getAsString(DELETE_OLD_DOCS_PARAM);
                if (StringUtil.isNotBlank(value) && !Constants.FALSE.equalsIgnoreCase(value)) {
                    logger.warn("{}={} is ignored because {} is enabled: a crawl reads only the new events.", DELETE_OLD_DOCS_PARAM, value,
                            DELETE_PROCESSED_FILE_PARAM);
                }
                initParamMap.put(DELETE_OLD_DOCS_PARAM, Constants.FALSE);
            }
        }
    }

    @Override
    protected boolean isCsvFile(final File parentFile, final String filename, final DataStoreParams paramMap) {
        if (super.isCsvFile(parentFile, filename, paramMap)) {
            final File file = new File(parentFile, filename);
            final long now = System.currentTimeMillis();
            return now - file.lastModified() > getTimestampMargin(paramMap);
        }
        return false;
    }

    /**
     * Gets the timestamp margin for file filtering.
     *
     * @param paramMap the data store parameters
     * @return the timestamp margin in milliseconds
     */
    protected long getTimestampMargin(final DataStoreParams paramMap) {
        final String value = paramMap.getAsString(TIMESTAMP_MARGIN);
        if (StringUtil.isNotBlank(value)) {
            try {
                return Long.parseLong(value);
            } catch (final NumberFormatException e) {
                logger.warn("Invalid {}.", TIMESTAMP_MARGIN, e);
            }
        }
        return csvFileTimestampMargin;
    }

    /**
     * Determines whether processed CSV files are deleted.
     *
     * @param paramMap the data store parameters
     * @return true if processed files should be deleted
     */
    protected boolean isDeleteProcessedFile(final DataStoreParams paramMap) {
        return getBooleanParam(paramMap, DELETE_PROCESSED_FILE_PARAM, deleteProcessedFile);
    }

    /**
     * Determines whether a DataStoreException during processing is ignored.
     *
     * @param paramMap the data store parameters
     * @return true if the exception should be ignored
     */
    protected boolean isIgnoreDataStoreException(final DataStoreParams paramMap) {
        return getBooleanParam(paramMap, IGNORE_DATA_STORE_EXCEPTION_PARAM, ignoreDataStoreException);
    }

    /**
     * Reads a boolean parameter, falling back to the given default when it is absent or blank.
     *
     * @param paramMap the data store parameters
     * @param key the parameter name
     * @param defaultValue the value to use when the parameter is not set
     * @return the resolved boolean value
     */
    protected boolean getBooleanParam(final DataStoreParams paramMap, final String key, final boolean defaultValue) {
        final String value = paramMap.getAsString(key);
        if (StringUtil.isBlank(value)) {
            return defaultValue;
        }
        return Boolean.parseBoolean(value);
    }

    @Override
    protected void storeData(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap) {
        int nThreads = 1;
        if (paramMap.containsKey(Constants.NUM_OF_THREADS)) {
            try {
                nThreads = Integer.parseInt(paramMap.getAsString(Constants.NUM_OF_THREADS, "1"));
            } catch (final NumberFormatException e) {
                logger.warn("{} is not int value.", Constants.NUM_OF_THREADS, e);
            }
        }
        final CrawlerClientFactory crawlerClientFactory = ComponentUtil.getCrawlerClientFactory();
        dataConfig.initializeClientFactory(() -> crawlerClientFactory);
        final ProcessedFiles processedFiles = new ProcessedFiles();
        paramMap.put(PROCESSED_FILES_PARAM, processedFiles);
        // an event is sent only once, so its document must not expire unless the data config sets time_to_live
        final boolean withoutDefaultExpires = isDeleteProcessedFile(paramMap) && dataConfig.getTimeToLive() == null;
        final String expiresField = ComponentUtil.getFessConfig().getIndexFieldExpires();
        if (withoutDefaultExpires) {
            defaultDataMap.remove(expiresField);
        }
        final FileListIndexUpdateCallbackImpl fileListIndexUpdateCallback;
        try {
            fileListIndexUpdateCallback = new FileListIndexUpdateCallbackImpl(callback, crawlerClientFactory, nThreads) {
                @Override
                protected void mergeResponseData(final Map<String, Object> dataMap, final Map<String, Object> responseDataMap) {
                    // the value of a script, which the transformer of the listed file overwrites
                    final Object expires = dataMap.get(expiresField);
                    super.mergeResponseData(dataMap, responseDataMap);
                    if (withoutDefaultExpires) {
                        dataMap.remove(expiresField);
                        if (expires != null) {
                            dataMap.put(expiresField, expires);
                        }
                    }
                }
            };
            super.storeData(dataConfig, fileListIndexUpdateCallback, paramMap, scriptMap, defaultDataMap);
        } catch (final Exception e) {
            throw new DataStoreException(e);
        }

        try {
            fileListIndexUpdateCallback.commit();
        } catch (final BulkRejectedException e) {
            // a document refused for its own content is refused again, so only an engine failure keeps the files
            deleteProcessedFiles(dataConfig, callback, processedFiles);
            throw new DataStoreException(e);
        } catch (final Exception e) {
            warnKeptFiles(processedFiles);
            throw new DataStoreException(e);
        }
        deleteProcessedFiles(dataConfig, callback, processedFiles);
    }

    private void deleteProcessedFiles(final DataConfig dataConfig, final IndexUpdateCallback callback,
            final ProcessedFiles processedFiles) {
        // a file is the only record of its changes: keep it for the next crawl if documents were not indexed
        if (callback.getFailure(dataConfig.getConfigId()) != null) {
            warnKeptFiles(processedFiles);
            return;
        }
        for (final ProcessedFile processed : processedFiles) {
            final File file = processed.file();
            if (file.lastModified() != processed.lastModified() || file.length() != processed.length()) {
                logger.warn("A processed file was changed during the crawl and is not deleted: {}", file.getAbsolutePath());
            } else {
                deleteCsvFile(file);
            }
        }
    }

    private void warnKeptFiles(final ProcessedFiles processedFiles) {
        if (!processedFiles.isEmpty()) {
            logger.warn("Processed files are not deleted because documents were not indexed: {}",
                    processedFiles.stream().map(ProcessedFile::file).toList());
        }
    }

    @Override
    protected void processCsv(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final CsvConfig csvConfig, final File csvFile,
            final long readInterval, final String csvFileEncoding, final boolean hasHeaderLine) {
        // the state before reading, to tell a file which is rewritten while it waits to be deleted
        final ProcessedFile processedFile = new ProcessedFile(csvFile, csvFile.lastModified(), csvFile.length());
        try {
            super.processCsv(dataConfig, callback, paramMap, scriptMap, defaultDataMap, csvConfig, csvFile, readInterval, csvFileEncoding,
                    hasHeaderLine);

            // a stopped crawl has not read the rest of the file
            if (alive && isDeleteProcessedFile(paramMap)) {
                // storeData() deletes the file once its changes are in the index
                if (paramMap.get(PROCESSED_FILES_PARAM) instanceof final ProcessedFiles processedFiles) {
                    processedFiles.add(processedFile);
                } else {
                    deleteCsvFile(csvFile);
                }
            }
        } catch (final DataStoreException e) {
            if (!isIgnoreDataStoreException(paramMap)) {
                throw e;
            }
            logger.error("Failed to process {}", csvFile.getAbsolutePath(), e);
            // rename csv file, or delete it if failed
            if (!csvFile.renameTo(new File(csvFile.getParent(), csvFile.getName() + ".txt")) && !csvFile.delete()) {
                logger.warn("Failed to delete {}", csvFile.getAbsolutePath());
            }
        }
    }

    /**
     * Deletes a processed file.
     *
     * @param csvFile the file to delete
     */
    protected void deleteCsvFile(final File csvFile) {
        if (!csvFile.delete()) {
            logger.warn("Failed to delete {}", csvFile.getAbsolutePath());
        }
    }

    /** A file which was read, with its state before that. */
    private record ProcessedFile(File file, long lastModified, long length) {
    }

    /** The files of one crawl that are to be deleted after it. */
    private static class ProcessedFiles extends ArrayList<ProcessedFile> {
        private static final long serialVersionUID = 1L;
    }
}
