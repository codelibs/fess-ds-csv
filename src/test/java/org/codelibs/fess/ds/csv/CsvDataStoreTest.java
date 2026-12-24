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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import org.codelibs.fess.util.ComponentUtil;

public class CsvDataStoreTest extends UnitDsTestCase {
    public CsvDataStore dataStore;

    @Override
    protected String prepareConfigFile() {
        return "test_app.xml";
    }

    @Override
    protected boolean isSuppressTestCaseTransaction() {
        return true;
    }

    @Override
    public void setUp(TestInfo testInfo) throws Exception {
        super.setUp(testInfo);
        dataStore = new CsvDataStore();
    }

    @Override
    public void tearDown(TestInfo testInfo) throws Exception {
        ComponentUtil.setFessConfig(null);
        super.tearDown(testInfo);
    }

    @Test
    public void test_getName() {
        assertEquals("CsvDataStore", dataStore.getName());
    }

    @Test
    public void test_getCsvFileList_with_files_param() {
        // Create temporary CSV files
        java.io.File tempDir = new java.io.File(System.getProperty("java.io.tmpdir"));
        java.io.File csvFile1 = new java.io.File(tempDir, "test1.csv");
        java.io.File csvFile2 = new java.io.File(tempDir, "test2.csv");

        try {
            csvFile1.createNewFile();
            csvFile2.createNewFile();

            org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
            paramMap.put("files", csvFile1.getAbsolutePath() + "," + csvFile2.getAbsolutePath());

            java.util.List<java.io.File> result = dataStore.getCsvFileList(paramMap);

            assertEquals(2, result.size());
            assertTrue(result.contains(csvFile1));
            assertTrue(result.contains(csvFile2));
        } catch (Exception e) {
            fail("Test failed: " + e.getMessage());
        } finally {
            csvFile1.delete();
            csvFile2.delete();
        }
    }

    @Test
    public void test_getCsvFileList_with_directories_param() {
        // Create temporary directory with CSV files
        java.io.File tempDir = new java.io.File(System.getProperty("java.io.tmpdir"), "csv_test_dir");
        tempDir.mkdir();

        java.io.File csvFile = new java.io.File(tempDir, "test.csv");
        java.io.File tsvFile = new java.io.File(tempDir, "test.tsv");
        java.io.File txtFile = new java.io.File(tempDir, "test.txt");

        try {
            csvFile.createNewFile();
            tsvFile.createNewFile();
            txtFile.createNewFile();

            org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
            paramMap.put("directories", tempDir.getAbsolutePath());

            java.util.List<java.io.File> result = dataStore.getCsvFileList(paramMap);

            assertEquals(2, result.size());
            assertTrue(result.stream().anyMatch(f -> f.getName().equals("test.csv")));
            assertTrue(result.stream().anyMatch(f -> f.getName().equals("test.tsv")));
            assertFalse(result.stream().anyMatch(f -> f.getName().equals("test.txt")));
        } catch (Exception e) {
            fail("Test failed: " + e.getMessage());
        } finally {
            csvFile.delete();
            tsvFile.delete();
            txtFile.delete();
            tempDir.delete();
        }
    }

    @Test
    public void test_getCsvFileList_empty_params() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();

        try {
            dataStore.getCsvFileList(paramMap);
            fail("Should throw DataStoreException");
        } catch (org.codelibs.fess.exception.DataStoreException e) {
            assertTrue(e.getMessage().contains("files") && e.getMessage().contains("directories"));
        }
    }

    @Test
    public void test_isCsvFile() {
        java.io.File parentDir = new java.io.File(System.getProperty("java.io.tmpdir"));
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();

        assertTrue(dataStore.isCsvFile(parentDir, "test.csv", paramMap));
        assertTrue(dataStore.isCsvFile(parentDir, "test.tsv", paramMap));
        assertTrue(dataStore.isCsvFile(parentDir, "TEST.CSV", paramMap));
        assertFalse(dataStore.isCsvFile(parentDir, "test.txt", paramMap));
        assertFalse(dataStore.isCsvFile(parentDir, "test.xlsx", paramMap));
    }

    @Test
    public void test_getCsvFileEncoding_default() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();

        assertEquals("UTF-8", dataStore.getCsvFileEncoding(paramMap));
    }

    @Test
    public void test_getCsvFileEncoding_custom() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("file_encoding", "Shift_JIS");

        assertEquals("Shift_JIS", dataStore.getCsvFileEncoding(paramMap));
    }

    @Test
    public void test_hasHeaderLine_default() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();

        assertFalse(dataStore.hasHeaderLine(paramMap));
    }

    @Test
    public void test_hasHeaderLine_true() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("has_header_line", "true");

        assertTrue(dataStore.hasHeaderLine(paramMap));
    }

    @Test
    public void test_hasHeaderLine_false() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("has_header_line", "false");

        assertFalse(dataStore.hasHeaderLine(paramMap));
    }

    @Test
    public void test_buildCsvConfig_default() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertNotNull(config);
    }

    @Test
    public void test_buildCsvConfig_custom_separator() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("separator_character", "\\t");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertEquals('\t', config.getSeparator());
    }

    @Test
    public void test_buildCsvConfig_custom_quote() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("quote_character", "'");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertEquals('\'', config.getQuote());
    }

    @Test
    public void test_buildCsvConfig_custom_escape() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("escape_character", "\\");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertEquals('\\', config.getEscape());
    }

    @Test
    public void test_buildCsvConfig_skip_lines() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("skip_lines", "2");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertEquals(2, config.getSkipLines());
    }

    @Test
    public void test_buildCsvConfig_ignore_empty_lines() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("ignore_empty_lines", "true");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertTrue(config.isIgnoreEmptyLines());
    }

    @Test
    public void test_buildCsvConfig_ignore_leading_whitespaces() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("ignore_leading_whitespaces", "true");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertTrue(config.isIgnoreLeadingWhitespaces());
    }

    @Test
    public void test_buildCsvConfig_ignore_trailing_whitespaces() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("ignore_trailing_whitespaces", "true");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertTrue(config.isIgnoreTrailingWhitespaces());
    }

    @Test
    public void test_getCsvFileList_with_test_resources() {
        java.io.File testResourcesDir = new java.io.File("src/test/resources");
        if (!testResourcesDir.exists()) {
            return;
        }

        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("directories", testResourcesDir.getAbsolutePath());

        java.util.List<java.io.File> result = dataStore.getCsvFileList(paramMap);

        assertTrue(result.size() > 0);
        assertTrue(result.stream().anyMatch(f -> f.getName().endsWith(".csv") || f.getName().endsWith(".tsv")));
    }

    @Test
    public void test_buildCsvConfig_null_string() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("null_string", "NULL");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertEquals("NULL", config.getNullString());
    }

    @Test
    public void test_buildCsvConfig_break_string() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("break_string", "\\n");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertEquals("\\n", config.getBreakString());
    }

    @Test
    public void test_buildCsvConfig_quote_disabled() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("quote_disabled", "true");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertTrue(config.isQuoteDisabled());
    }

    @Test
    public void test_buildCsvConfig_escape_disabled() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("escape_disabled", "true");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertTrue(config.isEscapeDisabled());
    }

    @Test
    public void test_buildCsvConfig_ignore_line_patterns() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("ignore_line_patterns", "^#.*");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertNotNull(config.getIgnoreLinePatterns());
    }

    private java.util.List<java.util.List<String>> readRows(final String csv, final com.orangesignal.csv.CsvConfig config)
            throws Exception {
        final java.util.List<java.util.List<String>> rows = new java.util.ArrayList<>();
        try (com.orangesignal.csv.CsvReader reader = new com.orangesignal.csv.CsvReader(new java.io.StringReader(csv), config)) {
            java.util.List<String> row;
            while ((row = reader.readValues()) != null) {
                rows.add(row);
            }
        }
        return rows;
    }

    @Test
    public void test_buildCsvConfig_ignore_line_patterns_with_ignore_empty_lines() throws Exception {
        // orangesignal-csv stops reading at an empty line that follows an ignored line when both options are on,
        // so every row after a comment line and a blank line was lost without any message
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("ignore_line_patterns", "^#.*");
        paramMap.put("ignore_empty_lines", "true");

        final com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        final String csv = "#comment\n\nid,name\n1,a\n   \n#more\n\n2,b\n\n";
        assertEquals(java.util.List.of(java.util.List.of("id", "name"), java.util.List.of("1", "a"), java.util.List.of("2", "b")),
                readRows(csv, config));
    }

    @Test
    public void test_buildCsvConfig_ignore_line_patterns_alone_keeps_empty_lines() throws Exception {
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("ignore_line_patterns", "^#.*");

        final com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertFalse(config.isIgnoreEmptyLines());
        assertEquals(java.util.List.of(java.util.List.of("id", "name"), java.util.List.of(""), java.util.List.of("1", "a")),
                readRows("#comment\nid,name\n\n1,a", config));
    }

    @Test
    public void test_buildCsvConfig_ignore_empty_lines_alone_is_unchanged() throws Exception {
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("ignore_empty_lines", "true");

        final com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertTrue(config.isIgnoreEmptyLines());
        assertNull(config.getIgnoreLinePatterns());
    }

    @Test
    public void test_getCsvFileList_nonexistent_directory() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("directories", "/nonexistent/directory");

        java.util.List<java.io.File> result = dataStore.getCsvFileList(paramMap);

        assertEquals(0, result.size());
    }

    @Test
    public void test_getCsvFileList_nonexistent_file() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("files", "/nonexistent/file.csv");

        java.util.List<java.io.File> result = dataStore.getCsvFileList(paramMap);

        assertEquals(0, result.size());
    }

    @Test
    public void test_buildCsvConfig_multiple_parameters() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("separator_character", "\\t");
        paramMap.put("quote_character", "'");
        paramMap.put("skip_lines", "1");
        paramMap.put("ignore_empty_lines", "true");
        paramMap.put("ignore_leading_whitespaces", "true");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertEquals('\t', config.getSeparator());
        assertEquals('\'', config.getQuote());
        assertEquals(1, config.getSkipLines());
        assertTrue(config.isIgnoreEmptyLines());
        assertTrue(config.isIgnoreLeadingWhitespaces());
    }

    @Test
    public void test_buildCsvConfig_invalid_skip_lines() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("skip_lines", "not_a_number");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertNotNull(config);
        assertEquals(0, config.getSkipLines());
    }

    @Test
    public void test_buildCsvConfig_invalid_separator() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("separator_character", "");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertNotNull(config);
    }

    @Test
    public void test_buildCsvConfig_invalid_quote() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("quote_character", "");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertNotNull(config);
    }

    @Test
    public void test_buildCsvConfig_invalid_escape() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("escape_character", "");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertNotNull(config);
    }

    @Test
    public void test_buildCsvConfig_invalid_quote_disabled() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("quote_disabled", "not_boolean");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertNotNull(config);
    }

    @Test
    public void test_buildCsvConfig_invalid_escape_disabled() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("escape_disabled", "not_boolean");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertNotNull(config);
    }

    @Test
    public void test_buildCsvConfig_invalid_ignore_leading_whitespaces() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("ignore_leading_whitespaces", "not_boolean");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertNotNull(config);
    }

    @Test
    public void test_buildCsvConfig_invalid_ignore_trailing_whitespaces() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("ignore_trailing_whitespaces", "not_boolean");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertNotNull(config);
    }

    @Test
    public void test_buildCsvConfig_invalid_ignore_empty_lines() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("ignore_empty_lines", "not_boolean");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertNotNull(config);
    }

    @Test
    public void test_hasHeaderLine_invalid_value() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("has_header_line", "invalid_boolean");

        assertFalse(dataStore.hasHeaderLine(paramMap));
    }

    @Test
    public void test_getCsvFileList_with_real_test_resources() {
        java.io.File testResourcesDir = new java.io.File("src/test/resources");
        if (!testResourcesDir.exists()) {
            return;
        }

        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("directories", testResourcesDir.getAbsolutePath());

        java.util.List<java.io.File> result = dataStore.getCsvFileList(paramMap);

        assertTrue(result.size() >= 3);
        boolean foundCsv = false;
        boolean foundTsv = false;
        for (java.io.File file : result) {
            if (file.getName().endsWith(".csv")) {
                foundCsv = true;
            }
            if (file.getName().endsWith(".tsv")) {
                foundTsv = true;
            }
        }
        assertTrue(foundCsv);
        assertTrue(foundTsv);
    }

    @Test
    public void test_getCsvFileList_multiple_directories() {
        java.io.File tempDir1 = new java.io.File(System.getProperty("java.io.tmpdir"), "csv_test_dir1");
        java.io.File tempDir2 = new java.io.File(System.getProperty("java.io.tmpdir"), "csv_test_dir2");
        tempDir1.mkdir();
        tempDir2.mkdir();

        java.io.File csvFile1 = new java.io.File(tempDir1, "test1.csv");
        java.io.File csvFile2 = new java.io.File(tempDir2, "test2.csv");

        try {
            csvFile1.createNewFile();
            csvFile2.createNewFile();

            org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
            paramMap.put("directories", tempDir1.getAbsolutePath() + "," + tempDir2.getAbsolutePath());

            java.util.List<java.io.File> result = dataStore.getCsvFileList(paramMap);

            assertEquals(2, result.size());
        } catch (Exception e) {
            fail("Test failed: " + e.getMessage());
        } finally {
            csvFile1.delete();
            csvFile2.delete();
            tempDir1.delete();
            tempDir2.delete();
        }
    }

    @Test
    public void test_getCsvFileList_mixed_csv_and_tsv() {
        java.io.File tempDir = new java.io.File(System.getProperty("java.io.tmpdir"), "csv_mixed_test");
        tempDir.mkdir();

        java.io.File csvFile = new java.io.File(tempDir, "data.csv");
        java.io.File tsvFile = new java.io.File(tempDir, "data.tsv");
        java.io.File txtFile = new java.io.File(tempDir, "data.txt");

        try {
            csvFile.createNewFile();
            tsvFile.createNewFile();
            txtFile.createNewFile();

            org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
            paramMap.put("directories", tempDir.getAbsolutePath());

            java.util.List<java.io.File> result = dataStore.getCsvFileList(paramMap);

            assertEquals(2, result.size());
        } catch (Exception e) {
            fail("Test failed: " + e.getMessage());
        } finally {
            csvFile.delete();
            tsvFile.delete();
            txtFile.delete();
            tempDir.delete();
        }
    }

    @Test
    public void test_getCsvFileList_files_sorting_by_modified_time() {
        java.io.File tempDir = new java.io.File(System.getProperty("java.io.tmpdir"), "csv_sort_test");
        tempDir.mkdir();

        java.io.File csvFile1 = new java.io.File(tempDir, "file1.csv");
        java.io.File csvFile2 = new java.io.File(tempDir, "file2.csv");
        java.io.File csvFile3 = new java.io.File(tempDir, "file3.csv");

        try {
            csvFile1.createNewFile();
            csvFile1.setLastModified(System.currentTimeMillis() - 3000);

            Thread.sleep(100);

            csvFile2.createNewFile();
            csvFile2.setLastModified(System.currentTimeMillis() - 2000);

            Thread.sleep(100);

            csvFile3.createNewFile();
            csvFile3.setLastModified(System.currentTimeMillis() - 1000);

            org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
            paramMap.put("directories", tempDir.getAbsolutePath());

            java.util.List<java.io.File> result = dataStore.getCsvFileList(paramMap);

            assertEquals(3, result.size());
            assertTrue(result.get(0).lastModified() <= result.get(1).lastModified());
            assertTrue(result.get(1).lastModified() <= result.get(2).lastModified());
        } catch (Exception e) {
            fail("Test failed: " + e.getMessage());
        } finally {
            csvFile1.delete();
            csvFile2.delete();
            csvFile3.delete();
            tempDir.delete();
        }
    }

    @Test
    public void test_isCsvFile_various_extensions() {
        java.io.File parentDir = new java.io.File(System.getProperty("java.io.tmpdir"));
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();

        assertTrue(dataStore.isCsvFile(parentDir, "data.csv", paramMap));
        assertTrue(dataStore.isCsvFile(parentDir, "data.tsv", paramMap));
        assertTrue(dataStore.isCsvFile(parentDir, "DATA.CSV", paramMap));
        assertTrue(dataStore.isCsvFile(parentDir, "DATA.TSV", paramMap));
        assertTrue(dataStore.isCsvFile(parentDir, "file.CSV", paramMap));
        assertFalse(dataStore.isCsvFile(parentDir, "file.txt", paramMap));
        assertFalse(dataStore.isCsvFile(parentDir, "file.xls", paramMap));
        assertFalse(dataStore.isCsvFile(parentDir, "file.xlsx", paramMap));
        assertFalse(dataStore.isCsvFile(parentDir, "file.json", paramMap));
        assertFalse(dataStore.isCsvFile(parentDir, "file.xml", paramMap));
        assertFalse(dataStore.isCsvFile(parentDir, "file", paramMap));
    }

    @Test
    public void test_getCsvFileEncoding_various_encodings() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();

        paramMap.put("file_encoding", "UTF-8");
        assertEquals("UTF-8", dataStore.getCsvFileEncoding(paramMap));

        paramMap.put("file_encoding", "Shift_JIS");
        assertEquals("Shift_JIS", dataStore.getCsvFileEncoding(paramMap));

        paramMap.put("file_encoding", "Windows-31J");
        assertEquals("Windows-31J", dataStore.getCsvFileEncoding(paramMap));

        paramMap.put("file_encoding", "EUC-JP");
        assertEquals("EUC-JP", dataStore.getCsvFileEncoding(paramMap));

        paramMap.put("file_encoding", "ISO-8859-1");
        assertEquals("ISO-8859-1", dataStore.getCsvFileEncoding(paramMap));
    }

    @Test
    public void test_buildCsvConfig_with_special_characters() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("separator_character", "|");
        paramMap.put("quote_character", "'");
        paramMap.put("escape_character", "/");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertEquals('|', config.getSeparator());
        assertEquals('\'', config.getQuote());
        assertEquals('/', config.getEscape());
    }

    @Test
    public void test_buildCsvConfig_comprehensive() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("separator_character", ";");
        paramMap.put("quote_character", "'");
        paramMap.put("escape_character", "\\");
        paramMap.put("skip_lines", "3");
        paramMap.put("ignore_empty_lines", "true");
        paramMap.put("ignore_leading_whitespaces", "true");
        paramMap.put("ignore_trailing_whitespaces", "true");
        paramMap.put("quote_disabled", "false");
        paramMap.put("escape_disabled", "false");
        paramMap.put("null_string", "N/A");
        paramMap.put("break_string", "<br>");
        paramMap.put("ignore_line_patterns", "^#.*|^//.*");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertEquals(';', config.getSeparator());
        assertEquals('\'', config.getQuote());
        assertEquals('\\', config.getEscape());
        assertEquals(3, config.getSkipLines());
        // folded into the line patterns, see test_buildCsvConfig_ignore_line_patterns_with_ignore_empty_lines
        assertFalse(config.isIgnoreEmptyLines());
        assertTrue(config.isIgnoreLeadingWhitespaces());
        assertTrue(config.isIgnoreTrailingWhitespaces());
        assertFalse(config.isQuoteDisabled());
        assertFalse(config.isEscapeDisabled());
        assertEquals("N/A", config.getNullString());
        assertEquals("<br>", config.getBreakString());
        assertNotNull(config.getIgnoreLinePatterns());
    }

    @Test
    public void test_csvFileSuffixs_default() {
        assertNotNull(dataStore.csvFileSuffixs);
        assertEquals(2, dataStore.csvFileSuffixs.length);
        assertEquals(".csv", dataStore.csvFileSuffixs[0]);
        assertEquals(".tsv", dataStore.csvFileSuffixs[1]);
    }

    @Test
    public void test_getName_not_null() {
        assertNotNull(dataStore.getName());
        assertFalse(dataStore.getName().isEmpty());
    }

    @Test
    public void test_getCsvFileList_with_multiple_files() {
        java.io.File tempDir = new java.io.File(System.getProperty("java.io.tmpdir"));
        java.io.File csvFile1 = new java.io.File(tempDir, "multi_test1.csv");
        java.io.File csvFile2 = new java.io.File(tempDir, "multi_test2.csv");
        java.io.File csvFile3 = new java.io.File(tempDir, "multi_test3.csv");

        try {
            csvFile1.createNewFile();
            csvFile2.createNewFile();
            csvFile3.createNewFile();

            org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
            paramMap.put("files", csvFile1.getAbsolutePath() + "," + csvFile2.getAbsolutePath() + "," + csvFile3.getAbsolutePath());

            java.util.List<java.io.File> result = dataStore.getCsvFileList(paramMap);

            assertEquals(3, result.size());
            assertTrue(result.contains(csvFile1));
            assertTrue(result.contains(csvFile2));
            assertTrue(result.contains(csvFile3));
        } catch (Exception e) {
            fail("Test failed: " + e.getMessage());
        } finally {
            csvFile1.delete();
            csvFile2.delete();
            csvFile3.delete();
        }
    }

    @Test
    public void test_buildCsvConfig_empty_values() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("separator_character", "");
        paramMap.put("quote_character", "");
        paramMap.put("escape_character", "");
        paramMap.put("skip_lines", "");
        paramMap.put("ignore_empty_lines", "");

        com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertNotNull(config);
    }

    @Test
    public void test_hasHeaderLine_case_variations() {
        org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();

        paramMap.put("has_header_line", "TRUE");
        assertTrue(dataStore.hasHeaderLine(paramMap));

        paramMap.put("has_header_line", "True");
        assertTrue(dataStore.hasHeaderLine(paramMap));

        paramMap.put("has_header_line", "FALSE");
        assertFalse(dataStore.hasHeaderLine(paramMap));

        paramMap.put("has_header_line", "False");
        assertFalse(dataStore.hasHeaderLine(paramMap));
    }

    @Test
    public void test_getCsvFileList_sorting_beyond_int_overflow_threshold() {
        // A long millisecond difference above Integer.MAX_VALUE (~24.8 days) wraps when cast to int,
        // which silently reverses the comparison. Spread the files far enough apart to hit that.
        // 30-day steps are chosen deliberately: (int) 2_592_000_000L is -1_702_967_296, so the
        // old comparator inverted every adjacent comparison and could not return sorted output.
        // (Which wrong order it produced depended on File.listFiles() order, because a
        // sign-flipping comparator also breaks transitivity.) Not every spread exposes the bug -
        // 100- and 300-day gaps happen to wrap back to the correct sign and would make this
        // test vacuous.
        final java.io.File tempDir = new java.io.File(System.getProperty("java.io.tmpdir"), "csv_overflow_sort_test_" + System.nanoTime());
        tempDir.mkdirs();

        final long day = 24L * 60L * 60L * 1000L;
        final long base = System.currentTimeMillis() - 100L * day;
        final java.io.File oldest = new java.io.File(tempDir, "oldest.csv");
        final java.io.File middle = new java.io.File(tempDir, "middle.csv");
        final java.io.File newest = new java.io.File(tempDir, "newest.csv");

        try {
            oldest.createNewFile();
            middle.createNewFile();
            newest.createNewFile();
            oldest.setLastModified(base);
            middle.setLastModified(base + 30L * day);
            newest.setLastModified(base + 60L * day);

            final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
            paramMap.put("directories", tempDir.getAbsolutePath());

            final java.util.List<java.io.File> result = dataStore.getCsvFileList(paramMap);

            assertEquals(3, result.size());
            assertEquals("oldest.csv", result.get(0).getName());
            assertEquals("middle.csv", result.get(1).getName());
            assertEquals("newest.csv", result.get(2).getName());
        } catch (final java.io.IOException e) {
            fail("Failed to prepare test files: " + e.getMessage());
        } finally {
            oldest.delete();
            middle.delete();
            newest.delete();
            tempDir.delete();
        }
    }

    /** Parses the given CSV text with the config produced by buildCsvConfig and returns the rows. */
    private java.util.List<java.util.List<String>> parseWith(final org.codelibs.fess.entity.DataStoreParams paramMap, final String csv)
            throws Exception {
        final com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);
        final java.util.List<java.util.List<String>> rows = new java.util.ArrayList<>();
        try (com.orangesignal.csv.CsvReader reader = new com.orangesignal.csv.CsvReader(new java.io.StringReader(csv), config)) {
            java.util.List<String> row;
            while ((row = reader.readValues()) != null) {
                if (row.size() == 1 && row.get(0).isEmpty()) {
                    continue; // trailing empty record at EOF
                }
                rows.add(row);
            }
        }
        return rows;
    }

    @Test
    public void test_buildCsvConfig_defaults_to_rfc4180_quoting() throws Exception {
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();

        final java.util.List<java.util.List<String>> rows = parseWith(paramMap, "1,\"a,b\",x\n");

        assertEquals(1, rows.size());
        assertEquals(3, rows.get(0).size());
        assertEquals("1", rows.get(0).get(0));
        assertEquals("a,b", rows.get(0).get(1));
        assertEquals("x", rows.get(0).get(2));
    }

    @Test
    public void test_buildCsvConfig_defaults_keep_quoted_line_breaks_in_one_record() throws Exception {
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();

        final java.util.List<java.util.List<String>> rows = parseWith(paramMap, "1,\"l1\nl2\",x\n");

        assertEquals(1, rows.size());
        assertEquals(3, rows.get(0).size());
        assertEquals("l1\nl2", rows.get(0).get(1));
    }

    @Test
    public void test_buildCsvConfig_defaults_unescape_doubled_quotes() throws Exception {
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();

        final java.util.List<java.util.List<String>> rows = parseWith(paramMap, "1,\"say \"\"hi\"\"\",x\n");

        assertEquals(1, rows.size());
        assertEquals("say \"hi\"", rows.get(0).get(1));
    }

    @Test
    public void test_buildCsvConfig_defaults_strip_surrounding_quotes() throws Exception {
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();

        final java.util.List<java.util.List<String>> rows = parseWith(paramMap, "\"1\",\"abc\",\"x\"\n");

        assertEquals(java.util.List.of("1", "abc", "x"), rows.get(0));
    }

    @Test
    public void test_buildCsvConfig_defaults_leave_unquoted_values_untouched() throws Exception {
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();

        // Values that are not quoted must parse exactly as before this change.
        assertEquals(java.util.List.of("1", "say \"hi\" now", "x"), parseWith(paramMap, "1,say \"hi\" now,x\n").get(0));
        assertEquals(java.util.List.of("1", "abc\"", "x"), parseWith(paramMap, "1,abc\",x\n").get(0));
        assertEquals(java.util.List.of("1", "C:\\path\\to", "x"), parseWith(paramMap, "1,C:\\path\\to,x\n").get(0));
        assertEquals(java.util.List.of("1", "", "x"), parseWith(paramMap, "1,,x\n").get(0));
        assertEquals(java.util.List.of("1", "山田太郎", "営業部"), parseWith(paramMap, "1,山田太郎,営業部\n").get(0));
    }

    @Test
    public void test_buildCsvConfig_explicit_quote_disabled_still_wins() throws Exception {
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("quote_disabled", "true");

        // With quoting explicitly disabled the quoted comma splits the field, as before.
        final java.util.List<java.util.List<String>> rows = parseWith(paramMap, "1,\"a,b\",x\n");

        assertEquals(java.util.List.of("1", "\"a", "b\"", "x"), rows.get(0));
    }

    @Test
    public void test_buildCsvConfig_quote_disabled_restores_previous_parsing_exactly() throws Exception {
        // quote_disabled=true is the documented way back to the old behaviour. Escaping must be
        // disabled along with it, or the quote character swallows the following separator and
        // produces a third parse that matches neither the old nor the RFC 4180 result.
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("quote_disabled", "true");

        assertEquals(java.util.List.of("1", "\"say \"\"hi\"\"\"", "x"), parseWith(paramMap, "1,\"say \"\"hi\"\"\",x\n").get(0));
        assertEquals(java.util.List.of("1", "say \"hi\" now", "x"), parseWith(paramMap, "1,say \"hi\" now,x\n").get(0));
    }

    @Test
    public void test_buildCsvConfig_explicit_escape_disabled_still_wins() throws Exception {
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("escape_disabled", "true");

        final com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertTrue(config.isEscapeDisabled());
        assertFalse(config.isQuoteDisabled());
    }

    @Test
    public void test_buildCsvConfig_explicit_escape_character_still_wins() throws Exception {
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("escape_character", "\\");

        final com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertEquals('\\', config.getEscape());
    }

    @Test
    public void test_buildCsvConfig_escape_follows_custom_quote_character() throws Exception {
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("quote_character", "'");

        final com.orangesignal.csv.CsvConfig config = dataStore.buildCsvConfig(paramMap);

        assertEquals('\'', config.getQuote());
        assertEquals('\'', config.getEscape());
    }

    @Test
    public void test_buildCsvConfig_unclosed_quote_absorbs_the_rest_of_the_file() throws Exception {
        // Enabling quoting reaches further than a single field: one unmatched quote makes the parser
        // treat everything after it as a single value, so the remaining rows never become documents
        // and nothing warns. Pinned here so the consequence stays visible.
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();

        final java.util.List<java.util.List<String>> rows = parseWith(paramMap, "1,\"unbalanced,x\n2,alice,y\n3,bob,z\n");

        assertEquals(1, rows.size());
        assertEquals(java.util.List.of("1", "\"unbalanced,x\n2,alice,y\n3,bob,z\n"), rows.get(0));
    }

    /** Registers the components processCsv needs so it can run inside this unit-test container. */
    private void registerCrawlerComponents() {
        org.codelibs.fess.util.ComponentUtil.register(new org.codelibs.fess.helper.SystemHelper(), "systemHelper");
        final org.codelibs.fess.helper.CrawlerStatsHelper crawlerStatsHelper = new org.codelibs.fess.helper.CrawlerStatsHelper();
        crawlerStatsHelper.init();
        org.codelibs.fess.util.ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        // The test container only includes convention.xml/lastaflute.xml (not Fess's fess_se.xml), so no
        // script engine is present; register one the same way production DI does (fess_se.xml +
        // fess_se++.xml) so the documented row-filtering scripts actually evaluate. Groovy now lives in
        // the fess-script-groovy plugin, so the tests use the JavaScript engine that ships in fess core
        // and name it through script_type, which a data store otherwise resolves to the legacy "groovy".
        final org.codelibs.fess.script.ScriptEngineFactory scriptEngineFactory = new org.codelibs.fess.script.ScriptEngineFactory();
        org.codelibs.fess.util.ComponentUtil.register(scriptEngineFactory, "scriptEngineFactory");
        final org.codelibs.fess.script.javascript.JavaScriptEngine javaScriptEngine =
                new org.codelibs.fess.script.javascript.JavaScriptEngine();
        javaScriptEngine.init();
        javaScriptEngine.register();
    }

    /** Writes the given text to a temporary .csv file that the caller must delete. */
    private java.io.File writeTempCsv(final String content) throws java.io.IOException {
        final java.io.File file = java.io.File.createTempFile("fess-ds-csv-test-", ".csv");
        java.nio.file.Files.writeString(file.toPath(), content, java.nio.charset.StandardCharsets.UTF_8);
        return file;
    }

    @Test
    public void test_processCsv_indexes_each_row_with_header_names_and_cells() throws Exception {
        registerCrawlerComponents();
        final java.io.File csvFile = writeTempCsv("id,name\n1,alice\n2,bob\n");
        try {
            final TestIndexUpdateCallback callback = new TestIndexUpdateCallback();
            final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
            paramMap.put("script_type", "javascript");
            final java.util.Map<String, String> scriptMap = new java.util.LinkedHashMap<>();
            scriptMap.put("url", "\"http://example.com/\" + id");
            scriptMap.put("title", "name");
            scriptMap.put("content", "cell2");

            dataStore.processCsv(null, callback, paramMap, scriptMap, new java.util.HashMap<>(), dataStore.buildCsvConfig(paramMap),
                    csvFile, 0L, "UTF-8", true);

            assertEquals(2, callback.dataMapList.size());
            assertEquals("http://example.com/1", callback.dataMapList.get(0).get("url"));
            assertEquals("alice", callback.dataMapList.get(0).get("title"));
            assertEquals("alice", callback.dataMapList.get(0).get("content"));
            assertEquals("http://example.com/2", callback.dataMapList.get(1).get("url"));
            assertEquals("bob", callback.dataMapList.get(1).get("title"));
        } finally {
            csvFile.delete();
        }
    }

    @Test
    public void test_processCsv_skips_rows_whose_script_produced_no_url() throws Exception {
        registerCrawlerComponents();
        final java.io.File csvFile = writeTempCsv("id,in_stock\n1,true\n2,false\n3,true\n");
        try {
            final TestIndexUpdateCallback callback = new TestIndexUpdateCallback();
            final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
            paramMap.put("script_type", "javascript");
            final java.util.Map<String, String> scriptMap = new java.util.LinkedHashMap<>();
            // The filtering idiom the documentation recommends.
            scriptMap.put("url", "in_stock == \"true\" ? \"http://example.com/\" + id : null");
            scriptMap.put("title", "id");

            dataStore.processCsv(null, callback, paramMap, scriptMap, new java.util.HashMap<>(), dataStore.buildCsvConfig(paramMap),
                    csvFile, 0L, "UTF-8", true);

            // Rows 1 and 3 are indexed; row 2 is skipped quietly rather than recorded as a failure.
            assertEquals(2, callback.dataMapList.size());
            assertEquals("http://example.com/1", callback.dataMapList.get(0).get("url"));
            assertEquals("http://example.com/3", callback.dataMapList.get(1).get("url"));
        } finally {
            csvFile.delete();
        }
    }

    /** Runs the action with an appender on CsvDataStore's logger (forced to WARN) and returns the messages. */
    private java.util.List<String> captureLogs(final Runnable action) {
        final java.util.List<String> messages = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        final org.apache.logging.log4j.core.appender.AbstractAppender appender =
                new org.apache.logging.log4j.core.appender.AbstractAppender("csvDataStoreCapture", null, null, true,
                        org.apache.logging.log4j.core.config.Property.EMPTY_ARRAY) {
                    @Override
                    public void append(final org.apache.logging.log4j.core.LogEvent event) {
                        messages.add(event.getMessage().getFormattedMessage());
                    }
                };
        appender.start();
        final org.apache.logging.log4j.core.Logger coreLogger =
                (org.apache.logging.log4j.core.Logger) org.apache.logging.log4j.LogManager.getLogger(CsvDataStore.class);
        final org.apache.logging.log4j.Level originalLevel = coreLogger.getLevel();
        coreLogger.addAppender(appender);
        coreLogger.setLevel(org.apache.logging.log4j.Level.WARN);
        try {
            action.run();
        } finally {
            coreLogger.setLevel(originalLevel);
            coreLogger.removeAppender(appender);
            appender.stop();
        }
        return messages;
    }

    @Test
    public void test_processCsv_logs_the_position_of_a_failed_row_and_none_of_its_values() throws Exception {
        for (final RuntimeException failure : new RuntimeException[] { new IllegalStateException("rejected"),
                new org.codelibs.fess.crawler.exception.CrawlingAccessException("not accessible") }) {
            registerCrawlerComponents();
            final java.util.List<String> failureUrls = registerFailureUrlRecorder();
            final java.io.File csvFile = writeTempCsv("id,body\n1,SECRET-MARKER\n");
            try {
                final TestIndexUpdateCallback callback = new TestIndexUpdateCallback() {
                    @Override
                    public void store(final org.codelibs.fess.entity.DataStoreParams paramMap,
                            final java.util.Map<String, Object> dataMap) {
                        throw failure;
                    }
                };
                final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
                paramMap.put("script_type", "javascript");
                final java.util.Map<String, String> scriptMap = new java.util.LinkedHashMap<>();
                scriptMap.put("url", "\"http://example.com/\" + id");
                scriptMap.put("content", "body");

                final java.util.List<String> logMessages = captureLogs(
                        () -> dataStore.processCsv(new org.codelibs.fess.opensearch.config.exentity.DataConfig(), callback, paramMap,
                                scriptMap, new java.util.HashMap<>(), dataStore.buildCsvConfig(paramMap), csvFile, 0L, "UTF-8", true));

                assertEquals(1, failureUrls.size());
                final String position = failureUrls.get(0).substring(failureUrls.get(0).indexOf(" @ ") + 3);
                assertTrue(position.startsWith(csvFile.getAbsolutePath() + ":"));
                assertTrue(logMessages.stream().anyMatch(m -> m.endsWith(position)));
                assertFalse(logMessages.stream().anyMatch(m -> m.contains("SECRET-MARKER")));
            } finally {
                csvFile.delete();
            }
        }
    }

    /** Registers a FailureUrlService that only remembers "errorName @ url". */
    private java.util.List<String> registerFailureUrlRecorder() {
        final java.util.List<String> failureUrls = new java.util.ArrayList<>();
        ComponentUtil.register(new org.codelibs.fess.app.service.FailureUrlService() {
            @Override
            public org.codelibs.fess.opensearch.config.exentity.FailureUrl store(
                    final org.codelibs.fess.opensearch.config.exentity.CrawlingConfig crawlingConfig, final String errorName,
                    final String url, final Throwable e) {
                failureUrls.add(errorName + " @ " + url);
                return null;
            }
        }, org.codelibs.fess.app.service.FailureUrlService.class.getCanonicalName());
        return failureUrls;
    }

    /** Crawls the given bytes as a CSV file and returns the indexed documents; log messages are added to the given list. */
    private java.util.List<java.util.Map<String, Object>> crawlBytes(final byte[] content, final String encoding,
            final java.util.List<String> logMessages) throws Exception {
        registerCrawlerComponents();
        final java.io.File csvFile = java.io.File.createTempFile("fess-ds-csv-test-", ".csv");
        try {
            java.nio.file.Files.write(csvFile.toPath(), content);
            final TestIndexUpdateCallback callback = new TestIndexUpdateCallback();
            final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
            paramMap.put("script_type", "javascript");
            final java.util.Map<String, String> scriptMap = new java.util.LinkedHashMap<>();
            scriptMap.put("url", "\"http://example.com/\" + id");
            scriptMap.put("title", "name");
            logMessages.addAll(captureLogs(
                    () -> dataStore.processCsv(new org.codelibs.fess.opensearch.config.exentity.DataConfig(), callback, paramMap, scriptMap,
                            new java.util.HashMap<>(), dataStore.buildCsvConfig(paramMap), csvFile, 0L, encoding, true)));
            return callback.dataMapList;
        } finally {
            csvFile.delete();
        }
    }

    @Test
    public void test_processCsv_warns_about_invalid_bytes_for_the_encoding() throws Exception {
        final java.util.List<String> failureUrls = registerFailureUrlRecorder();
        final java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        out.write("id,name\n1,alice\n2,b".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        out.write(new byte[] { (byte) 0xff, (byte) 0xfe });
        out.write("d\n3,carol\n".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        final java.util.List<String> logs = new java.util.ArrayList<>();

        final java.util.List<java.util.Map<String, Object>> docs = crawlBytes(out.toByteArray(), "UTF-8", logs);

        // Behaviour is unchanged: every row is still indexed.
        assertEquals(3, docs.size());
        assertTrue("the invalid bytes must be reported once with a count and the first line: " + logs,
                logs.stream()
                        .filter(m -> m.startsWith("1 row(s) in ") && m.contains("(first at line 3)") && m.contains("file_encoding"))
                        .count() == 1);
        assertTrue("cell contents must not be logged: " + logs, logs.stream().noneMatch(m -> m.contains("alice") || m.contains("carol")));
        assertEquals(0, failureUrls.size());
    }

    @Test
    public void test_processCsv_valid_input_logs_no_warning() throws Exception {
        registerFailureUrlRecorder();
        final java.util.List<String> logs = new java.util.ArrayList<>();

        final java.util.List<java.util.Map<String, Object>> docs = crawlBytes(
                "id,name\n1,\"a, b\"\n2,\"he said \"\"hi\"\"\"\n3,\"multi\nline\"\n".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                "UTF-8", logs);

        assertEquals(3, docs.size());
        assertEquals("no warning expected: " + logs, 0, logs.size());
    }

    @Test
    public void test_processCsv_reports_unterminated_quote() throws Exception {
        final java.util.List<String> failureUrls = registerFailureUrlRecorder();
        final java.util.List<String> logs = new java.util.ArrayList<>();

        final java.util.List<java.util.Map<String, Object>> docs =
                crawlBytes("id,name\n1,alice\n2,\"bob\n3,carol\n4,dave\n".getBytes(java.nio.charset.StandardCharsets.UTF_8), "UTF-8", logs);

        // Behaviour is unchanged: the rows after the opening quote still end up in one document.
        assertEquals(2, docs.size());
        assertTrue("the unterminated quote must be named with its line: " + logs,
                logs.stream().anyMatch(m -> m.startsWith("Unterminated quote at line 3 of ")));
        assertTrue("cell contents must not be logged: " + logs, logs.stream().noneMatch(m -> m.contains("carol")));
        assertEquals(1, failureUrls.size());
        assertTrue(failureUrls.toString(), failureUrls.get(0).endsWith(":3"));
    }

    /** Crawls with the given parameters and returns the urls that were indexed into the callback. */
    private java.util.List<Object> crawl(final TestIndexUpdateCallback callback, final String key, final String value) {
        registerCrawlerComponents();
        final org.codelibs.fess.entity.DataStoreParams paramMap = new org.codelibs.fess.entity.DataStoreParams();
        paramMap.put("script_type", "javascript");
        paramMap.put("has_header_line", "true");
        paramMap.put(key, value);
        final java.util.Map<String, String> scriptMap = new java.util.LinkedHashMap<>();
        scriptMap.put("url", "\"http://example.com/\" + id");
        dataStore.storeData(null, callback, paramMap, scriptMap, new java.util.HashMap<>());
        return callback.dataMapList.stream().map(m -> m.get("url")).collect(java.util.stream.Collectors.toList());
    }

    /** Crawls, expects the crawl to fail, and returns the message; the callback holds what was indexed before. */
    private String crawlAndFail(final TestIndexUpdateCallback callback, final String key, final String value) {
        return org.junit.jupiter.api.Assertions
                .assertThrows(org.codelibs.fess.exception.DataStoreException.class, () -> crawl(callback, key, value))
                .getMessage();
    }

    private java.io.File writeCsv(final java.nio.file.Path file, final String id) throws java.io.IOException {
        java.nio.file.Files.writeString(file, "id\n" + id + "\n", java.nio.charset.StandardCharsets.UTF_8);
        return file.toFile();
    }

    @Test
    public void test_storeData_fails_when_the_only_file_is_missing(@org.junit.jupiter.api.io.TempDir final java.nio.file.Path tempDir) {
        final String missing = tempDir.resolve("missing.csv").toString();
        final TestIndexUpdateCallback callback = new TestIndexUpdateCallback();

        final String message = crawlAndFail(callback, "files", missing);

        assertTrue(message, message.endsWith(": " + missing));
        assertEquals(0, callback.dataMapList.size());
    }

    @Test
    public void test_storeData_reads_the_other_files_and_fails_when_one_file_is_missing(
            @org.junit.jupiter.api.io.TempDir final java.nio.file.Path tempDir) throws Exception {
        final java.io.File first = writeCsv(tempDir.resolve("first.csv"), "1");
        final java.io.File last = writeCsv(tempDir.resolve("last.csv"), "2");
        final String missing = tempDir.resolve("missing.csv").toString();
        final TestIndexUpdateCallback callback = new TestIndexUpdateCallback();

        final String message = crawlAndFail(callback, "files", first.getPath() + "," + missing + "," + last.getPath());

        assertTrue(message, message.endsWith(": " + missing));
        assertEquals(2, callback.dataMapList.size());
    }

    @Test
    public void test_storeData_reads_the_other_directories_and_fails_when_one_directory_is_missing(
            @org.junit.jupiter.api.io.TempDir final java.nio.file.Path tempDir) throws Exception {
        writeCsv(tempDir.resolve("first.csv"), "1");
        final String missing = tempDir.resolve("missing").toString();
        final TestIndexUpdateCallback callback = new TestIndexUpdateCallback();

        final String message = crawlAndFail(callback, "directories", missing + "," + tempDir);

        assertTrue(message, message.endsWith(": " + missing));
        assertEquals(1, callback.dataMapList.size());
    }

    @Test
    public void test_storeData_fails_when_a_directory_is_a_file(@org.junit.jupiter.api.io.TempDir final java.nio.file.Path tempDir)
            throws Exception {
        final java.io.File file = writeCsv(tempDir.resolve("first.csv"), "1");

        final String message = crawlAndFail(new TestIndexUpdateCallback(), "directories", file.getPath());

        assertTrue(message, message.endsWith(": " + file.getPath()));
    }

    @Test
    public void test_storeData_fails_when_a_directory_cannot_be_listed(@org.junit.jupiter.api.io.TempDir final java.nio.file.Path tempDir)
            throws Exception {
        final java.io.File dir = java.nio.file.Files.createDirectory(tempDir.resolve("unreadable")).toFile();
        writeCsv(dir.toPath().resolve("first.csv"), "1");
        dir.setReadable(false);
        try {
            // permissions are not enforced for a privileged user
            org.junit.jupiter.api.Assumptions.assumeTrue(dir.listFiles() == null);

            final String message = crawlAndFail(new TestIndexUpdateCallback(), "directories", dir.getPath());

            assertTrue(message, message.endsWith(": " + dir.getPath()));
        } finally {
            dir.setReadable(true);
        }
    }

    @Test
    public void test_storeData_succeeds_with_an_empty_directory(@org.junit.jupiter.api.io.TempDir final java.nio.file.Path tempDir) {
        assertEquals(0, crawl(new TestIndexUpdateCallback(), "directories", tempDir.toString()).size());
    }

    @Test
    public void test_storeData_succeeds_with_a_file_of_another_suffix(@org.junit.jupiter.api.io.TempDir final java.nio.file.Path tempDir)
            throws Exception {
        final java.io.File text = writeCsv(tempDir.resolve("data.txt"), "1");

        assertEquals(0, crawl(new TestIndexUpdateCallback(), "files", text.getPath()).size());
    }

    @Test
    public void test_storeData_ignores_blank_entries(@org.junit.jupiter.api.io.TempDir final java.nio.file.Path tempDir) throws Exception {
        final java.io.File file = writeCsv(tempDir.resolve("first.csv"), "1");

        assertEquals(1, crawl(new TestIndexUpdateCallback(), "files", "," + file.getPath()).size());
        assertEquals(1, crawl(new TestIndexUpdateCallback(), "directories", "," + tempDir).size());
    }
}
