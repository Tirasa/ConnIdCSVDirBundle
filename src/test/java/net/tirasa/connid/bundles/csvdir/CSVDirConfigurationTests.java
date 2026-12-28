/**
 * Copyright (C) 2011 ConnId (connid-dev@googlegroups.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package net.tirasa.connid.bundles.csvdir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.File;
import java.nio.charset.Charset;
import java.nio.file.Files;
import org.junit.jupiter.api.Test;

/**
 * Attempts to test that the configuration options can validate the input given them. It also attempt to make sure the
 * properties are correct.
 */
public class CSVDirConfigurationTests extends AbstractTest {

    @Test
    public void testValidate() throws Exception {
        final CSVDirConfiguration config = new CSVDirConfiguration();

        // check defaults..
        assertNull(config.getFileMask());

        assertEquals(Charset.defaultCharset().name(), config.getEncoding());

        assertEquals('"', config.getTextQualifier());

        assertEquals(',', config.getFieldDelimiter());

        // set a unique attribute so there's not a runtime exception..
        config.setKeyColumnNames(new String[] { "uid" });

        // simple property test..
        config.setFileMask(".*\\.csv");

        assertEquals(".*\\.csv", config.getFileMask());

        // try the validate..
        try {
            config.validate();
            fail();
        } catch (RuntimeException e) {
            // expected because configuration is incomplete
        }

        config.setPasswordColumnName("password");

        config.setDeleteColumnName("deleted");

        config.setFields(new String[] { "accountid", "password", "deleted" });

        // create a temp file
        final File csv = Files.createTempFile(TEST_SOURCE_DIR.toPath(), "sample", ".csv").toFile();

        csv.deleteOnExit();

        config.setSourcePath(csv.getParent());

        // this should work..
        config.validate();

        // check encoding..
        config.setEncoding(Charset.forName("UTF-8").name());

        assertEquals(Charset.forName("UTF-8").name(), config.getEncoding());

        // test stupid problem..
        config.setFieldDelimiter('"');

        try {
            config.validate();
            fail();
        } catch (IllegalStateException ex) {
            // should go here..
        }

        // fix field delimiter..
        config.setFieldDelimiter(',');

        // test blank unique attribute..
        try {
            config.setKeyColumnNames(new String[] {});
            config.validate();
            fail();
        } catch (IllegalArgumentException ex) {
            // should throw..
        }
    }

    @Test
    public void testFieldsMustBePlainIdentifiers() throws Exception {
        final CSVDirConfiguration config = new CSVDirConfiguration();
        config.setFileMask(".*\\.csv");
        config.setKeyColumnNames(new String[] { "uid" });
        config.setFields(new String[] { "accountid" });
        config.setSourcePath(System.getProperty("java.io.tmpdir"));
        config.setKeyseparator(",");

        // valid plain identifiers are accepted
        config.setFields(new String[] { "accountid", "first_name", "Name1" });
        config.validate();

        // SQL injection in a field name is rejected
        config.setFields(new String[] { "accountid", "A VARCHAR(10)); DROP TABLE users; --" });
        try {
            config.validate();
            fail("Expected IllegalArgumentException for SQL injection field name");
        } catch (IllegalArgumentException e) {
            // expected
        }

        // SQL injection in a key column name is rejected
        config.setFields(new String[] { "accountid" });
        config.setKeyColumnNames(new String[] { "uid; DELETE FROM users" });
        try {
            config.validate();
            fail("Expected IllegalArgumentException for SQL injection key column name");
        } catch (IllegalArgumentException e) {
            // expected
        }

        // SQL injection in object class column is rejected
        config.setKeyColumnNames(new String[] { "uid" });
        config.setObjectClassColumn("OC; DROP TABLE t");
        try {
            config.validate();
            fail("Expected IllegalArgumentException for SQL injection object class column");
        } catch (IllegalArgumentException e) {
            // expected
        }

        // valid object class column is accepted
        config.setObjectClassColumn("OC");
        config.validate();
    }
}
