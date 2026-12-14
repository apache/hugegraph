/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hugegraph.store.core.store.util;

import static org.junit.Assert.assertEquals;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.CRC32;

import org.apache.hugegraph.rocksdb.access.util.ZipUtils;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ZipUtilsTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void testZip() throws IOException {
        Path input = this.folder.newFolder("input").toPath();
        Path output = this.folder.newFolder("output").toPath();
        Path archive = this.folder.getRoot().toPath().resolve("foo.zip");
        String contents = "HugeGraph";
        Files.writeString(input.resolve("foo.txt"), contents);

        ZipUtils.compress(this.folder.getRoot().getPath(), "input", archive.toString(), new CRC32());
        ZipUtils.decompress(archive.toString(), output.toString(), new CRC32());

        assertEquals(contents, Files.readString(output.resolve("input").resolve("foo.txt")));
    }
}
