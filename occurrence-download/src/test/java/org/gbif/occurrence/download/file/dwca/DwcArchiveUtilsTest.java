/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.gbif.occurrence.download.file.dwca;

import org.gbif.api.vocabulary.Extension;
import org.gbif.occurrence.download.file.dwca.archive.DwcArchiveUtils;
import org.gbif.occurrence.download.hive.ExtensionTable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertTrue;

public class DwcArchiveUtilsTest {

  /**
   * Just test that the meta.xml is created without exceptions.
   */
  @Test
  public void testCreateArchiveDescriptor(@TempDir Path testFolder) throws IOException {
    DwcArchiveUtils.createOccurrenceArchiveDescriptor(
        testFolder.toFile(),
        Collections.singleton(Extension.MEASUREMENT_OR_FACT),
        Collections.emptySet());

    String descriptor = Files.readString(testFolder.resolve("meta.xml"));
    String extensionName = new ExtensionTable(Extension.MEASUREMENT_OR_FACT).getHiveTableName();
    assertTrue(descriptor.contains("<location>verbatim_extensions/" + extensionName + ".txt</location>"));
    assertTrue(descriptor.contains("<location>verbatim.txt</location>"));
  }
}
