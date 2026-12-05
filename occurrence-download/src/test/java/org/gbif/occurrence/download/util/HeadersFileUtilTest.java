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
package org.gbif.occurrence.download.util;

import org.gbif.api.vocabulary.Extension;
import org.gbif.dwc.terms.Term;
import org.gbif.occurrence.download.hive.ExtensionTable;

import java.util.List;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HeadersFileUtilTest {

  @Test
  void extensionHeadersUseOriginalTermNames() {
    List<String> dnaHeader = header(Extension.DNA_DERIVED_DATA);
    assertEquals(List.of("gbifid", "datasetkey"), dnaHeader.subList(0, 2));
    assertTrue(dnaHeader.contains("dna_sequence"));

    List<String> audubonHeader = header(Extension.AUDUBON);
    List<Term> terms = new ExtensionTable(Extension.AUDUBON).getInterpretedFieldsAsTerms();
    assertEquals(terms.size(), audubonHeader.size());
    List<String> typeUris = IntStream.range(0, terms.size())
        .filter(index -> "type".equals(audubonHeader.get(index)))
        .mapToObj(index -> terms.get(index).qualifiedName())
        .sorted()
        .toList();
    assertEquals(List.of("http://purl.org/dc/elements/1.1/type", "http://purl.org/dc/terms/type"), typeUris);
  }

  private static List<String> header(Extension extension) {
    return List.of(HeadersFileUtil.getExtensionInterpretedHeader(new ExtensionTable(extension))
        .stripTrailing().split("\\t", -1));
  }
}
