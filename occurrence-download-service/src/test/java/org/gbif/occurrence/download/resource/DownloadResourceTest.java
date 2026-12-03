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
package org.gbif.occurrence.download.resource;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import org.gbif.api.model.occurrence.DownloadFormat;
import org.gbif.api.model.occurrence.DownloadType;
import org.gbif.api.model.occurrence.PredicateDownloadRequest;
import org.gbif.api.model.occurrence.SqlDownloadRequest;
import org.gbif.api.model.occurrence.search.OccurrenceSearchParameter;
import org.gbif.api.model.predicate.ConjunctionPredicate;
import org.gbif.api.model.predicate.EqualsPredicate;
import org.gbif.api.model.predicate.IsNotNullPredicate;
import org.gbif.api.model.predicate.Predicate;
import org.gbif.vocabulary.api.ConceptView;
import org.gbif.vocabulary.client.ConceptClient;
import org.gbif.vocabulary.model.Concept;
import org.gbif.vocabulary.model.Tag;
import org.junit.jupiter.api.Test;

class DownloadResourceTest {

  @Test
  void downloadSqlTranslatesNamedGeologicalTimeRange() {
    ConceptClient conceptClient = mock(ConceptClient.class);
    Concept precambrian = new Concept();
    precambrian.setName("Precambrian");
    precambrian.setTags(List.of(Tag.of("startAge: 4600"), Tag.of("endAge: 538.8")));
    Concept cambrian = new Concept();
    cambrian.setName("Cambrian");
    cambrian.setTags(List.of(Tag.of("startAge: 538.8"), Tag.of("endAge: 485.4")));
    when(conceptClient.getFromLatestRelease("GeoTime", "Precambrian", false, false))
        .thenReturn(new ConceptView(precambrian));
    when(conceptClient.getFromLatestRelease("GeoTime", "Cambrian", false, false))
        .thenReturn(new ConceptView(cambrian));

    String checklist = "7ddf754f-d193-4cc9-b351-99906754a03b";
    DownloadResource resource =
        new DownloadResource(
            "https://example.org", null, null, conceptClient, null, DownloadType.OCCURRENCE,
            checklist, checklist, "{}");
    PredicateDownloadRequest request =
        new PredicateDownloadRequest(
            new EqualsPredicate<>(OccurrenceSearchParameter.GEOLOGICAL_TIME, "Precambrian,Cambrian", false),
            "example", List.of(), false, DownloadFormat.SIMPLE_CSV, DownloadType.OCCURRENCE,
            null, null, null, null, null);

    var response = resource.downloadSqlPost(request);

    assertTrue(response.getStatusCode().is2xxSuccessful(), () -> String.valueOf(response.getBody()));
    SqlDownloadRequest sql = assertInstanceOf(SqlDownloadRequest.class, response.getBody());
    assertTrue(sql.getSql().contains("485.4"));
    assertTrue(sql.getSql().contains("4600"));
  }

  @Test
  void containsSequenceNotNullPredicateReturnsTrueForExactMatch() {
    Predicate predicate =
        new IsNotNullPredicate<>(OccurrenceSearchParameter.NUCLEOTIDE_SEQUENCE_SEQUENCE);

    assertTrue(DownloadResource.containsSequenceNotNullPredicate(predicate));
  }

  @Test
  void containsSequenceNotNullPredicateReturnsTrueForNestedConjunction() {
    Predicate predicate =
        new ConjunctionPredicate(
            List.of(
                new EqualsPredicate<>(OccurrenceSearchParameter.TAXON_KEY, "1", false),
                new IsNotNullPredicate<>(OccurrenceSearchParameter.NUCLEOTIDE_SEQUENCE_SEQUENCE)));

    assertTrue(DownloadResource.containsSequenceNotNullPredicate(predicate));

    predicate =
        new ConjunctionPredicate(
            List.of(
                new ConjunctionPredicate(
                    List.of(
                        new EqualsPredicate<>(OccurrenceSearchParameter.TAXON_KEY, "1", false),
                        new EqualsPredicate<>(OccurrenceSearchParameter.YEAR, "2010", false))),
                new IsNotNullPredicate<>(OccurrenceSearchParameter.NUCLEOTIDE_SEQUENCE_SEQUENCE)));

    assertTrue(DownloadResource.containsSequenceNotNullPredicate(predicate));
  }

  @Test
  void containsSequenceNotNullPredicateReturnsFalseWhenMissing() {
    Predicate predicate =
        new ConjunctionPredicate(
            List.of(
                new EqualsPredicate<>(OccurrenceSearchParameter.TAXON_KEY, "1", false),
                new EqualsPredicate<>(OccurrenceSearchParameter.COUNTRY, "GB", false)));

    assertFalse(DownloadResource.containsSequenceNotNullPredicate(predicate));
  }
}
