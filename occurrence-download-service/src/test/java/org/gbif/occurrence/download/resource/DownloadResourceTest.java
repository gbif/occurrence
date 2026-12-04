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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.gbif.api.model.common.paging.PagingResponse;
import org.gbif.api.model.occurrence.Download;
import org.gbif.api.model.occurrence.DownloadFormat;
import org.gbif.api.model.occurrence.DownloadType;
import org.gbif.api.model.occurrence.PredicateDownloadRequest;
import org.gbif.api.model.occurrence.search.OccurrenceSearchParameter;
import org.gbif.api.model.predicate.ConjunctionPredicate;
import org.gbif.api.model.predicate.EqualsPredicate;
import org.gbif.api.model.predicate.InPredicate;
import org.gbif.api.model.predicate.IsNotNullPredicate;
import org.gbif.api.model.predicate.LikePredicate;
import org.gbif.api.model.predicate.Predicate;
import org.gbif.api.vocabulary.Extension;
import org.junit.jupiter.api.Test;

class DownloadResourceTest {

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

  private static final Predicate DATASET_PREDICATE =
      new EqualsPredicate<>(
          OccurrenceSearchParameter.DATASET_KEY, "a2caded0-afda-4d79-b9c3-caae6da6f294", false);

  private static PredicateDownloadRequest dwcaRequest(
      Set<Extension> verbatimExtensions, Set<Extension> interpretedExtensions, UUID checklistKey) {
    PredicateDownloadRequest request = new PredicateDownloadRequest();
    request.setPredicate(DATASET_PREDICATE);
    request.setFormat(DownloadFormat.DWCA);
    request.setType(DownloadType.OCCURRENCE);
    request.setVerbatimExtensions(verbatimExtensions);
    request.setInterpretedExtensions(interpretedExtensions);
    request.setChecklistKey(checklistKey);
    return request;
  }

  private static PagingResponse<Download> existing(String key, PredicateDownloadRequest request) {
    Download download = new Download();
    download.setKey(key);
    download.setRequest(request);
    return new PagingResponse<>(0L, 50, 1L, List.of(download));
  }

  private static final UUID DEFAULT_CHECKLIST_KEY = UUID.randomUUID();

  private static String match(
      PagingResponse<Download> existingDownloads, PredicateDownloadRequest newDownload) {
    return DownloadResource.matchExistingDownload(
        existingDownloads, newDownload, DEFAULT_CHECKLIST_KEY);
  }

  @Test
  void matchExistingDownloadMatchesIdenticalRequest() {
    PagingResponse<Download> downloads =
        existing("1", dwcaRequest(Set.of(Extension.DNA_DERIVED_DATA), null, null));

    assertEquals(
        "1", match(downloads, dwcaRequest(Set.of(Extension.DNA_DERIVED_DATA), null, null)));
  }

  @Test
  void matchExistingDownloadTreatsNullAndEmptyExtensionsAsEqual() {
    PagingResponse<Download> downloads = existing("1", dwcaRequest(null, null, null));

    assertEquals(
        "1", match(downloads, dwcaRequest(Collections.emptySet(), Collections.emptySet(), null)));
  }

  @Test
  void matchExistingDownloadDoesNotMatchDifferentVerbatimExtensions() {
    PagingResponse<Download> downloads = existing("1", dwcaRequest(null, null, null));

    assertNull(match(downloads, dwcaRequest(Set.of(Extension.DNA_DERIVED_DATA), null, null)));
  }

  @Test
  void matchExistingDownloadDoesNotMatchDifferentInterpretedExtensions() {
    PagingResponse<Download> downloads =
        existing("1", dwcaRequest(null, Set.of(Extension.MULTIMEDIA), null));

    assertNull(match(downloads, dwcaRequest(null, Set.of(Extension.DNA_DERIVED_DATA), null)));
  }

  @Test
  void matchExistingDownloadIgnoresExtensionsForFormatsWithoutExtensions() {
    PredicateDownloadRequest persisted = dwcaRequest(null, null, null);
    persisted.setFormat(DownloadFormat.SIMPLE_CSV);
    PredicateDownloadRequest newRequest =
        dwcaRequest(Set.of(Extension.DNA_DERIVED_DATA), Set.of(Extension.MULTIMEDIA), null);
    newRequest.setFormat(DownloadFormat.SIMPLE_CSV);

    assertEquals("1", match(existing("1", persisted), newRequest));
  }

  @Test
  void matchExistingDownloadDoesNotMatchDifferentMatchCase() {
    PredicateDownloadRequest caseInsensitive = dwcaRequest(null, null, null);
    caseInsensitive.setPredicate(
        new EqualsPredicate<>(OccurrenceSearchParameter.RECORDED_BY, "Smith", false));
    PredicateDownloadRequest caseSensitive = dwcaRequest(null, null, null);
    caseSensitive.setPredicate(
        new EqualsPredicate<>(OccurrenceSearchParameter.RECORDED_BY, "Smith", true));

    assertNull(match(existing("1", caseInsensitive), caseSensitive));
  }

  @Test
  void matchExistingDownloadTreatsNullMatchCaseAsFalse() {
    PredicateDownloadRequest nullMatchCase = dwcaRequest(null, null, null);
    nullMatchCase.setPredicate(
        new EqualsPredicate<>(OccurrenceSearchParameter.RECORDED_BY, "Smith", null));
    PredicateDownloadRequest caseInsensitive = dwcaRequest(null, null, null);
    caseInsensitive.setPredicate(
        new EqualsPredicate<>(OccurrenceSearchParameter.RECORDED_BY, "Smith", false));

    assertEquals("1", match(existing("1", nullMatchCase), caseInsensitive));
  }

  /**
   * See https://github.com/gbif/occurrence/issues/499: the portal sends matchCase as null, while
   * the persisted download has it as false.
   */
  @Test
  void matchExistingDownloadMatchesPersistedFalseMatchCaseWithNullRequest() {
    PredicateDownloadRequest persisted = dwcaRequest(null, null, null);
    persisted.setPredicate(
        new EqualsPredicate<>(OccurrenceSearchParameter.RECORDED_BY, "Smith", false));
    PredicateDownloadRequest fromPortal = dwcaRequest(null, null, null);
    fromPortal.setPredicate(
        new EqualsPredicate<>(OccurrenceSearchParameter.RECORDED_BY, "Smith", null));

    assertEquals("1", match(existing("1", persisted), fromPortal));
  }

  private static PredicateDownloadRequest withPredicate(Predicate predicate) {
    PredicateDownloadRequest request = dwcaRequest(null, null, null);
    request.setPredicate(predicate);
    return request;
  }

  /** See https://github.com/gbif/occurrence/issues/499, which used an in predicate. */
  @Test
  void matchExistingDownloadMatchesInPredicateWithNullAndFalseMatchCase() {
    PredicateDownloadRequest persisted =
        withPredicate(
            new InPredicate<>(OccurrenceSearchParameter.RECORDED_BY, List.of("Smith", "Jones"), false));
    PredicateDownloadRequest fromPortal =
        withPredicate(
            new InPredicate<>(OccurrenceSearchParameter.RECORDED_BY, List.of("Smith", "Jones"), null));

    assertEquals("1", match(existing("1", persisted), fromPortal));
  }

  @Test
  void matchExistingDownloadMatchesLikePredicateWithNullAndFalseMatchCase() {
    PredicateDownloadRequest persisted =
        withPredicate(new LikePredicate<>(OccurrenceSearchParameter.RECORDED_BY, "Smi*", false));
    PredicateDownloadRequest fromPortal =
        withPredicate(new LikePredicate<>(OccurrenceSearchParameter.RECORDED_BY, "Smi*", null));

    assertEquals("1", match(existing("1", persisted), fromPortal));
  }

  @Test
  void matchExistingDownloadDoesNotMatchNullMatchCaseWithCaseSensitive() {
    PredicateDownloadRequest nullMatchCase = dwcaRequest(null, null, null);
    nullMatchCase.setPredicate(
        new EqualsPredicate<>(OccurrenceSearchParameter.RECORDED_BY, "Smith", null));
    PredicateDownloadRequest caseSensitive = dwcaRequest(null, null, null);
    caseSensitive.setPredicate(
        new EqualsPredicate<>(OccurrenceSearchParameter.RECORDED_BY, "Smith", true));

    assertNull(match(existing("1", nullMatchCase), caseSensitive));
  }

  private static PredicateDownloadRequest fastaRequest() {
    PredicateDownloadRequest request = dwcaRequest(null, null, null);
    request.setFormat(DownloadFormat.FASTA_ARCHIVE);
    return request;
  }

  @Test
  void prepareFastaRequestAddsSequenceFilterAndDnaExtension() {
    PredicateDownloadRequest request = fastaRequest();

    DownloadResource.prepareFastaRequest(request);

    assertTrue(DownloadResource.containsSequenceNotNullPredicate(request.getPredicate()));
    assertEquals(Set.of(Extension.DNA_DERIVED_DATA), request.getVerbatimExtensions());
  }

  @Test
  void prepareFastaRequestIsIdempotent() {
    PredicateDownloadRequest once = fastaRequest();
    DownloadResource.prepareFastaRequest(once);
    PredicateDownloadRequest twice = fastaRequest();
    DownloadResource.prepareFastaRequest(twice);
    DownloadResource.prepareFastaRequest(twice);

    assertEquals(once.getPredicate(), twice.getPredicate());
    assertEquals(once.getVerbatimExtensions(), twice.getVerbatimExtensions());
  }

  /** A persisted FASTA download already has the FASTA adjustments; a new request must match it. */
  @Test
  void matchExistingDownloadMatchesPreparedFastaRequest() {
    PredicateDownloadRequest persisted = fastaRequest();
    DownloadResource.prepareFastaRequest(persisted);
    PredicateDownloadRequest newRequest = fastaRequest();
    DownloadResource.prepareFastaRequest(newRequest);

    assertEquals("1", match(existing("1", persisted), newRequest));
  }

  @Test
  void matchExistingDownloadDoesNotMatchDifferentChecklistKey() {
    PagingResponse<Download> downloads = existing("1", dwcaRequest(null, null, null));

    assertNull(match(downloads, dwcaRequest(null, null, UUID.randomUUID())));
  }

  @Test
  void matchExistingDownloadTreatsNullChecklistKeyAsDefault() {
    assertEquals(
        "1",
        match(
            existing("1", dwcaRequest(null, null, DEFAULT_CHECKLIST_KEY)),
            dwcaRequest(null, null, null)));
    assertEquals(
        "1",
        match(
            existing("1", dwcaRequest(null, null, null)),
            dwcaRequest(null, null, DEFAULT_CHECKLIST_KEY)));
  }

  @Test
  void matchExistingDownloadDoesNotMatchNullChecklistKeyWithNonDefault() {
    assertNull(
        match(
            existing("1", dwcaRequest(null, null, null)),
            dwcaRequest(null, null, UUID.randomUUID())));
  }
}
