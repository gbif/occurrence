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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.gbif.api.model.common.paging.PagingResponse;
import org.gbif.api.model.occurrence.Download;
import org.gbif.api.model.occurrence.DownloadFormat;
import org.gbif.api.model.occurrence.DownloadRequest;
import org.gbif.api.model.occurrence.DownloadType;
import org.gbif.api.model.occurrence.PredicateDownloadRequest;
import org.gbif.api.model.occurrence.search.OccurrenceSearchParameter;
import org.gbif.api.model.predicate.EqualsPredicate;
import org.gbif.api.service.occurrence.DownloadRequestService;
import org.gbif.api.service.registry.OccurrenceDownloadService;
import org.gbif.occurrence.download.service.CallbackService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;

/** Tests createDownload through the startDownload endpoint, with the download services mocked. */
class DownloadResourceCreateDownloadTest {

  private static final String USER = "test_user";

  private DownloadRequestService requestService;
  private OccurrenceDownloadService occurrenceDownloadService;
  private DownloadResource resource;
  private UsernamePasswordAuthenticationToken authentication;

  @BeforeEach
  void setUp() {
    requestService = mock(DownloadRequestService.class);
    occurrenceDownloadService = mock(OccurrenceDownloadService.class);
    resource =
        new DownloadResource(
            "http://localhost/",
            requestService,
            mock(CallbackService.class),
            occurrenceDownloadService,
            DownloadType.OCCURRENCE,
            UUID.randomUUID().toString(),
            UUID.randomUUID().toString(),
            "{}");
    authentication =
        new UsernamePasswordAuthenticationToken(
            USER, null, List.of(new SimpleGrantedAuthority("USER")));
    SecurityContextHolder.getContext().setAuthentication(authentication);
  }

  @AfterEach
  void tearDown() {
    SecurityContextHolder.clearContext();
  }

  private static PredicateDownloadRequest fastaRequest() {
    PredicateDownloadRequest request = new PredicateDownloadRequest();
    request.setCreator(USER);
    request.setFormat(DownloadFormat.FASTA_ARCHIVE);
    request.setPredicate(
        new EqualsPredicate<>(
            OccurrenceSearchParameter.DATASET_KEY, "a2caded0-afda-4d79-b9c3-caae6da6f294", false));
    return request;
  }

  /**
   * The persisted FASTA request already has the FASTA adjustments applied, so a repeated (not yet
   * adjusted) request only matches it if createDownload prepares it before matching.
   */
  @Test
  void repeatedFastaRequestReturnsExistingDownload() {
    AtomicReference<DownloadRequest> persisted = new AtomicReference<>();
    when(requestService.create(any(DownloadRequest.class), any()))
        .thenAnswer(
            invocation -> {
              persisted.set(invocation.getArgument(0));
              return "0000001-000000000000000";
            });
    when(occurrenceDownloadService.listByUser(anyString(), any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              if (!USER.equals(invocation.getArgument(0)) || persisted.get() == null) {
                return new PagingResponse<Download>(0L, 50, 0L, List.of());
              }
              Download download = new Download();
              download.setKey("0000001-000000000000000");
              download.setRequest(persisted.get());
              return new PagingResponse<>(0L, 50, 1L, List.of(download));
            });

    ResponseEntity<String> first =
        resource.startDownload(fastaRequest(), null, authentication, "test");
    ResponseEntity<String> second =
        resource.startDownload(fastaRequest(), null, authentication, "test");

    assertEquals("0000001-000000000000000", first.getBody());
    assertEquals("0000001-000000000000000", second.getBody());
    verify(requestService, times(1)).create(any(DownloadRequest.class), any());
  }
}
