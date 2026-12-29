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
package org.gbif.event.ws.resource;

import org.gbif.api.service.occurrence.DownloadRequestService;
import org.gbif.api.service.registry.OccurrenceDownloadService;
import org.gbif.event.search.es.EventSearchEs;
import org.gbif.occurrence.download.service.CallbackService;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Checks the public paths of the event resources, including which resource serves each of them. */
public class EventPathsTest {

  private static final String CHECKLIST_KEY = "d7dddbf4-2cf0-4f39-9b2a-bb099caae36c";

  private final EventSearchEs eventSearchEs = mock(EventSearchEs.class);
  private final OccurrenceDownloadService downloadService = mock(OccurrenceDownloadService.class);

  private MockMvc mockMvc;

  @BeforeEach
  public void setUp() {
    mockMvc =
        MockMvcBuilders.standaloneSetup(
                new EventResource(eventSearchEs),
                new EventDownloadResource(
                    "http://test/",
                    mock(DownloadRequestService.class),
                    mock(CallbackService.class),
                    downloadService,
                    CHECKLIST_KEY,
                    CHECKLIST_KEY,
                    "{}"))
            .build();
  }

  @Test
  public void testEventPath() throws Exception {
    mockMvc.perform(get("/event/dataset1/event1")).andExpect(status().isOk());
    verify(eventSearchEs).get("dataset1", "event1");
    verifyNoInteractions(downloadService);
  }

  @Test
  public void testDownloadRequestPath() throws Exception {
    // the download is not found by the mock
    mockMvc.perform(get("/event/download/request/0000001-1")).andExpect(status().isNotFound());
    verify(downloadService).get("0000001-1");
    verifyNoInteractions(eventSearchEs);
  }

  @Test
  public void testExperimentalPathsAreGone() throws Exception {
    mockMvc.perform(get("/experimental/event/dataset1/event1")).andExpect(status().isNotFound());
    mockMvc
        .perform(get("/experimental/event/download/request/0000001-1"))
        .andExpect(status().isNotFound());
    verifyNoInteractions(eventSearchEs, downloadService);
  }
}
