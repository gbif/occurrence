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
package org.gbif.event.search.es;

import org.gbif.api.model.common.paging.PageableBase;
import org.gbif.api.model.common.paging.PagingRequest;
import org.gbif.api.model.common.paging.PagingResponse;
import org.gbif.api.model.common.search.SearchResponse;
import org.gbif.api.model.event.Event;
import org.gbif.api.model.event.Lineage;
import org.gbif.api.model.event.search.EventSearchParameter;
import org.gbif.api.model.event.search.EventSearchRequest;
import org.gbif.api.model.occurrence.Occurrence;
import org.gbif.api.model.occurrence.search.OccurrenceSearchParameter;
import org.gbif.api.model.occurrence.search.OccurrenceSearchRequest;
import org.gbif.api.service.common.SearchService;
import org.gbif.api.service.occurrence.OccurrenceSearchService;
import org.gbif.kvs.species.NameUsageMatchRequest;
import org.gbif.occurrence.search.BatchResponse;
import org.gbif.occurrence.search.SearchException;
import org.gbif.occurrence.search.es.BaseEsSearchRequestBuilder;
import org.gbif.occurrence.search.records.EsSourceRecordsFallback;
import org.gbif.occurrence.search.records.HBaseRecordsStore;
import org.gbif.occurrence.search.records.RecordsReader;
import org.gbif.rest.client.species.NameUsageMatchResponse;
import org.gbif.rest.client.species.NameUsageMatchingService;
import org.gbif.search.es.SearchHitConverter;
import org.gbif.search.es.event.EventEsField;
import org.gbif.search.es.event.EventEsFieldMapper;
import org.gbif.search.es.event.EventEsResponseParser;
import org.gbif.search.es.event.SearchHitEventConverter;
import org.gbif.vocabulary.client.ConceptClient;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import org.apache.hadoop.hbase.client.Connection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.search.Hit;
import jakarta.annotation.Nullable;

/**
 * Event search service.
 *
 * <p>When an HBase records table is configured ({@code occurrence.search.records.table}),
 * Elasticsearch only returns the ids of the matching events and the events are read from the
 * table. Otherwise, the events are built from the _source of the Elasticsearch documents.
 *
 * <p>While the indices keep the _source ({@code occurrence.search.es.sourceEnabled}, true by
 * default), the events missing from the table, or all of them when it can't be read, are read once
 * more from the _source of their documents: the get methods first read the event from HBase and,
 * when it isn't there, from Elasticsearch.
 */
@Component
public class EventSearchEs
    implements SearchService<Event, EventSearchParameter, EventSearchRequest> {

  private static final Logger LOG = LoggerFactory.getLogger(EventSearchEs.class);
  private static final int MAX_LINEAGE_DEPTH = 300;

  private final int maxLimit;
  private final int maxOffset;
  private final ElasticsearchClient esClient;
  private final String esIndex;
  private final EventEsSearchRequestBuilder esSearchRequestBuilder;
  private final EventEsResponseParser esResponseParser;
  private final NameUsageMatchingService nameUsageMatchingService;
  private final EventEsFieldMapper eventEsFieldMapper;
  private final SearchHitConverter<Event> searchHitEventConverter;
  private final OccurrenceSearchService occurrenceSearchService;
  /** Reader of the HBase records table only, null when the events are read from the _source. */
  @Nullable private final RecordsReader<Event> recordsReader;
  /** Reader of search pages, with the _source fallback for the events missing from the table. */
  @Nullable private final RecordsReader<Event> searchRecordsReader;
  /** Events built from the _source of the Elasticsearch documents, fetched by id. */
  private final EsSourceRecordsFallback<Event> sourceRecords;
  private final boolean sourceEnabled;

  private static final SearchResponse<Event, EventSearchParameter> EMPTY_RESPONSE =
      new SearchResponse<>(0, 0, 0L, Collections.emptyList(), Collections.emptyList());

  public EventSearchEs(
      ElasticsearchClient esClient,
      NameUsageMatchingService nameUsageMatchingService,
      @Value("${occurrence.search.max.offset}") int maxOffset,
      @Value("${occurrence.search.max.limit}") int maxLimit,
      @Value("${occurrence.search.es.index}") String esIndex,
      ConceptClient conceptClient,
      @Value("${defaultChecklistKey}") UUID defaultChecklistKey,
      @Value("${occurrence.search.es.defaultShardSize:100}") int defaultShardSize,
      @Qualifier("occurrenceWsSearchClient") OccurrenceSearchService occurrenceSearchService,
      @Value("${occurrence.search.records.table:}") String recordsTable,
      @Value("${occurrence.search.es.sourceEnabled:true}") boolean sourceEnabled,
      ObjectProvider<Connection> hbaseConnection) {
    Preconditions.checkArgument(maxOffset > 0, "Max offset must be greater than zero");
    Preconditions.checkArgument(maxLimit > 0, "Max limit must be greater than zero");
    this.maxOffset = maxOffset;
    this.maxLimit = maxLimit;
    this.esIndex = esIndex;
    // create ES client
    this.esClient = esClient;
    this.nameUsageMatchingService = nameUsageMatchingService;
    eventEsFieldMapper = EventEsField.buildFieldMapper();
    this.esSearchRequestBuilder =
        new EventEsSearchRequestBuilder(
            eventEsFieldMapper, conceptClient, nameUsageMatchingService, defaultChecklistKey, defaultShardSize);
    searchHitEventConverter = new SearchHitEventConverter(eventEsFieldMapper, true);
    this.esResponseParser = new EventEsResponseParser(eventEsFieldMapper, searchHitEventConverter);
    this.occurrenceSearchService = occurrenceSearchService;
    this.sourceEnabled = sourceEnabled;
    this.sourceRecords =
        new EsSourceRecordsFallback<>(
            esClient, esIndex, searchHitEventConverter, searchHitEventConverter::apply);
    this.recordsReader =
        Strings.isNullOrEmpty(recordsTable)
            ? null
            : RecordsReader.events(HBaseRecordsStore.events(hbaseConnection.getObject(), recordsTable));
    this.searchRecordsReader =
        recordsReader == null
            ? null
            : recordsReader.withFallback(sourceEnabled ? sourceRecords : null);
    LOG.info(
        "Event records read from {}",
        recordsReader == null
            ? "the Elasticsearch _source"
            : "HBase table " + recordsTable + (sourceEnabled ? ", falling back to the Elasticsearch _source" : ""));
  }

  public EventEsSearchRequestBuilder getEsSearchRequestBuilder() {
    return esSearchRequestBuilder;
  }

  /** The _source is fetched when the events aren't read from HBase or it can be their fallback. */
  private boolean fetchSource() {
    return recordsReader == null || sourceEnabled;
  }

  /**
   * Event of the first hit, read from HBase or, when it isn't there and the _source is enabled, from
   * the _source of the hit.
   */
  private Event getByQuery(Query query) {
    SearchRequest searchRequest =
        SearchRequest.of(
            s ->
                s.index(esIndex)
                    .size(1)
                    .source(BaseEsSearchRequestBuilder.sourceConfig(fetchSource()))
                    .query(query));
    try {
      co.elastic.clients.elasticsearch.core.SearchResponse<Map<String, Object>> response =
          esClient.search(searchRequest, (Class<Map<String, Object>>) (Class<?>) Map.class);
      List<Hit<Map<String, Object>>> hits = response.hits().hits();
      if (hits != null && !hits.isEmpty()) {
        Hit<Map<String, Object>> hit = hits.get(0);
        if (recordsReader != null) {
          Event event = recordsReader.get(hit.id());
          if (event != null || !sourceEnabled) {
            return event;
          }
        }
        return fromSource(hit);
      }
      return null;
    } catch (IOException ex) {
      throw new SearchException(ex);
    }
  }

  private PagingResponse<Event> pageByQuery(Query query, PagingRequest request) {
    SearchRequest searchRequest =
        SearchRequest.of(
            s ->
                s.index(esIndex)
                    .from((int) request.getOffset())
                    .size(request.getLimit())
                    .trackTotalHits(t -> t.enabled(true))
                    .source(BaseEsSearchRequestBuilder.sourceConfig(recordsReader == null))
                    .query(query));
    try {
      co.elastic.clients.elasticsearch.core.SearchResponse<Map<String, Object>> esResponse =
          esClient.search(searchRequest, (Class<Map<String, Object>>) (Class<?>) Map.class);
      List<Hit<Map<String, Object>>> hits = esResponse.hits().hits();
      long total = esResponse.hits().total() == null ? 0L : esResponse.hits().total().value();
      if (hits != null && !hits.isEmpty() && total > 0) {
        PagingResponse<Event> response =
            new PagingResponse<>(request.getOffset(), hits.size(), total);
        response.setResults(toEvents(hits));
        return response;
      }
      return new PagingResponse<>();
    } catch (IOException ex) {
      throw new SearchException(ex);
    }
  }

  /** Events of the hits, read from HBase or from the _source of the hits. */
  private List<Event> toEvents(List<Hit<Map<String, Object>>> hits) {
    return searchRecordsReader != null
        ? searchRecordsReader.hitsMapper().apply(hits)
        : hits.stream().map(searchHitEventConverter).toList();
  }

  /** Documents of indices with the _source disabled come without it, as if they didn't exist. */
  @Nullable
  private Event fromSource(Hit<Map<String, Object>> hit) {
    return hit.source() == null ? null : searchHitEventConverter.apply(hit);
  }

  public Event get(String key) {
    if (recordsReader != null) {
      if (key == null) {
        return null;
      }
      Event event = recordsReader.get(key);
      if (event != null || !sourceEnabled) {
        return event;
      }
    }
    return getByQuery(Query.of(q -> q.ids(i -> i.values(key))));
  }

  /**
   * Events of the ids that exist, by id, in the order of the ids. They're read from HBase and the
   * ones missing there, when the _source is enabled, from Elasticsearch. Without HBase the events
   * are read from Elasticsearch.
   *
   * @throws IllegalArgumentException if there are more distinct ids than the max limit
   */
  public Map<String, Event> getByIds(List<String> ids) {
    List<String> distinctIds = BatchResponse.distinctKeys(ids, maxLimit);
    if (searchRecordsReader != null) {
      return searchRecordsReader.getById(distinctIds);
    }
    Map<String, Event> byId = sourceRecords.get(distinctIds);
    Map<String, Event> events = new LinkedHashMap<>();
    for (String id : distinctIds) {
      Event event = byId.get(id);
      if (event != null) {
        events.put(id, event);
      }
    }
    return events;
  }

  public Event get(String datasetKey, String eventId) {
    return getByQuery(
        Query.of(
            q ->
                q.bool(
                    b ->
                        b.filter(f -> f.term(t -> t.field("type").value("event")))
                            .filter(
                                f ->
                                    f.term(
                                        t ->
                                            t.field("metadata.datasetKey")
                                                .value(datasetKey)))
                            .filter(
                                f -> f.term(t -> t.field("event.eventID").value(eventId))))));
  }

  private Optional<Event> getParent(Event event) {
    return Optional.ofNullable(event)
        .filter(e -> e.getParentEventID() != null)
        .map(e -> get(e.getDatasetKey().toString(), e.getParentEventID()));
  }

  public Optional<Event> getParentEvent(String key) {
    return getParent(get(key));
  }

  public Optional<Event> getParentEvent(String datasetKey, String eventId) {
    return getParent(get(datasetKey, eventId));
  }

  public PagingResponse<Event> subEvents(String id, PagingRequest pagingRequest) {
    validatePagingRequest(pagingRequest);
    return subEvents(get(id), pagingRequest);
  }

  public PagingResponse<Event> subEvents(
      String datasetKey, String eventId, PagingRequest pagingRequest) {
    validatePagingRequest(pagingRequest);
    return subEvents(get(datasetKey, eventId), pagingRequest);
  }

  private PagingResponse<Event> subEvents(Event event, PagingRequest pagingRequest) {
    if (Objects.isNull(event)) {
      return null;
    }
    return pageByQuery(
        Query.of(
            q ->
                q.bool(
                    b ->
                        b.filter(f -> f.term(t -> t.field("type").value("event")))
                            .filter(
                                f ->
                                    f.term(
                                        t ->
                                            t.field("event.parentEventID")
                                                .value(event.getEventID())))
                            .filter(
                                f ->
                                    f.term(
                                        t ->
                                            t.field("metadata.datasetKey")
                                                .value(event.getDatasetKey().toString()))))),
        pagingRequest);
  }

  public List<Lineage> lineage(String id) {
    return lineage(get(id));
  }

  public List<Lineage> lineage(String datasetKey, String eventId) {
    return lineage(get(datasetKey, eventId));
  }

  public PagingResponse<Occurrence> occurrences(String id, PagingRequest pagingRequest) {
    Event event = get(id);
    return occurrences(event.getDatasetKey().toString(), event.getEventID(), pagingRequest);
  }

  public PagingResponse<Occurrence> occurrences(String datasetKey, String eventID, PagingRequest pagingRequest) {
    if (Strings.isNullOrEmpty(eventID) || datasetKey == null) {
      return null;
    }

    OccurrenceSearchRequest occurrenceSearchRequest = new OccurrenceSearchRequest();
    occurrenceSearchRequest.addParameter(OccurrenceSearchParameter.EVENT_ID, eventID);
    occurrenceSearchRequest.addParameter(OccurrenceSearchParameter.DATASET_KEY, datasetKey);
    return occurrenceSearchService.search(occurrenceSearchRequest);
  }

  private List<Lineage> lineage(Event event) {
    if (event == null) {
      return List.of();
    }
    List<Lineage> lineage = new ArrayList<>();
    Set<String> seen = new HashSet<>();
    int depth = 0;
    Optional<Event> current =
        event.getParentEventID() == null
            ? Optional.empty()
            : Optional.ofNullable(get(event.getDatasetKey().toString(), event.getParentEventID()));
    while (current.isPresent() && depth < MAX_LINEAGE_DEPTH) {
      Event p = current.get();
      if (!seen.add(p.getId())) {
        LOG.warn("Circular reference detected in lineage for event: {}. Parent event {} was already visited.",
            event.getId(), p.getId());
        break;
      }
      lineage.add(new Lineage(p.getId(), p.getEventID(), p.getParentEventID()));
      current =
          p.getParentEventID() == null
              ? Optional.empty()
              : Optional.ofNullable(get(p.getDatasetKey().toString(), p.getParentEventID()));
      depth++;
    }
    if (depth >= MAX_LINEAGE_DEPTH && current.isPresent()) {
      LOG.warn("Maximum lineage depth ({}) exceeded for event: {}", MAX_LINEAGE_DEPTH, event.getId());
    }
    return lineage;
  }

  private void validatePagingRequest(PageableBase pagingRequest) {

    if (pagingRequest.getLimit() > maxLimit) {
      pagingRequest.setLimit(maxLimit);
    }

    Preconditions.checkArgument(
        pagingRequest.getOffset() + pagingRequest.getLimit() <= maxOffset,
        "Max offset of "
            + maxOffset
            + " exceeded: "
            + pagingRequest.getOffset()
            + " + "
            + pagingRequest.getLimit());
  }

  @Override
  public SearchResponse<Event, EventSearchParameter> search(EventSearchRequest searchRequest) {
    if (searchRequest == null) {
      return EMPTY_RESPONSE;
    }

    validatePagingRequest(searchRequest);

    if (!hasReplaceableScientificNames(searchRequest)) {
      return EMPTY_RESPONSE;
    }

    // build request
    SearchRequest esRequest =
        esSearchRequestBuilder.buildSearchRequest(searchRequest, esIndex, recordsReader == null);
    LOG.debug("ES request: {}", esRequest);

    // perform the search
    try {
      co.elastic.clients.elasticsearch.core.SearchResponse<Map<String, Object>> esResponse =
          esClient.search(esRequest, (Class<Map<String, Object>>) (Class<?>) Map.class);
      return recordsReader == null
          ? esResponseParser.buildSearchResponse(esResponse, searchRequest)
          : esResponseParser.buildSearchResponse(esResponse, searchRequest, searchRecordsReader.hitsMapper());
    } catch (Exception e) {
      LOG.error("Error executing the search operation", e);
      throw new SearchException(e);
    }
  }

  /**
   * Tries to get the corresponding name usage keys from the scientific_name parameter values.
   *
   * @return true: if the request doesn't contain any scientific_name parameter or if any scientific
   *     name was found false: if none scientific name was found
   */
  private boolean hasReplaceableScientificNames(EventSearchRequest request) {
    boolean hasValidReplaces = true;
    if (request.getParameters().containsKey(EventSearchParameter.SCIENTIFIC_NAME)) {
      hasValidReplaces = false;
      Collection<String> values = request.getParameters().get(EventSearchParameter.SCIENTIFIC_NAME);
      List<String> replacedValues = new ArrayList<>();
      for (String value : values) {
        NameUsageMatchResponse nameUsageMatch =
            nameUsageMatchingService.match(
                NameUsageMatchRequest.builder()
                    .withScientificName(value)
                    .withStrict(false)
                    .withVerbose(false)
                    .build());
        if (nameUsageMatch.getDiagnostics().getMatchType()
            == NameUsageMatchResponse.MatchType.EXACT) {
          hasValidReplaces = true;
          replacedValues.add(value);
          request.addParameter(EventSearchParameter.TAXON_KEY, nameUsageMatch.getUsage().getKey());
        }
      }
      values.removeAll(replacedValues);
    }
    return hasValidReplaces;
  }

}
