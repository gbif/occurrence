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
package org.gbif.occurrence.search.es;

import jakarta.validation.constraints.Min;
import org.gbif.api.model.common.search.SearchResponse;
import org.gbif.api.model.occurrence.Occurrence;
import org.gbif.api.model.occurrence.VerbatimOccurrence;
import org.gbif.api.model.occurrence.search.OccurrencePredicateSearchRequest;
import org.gbif.api.model.occurrence.search.OccurrenceSearchParameter;
import org.gbif.api.model.occurrence.search.OccurrenceSearchRequest;
import org.gbif.api.model.predicate.Predicate;
import org.gbif.api.service.occurrence.OccurrenceSearchService;
import org.gbif.kvs.species.NameUsageMatchRequest;
import org.gbif.occurrence.search.BatchResponse;
import org.gbif.occurrence.search.OccurrenceGetByKey;
import org.gbif.occurrence.search.SearchException;
import org.gbif.occurrence.search.SearchTermService;
import org.gbif.occurrence.search.records.EsSourceRecordsFallback;
import org.gbif.occurrence.search.records.HBaseRecordsStore;
import org.gbif.occurrence.search.records.RecordsReader;
import org.gbif.rest.client.species.NameUsageMatchResponse;
import org.gbif.rest.client.species.NameUsageMatchingService;
import org.gbif.search.es.occurrence.OccurrenceEsFieldMapper;
import org.gbif.search.es.occurrence.OccurrenceEsResponseParser;
import org.gbif.search.es.occurrence.SearchHitOccurrenceConverter;
import org.gbif.vocabulary.client.ConceptClient;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;

import org.apache.hadoop.hbase.client.Connection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.CountRequest;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.search.Hit;
import jakarta.annotation.Nullable;

/**
 * Occurrence search service.
 *
 * <p>When an HBase records table is configured ({@code occurrence.search.records.table}),
 * Elasticsearch only returns the ids of the matching records and the records are read from the
 * table. Otherwise, the records are built from the _source of the Elasticsearch documents.
 *
 * <p>While the indices keep the _source ({@code occurrence.search.es.sourceEnabled}, true by
 * default), the records missing from the table, or all of them when it can't be read, are read once
 * more from the _source of their documents: {@link OccurrenceGetByKey} methods first read the record
 * from HBase and, when it isn't there, from Elasticsearch.
 */
@Component
public class OccurrenceSearchEsImpl implements OccurrenceSearchService, OccurrenceGetByKey, SearchTermService {

  private static final Logger LOG = LoggerFactory.getLogger(OccurrenceSearchEsImpl.class);

  private final NameUsageMatchingService nameUsageMatchingService;
  private final ElasticsearchClient esClient;
  private final String esIndex;
  private final int maxLimit;
  private final int maxOffset;
  private final EsFulltextSuggestBuilder esFulltextSuggestBuilder;
  private final OccurrenceEsFieldMapper esFieldMapper;
  private final OccurrenceEsSearchRequestBuilder esSearchRequestBuilder;
  private final OccurrenceEsResponseParser esResponseParser;
  private final SearchHitOccurrenceConverter searchHitOccurrenceConverter;
  private final UUID defaultChecklistKey;
  /** Reader of the HBase records table only, null when the records are read from the _source. */
  @Nullable private final RecordsReader<Occurrence> recordsReader;
  /** Reader of search pages, with the _source fallback for the records missing from the table. */
  @Nullable private final RecordsReader<Occurrence> searchRecordsReader;
  /** Records built from the _source of the Elasticsearch documents, fetched by id. */
  private final EsSourceRecordsFallback<Occurrence> sourceRecords;
  private final boolean sourceEnabled;

  @Autowired
  public OccurrenceSearchEsImpl(
    ElasticsearchClient esClient,
    NameUsageMatchingService nameUsageMatchingService,
    @Value("${occurrence.search.max.offset}") int maxOffset,
    @Value("${occurrence.search.max.limit}") int maxLimit,
    @Value("${occurrence.search.es.index}") String esIndex,
    OccurrenceEsFieldMapper esFieldMapper,
    ConceptClient conceptClient,
    @Value("${defaultChecklistKey}") UUID defaultChecklistKey,
    @Value("${occurrence.search.es.defaultShardSize:100}") int defaultShardSize,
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
    this.esFieldMapper = esFieldMapper;
    this.esFulltextSuggestBuilder = new EsFulltextSuggestBuilder(esFieldMapper);
    this.esSearchRequestBuilder =
        new OccurrenceEsSearchRequestBuilder(
            esFieldMapper, conceptClient, nameUsageMatchingService, defaultChecklistKey, defaultShardSize);
    this.searchHitOccurrenceConverter = new SearchHitOccurrenceConverter(esFieldMapper, true);
    this.esResponseParser = new OccurrenceEsResponseParser(esFieldMapper, searchHitOccurrenceConverter);
    this.defaultChecklistKey = defaultChecklistKey;
    this.sourceEnabled = sourceEnabled;
    this.sourceRecords =
        new EsSourceRecordsFallback<>(
            esClient,
            esIndex,
            searchHitOccurrenceConverter,
            searchHitOccurrenceConverter::toVerbatimOccurrence);
    this.recordsReader =
        Strings.isNullOrEmpty(recordsTable)
            ? null
            : RecordsReader.occurrences(
                HBaseRecordsStore.occurrences(hbaseConnection.getObject(), recordsTable));
    this.searchRecordsReader =
        recordsReader == null
            ? null
            : recordsReader.withFallback(sourceEnabled ? sourceRecords : null);
    LOG.info(
        "Occurrence records read from {}",
        recordsReader == null
            ? "the Elasticsearch _source"
            : "HBase table " + recordsTable + (sourceEnabled ? ", falling back to the Elasticsearch _source" : ""));
  }

  /** The _source is fetched when the records aren't read from HBase or it can be their fallback. */
  private boolean fetchSource() {
    return recordsReader == null || sourceEnabled;
  }

  private <T> T getByQuery(Query query, Function<Hit<Map<String, Object>>, T> mapper) {
    SearchRequest searchRequest =
        SearchRequest.of(
            s ->
                s.index(esIndex)
                    .size(1)
                    .query(query)
                    .source(BaseEsSearchRequestBuilder.sourceConfig(fetchSource())));
    try {
      co.elastic.clients.elasticsearch.core.SearchResponse<Map> response = esClient.search(searchRequest, Map.class);
      List<Hit<Map>> hits = response.hits().hits();
      if (hits != null && !hits.isEmpty()) {
        @SuppressWarnings("unchecked")
        Hit<Map<String, Object>> hit = (Hit<Map<String, Object>>) (Hit<?>) hits.get(0);
        return mapper.apply(hit);
      }
      return null;
    } catch (IOException ex) {
      throw new SearchException(ex);
    }
  }

  private <T> T searchByKey(Long key, Function<Hit<Map<String, Object>>, T> mapper) {
    return getByQuery(Query.of(q -> q.ids(i -> i.values(key.toString()))), mapper);
  }

  private <T> T  searchByDatasetKeyAndOccurrenceId(
      UUID datasetKey, String occurrenceId, Function<Hit<Map<String, Object>>, T> mapper) {
    return getByQuery(
        Query.of(
            q ->
                q.bool(
                    b ->
                        b.must(
                                m ->
                                    m.term(
                                        t ->
                                            t.field(
                                                    esFieldMapper.getSearchFieldName(
                                                        OccurrenceSearchParameter.DATASET_KEY))
                                                .value(v -> v.stringValue(datasetKey.toString()))))
                            .must(
                                m ->
                                    m.term(
                                        t ->
                                            t.field(
                                                    esFieldMapper.getExactMatchFieldName(
                                                        OccurrenceSearchParameter.OCCURRENCE_ID))
                                                .value(v -> v.stringValue(occurrenceId)))))),
        mapper);
  }

  /**
   * Reads the record of the hit from HBase or, when it isn't there and the _source is enabled, from
   * the _source of the hit. Without HBase the record is always read from the _source.
   */
  private <T> Function<Hit<Map<String, Object>>, T> hitReader(
      Function<String, T> tableReader, Function<Hit<Map<String, Object>>, T> sourceReader) {
    return hit -> {
      if (recordsReader != null) {
        T record = tableReader.apply(hit.id());
        if (record != null || !sourceEnabled) {
          return record;
        }
      }
      return fromSource(sourceReader).apply(hit);
    };
  }

  /** Documents of indices with the _source disabled come without it, as if they didn't exist. */
  private static <T> Function<Hit<Map<String, Object>>, T> fromSource(
      Function<Hit<Map<String, Object>>, T> sourceReader) {
    return hit -> hit.source() == null ? null : sourceReader.apply(hit);
  }

  @Override
  public Occurrence get(Long key) {
    if (recordsReader != null) {
      if (key == null) {
        return null;
      }
      Occurrence occurrence = recordsReader.get(key.toString());
      if (occurrence != null || !sourceEnabled) {
        return occurrence;
      }
    }
    return searchByKey(key, fromSource(searchHitOccurrenceConverter));
  }

  /**
   * Reads the records from HBase and the ones missing there, when the _source is enabled, from
   * Elasticsearch. Without HBase the records are read from Elasticsearch.
   */
  @Override
  public Map<Long, Occurrence> getByKeys(List<Long> keys) {
    List<Long> distinctKeys = BatchResponse.distinctKeys(keys, maxLimit);
    List<String> ids = distinctKeys.stream().map(String::valueOf).toList();
    Map<String, Occurrence> byId =
        searchRecordsReader != null ? searchRecordsReader.getById(ids) : sourceRecords.get(ids);
    Map<Long, Occurrence> occurrences = new LinkedHashMap<>();
    for (Long key : distinctKeys) {
      Occurrence occurrence = byId.get(key.toString());
      if (occurrence != null) {
        occurrences.put(key, occurrence);
      }
    }
    return occurrences;
  }

  @Nullable
  @Override
  public Occurrence get(UUID datasetKey, String occurrenceId) {
    return searchByDatasetKeyAndOccurrenceId(
        datasetKey, occurrenceId, hitReader(id -> recordsReader.get(id), searchHitOccurrenceConverter));
  }

  @Nullable
  @Override
  public VerbatimOccurrence getVerbatim(UUID datasetKey, String occurrenceId) {
    return searchByDatasetKeyAndOccurrenceId(
        datasetKey,
        occurrenceId,
        hitReader(
            id -> recordsReader.getVerbatim(id), searchHitOccurrenceConverter::toVerbatimOccurrence));
  }

  @Override
  public VerbatimOccurrence getVerbatim(Long key) {
    if (recordsReader != null) {
      if (key == null) {
        return null;
      }
      VerbatimOccurrence verbatim = recordsReader.getVerbatim(key.toString());
      if (verbatim != null || !sourceEnabled) {
        return verbatim;
      }
    }
    return searchByKey(key, fromSource(searchHitOccurrenceConverter::toVerbatimOccurrence));
  }

  @Override
  public SearchResponse<Occurrence, OccurrenceSearchParameter> search(@Nullable OccurrenceSearchRequest request) {
    if (request == null) {
      SearchResponse<Occurrence, OccurrenceSearchParameter> emptyResponse = new SearchResponse<>();
      emptyResponse.setCount(0L);
      return emptyResponse;
    }

    if (request.getLimit() > maxLimit) {
      request.setLimit(maxLimit);
    }

    Preconditions.checkArgument(
        request.getOffset() + request.getLimit() <= maxOffset,
        "Max offset of "
            + maxOffset
            + " exceeded: "
            + request.getOffset()
            + " + "
            + request.getLimit());

    if (!replaceScientificNamesWithTaxonKeys(request)) {
      SearchResponse<Occurrence, OccurrenceSearchParameter> emptyResponse = new SearchResponse<>(request);
      emptyResponse.setCount(0L);
      return emptyResponse;
    }

    // build request
    SearchRequest esRequest =
        esSearchRequestBuilder.buildSearchRequest(request, esIndex, recordsReader == null);
    LOG.debug("ES request: {}", esRequest);

    // perform the search
    try {
      co.elastic.clients.elasticsearch.core.SearchResponse<Map<String, Object>> esResponse =
          esClient.search(esRequest, (Class<Map<String, Object>>) (Class<?>) Map.class);
      return recordsReader == null
          ? esResponseParser.buildSearchResponse(esResponse, request)
          : esResponseParser.buildSearchResponse(esResponse, request, searchRecordsReader.hitsMapper());
    } catch (Exception e) {
      if (e instanceof ElasticsearchException) {
        LOG.error("ElasticsearchException response error: {}", ((ElasticsearchException) e).response().error());
      }
      LOG.error("Error executing the search operation:", e);
      throw new SearchException(e);
    }
  }

  @Override
  public SearchResponse<Occurrence, OccurrenceSearchParameter> search(OccurrencePredicateSearchRequest request) {
   return search((OccurrenceSearchRequest) request);
  }

  @Override
  public List<String> suggestCatalogNumbers(String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.CATALOG_NUMBER, limit);
  }

  @Override
  public List<String> suggestCollectionCodes(String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.COLLECTION_CODE, limit);
  }

  @Override
  public List<String> suggestRecordedBy(String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.RECORDED_BY, limit);
  }
  @Override
  public List<String> suggestIdentifiedBy(String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.IDENTIFIED_BY, limit);
  }

  @Override
  public List<String> suggestInstitutionCodes(String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.INSTITUTION_CODE, limit);
  }

  @Override
  public List<String> suggestRecordNumbers(String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.RECORD_NUMBER, limit);
  }

  @Override
  public List<String> suggestOccurrenceIds(String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.OCCURRENCE_ID, limit);
  }

  @Override
  public List<String> suggestOrganismIds(@Min(1L) String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.ORGANISM_ID, limit);
  }

  @Override
  public List<String> suggestLocalities(@Min(1L) String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.LOCALITY, limit);
  }

  @Override
  public List<String> suggestWaterBodies(@Min(1L) String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.WATER_BODY, limit);
  }

  @Override
  public List<String> suggestStateProvinces(@Min(1L) String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.STATE_PROVINCE, limit);
  }

  @Override
  public List<String> suggestSamplingProtocol(@Min(1L) String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.SAMPLING_PROTOCOL, limit);
  }

  @Override
  public List<String> suggestEventId(@Min(1L) String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.EVENT_ID, limit);
  }

  @Override
  public List<String> suggestParentEventId(@Min(1L) String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.PARENT_EVENT_ID, limit);
  }

  @Override
  public List<String> suggestOtherCatalogNumbers(@Min(1L) String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.OTHER_CATALOG_NUMBERS, limit);
  }

  @Override
  public List<String> suggestDatasetName(@Min(1L) String prefix, @Nullable Integer limit) {
    return suggestTermByField(prefix, OccurrenceSearchParameter.DATASET_NAME, limit);
  }

  @Override
  public List<String> searchFieldTerms(String query, OccurrenceSearchParameter parameter, @Nullable Integer limit) {
    try {
      SearchRequest searchRequest =
          esFulltextSuggestBuilder.buildSuggestFullTextRequest(query, parameter, limit, esIndex);
      co.elastic.clients.elasticsearch.core.SearchResponse<Map<String, Object>> response =
          esClient.search(searchRequest, (Class<Map<String, Object>>) (Class<?>) Map.class);
      return esFulltextSuggestBuilder.buildSuggestFullTextResponse(parameter, response);
    } catch (IOException e) {
      LOG.error("Error executing the search operation", e);
      throw new SearchException(e);
    }

  }

  /**
   * Searches a indexed terms of a field that matched against the prefix parameter.
   *
   * @param prefix    search term
   * @param parameter mapped field to be searched
   * @param limit     of maximum matches
   *
   * @return a list of elements that matched against the prefix
   */
  public List<String> suggestTermByField(String prefix, OccurrenceSearchParameter parameter, Integer limit) {
    SearchRequest esRequest = esSearchRequestBuilder.buildSuggestQuery(prefix, parameter, limit, esIndex);
    LOG.debug("ES request: {}", esRequest);

    try {
      // perform the search
      co.elastic.clients.elasticsearch.core.SearchResponse<Map<String, Object>> response =
          esClient.search(esRequest, (Class<Map<String, Object>>) (Class<?>) Map.class);
      return esResponseParser.buildSuggestResponse(response, parameter);
    } catch (IOException e) {
      LOG.error("Error executing the search operation", e);
      throw new SearchException(e);
    }

  }

  @Override
  public long countRecords(Predicate predicate) {
    Query query =
        predicate == null
            ? totalCountQuery()
            : EsPredicateUtil.searchQuery(predicate, esFieldMapper, defaultChecklistKey);
    try {
      return esClient.count(CountRequest.of(c -> c.index(esIndex).query(query))).count();
    } catch (IOException e) {
      throw new SearchException(e);
    }
  }

  private Query totalCountQuery() {
    return esFieldMapper
        .getDefaultFilter()
        .map(df -> Query.of(q -> q.bool(b -> b.filter(df))))
        .orElseGet(() -> Query.of(q -> q.matchAll(m -> m)));
  }

  /**
   * Tries to get the corresponding name usage keys from the scientific_name parameter values.
   *
   * @return true: if the request doesn't contain any scientific_name parameter or if any scientific
   * name was found false: if none scientific name was found
   */
  private boolean replaceScientificNamesWithTaxonKeys(OccurrenceSearchRequest request) {
    boolean hasValidReplaces = true;
    if (request.getParameters().containsKey(OccurrenceSearchParameter.SCIENTIFIC_NAME)) {
      hasValidReplaces = false;

      Collection<String> scientificNames = request.getParameters().get(OccurrenceSearchParameter.SCIENTIFIC_NAME);
      Collection<String> checklistKeys = request.getParameters().get(OccurrenceSearchParameter.CHECKLIST_KEY);
      String checklistKey = defaultChecklistKey.toString();
      if (checklistKeys != null && !checklistKeys.isEmpty()) {
        checklistKey = checklistKeys.iterator().next();
      }

      List<String> scientificNamesToBeRemoved = new ArrayList<>();

      for (String scientificName : scientificNames) {

        NameUsageMatchResponse nameUsageMatch = nameUsageMatchingService.match(NameUsageMatchRequest.builder()
          .withChecklistKey(checklistKey)
          .withScientificName(scientificName)
          .withStrict(false)
          .withVerbose(false)
          .build());
        if (nameUsageMatch.getDiagnostics().getMatchType() == NameUsageMatchResponse.MatchType.EXACT && Objects.nonNull(nameUsageMatch.getUsage())) {
          hasValidReplaces = true;
          scientificNamesToBeRemoved.add(scientificName);
          if (nameUsageMatch.getAcceptedUsage() != null) {
            request.addParameter(OccurrenceSearchParameter.TAXON_KEY, nameUsageMatch.getAcceptedUsage().getKey());
          } else {
            request.addParameter(OccurrenceSearchParameter.TAXON_KEY, nameUsageMatch.getUsage().getKey());
          }
        }
      }

      // remove all scientific names that were replaced by taxonKey
      scientificNames.removeAll(scientificNamesToBeRemoved);
    }
    return hasValidReplaces;
  }
}
