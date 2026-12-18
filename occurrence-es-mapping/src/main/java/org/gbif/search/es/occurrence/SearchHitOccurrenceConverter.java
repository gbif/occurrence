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
package org.gbif.search.es.occurrence;

import org.gbif.api.model.Constants;
import org.gbif.api.model.common.Classification;
import org.gbif.api.model.common.Identifier;
import org.gbif.api.model.common.MediaObject;
import org.gbif.api.model.occurrence.AgentIdentifier;
import org.gbif.api.model.occurrence.Gadm;
import org.gbif.api.model.occurrence.GadmFeature;
import org.gbif.api.model.occurrence.NucleotideSequence;
import org.gbif.api.model.occurrence.Occurrence;
import org.gbif.api.model.occurrence.OccurrenceRelation;
import org.gbif.api.model.occurrence.VerbatimOccurrence;
import org.gbif.api.util.IsoDateInterval;
import org.gbif.api.util.VocabularyUtils;
import org.gbif.api.v2.RankedName;
import org.gbif.api.v2.Usage;
import org.gbif.api.vocabulary.AgentIdentifierType;
import org.gbif.api.vocabulary.BasisOfRecord;
import org.gbif.api.vocabulary.Continent;
import org.gbif.api.vocabulary.Country;
import org.gbif.api.vocabulary.EndpointType;
import org.gbif.api.vocabulary.License;
import org.gbif.api.vocabulary.MediaType;
import org.gbif.api.vocabulary.OccurrenceIssue;
import org.gbif.api.vocabulary.OccurrenceStatus;
import org.gbif.api.vocabulary.Rank;
import org.gbif.api.vocabulary.TaxonomicStatus;
import org.gbif.dwc.terms.DcTerm;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.GadmTerm;
import org.gbif.dwc.terms.GbifInternalTerm;
import org.gbif.dwc.terms.GbifTerm;
import org.gbif.dwc.terms.IucnTerm;
import org.gbif.dwc.terms.Term;
import org.gbif.dwc.terms.UnknownTerm;
import org.gbif.predicate.query.EsField;
import org.gbif.search.es.ChecklistEsField;
import org.gbif.search.es.SearchHitConverter;
import org.gbif.search.es.event.EventEsField;
import org.gbif.terms.utils.TermUtils;

import java.net.URI;
import java.text.ParseException;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.base.Strings;
import com.google.common.collect.Maps;

import co.elastic.clients.elasticsearch.core.search.Hit;

public class SearchHitOccurrenceConverter extends SearchHitConverter<Occurrence> {

  private final boolean excludeInterpretedFromVerbatim;
  private final OccurrenceEsFieldMapper occurrenceEsFieldMapper;

  public SearchHitOccurrenceConverter(
    OccurrenceEsFieldMapper occurrenceEsFieldMapper,
    boolean excludeInterpretedFromVerbatim) {
    this.occurrenceEsFieldMapper = occurrenceEsFieldMapper;
    this.excludeInterpretedFromVerbatim = excludeInterpretedFromVerbatim;
  }

  /** Interpreted and verbatim views of the same hit */
  public record OccurrenceViews(Occurrence interpreted, VerbatimOccurrence verbatim) {}

  /**
   * Converts a hit into both views, as {@link #apply(Hit)} and {@link #toVerbatimOccurrence(Hit)}
   * would, parsing the verbatim extensions only once: both views share the same extensions map,
   * so neither must be modified when the other is still in use.
   */
  public OccurrenceViews toViews(Hit<Map<String, Object>> hit) {
    SharedExtensions extensions = new SharedExtensions();
    return new OccurrenceViews(apply(hit, extensions), toVerbatimOccurrence(hit, extensions));
  }

  @Override
  public Occurrence apply(Hit<Map<String, Object>> hit) {
    return apply(hit, this::parseExtensionsMap);
  }

  private Occurrence apply(
    Hit<Map<String, Object>> hit,
    Function<Map<String, Object>, Map<String, List<Map<Term, String>>>> extensionsParser) {
    // create occurrence
    Occurrence occ = new Occurrence();

    // set fields
    setOccurrenceFields(hit, occ);
    setLocationFields(hit, occ);
    setTemporalFields(hit, occ);
    setCrawlingFields(hit, occ);
    setDatasetFields(hit, occ);
    setTaxonFields(hit, occ);
    setClassifications(hit, occ);
    setGrscicollFields(hit, occ);
    setDnaFields(hit, occ);

    // issues
    getListValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.issue).getValueFieldName())
      .ifPresent(
        v ->
          occ.setIssues(
            v.stream().map(issue -> VocabularyUtils.lookup(issue, OccurrenceIssue.class))
              .filter(Optional::isPresent)
              .map(Optional::get)
              .collect(Collectors.toSet())));

    // multimedia extension
    parseMultimediaItems(hit, occ);

    parseAgentIds(hit, occ);

    // add verbatim fields
    occ.getVerbatimFields().putAll(extractVerbatimFields(hit));

    // add verbatim fields
    getMapValue(hit, occurrenceEsFieldMapper.getEsField(UnknownTerm.build("verbatim")).getValueFieldName()).ifPresent(verbatimData -> {
      if (verbatimData.containsKey("extensions" )) {
        occ.setExtensions(extensionsParser.apply((Map<String, Object>)verbatimData.get("extensions")));
      }
    });

    setIdentifier(hit, occ);

    return occ;
  }

  private Map<Term, String> extractVerbatimFields(Hit<Map<String, Object>> hit) {
    Map<String, Object> verbatimFields = (Map<String, Object>) hit.source().get("verbatim");
    if(verbatimFields == null) {
      return Collections.emptyMap();
    }
    Map<String, String> verbatimCoreFields = (Map<String, String>) verbatimFields.get("core");
    Stream<AbstractMap.SimpleEntry<Term, String>> termMap =
      verbatimCoreFields.entrySet().stream()
        .map(e -> new AbstractMap.SimpleEntry<>(mapTerm(e.getKey()), e.getValue()));
    if (excludeInterpretedFromVerbatim) {
      termMap = termMap.filter(e -> !TermUtils.isInterpretedSourceTerm(e.getKey()));
    }
    return termMap.collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  /**
   * Transforms a SearchHit into a suitable Verbatim map of terms.
   */
  public VerbatimOccurrence toVerbatimOccurrence(Hit<Map<String, Object>> hit) {
    return toVerbatimOccurrence(hit, this::parseExtensionsMap);
  }

  private VerbatimOccurrence toVerbatimOccurrence(
    Hit<Map<String, Object>> hit,
    Function<Map<String, Object>, Map<String, List<Map<Term, String>>>> extensionsParser) {
    VerbatimOccurrence vOcc = new VerbatimOccurrence();
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.publishingCountry), v -> Country.fromIsoCode(v.toUpperCase()))
      .ifPresent(vOcc::setPublishingCountry);
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.datasetKey), UUID::fromString).ifPresent(vOcc::setDatasetKey);
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.installationKey), UUID::fromString).ifPresent(vOcc::setInstallationKey);
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.publishingOrgKey), UUID::fromString)
      .ifPresent(vOcc::setPublishingOrgKey);
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.protocol), EndpointType::fromString).ifPresent(vOcc::setProtocol);

    getListValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.networkKey).getValueFieldName())
      .ifPresent(
        v -> vOcc.setNetworkKeys(v.stream().map(UUID::fromString).collect(Collectors.toList())));
    getListValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.datasetCategory))
      .ifPresent(vOcc::setDatasetCategory);
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.crawlId), Integer::valueOf).ifPresent(vOcc::setCrawlId);
    getDateValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.lastParsed)).ifPresent(vOcc::setLastParsed);
    getDateValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.lastCrawled)).ifPresent(vOcc::setLastCrawled);
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.gbifID), Long::valueOf)
      .ifPresent(
        id -> {
          vOcc.setKey(id);
          vOcc.getVerbatimFields().put(GbifTerm.gbifID, String.valueOf(id));
        });

    setIdentifier(hit, vOcc);

    // add verbatim fields
    getMapValue(hit, occurrenceEsFieldMapper.getEsField(EsField.VERBATIM).getValueFieldName()).ifPresent(verbatimData -> {
      vOcc.getVerbatimFields().putAll(parseVerbatimTermMap((Map<String, Object>)(verbatimData).get("core")));
      if (verbatimData.containsKey("extensions" )) {
        vOcc.setExtensions(extensionsParser.apply((Map<String, Object>)verbatimData.get("extensions")));
      }
    });

    return vOcc;
  }

  /**
   * Parses the extensions of one hit once: called again with the same raw extensions map, it
   * returns the map it parsed the first time.
   */
  private final class SharedExtensions
    implements Function<Map<String, Object>, Map<String, List<Map<Term, String>>>> {

    private Map<String, Object> raw;
    private Map<String, List<Map<Term, String>>> parsed;

    @Override
    public Map<String, List<Map<Term, String>>> apply(Map<String, Object> extensions) {
      if (parsed == null || extensions != raw) {
        raw = extensions;
        parsed = parseExtensionsMap(extensions);
      }
      return parsed;
    }
  }

  private Map<String, List<Map<Term, String>>> parseExtensionsMap(Map<String, Object> extensions) {
    // parse extensions
    Map<String, List<Map<Term, String>>> extTerms = Maps.newHashMap();
    for (String rowType : extensions.keySet()) {
      List<Map<Term, String>> records = new ArrayList<>();
      // transform records to term based map
      for (Map<String, Object> rawRecord : (List<Map<String, Object>>) extensions.get(rowType)) {
        records.add(parseVerbatimTermMap(rawRecord));
      }
      extTerms.put(rowType, records);
    }
    return extTerms;
  }

  /**
   * Parses a simple string based map into a Term based map, ignoring any non term entries and not parsing nested
   * e.g. extensions data.
   * This produces a Map of verbatim data.
   */
  private Map<Term, String> parseVerbatimTermMap(Map<String, Object> data) {

    Map<Term, String> terms = Maps.newHashMap();
    data.forEach( (simpleTermName,value) -> {
      if (Objects.nonNull(value) && !simpleTermName.equalsIgnoreCase("extensions")) {
        Term term = TERM_FACTORY.findTerm(simpleTermName);
        terms.put(term, value.toString());
      }
    });

    return terms;
  }

  /**
   * The id (the <id> reference in the DWCA meta.xml) is an identifier local to the DWCA, and could only have been
   * used for "un-starring" a DWCA star record. However, we've exposed it as DcTerm.identifier for a long time in
   * our public API v1, so we continue to do this.
   */
  private void setIdentifier(Hit<Map<String, Object>> hit, VerbatimOccurrence occ) {

    String institutionCode = occ.getVerbatimField(DwcTerm.institutionCode);
    String collectionCode = occ.getVerbatimField(DwcTerm.collectionCode);
    String catalogNumber = occ.getVerbatimField(DwcTerm.catalogNumber);

    // id format following the convention of DwC (http://rs.tdwg.org/dwc/terms/#occurrenceID)
    String triplet = String.join(":", "urn:catalog", institutionCode, collectionCode, catalogNumber);

    String gbifId = Optional.ofNullable(occ.getKey()).map(x -> Long.toString(x)).orElse("");
    String occId = occ.getVerbatimField(DwcTerm.occurrenceID);

    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DcTerm.identifier))
      .filter(k -> !k.equals(gbifId) && (!Strings.isNullOrEmpty(occId) || !k.equals(triplet)))
      .ifPresent(result -> occ.getVerbatimFields().put(DcTerm.identifier, result));
  }

  private void setOccurrenceFields(Hit<Map<String, Object>> hit, Occurrence occ) {
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.gbifID), Long::valueOf)
      .ifPresent(
        id -> {
          occ.setKey(id);
          occ.getVerbatimFields().put(GbifTerm.gbifID, String.valueOf(id));
        });
    getValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.basisOfRecord), BasisOfRecord::valueOf).ifPresent(occ::setBasisOfRecord);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.establishmentMeans)).ifPresent(occ::setEstablishmentMeans);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.lifeStage)).ifPresent(occ::setLifeStage);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.degreeOfEstablishment)).ifPresent(occ::setDegreeOfEstablishment);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.pathway)).ifPresent(occ::setPathway);
    getDateValue(hit, occurrenceEsFieldMapper.getEsField(DcTerm.modified)).ifPresent(occ::setModified);
    getValue(hit, occurrenceEsFieldMapper.getEsField(DcTerm.references), URI::create).ifPresent(occ::setReferences);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.sex)).ifPresent(occ::setSex);
    getListValueAsString(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.typeStatus).getValueFieldName()).ifPresent(occ::setTypeStatus);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.typifiedName)).ifPresent(occ::setTypifiedName);
    getValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.individualCount), Integer::valueOf).ifPresent(occ::setIndividualCount);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DcTerm.identifier))
      .ifPresent(
        v -> {
          Identifier identifier = new Identifier();
          identifier.setIdentifier(v);
          occ.setIdentifiers(Collections.singletonList(identifier));
        });

    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DcTerm.relation))
      .ifPresent(
        v -> {
          OccurrenceRelation occRelation = new OccurrenceRelation();
          occRelation.setId(v);
          occ.setRelations(Collections.singletonList(occRelation));
        });
    getListValueAsString(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.projectID)).ifPresent(occ::setProjectId);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.programmeAcronym)).ifPresent(occ::setProgrammeAcronym);

    getListValueAsString(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.associatedSequences).getValueFieldName()).ifPresent(occ::setAssociatedSequences);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.sampleSizeUnit)).ifPresent(occ::setSampleSizeUnit);
    getDoubleValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.sampleSizeValue)).ifPresent(occ::setSampleSizeValue);
    getDoubleValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.organismQuantity)).ifPresent(occ::setOrganismQuantity);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.organismQuantityType)).ifPresent(occ::setOrganismQuantityType);
    getDoubleValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.relativeOrganismQuantity)).ifPresent(occ::setRelativeOrganismQuantity);
    getBooleanValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.isSequenced)).ifPresent(occ::setIsSequenced);
    getValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.occurrenceStatus), OccurrenceStatus::valueOf).ifPresent(occ::setOccurrenceStatus);
    getBooleanValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.isInCluster)).ifPresent(occ::setIsInCluster);
    getListValueAsString(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.datasetID).getValueFieldName()).ifPresent(occ::setDatasetID);
    getListValueAsString(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.datasetName).getValueFieldName()).ifPresent(occ::setDatasetName);
    getListValueAsString(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.recordedBy).getValueFieldName()).ifPresent(occ::setRecordedBy);
    getListValueAsString(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.identifiedBy).getValueFieldName()).ifPresent(occ::setIdentifiedBy);
    getListValueAsString(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.preparations).getValueFieldName()).ifPresent(occ::setPreparations);
    getListValueAsString(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.samplingProtocol).getValueFieldName()).ifPresent(occ::setSamplingProtocol);
    getListValueAsString(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.otherCatalogNumbers).getValueFieldName()).ifPresent(occ::setOtherCatalogNumbers);

    //Geological context
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.earliestEonOrLowestEonothem)).ifPresent(occ::setEarliestEonOrLowestEonothem);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.latestEonOrHighestEonothem)).ifPresent(occ::setLatestEonOrHighestEonothem);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.earliestEraOrLowestErathem)).ifPresent(occ::setEarliestEraOrLowestErathem);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.latestEraOrHighestErathem)).ifPresent(occ::setLatestEraOrHighestErathem);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.earliestPeriodOrLowestSystem)).ifPresent(occ::setEarliestPeriodOrLowestSystem);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.latestPeriodOrHighestSystem)).ifPresent(occ::setLatestPeriodOrHighestSystem);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.earliestEpochOrLowestSeries)).ifPresent(occ::setEarliestEpochOrLowestSeries);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.latestEpochOrHighestSeries)).ifPresent(occ::setLatestEpochOrHighestSeries);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.earliestAgeOrLowestStage)).ifPresent(occ::setEarliestAgeOrLowestStage);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.latestAgeOrHighestStage)).ifPresent(occ::setLatestAgeOrHighestStage);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.lowestBiostratigraphicZone)).ifPresent(occ::setLowestBiostratigraphicZone);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.highestBiostratigraphicZone)).ifPresent(occ::setHighestBiostratigraphicZone);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.group)).ifPresent(occ::setGroup);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.formation)).ifPresent(occ::setFormation);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.member)).ifPresent(occ::setMember);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.bed)).ifPresent(occ::setBed);
  }

  private void parseAgentIds(Hit<Map<String, Object>> hit, Occurrence occ) {
    Function<Map<String, Object>, AgentIdentifier> mapFn = m -> {
      AgentIdentifier ai = new AgentIdentifier();
      extractStringValue(m, "type", AgentIdentifierType::valueOf).ifPresent(ai::setType);
      extractStringValue(m, "value").ifPresent(ai::setValue);
      return ai;
    };

    getObjectsListValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.recordedByID).getSearchFieldName().replace(".value", ""))
      .map(i -> i.stream().map(mapFn).collect(Collectors.toList()))
      .ifPresent(occ::setRecordedByIds);

    getObjectsListValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.identifiedByID).getSearchFieldName().replace(".value", ""))
      .map(i -> i.stream().map(mapFn).collect(Collectors.toList()))
      .ifPresent(occ::setIdentifiedByIds);
  }

  private void setTemporalFields(Hit<Map<String, Object>> hit, Occurrence occ) {
    getDateValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.dateIdentified)).ifPresent(occ::setDateIdentified);
    getValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.day), Integer::valueOf).ifPresent(occ::setDay);
    getValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.month), Integer::valueOf).ifPresent(occ::setMonth);
    getValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.year), Integer::valueOf).ifPresent(occ::setYear);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(EsField.EVENT_DATE_INTERVAL)).ifPresent(m -> {
      try {
        occ.setEventDate(IsoDateInterval.fromString(m));
      } catch (ParseException e) {}
    });
    getValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.startDayOfYear), Integer::valueOf).ifPresent(occ::setStartDayOfYear);
    getValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.endDayOfYear), Integer::valueOf).ifPresent(occ::setEndDayOfYear);
  }

  private void setLocationFields(Hit<Map<String, Object>> hit, Occurrence occ) {
    getValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.continent), Continent::valueOf).ifPresent(occ::setContinent);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.stateProvince)).ifPresent(occ::setStateProvince);
    getValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.countryCode), Country::fromIsoCode).ifPresent(occ::setCountry);
    getDoubleValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.coordinateAccuracy)).ifPresent(occ::setCoordinateAccuracy);
    getDoubleValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.coordinatePrecision)).ifPresent(occ::setCoordinatePrecision);
    getDoubleValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.coordinateUncertaintyInMeters)).ifPresent(occ::setCoordinateUncertaintyInMeters);
    getDoubleValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.decimalLatitude)).ifPresent(occ::setDecimalLatitude);
    getDoubleValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.decimalLongitude)).ifPresent(occ::setDecimalLongitude);
    getDoubleValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.depth)).ifPresent(occ::setDepth);
    getDoubleValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.depthAccuracy)).ifPresent(occ::setDepthAccuracy);
    getDoubleValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.elevation)).ifPresent(occ::setElevation);
    getDoubleValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.elevationAccuracy)).ifPresent(occ::setElevationAccuracy);
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.waterBody)).ifPresent(occ::setWaterBody);
    getDoubleValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.distanceFromCentroidInMeters)).ifPresent(occ::setDistanceFromCentroidInMeters);
    getListValueAsString(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.higherGeography).getValueFieldName()).ifPresent(occ::setHigherGeography);
    getListValueAsString(hit, occurrenceEsFieldMapper.getEsField(DwcTerm.georeferencedBy).getValueFieldName()).ifPresent(occ::setGeoreferencedBy);
    getListValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.marineRegionID)).ifPresent(occ::setMarineRegionID);
    getListValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.kbaSiteID)).ifPresent(occ::setKbaSiteID);

    Gadm g = new Gadm();
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(GadmTerm.level0Gid)).ifPresent(gid -> {
      g.setLevel0(new GadmFeature());
      g.getLevel0().setGid(gid);
    });
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(GadmTerm.level1Gid)).ifPresent(gid -> {
      g.setLevel1(new GadmFeature());
      g.getLevel1().setGid(gid);
    });
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(GadmTerm.level2Gid)).ifPresent(gid -> {
      g.setLevel2(new GadmFeature());
      g.getLevel2().setGid(gid);
    });
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(GadmTerm.level3Gid)).ifPresent(gid -> {
      g.setLevel3(new GadmFeature());
      g.getLevel3().setGid(gid);
    });
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(GadmTerm.level0Name)).ifPresent(name -> g.getLevel0().setName(name));
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(GadmTerm.level1Name)).ifPresent(name -> g.getLevel1().setName(name));
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(GadmTerm.level2Name)).ifPresent(name -> g.getLevel2().setName(name));
    getStringValue(hit, occurrenceEsFieldMapper.getEsField(GadmTerm.level3Name)).ifPresent(name -> g.getLevel3().setName(name));

    occ.setGadm(g);
  }

  /**
   * This is the old taxon fields method added before the new classifications array was added.
   * Left here for backwards compatibility to support the API with integer taxon keys
   * in the response. This code will need to be removed once the gbif backbone is no longer
   * indexed.
   *
   * @param hit the search hit
   * @param occ the occurrence to set the fields on
   */
  @Deprecated
  private void setTaxonFields(Hit<Map<String, Object>> hit, Occurrence occ) {

    getChecklistIntValue(hit, getChecklistField(GbifTerm.kingdomKey), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setKingdomKey);
    getChecklistStringValue(hit, getChecklistField(DwcTerm.kingdom), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setKingdom);
    getChecklistIntValue(hit, getChecklistField(GbifTerm.phylumKey), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setPhylumKey);
    getChecklistStringValue(hit, getChecklistField(DwcTerm.phylum), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setPhylum);
    getChecklistIntValue(hit, getChecklistField(GbifTerm.classKey), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setClassKey);
    getChecklistStringValue(hit, getChecklistField(DwcTerm.class_), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setClazz);
    getChecklistIntValue(hit, getChecklistField(GbifTerm.orderKey), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setOrderKey);
    getChecklistStringValue(hit, getChecklistField(DwcTerm.order), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setOrder);
    getChecklistIntValue(hit, getChecklistField(GbifTerm.familyKey), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setFamilyKey);
    getChecklistStringValue(hit, getChecklistField(DwcTerm.family), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setFamily);
    getChecklistIntValue(hit, getChecklistField(GbifTerm.genusKey), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setGenusKey);
    getChecklistStringValue(hit, getChecklistField(DwcTerm.genus), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setGenus);
    getChecklistIntValue(hit, getChecklistField(GbifTerm.subgenusKey), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setSubgenusKey);
    getChecklistStringValue(hit, getChecklistField(DwcTerm.subgenus), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setSubgenus);
    getChecklistIntValue(hit, getChecklistField(GbifTerm.speciesKey), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setSpeciesKey);
    getChecklistStringValue(hit, getChecklistField(GbifTerm.species), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setSpecies);
    getChecklistStringValue(hit, getChecklistField(DwcTerm.scientificName), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setScientificName);
    getChecklistStringValue(hit, getChecklistField(DwcTerm.scientificNameAuthorship), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setScientificNameAuthorship);
    getChecklistStringValue(hit, getChecklistField(DwcTerm.specificEpithet), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setSpecificEpithet);
    getChecklistStringValue(hit, getChecklistField(DwcTerm.infraspecificEpithet), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setInfraspecificEpithet);
    getChecklistStringValue(hit, getChecklistField(DwcTerm.genericName), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setGenericName);
    getChecklistStringValue(hit, getChecklistField(DwcTerm.taxonRank), Constants.NUB_DATASET_KEY.toString()).ifPresent(v -> occ.setTaxonRank(Rank.valueOf(v)));
    getChecklistIntValue(hit, getChecklistField(GbifTerm.taxonKey), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setTaxonKey);
    getChecklistIntValue(hit, getChecklistField(GbifTerm.acceptedTaxonKey), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setAcceptedTaxonKey);
    getChecklistStringValue(hit, getChecklistField(GbifTerm.acceptedScientificName), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setAcceptedScientificName);
    getChecklistStringValue(hit, getChecklistField(DwcTerm.taxonomicStatus), Constants.NUB_DATASET_KEY.toString()).ifPresent(v -> occ.setTaxonomicStatus(TaxonomicStatus.valueOf(v)));
    getChecklistStringValue(hit, getChecklistField(IucnTerm.iucnRedListCategory), Constants.NUB_DATASET_KEY.toString()).ifPresent(occ::setIucnRedListCategory);
  }

  private ChecklistEsField getChecklistField(Term term) {
    EsField esField = occurrenceEsFieldMapper.getEsField(term);
    if (esField instanceof OccurrenceEsField) {
      OccurrenceEsField field = (OccurrenceEsField) esField;
      return (ChecklistEsField) field.getEsField();
    } else if (esField instanceof EventEsField) {
      EventEsField field = (EventEsField) esField;
      return (ChecklistEsField) field.getEsField();
    }

    return null;
  }

  private static String removeDepthSuffix(String rank){
    if (rank == null) {
      return null;
    }
    return rank.replaceAll("_\\d+$", "");
  }

  // Helper method to construct a Usage object from a map
  private Usage createUsage(Map<String, String> data) {
    if (data == null) return null;
    return new Usage(
      data.get("key"),
      data.get("name"),
      data.get("rank"),
      data.get("code"),
      data.get("authorship"),
      data.get("genericName"),
      data.get("infragenericEpithet"),
      data.get("specificEpithet"),
      data.get("infraspecificEpithet"),
      data.get("formattedName")
    );
  }

  private void setClassifications(Hit<Map<String, Object>> hit, Occurrence occ) {
    getMapValue(hit, "classifications").map(
      classifications -> classifications.entrySet().stream()
      .collect(Collectors.toMap(
        Map.Entry::getKey,
        mapEntry -> createClassification((Map<String, Object>) mapEntry.getValue()))))
      .ifPresent(occ::setClassifications);
  }

  private Classification createClassification(Map<String, Object> value) {
    if (value == null) return null;

    Classification cl = new Classification();

    // Set the usage
    cl.setUsage(createUsage((Map<String, String>) value.get("usage")));

    // Set the accepted usage, if present
    Optional.ofNullable((Map<String, String>) value.get("acceptedUsage"))
      .map(this::createUsage)
      .ifPresent(cl::setAcceptedUsage);

    //set the classification depth
    Map<String, String> depth = (Map<String, String>) value.get("classificationDepth");
    Collection<String> keysSorted = depth.entrySet().stream().collect(Collectors.toMap(e -> Integer.parseInt(e.getKey()), Map.Entry::getValue)).values();

    Map<String, String> tree = (Map<String, String>) value.get("classification");
    Map<String, String> keyToRank = ((Map<String, String>) value.get("classificationKeys"))
      .entrySet().stream().collect(Collectors.toMap(Map.Entry::getValue, Map.Entry::getKey));

    cl.setIucnRedListCategoryCode((String) value.get("iucnRedListCategoryCode"));
    cl.setEnvironments((List<String>) value.get("environments"));

    cl.setClassification(
      keysSorted.stream()
        .map(key -> new RankedName(
          key,
          tree.get(keyToRank.get(key)),
          removeDepthSuffix(keyToRank.get(key)),
          null)
        )
        .collect(Collectors.toList())
    );

    cl.setTaxonomicStatus((String) value.get("status"));
    cl.setIssues((List<String>) value.get("issues"));

    return cl;
  }


  private void setGrscicollFields(Hit<Map<String, Object>> hit, Occurrence occ) {
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.institutionKey), UUID::fromString).ifPresent(occ::setInstitutionKey);
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.collectionKey), UUID::fromString).ifPresent(occ::setCollectionKey);
  }

  private void setDatasetFields(Hit<Map<String, Object>> hit, Occurrence occ) {
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.publishingCountry), v -> Country.fromIsoCode(v.toUpperCase()))
      .ifPresent(occ::setPublishingCountry);
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.datasetKey), UUID::fromString).ifPresent(occ::setDatasetKey);
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.installationKey), UUID::fromString).ifPresent(occ::setInstallationKey);
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.publishingOrgKey), UUID::fromString)
      .ifPresent(occ::setPublishingOrgKey);
    getValue(hit, occurrenceEsFieldMapper.getEsField(DcTerm.license), v -> License.fromString(v).orElse(null)).ifPresent(occ::setLicense);
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.protocol), EndpointType::fromString).ifPresent(occ::setProtocol);
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.hostingOrganizationKey), UUID::fromString).ifPresent(occ::setHostingOrganizationKey);

    getListValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.networkKey).getValueFieldName())
      .ifPresent(
        v -> occ.setNetworkKeys(v.stream().map(UUID::fromString).collect(Collectors.toList())));
    getListValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.datasetCategory))
      .ifPresent(occ::setDatasetCategory);
  }

  private void setCrawlingFields(Hit<Map<String, Object>> hit, Occurrence occ) {
    getValue(hit, occurrenceEsFieldMapper.getEsField(GbifInternalTerm.crawlId), Integer::valueOf).ifPresent(occ::setCrawlId);
    getDateValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.lastInterpreted)).ifPresent(occ::setLastInterpreted);
    getDateValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.lastParsed)).ifPresent(occ::setLastParsed);
    getDateValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.lastCrawled)).ifPresent(occ::setLastCrawled);
  }

  private void setDnaFields(Hit<Map<String, Object>> hit, Occurrence occ) {
    getListValue(hit, occurrenceEsFieldMapper.getEsField(GbifTerm.dnaSequenceID))
        .ifPresent(occ::setDnaSequenceID);

    // get the nucleotide field name
    Function<EsField, String> fn = e -> e.getValueFieldName().replace("nucleotideSequence.", "");

    getObjectsListValue(
            hit, occurrenceEsFieldMapper.getEsField(EsField.NUCLEOTIDE).getValueFieldName())
        .map(
            list ->
                list.stream()
                    .map(
                        ns -> {
                          NucleotideSequence nucleotideSequence = new NucleotideSequence();

                          getStringValue(ns, fn.apply(OccurrenceEsField.NUCLEOTIDE_SEQUENCE_ID))
                              .ifPresent(nucleotideSequence::setNucleotideSequenceID);
                          getStringValue(ns, fn.apply(OccurrenceEsField.NUCLEOTIDE_TARGET_GENE))
                              .ifPresent(nucleotideSequence::setTargetGene);
                          getStringValue(ns, fn.apply(OccurrenceEsField.NUCLEOTIDE_SEQUENCE))
                              .ifPresent(nucleotideSequence::setSequence);
                          getValue(
                                  ns,
                                  fn.apply(OccurrenceEsField.NUCLEOTIDE_SEQUENCE_LENGTH),
                                  Integer::parseInt)
                              .ifPresent(nucleotideSequence::setSequenceLength);
                          getDoubleValue(ns, fn.apply(OccurrenceEsField.NUCLEOTIDE_GC_CONTENT))
                              .ifPresent(nucleotideSequence::setGcContent);
                          getDoubleValue(
                                  ns, fn.apply(OccurrenceEsField.NUCLEOTIDE_NON_IUPAC_FRACTION))
                              .ifPresent(nucleotideSequence::setNonIupacFraction);
                          getDoubleValue(
                                  ns, fn.apply(OccurrenceEsField.NUCLEOTIDE_NON_ACGTN_FRACTION))
                              .ifPresent(nucleotideSequence::setNonACGTNFraction);
                          getDoubleValue(ns, fn.apply(OccurrenceEsField.NUCLEOTIDE_N_FRACTION))
                              .ifPresent(nucleotideSequence::setnFraction);
                          getValue(
                                  ns,
                                  fn.apply(OccurrenceEsField.NUCLEOTIDE_N_RUNS_CAPPED),
                                  Integer::parseInt)
                              .ifPresent(nucleotideSequence::setnRunsCapped);
                          getBooleanValue(
                                  ns,
                                  fn.apply(OccurrenceEsField.NUCLEOTIDE_NATURAL_LANGUAGE_DETECTED))
                              .ifPresent(nucleotideSequence::setNaturalLanguageDetected);
                          getBooleanValue(ns, fn.apply(OccurrenceEsField.NUCLEOTIDE_ENDS_TRIMMED))
                              .ifPresent(nucleotideSequence::setEndsTrimmed);
                          getBooleanValue(
                                  ns,
                                  fn.apply(OccurrenceEsField.NUCLEOTIDE_GAPS_OR_WHITESPACE_REMOVED))
                              .ifPresent(nucleotideSequence::setGapsOrWhitespaceRemoved);
                          getBooleanValue(ns, fn.apply(OccurrenceEsField.NUCLEOTIDE_INVALID))
                              .ifPresent(nucleotideSequence::setInvalid);

                          return nucleotideSequence;
                        })
                    .collect(Collectors.toList()))
        .ifPresent(occ::setNucleotideSequence);
  }

  private void parseMultimediaItems(Hit<Map<String, Object>> hit, Occurrence occ) {

    Function<Map<String, Object>, MediaObject> mapFn = m -> {
      MediaObject mediaObject = new MediaObject();

      extractStringValue(m, "type", MediaType::valueOf).ifPresent(mediaObject::setType);
      extractStringValue(m, "identifier", URI::create).ifPresent(mediaObject::setIdentifier);
      extractStringValue(m, "references", URI::create).ifPresent(mediaObject::setReferences);
      extractStringValue(m, "created", STRING_TO_DATE).ifPresent(mediaObject::setCreated);
      extractStringValue(m, "format").ifPresent(mediaObject::setFormat);
      extractStringValue(m, "audience").ifPresent(mediaObject::setAudience);
      extractStringValue(m, "contributor").ifPresent(mediaObject::setContributor);
      extractStringValue(m, "creator").ifPresent(mediaObject::setCreator);
      extractStringValue(m, "description").ifPresent(mediaObject::setDescription);
      extractStringValue(m, "publisher").ifPresent(mediaObject::setPublisher);
      extractStringValue(m, "rightsHolder").ifPresent(mediaObject::setRightsHolder);
      extractStringValue(m, "source").ifPresent(mediaObject::setSource);
      extractStringValue(m, "title").ifPresent(mediaObject::setTitle);
      extractStringValue(m, "license")
        .map(license ->
               License.fromString(license)
                 .map(l -> Optional.ofNullable(l.getLicenseUrl()).orElse(license))
                 .orElse(license))
        .ifPresent(mediaObject::setLicense);

      return mediaObject;
    };


    getObjectsListValue(hit, occurrenceEsFieldMapper.getEsField(UnknownTerm.build("multimediaItems")).getValueFieldName())
      .map(i -> i.stream().map(mapFn).collect(Collectors.toList()))
      .ifPresent(occ::setMedia);
  }

}
