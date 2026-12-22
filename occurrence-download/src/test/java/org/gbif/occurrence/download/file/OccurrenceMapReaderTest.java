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
package org.gbif.occurrence.download.file;

import org.gbif.api.model.Constants;
import org.gbif.api.model.common.Classification;
import org.gbif.api.model.common.MediaObject;
import org.gbif.api.model.occurrence.Occurrence;
import org.gbif.api.v2.RankedName;
import org.gbif.api.v2.Usage;
import org.gbif.api.vocabulary.BasisOfRecord;
import org.gbif.api.vocabulary.Continent;
import org.gbif.api.vocabulary.Country;
import org.gbif.api.vocabulary.License;
import org.gbif.api.vocabulary.MediaType;
import org.gbif.api.vocabulary.OccurrenceIssue;
import org.gbif.api.vocabulary.Rank;
import org.gbif.api.vocabulary.TaxonomicStatus;
import org.gbif.dwc.terms.DcTerm;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.GbifTerm;
import org.gbif.dwc.terms.IucnTerm;
import org.gbif.dwc.terms.Term;
import org.gbif.dwc.terms.UnknownTerm;

import java.net.URI;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test cases for the class {@link OccurrenceMapReader}.
 */
public class OccurrenceMapReaderTest {

  private static final String COL_CHECKLIST_KEY = "7ddf754f-d193-4cc9-b351-99906754a03b";

  /**
   * Occurrence map test, uses a combination of different set of data types a and terms to check most of the cases.
   */
  @Test
  public void buildOccurrenceMapTest() {
    String scientificName = "Tapirus bairdii (Gill, 1865)";
    UUID datasetKey = UUID.randomUUID();
    Date today = new Date();

    URI reference = URI.create("http://www.gbif.org");
    Occurrence occurrence = new Occurrence();
    occurrence.setBasisOfRecord(BasisOfRecord.HUMAN_OBSERVATION);
    occurrence.setAcceptedScientificName(scientificName);
    occurrence.setScientificName(scientificName);
    occurrence.setContinent(Continent.NORTH_AMERICA);
    occurrence.setCountry(Country.COSTA_RICA);
    occurrence.setPublishingCountry(Country.TRINIDAD_TOBAGO);
    occurrence.setKingdomKey(1);
    occurrence.setTaxonKey(2440897);
    occurrence.setLastInterpreted(today);
    occurrence.setDecimalLatitude(89.2);
    occurrence.setDecimalLongitude(100.2);
    occurrence.setDatasetKey(datasetKey);
    occurrence.setReferences(reference);
    occurrence.setLicense(License.CC_BY_4_0);

    Classification classification = Classification.builder()
      .usage(org.gbif.api.v2.Usage.builder()
        .key("2440897")
        .name(scientificName).build())
      .acceptedUsage(org.gbif.api.v2.Usage.builder()
        .key("2440897")
        .name(scientificName).build())
      .classification(List.of(
        org.gbif.api.v2.RankedName.builder().name("Animalia").rank("KINGDOM").key("1").build(),
        org.gbif.api.v2.RankedName.builder().name("Chordata").rank("PHYLUM").key("1").build(),
        org.gbif.api.v2.RankedName.builder().name("Mammalia").rank("CLASS").key("1").build(),
        org.gbif.api.v2.RankedName.builder().name("Perissodactyla").rank("ORDER").key("1").build(),
        org.gbif.api.v2.RankedName.builder().name("Tapiridae").rank("FAMILY").key("1").build(),
        org.gbif.api.v2.RankedName.builder().name("Tapirus").rank("GENUS").key("1").build(),
        org.gbif.api.v2.RankedName.builder().name("bairdii").rank("SPECIES").key("1").build()
      ))
      .issues(List.of(OccurrenceIssue.TAXON_MATCH_FUZZY.name()))
      .build();

    occurrence.setClassifications(
      Map.of(Constants.NUB_DATASET_KEY.toString(), classification));

    // Verbatim fields not populated by Java fields must be copied into the result
    occurrence.setVerbatimField(DwcTerm.institutionCode, "INST");

    // Latitude and longitude must be superseded by the interpreted values
    occurrence.setVerbatimField(DwcTerm.decimalLatitude, "89.200001");
    occurrence.setVerbatimField(DwcTerm.decimalLongitude, "100.200001");

    MediaObject mediaObjectStillImage = new MediaObject();
    mediaObjectStillImage.setTitle("Image");
    mediaObjectStillImage.setType(MediaType.StillImage);

    MediaObject mediaObjectMovingImage = new MediaObject();
    mediaObjectMovingImage.setTitle("Video");
    mediaObjectMovingImage.setType(MediaType.MovingImage);

    List<MediaObject> mediaObjects = new ArrayList<>();
    mediaObjects.add(mediaObjectMovingImage);
    mediaObjects.add(mediaObjectStillImage);

    occurrence.setMedia(mediaObjects);
    HashSet<OccurrenceIssue> issues = new HashSet<>();
    issues.add(OccurrenceIssue.COUNTRY_COORDINATE_MISMATCH);
    issues.add(OccurrenceIssue.TAXON_MATCH_FUZZY);
    occurrence.setIssues(issues);


    Map<String,String> occurrenceMap = OccurrenceMapReader.buildInterpretedOccurrenceMap(occurrence, Constants.NUB_DATASET_KEY.toString());

    assertEquals(Country.COSTA_RICA.getIso2LetterCode(), occurrenceMap.get(DwcTerm.countryCode.simpleName()));
    assertEquals(Country.TRINIDAD_TOBAGO.getIso2LetterCode(), occurrenceMap.get(GbifTerm.publishingCountry.simpleName()));
    assertEquals(Continent.NORTH_AMERICA.name(), occurrenceMap.get(DwcTerm.continent.simpleName()));
    assertEquals(BasisOfRecord.HUMAN_OBSERVATION.name(), occurrenceMap.get(DwcTerm.basisOfRecord.simpleName()));
    assertEquals(scientificName, occurrenceMap.get(GbifTerm.acceptedScientificName.simpleName()));
    assertEquals(scientificName, occurrenceMap.get(DwcTerm.scientificName.simpleName()));
    assertEquals("1", occurrenceMap.get(GbifTerm.kingdomKey.simpleName()));
    assertEquals("2440897", occurrenceMap.get(GbifTerm.taxonKey.simpleName()));
    assertEquals(OccurrenceMapReader.toISO8601Date(today), occurrenceMap.get(GbifTerm.lastInterpreted.simpleName()));
    assertEquals("89.2", occurrenceMap.get(DwcTerm.decimalLatitude.simpleName()));
    assertEquals("100.2", occurrenceMap.get(DwcTerm.decimalLongitude.simpleName()));
    assertEquals(Boolean.TRUE.toString(), occurrenceMap.get(GbifTerm.hasCoordinate.simpleName()));
    assertEquals(Boolean.TRUE.toString(), occurrenceMap.get(GbifTerm.repatriated.simpleName()));
    assertEquals(datasetKey.toString(), occurrenceMap.get(GbifTerm.datasetKey.simpleName()));
    assertEquals(reference.toString(), occurrenceMap.get(DcTerm.references.simpleName()));
    assertEquals(License.CC_BY_4_0.name(), occurrenceMap.get(DcTerm.license.simpleName()));
    assertTrue(occurrenceMap.get(GbifTerm.mediaType.simpleName()).contains(MediaType.StillImage.name()));
    assertTrue(occurrenceMap.get(GbifTerm.mediaType.simpleName()).contains(MediaType.MovingImage.name()));
    assertTrue(occurrenceMap.get(GbifTerm.issue.simpleName()).contains(OccurrenceIssue.COUNTRY_COORDINATE_MISMATCH.name()));
    assertTrue(occurrenceMap.get(GbifTerm.issue.simpleName()).contains(OccurrenceIssue.TAXON_MATCH_FUZZY.name()));
    assertEquals(Boolean.TRUE.toString(), occurrenceMap.get(GbifTerm.hasGeospatialIssues.simpleName()));
    assertEquals(occurrenceMap.get(DwcTerm.institutionCode.simpleName()), "INST");
    assertEquals(occurrenceMap.get(DwcTerm.decimalLatitude.simpleName()), "89.2");
    assertEquals(occurrenceMap.get(DwcTerm.decimalLongitude.simpleName()), "100.2");
  }

  /**
   * Check known term values are not overwritten by any kind of verbatim value.
   */
  @Test
  public void ignoreForeignDatasetKeyTest() {
    UUID datasetKey = UUID.randomUUID();

    Occurrence occurrence = new Occurrence();
    occurrence.setDatasetKey(datasetKey);
    occurrence.setContinent(Continent.AFRICA);

    // Verbatim term values must not override known term values.
    occurrence.setVerbatimField(GbifTerm.datasetKey, "must-be-ignored");
    occurrence.setVerbatimField(UnknownTerm.build("http://unknown.org/datasetKey"), "ignored-2");
    occurrence.setVerbatimField(UnknownTerm.build("http://something.else/1.0/datasetKey"), "ignored-3");
    occurrence.setVerbatimField(UnknownTerm.build("http://something.else/1.0/continent"), "ignored-4");
    occurrence.setVerbatimField(UnknownTerm.build("http://something.else/1.0/something"), "may-proceed");

    Map<String,String> occurrenceMap = OccurrenceMapReader.buildInterpretedOccurrenceMap(occurrence, Constants.NUB_DATASET_KEY.toString());

    assertEquals(datasetKey.toString(), occurrenceMap.get(GbifTerm.datasetKey.simpleName()));
    assertEquals(Continent.AFRICA.name(), occurrenceMap.get(DwcTerm.continent.simpleName()));
  }

  /**
   * All taxonomic values must come from the requested checklist, even though the taxonomic fields directly on the
   * occurrence are from the GBIF Backbone.
   */
  @Test
  public void taxonomyFromRequestedChecklistOnlyTest() {
    Occurrence occurrence = backboneOccurrence();
    occurrence.setClassifications(Map.of(COL_CHECKLIST_KEY, Classification.builder()
      .usage(Usage.builder().key("SYN").name("Aus bus minor L.").rank("SUBSPECIES")
        .genericName("Aus").specificEpithet("bus").infraspecificEpithet("minor").build())
      .acceptedUsage(Usage.builder().key("ACC").name("Aus major L.").rank("SPECIES").build())
      .taxonomicStatus("SYNONYM")
      .iucnRedListCategoryCode("VU")
      .classification(List.of(
        RankedName.builder().name("Animalia").rank("KINGDOM").key("N").build(),
        RankedName.builder().name("Ausinus").rank("SUBGENUS").key("SG").build()))
      .build()));

    Map<String, String> map = OccurrenceMapReader.buildInterpretedOccurrenceMap(occurrence, COL_CHECKLIST_KEY);

    assertEquals("SYN", map.get(GbifTerm.taxonKey.simpleName()));
    assertEquals("Aus bus minor L.", map.get(DwcTerm.scientificName.simpleName()));
    assertEquals("SUBSPECIES", map.get(DwcTerm.taxonRank.simpleName()));
    assertEquals("Aus", map.get(DwcTerm.genericName.simpleName()));
    assertEquals("bus", map.get(DwcTerm.specificEpithet.simpleName()));
    assertEquals("minor", map.get(DwcTerm.infraspecificEpithet.simpleName()));
    assertEquals("ACC", map.get(GbifTerm.acceptedTaxonKey.simpleName()));
    assertEquals("Aus major L.", map.get(GbifTerm.acceptedScientificName.simpleName()));
    assertEquals("SYNONYM", map.get(DwcTerm.taxonomicStatus.simpleName()));
    assertEquals("VU", map.get(IucnTerm.iucnRedListCategory.simpleName()));
    assertEquals("N", map.get(GbifTerm.kingdomKey.simpleName()));
    assertEquals("SG", map.get(GbifTerm.subgenusKey.simpleName()));
  }

  /**
   * Values missing from the requested checklist are left empty, not filled from the GBIF Backbone or verbatim values.
   */
  @Test
  public void missingChecklistValuesAreNotFilledTest() {
    Occurrence occurrence = backboneOccurrence();
    for (Term term : List.of(DwcTerm.scientificName, DwcTerm.genericName, DwcTerm.specificEpithet,
        DwcTerm.infraspecificEpithet, DwcTerm.taxonRank, DwcTerm.taxonomicStatus)) {
      occurrence.setVerbatimField(term, "verbatim");
    }
    // no accepted usage
    occurrence.setClassifications(Map.of(COL_CHECKLIST_KEY, Classification.builder()
      .usage(Usage.builder().key("35R").name("Dothideales").rank("ORDER").build())
      .build()));

    Map<String, String> map = OccurrenceMapReader.buildInterpretedOccurrenceMap(occurrence, COL_CHECKLIST_KEY);

    assertEquals("35R", map.get(GbifTerm.taxonKey.simpleName()));
    assertEquals("Dothideales", map.get(DwcTerm.scientificName.simpleName()));
    assertEquals("ORDER", map.get(DwcTerm.taxonRank.simpleName()));
    for (Term term : List.of(DwcTerm.genericName, DwcTerm.specificEpithet, DwcTerm.infraspecificEpithet,
        DwcTerm.taxonomicStatus, GbifTerm.acceptedTaxonKey, GbifTerm.acceptedScientificName,
        GbifTerm.subgenusKey, IucnTerm.iucnRedListCategory)) {
      assertNull(map.get(term.simpleName()), term.simpleName());
    }
  }

  /** An occurrence with the GBIF Backbone taxonomic fields set. */
  private static Occurrence backboneOccurrence() {
    Occurrence occurrence = new Occurrence();
    occurrence.setTaxonKey(95);
    occurrence.setAcceptedTaxonKey(96);
    occurrence.setScientificName("Backbone name");
    occurrence.setAcceptedScientificName("Backbone accepted name");
    occurrence.setTaxonRank(Rank.PHYLUM);
    occurrence.setTaxonomicStatus(TaxonomicStatus.ACCEPTED);
    occurrence.setGenericName("Backbonegenus");
    occurrence.setSpecificEpithet("backbonespecies");
    occurrence.setInfraspecificEpithet("backbonesubspecies");
    occurrence.setSubgenusKey(97);
    occurrence.setIucnRedListCategory("NE");
    return occurrence;
  }
}
