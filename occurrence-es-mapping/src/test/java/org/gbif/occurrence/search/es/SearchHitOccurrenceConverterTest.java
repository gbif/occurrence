package org.gbif.occurrence.search.es;

import org.gbif.api.model.occurrence.Occurrence;
import org.gbif.api.model.occurrence.VerbatimOccurrence;
import org.gbif.search.es.occurrence.OccurrenceEsField;
import org.gbif.search.es.occurrence.SearchHitOccurrenceConverter;
import org.gbif.search.es.occurrence.SearchHitOccurrenceConverter.OccurrenceViews;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import co.elastic.clients.elasticsearch.core.search.Hit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;

public class SearchHitOccurrenceConverterTest {

  private static final String MULTIMEDIA = "http://rs.gbif.org/terms/1.0/Multimedia";

  private final SearchHitOccurrenceConverter converter =
    new SearchHitOccurrenceConverter(OccurrenceEsField.buildFieldMapper(), true);

  @Test
  public void viewsAreTheSeparateConversionsTest() {
    Hit<Map<String, Object>> hit = hit();

    OccurrenceViews views = converter.toViews(hit);
    Occurrence interpreted = converter.apply(hit());
    VerbatimOccurrence verbatim = converter.toVerbatimOccurrence(hit());

    assertEquals(interpreted, views.interpreted());
    assertEquals(verbatim, views.verbatim());
    assertFalse(views.verbatim().getExtensions().isEmpty());
  }

  @Test
  public void viewsShareTheParsedExtensionsTest() {
    OccurrenceViews views = converter.toViews(hit());

    assertSame(views.interpreted().getExtensions(), views.verbatim().getExtensions());
  }

  private static Hit<Map<String, Object>> hit() {
    Map<String, Object> core = new HashMap<>();
    core.put("http://rs.tdwg.org/dwc/terms/occurrenceID", "occ-1");
    core.put("http://rs.tdwg.org/dwc/terms/scientificName", "Puma concolor");
    core.put("http://rs.tdwg.org/dwc/terms/catalogNumber", "C-1");

    Map<String, Object> image = new HashMap<>();
    image.put("http://purl.org/dc/terms/identifier", "https://example.org/1.jpg");
    image.put("http://purl.org/dc/terms/format", "image/jpeg");

    Map<String, Object> verbatim = new HashMap<>();
    verbatim.put("core", core);
    verbatim.put("extensions", Map.of(MULTIMEDIA, List.of(image)));

    Map<String, Object> source = new HashMap<>();
    source.put("gbifId", "1");
    source.put("datasetKey", "50c9509d-22c7-4a22-a47d-8c48425ef4a7");
    source.put("verbatim", verbatim);
    return Hit.of(h -> h.index("occurrence").id("1").source(source));
  }
}
