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
package org.gbif.occurrence.download.file.dwca.archive;

import org.gbif.api.vocabulary.Extension;
import org.gbif.dwc.Archive;
import org.gbif.dwc.ArchiveField;
import org.gbif.dwc.ArchiveFile;
import org.gbif.dwc.MetaDescriptorWriter;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.GbifTerm;
import org.gbif.dwc.terms.Term;
import org.gbif.dwc.terms.UnknownTerm;
import org.gbif.occurrence.download.hive.DownloadTerms;
import org.gbif.occurrence.download.hive.EventDownloadTerms;
import org.gbif.occurrence.download.hive.ExtensionTable;
import org.gbif.predicate.query.SQLColumnsUtils;
import org.gbif.terms.utils.EventTermUtils;
import org.gbif.terms.utils.TermUtils;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.Set;

import lombok.SneakyThrows;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;

import static org.gbif.occurrence.download.file.dwca.archive.DwcDownloadsConstants.DESCRIPTOR_FILENAME;
import static org.gbif.occurrence.download.file.dwca.archive.DwcDownloadsConstants.DNA_FILENAME;
import static org.gbif.occurrence.download.file.dwca.archive.DwcDownloadsConstants.EVENT_INTERPRETED_FILENAME;
import static org.gbif.occurrence.download.file.dwca.archive.DwcDownloadsConstants.HUMBOLDT_FILENAME;
import static org.gbif.occurrence.download.file.dwca.archive.DwcDownloadsConstants.METADATA_FILENAME;
import static org.gbif.occurrence.download.file.dwca.archive.DwcDownloadsConstants.MULTIMEDIA_FILENAME;
import static org.gbif.occurrence.download.file.dwca.archive.DwcDownloadsConstants.OCCURRENCE_INTERPRETED_FILENAME;
import static org.gbif.occurrence.download.file.dwca.archive.DwcDownloadsConstants.VERBATIM_EXTENSIONS_DIRECTORY;
import static org.gbif.occurrence.download.file.dwca.archive.DwcDownloadsConstants.VERBATIM_FILENAME;

/** Utility class for Darwin Core Archive handling during the download file creation. */
@Slf4j
@UtilityClass
public class DwcArchiveUtils {

  private static final String DEFAULT_DELIMITER = ";";

  /**
   * Creates a new archive file description for a DwC archive and sets the id field to the column of
   * gbifID. Used to generate the meta.xml with the help of the dwca-writer
   */
  public static ArchiveFile createArchiveFile(
      String filename, Term rowType, Iterable<? extends Term> columns) {
    return createArchiveFile(filename, rowType, columns, Collections.emptyMap());
  }

  /** Adds archive fields derived from the columns. */
  private static void addArchiveFields(ArchiveFile af, Iterable<? extends Term> columns) {
    int index = 0;
    for (Term term : columns) {
      ArchiveField field = new ArchiveField();
      field.setIndex(index);
      field.setTerm(term);
      if (SQLColumnsUtils.isSQLArray(term)) {
        field.setDelimitedBy(DEFAULT_DELIMITER);
      }
      af.addField(field);
      index++;
    }
  }

  /** Adds fields with default values. */
  private static void addDefaultValuedFields(
      ArchiveFile af, Map<? extends Term, String> defaultColumns) {
    for (Map.Entry<? extends Term, String> defaultTerm : defaultColumns.entrySet()) {
      ArchiveField defaultField = new ArchiveField();
      defaultField.setTerm(defaultTerm.getKey());
      defaultField.setDefaultValue(defaultTerm.getValue());
      af.addField(defaultField);
    }
  }

  /**
   * Creates a new archive file description for a DwC archive and sets the id field to the column of
   * gbifID. Used to generate the meta.xml with the help of the dwca-writer
   */
  public static ArchiveFile createArchiveFile(
      String filename,
      Term rowType,
      Iterable<? extends Term> columns,
      Map<? extends Term, String> defaultColumns) {
    ArchiveFile af = buildBaseArchive(filename, rowType);

    // Add archive fields
    addArchiveFields(af, columns);
    addDefaultValuedFields(af, defaultColumns);

    ArchiveField coreId = af.getField(GbifTerm.gbifID);
    if (coreId == null) {
      throw new IllegalArgumentException("Archive columns MUST include the gbif:gbifID term");
    }
    af.setId(coreId);
    return af;
  }

  /** Utility function that creates an archive with common/default settings. */
  private static ArchiveFile buildBaseArchive(String filename, Term rowType) {
    ArchiveFile af = new ArchiveFile();
    af.addLocation(filename);
    af.setRowType(rowType);
    af.setEncoding(StandardCharsets.UTF_8.displayName());
    af.setIgnoreHeaderLines(1);
    af.setFieldsEnclosedBy(null);
    af.setFieldsTerminatedBy("\t");
    af.setLinesTerminatedBy("\n");
    return af;
  }

  /** Creates a meta.xml occurrence descriptor file in the directory parameter. */
  public static void createOccurrenceArchiveDescriptor(
      File directory,
      Set<Extension> verbatimExtensions,
      Set<Extension> interpretedExtensions) {
    createArchiveDescriptor(
        directory,
        OCCURRENCE_INTERPRETED_FILENAME,
        DwcTerm.Occurrence,
        verbatimExtensions,
        interpretedExtensions);
  }

  /** Creates a meta.xml event descriptor file in the directory parameter. */
  public static void createEventArchiveDescriptor(
      File directory, Set<Extension> verbatimExtensions, Set<Extension> interpretedExtensions) {
    createArchiveDescriptor(
        directory,
        EVENT_INTERPRETED_FILENAME,
        DwcTerm.Event,
        verbatimExtensions,
        interpretedExtensions);
  }

  public static void createArchiveDescriptor(
      File directory,
      String interpretedFileName,
      DwcTerm coreTerm,
      Set<Extension> verbatimExtensions,
      Set<Extension> interpretedExtensions) {
    log.info("Creating archive meta.xml descriptor");

    Archive downloadArchive = new Archive();

    ArchiveFile core =
        createArchiveFile(
            interpretedFileName,
            coreTerm,
            DwcTerm.Event == coreTerm
                ? EventDownloadTerms.DOWNLOAD_INTERPRETED_TERMS_WITH_GBIFID
                : DownloadTerms.DOWNLOAD_INTERPRETED_TERMS_WITH_GBIFID,
            DwcTerm.Event == coreTerm
                ? EventTermUtils.identicalInterpretedTerms()
                : TermUtils.identicalInterpretedTerms());
    downloadArchive.setCore(core);

    ArchiveFile verbatim =
        createArchiveFile(
            VERBATIM_FILENAME,
            coreTerm,
            DwcTerm.Event == coreTerm ? EventTermUtils.verbatimTerms() : TermUtils.verbatimTerms());
    downloadArchive.addExtension(verbatim);

    ArchiveFile multimedia =
        createArchiveFile(MULTIMEDIA_FILENAME, GbifTerm.Multimedia, TermUtils.multimediaTerms());
    downloadArchive.addExtension(multimedia);

    if (DwcTerm.Occurrence == coreTerm
        && interpretedExtensions.contains(Extension.DNA_DERIVED_DATA)) {
      // dna interpreted extension
      ArchiveFile dna =
          createArchiveFile(
              DNA_FILENAME,
              UnknownTerm.build(Extension.DNA_DERIVED_DATA.getRowType()),
              TermUtils.dnaTerms());
      downloadArchive.addExtension(dna);
    }

    if (DwcTerm.Event == coreTerm) {
      if (interpretedExtensions.contains(Extension.HUMBOLDT)) {
        // humboldt interpreted extension
        ArchiveFile humboldt =
            createArchiveFile(
                HUMBOLDT_FILENAME,
                UnknownTerm.build(Extension.HUMBOLDT.getRowType()),
                TermUtils.humboldtTerms());
        downloadArchive.addExtension(humboldt);
      }

      if (interpretedExtensions.contains(Extension.OCCURRENCE)) {
        // occurrence interpreted extension
        ArchiveFile occurrence =
            createArchiveFile(
                OCCURRENCE_INTERPRETED_FILENAME,
                DwcTerm.Occurrence,
                DownloadTerms.DOWNLOAD_INTERPRETED_TERMS_WITH_GBIFID,
                TermUtils.identicalInterpretedTerms());
        downloadArchive.addExtension(occurrence);
      }
    }

    addVerbatimExtensionsFiles(verbatimExtensions, downloadArchive);

    addMetaFile(directory, downloadArchive);
  }

  /** Creates an extension archive. */
  private ArchiveFile createExtensionArchiveFile(Extension extension) {
    ExtensionTable extensionTable = new ExtensionTable(extension);
    return createArchiveFile(
        VERBATIM_EXTENSIONS_DIRECTORY + "/" + extensionTable.getHiveTableName() + ".txt",
        extensionTable.getTerm(),
        extensionTable.getInterpretedFieldsAsTerms());
  }

  /** Adds all the requested extensions. */
  private void addVerbatimExtensionsFiles(
      Set<Extension> verbatimExtensions, Archive downloadArchive) {
    if (verbatimExtensions != null) {
      verbatimExtensions.forEach(
          extension -> downloadArchive.addExtension(createExtensionArchiveFile(extension)));
    }
  }

  @SneakyThrows
  private void addMetaFile(File directory, Archive downloadArchive) {
    downloadArchive.setMetadataLocation(METADATA_FILENAME);
    File metaFile = new File(directory, DESCRIPTOR_FILENAME);
    MetaDescriptorWriter.writeMetaFile(metaFile, downloadArchive);
  }
}
