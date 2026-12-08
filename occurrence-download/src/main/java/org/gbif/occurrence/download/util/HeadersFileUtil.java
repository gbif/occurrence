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
package org.gbif.occurrence.download.util;


import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.GbifTerm;
import org.gbif.dwc.terms.Term;
import org.gbif.occurrence.download.hive.EventDownloadTerms;
import org.gbif.occurrence.download.hive.ExtensionTable;
import org.gbif.terms.utils.TermUtils;

import java.io.ByteArrayInputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.StringJoiner;

import lombok.experimental.UtilityClass;

import static org.gbif.occurrence.download.file.common.DownloadFileUtils.*;
import static org.gbif.occurrence.download.hive.DownloadTerms.DOWNLOAD_INTERPRETED_TERMS_WITH_GBIFID;

/**
 * Utility class that generates a headers file for occurrence downloads.
 * Header columns in general use the simple name of a term.
 */
@UtilityClass
public class HeadersFileUtil {

  public static final String DEFAULT_VERBATIM_FILE_NAME = "verbatim_headers.txt";
  public static final String DEFAULT_INTERPRETED_FILE_NAME = "interpreted_headers.txt";
  public static final String DEFAULT_MULTIMEDIA_FILE_NAME = "multimedia_headers.txt";
  public static final String HEADERS_FILE_PATH = "inc/";


  /**
   * Creates the headers file.
   * The output file name can be specified as argument.
   * If the file names are not specified the files are generated in
   * the current directory with the name "verbatim_headers.txt" and "verbatim_headers.txt".
   */
  public static void generateHeadersFiles(
    String verbatimFileName,
    String interpretedFileName,
    String multimediaFileName
  ) throws IOException {
    generateFileHeader(verbatimFileName, DEFAULT_VERBATIM_FILE_NAME, getVerbatimTableHeader());
    generateFileHeader(interpretedFileName, DEFAULT_INTERPRETED_FILE_NAME, getInterpretedTableHeader(DwcTerm.Occurrence));
    generateFileHeader(multimediaFileName, DEFAULT_MULTIMEDIA_FILE_NAME, getMultimediaTableHeader());
  }

  /**
   * Utility method that generates a file that contains the header string.
   */
  private static void generateFileHeader(String fileName, String defaultName, String header) throws IOException {
    String outFileName = Strings.isNullOrEmpty(fileName) ? HEADERS_FILE_PATH + defaultName : fileName;
    try (FileWriter fileWriter = new FileWriter(outFileName)) {
      fileWriter.write(header);
    }
  }

  /**
   * Utility method that generates a String that contains the column names of terms.
   */
  private static String getTableHeader(Iterable<? extends Term> terms) {
    List<String> headers = new ArrayList<>();
    for (Term term : terms) {
      headers.add(term.simpleName());
    }
    return joinTabSkipNulls(headers) + System.lineSeparator();
  }

  /**
   * Appends the occurrence headers line to the output file.
   */
  public static void appendInterpretedHeaders(OutputStream fileWriter) throws IOException {
    // hardcoded to use Occurrence term because this is used only by small downloads and event
    // downloads always go thru the big downloads wf
    appendHeaders(fileWriter, getInterpretedTableHeader(DwcTerm.Occurrence));
  }

  /**
   * Appends the occurrence headers line to the output file.
   */
  public static void appendVerbatimHeaders(OutputStream fileWriter) throws IOException {
    appendHeaders(fileWriter, getVerbatimTableHeader());
  }

  /**
   * Appends the occurrence headers line to the output file.
   */
  public static void appendMultimediaHeaders(OutputStream fileWriter) throws IOException {
    appendHeaders(fileWriter, getMultimediaTableHeader());
  }

  /**
   * Appends the sequences headers line to the output file.
   */
  public static void appendSequencesHeaders(OutputStream fileWriter) throws IOException {
    appendHeaders(fileWriter, getSequencesTableHeader());
  }

  /**
   * Appends the headers line to the output file.
   */
  public static void appendHeaders(OutputStream fileWriter, String headers) throws IOException {
    try (InputStream headerInputStream = new ByteArrayInputStream(headers.getBytes())) {
      IOUtils.copy(headerInputStream, fileWriter, getFileCopyBufferSize());
    }
  }

  /**
   * Returns the headers names of download columns.
   */
  public static String getVerbatimTableHeader() {
    return getTableHeader(TermUtils.verbatimTerms());
  }

  /**
   * Returns the headers names of download columns.
   */
  public static String getInterpretedTableHeader(DwcTerm coreTerm) {
    if (DwcTerm.Event == coreTerm) {
      return getTableHeader(EventDownloadTerms.DOWNLOAD_INTERPRETED_TERMS_WITH_GBIFID);
    } else {
      return getTableHeader(DOWNLOAD_INTERPRETED_TERMS_WITH_GBIFID);
    }
  }

  /**
   * Returns the headers names of download columns.
   */
  public static String getMultimediaTableHeader() {
    return getTableHeader(TermUtils.multimediaTerms());
  }

  public static String getHumboldtTableHeader() {
    return getTableHeader(TermUtils.humboldtTerms());
  }

  public static String getSequencesTableHeader() {
    return getTableHeader(TermUtils.sequenceTerms()).replace("nucleotide_", "");
  }

  public static String getDnaTableHeader() {
    return getTableHeader(TermUtils.dnaTerms());
  }

  public static String getExtensionInterpretedHeader(ExtensionTable extensionTable) {
    List<String> headers = new ArrayList<>();
    for (Term term : extensionTable.getInterpretedFieldsAsTerms()) {
      if (term == GbifTerm.gbifID) {
        headers.add(ExtensionTable.GBIFID_FIELD);
      } else if (term == GbifTerm.datasetKey) {
        headers.add(ExtensionTable.DATASET_KEY_FIELD);
      } else {
        headers.add(term.simpleName());
      }
    }
    return joinTabSkipNulls(headers) + '\n';
  }

  public static void main(String[] args) throws IOException {
    if (args.length < 3) {
      throw new IllegalArgumentException(
        "3 Parameters are required: verbatim, interpreted and multimedia header file names");
    }
    generateHeadersFiles(args[0], args[1], args[2]);
  }

  public static String joinTabSkipNulls(Iterable<?> values) {
    StringJoiner sj = new StringJoiner("\t");
    for (Object v : values) {
      if (v != null) sj.add(String.valueOf(v));
    }
    return sj.toString();
  }

  public static List<String> splitTabTrim(String line) {
    String[] parts = line.split("\t", -1);
    for (int i = 0; i < parts.length; i++) {
      parts[i] = parts[i].trim();
    }
    return Arrays.asList(parts);
  }

}
