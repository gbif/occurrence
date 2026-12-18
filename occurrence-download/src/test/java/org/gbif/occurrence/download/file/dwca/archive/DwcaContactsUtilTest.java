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

import org.gbif.api.model.registry.Contact;
import org.gbif.api.model.registry.Dataset;
import org.gbif.api.vocabulary.ContactType;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DwcaContactsUtilTest {

  private static Contact contact(String lastName, ContactType type, boolean primary) {
    Contact c = new Contact();
    c.setLastName(lastName);
    c.setType(type);
    c.setPrimary(primary);
    return c;
  }

  private static Dataset dataset(List<Contact> contacts) {
    Dataset d = new Dataset();
    d.setContacts(contacts);
    return d;
  }

  @Test
  public void nullTypeContactIsSkippedTest() {
    Dataset d = dataset(new ArrayList<>(List.of(
      contact("NoType", null, false),
      contact("Author", ContactType.ORIGINATOR, false))));

    Optional<Contact> provider = DwcaContactsUtil.getContentProviderContact(d);

    assertTrue(provider.isPresent());
    assertEquals("Author", provider.get().getLastName());
    assertEquals(ContactType.CONTENT_PROVIDER, provider.get().getType());
  }

  @Test
  public void nullTypePrimaryContactIsUsedTest() {
    Dataset d = dataset(new ArrayList<>(List.of(contact("PrimaryNoType", null, true))));

    Optional<Contact> provider = DwcaContactsUtil.getContentProviderContact(d);

    assertTrue(provider.isPresent());
    assertEquals("PrimaryNoType", provider.get().getLastName());
  }

  @Test
  public void onlyNullTypeContactsTest() {
    Dataset d = dataset(new ArrayList<>(List.of(contact("NoType", null, false))));
    assertFalse(DwcaContactsUtil.getContentProviderContact(d).isPresent());
  }

  @Test
  public void nullContactsListTest() {
    assertFalse(DwcaContactsUtil.getContentProviderContact(dataset(null)).isPresent());
  }
}
