/*
 *
 *  *  Copyright 2016 OrientDB LTD (info(at)orientdb.com)
 *  *
 *  *  Licensed under the Apache License, Version 2.0 (the "License");
 *  *  you may not use this file except in compliance with the License.
 *  *  You may obtain a copy of the License at
 *  *
 *  *       http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  *  Unless required by applicable law or agreed to in writing, software
 *  *  distributed under the License is distributed on an "AS IS" BASIS,
 *  *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  *  See the License for the specific language governing permissions and
 *  *  limitations under the License.
 *  *
 *  * For more information: http://www.orientdb.com
 */

package com.orientechnologies.orient.core.db.document;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

import com.orientechnologies.BaseMemoryDatabase;
import com.orientechnologies.orient.core.db.ODatabaseSession;
import com.orientechnologies.orient.core.record.OElement;
import com.orientechnologies.orient.core.exception.OConcurrentModificationException;
import com.orientechnologies.orient.core.id.ORID;
import com.orientechnologies.orient.core.record.impl.ODocument;
import org.junit.Ignore;
import org.junit.Test;

/** @author Sergey Sitnikov */
public class VersionedDeleteTest extends BaseMemoryDatabase {

  @Test(expected = OConcurrentModificationException.class)
  public void testDeleteFutureVersion() {
    final ODocument doc = new ODocument();
    db.save(doc, db.getClusterNameById(db.getDefaultClusterId())); // version is 1

    db.delete(doc.getIdentity(), 2);
  }

  @Test(expected = OConcurrentModificationException.class)
  public void testDeletePreviousVersion() {
    final ODocument doc = new ODocument();
    db.save(doc, db.getClusterNameById(db.getDefaultClusterId())); // version is 1

    db.save(doc.field("key", "value")); // version is 2

    db.delete(doc.getIdentity(), 1);
  }

  @Test
  public void testUpdateOfRecordDeletedByAnotherTransactionFailsCommit() {
    db.createClass("UpdateDeletedRecord");
    db.createClass("UpdateDeletedLog");
    final OElement element = db.newElement("UpdateDeletedRecord");
    element.setProperty("name", "before");
    db.save(element);
    final ORID rid = element.getIdentity();

    try (ODatabaseSession other = context.open(db.getName(), "admin", "adminpwd")) {
      other.begin();
      final OElement loaded = other.load(rid);

      // The first session deletes the record and commits while the second
      // transaction still holds the loaded copy.
      db.begin();
      db.delete(rid);
      db.commit();

      loaded.setProperty("name", "after");
      other.save(loaded);
      final OElement log = other.newElement("UpdateDeletedLog");
      log.setProperty("name", "log");
      other.save(log);

      try {
        other.commit();
        fail("commit updating a deleted record should be refused");
      } catch (OConcurrentModificationException expected) {
        // Expected: the whole transaction is refused.
      }
    }

    // Nothing from the refused transaction is stored.
    assertEquals(0, db.countClass("UpdateDeletedRecord"));
    assertEquals(0, db.countClass("UpdateDeletedLog"));
  }

  @Ignore // tx version support must be reworked to handle this
  @Test
  public void testDeleteFutureVersionTx() {
    db.begin();
    final ODocument doc = new ODocument();
    db.save(doc, db.getClusterNameById(db.getDefaultClusterId())); // version is 1

    db.delete(doc.getIdentity(), 2);
    db.commit();
  }

  @Ignore // tx version support must be reworked to handle this
  @Test
  public void testDeletePreviousVersionTx() {
    db.begin();
    final ODocument doc = new ODocument();
    db.save(doc, db.getClusterNameById(db.getDefaultClusterId())); // version is 1

    db.save(doc.field("key", "value")); // version is 2

    db.delete(doc.getIdentity(), 1);
    db.commit();
  }
}
