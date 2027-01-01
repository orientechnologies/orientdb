package com.orientechnologies.orient.core.record;

import static org.junit.Assert.assertEquals;

import com.orientechnologies.orient.core.db.ODatabaseDocumentInternal;
import com.orientechnologies.orient.core.db.OrientDB;
import com.orientechnologies.orient.core.db.OrientDBConfig;
import com.orientechnologies.orient.core.db.document.ODatabaseDocument;
import com.orientechnologies.orient.core.metadata.schema.OClass;
import com.orientechnologies.orient.core.metadata.schema.OType;
import com.orientechnologies.orient.core.record.impl.ODocument;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectStreamClass;
import java.io.ObjectOutputStream;
import org.junit.Test;

/** Created by tglman on 24/06/16. */
public class DocumentIndependentJavaSerializationTest {

  @Test
  public void testSerialization() throws IOException, ClassNotFoundException {
    byte[] ser;
    try (OrientDB ctx = new OrientDB("embedded:", OrientDBConfig.defaultConfig())) {
      ctx.execute(
          "create database "
              + DocumentIndependentJavaSerializationTest.class.getSimpleName()
              + " memory users (admin identified by 'adminpwd' role admin)");
      try (ODatabaseDocument db =
          ctx.open(
              DocumentIndependentJavaSerializationTest.class.getSimpleName(),
              "admin",
              "adminpwd")) {
        OClass clazz = db.getMetadata().getSchema().createClass("Test");
        clazz.createProperty("test", OType.STRING);
        ODocument doc = new ODocument(clazz);
        doc.field("test", "Some Value");
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        ObjectOutputStream oos = new ObjectOutputStream(baos);
        oos.writeObject(doc);
        ser = baos.toByteArray();
      }
    }

    ObjectInputStream input = new ObjectInputStream(new ByteArrayInputStream(ser));
    ODocument doc = (ODocument) input.readObject();

    assertEquals(doc.getClassName(), "Test");
    assertEquals(doc.field("test"), "Some Value");
  }

  @Test
  public void testRecordAbstractSerialVersionUidIsPinnedToPre3258Value() {
    // Regression test for #11092: adding the abstract compareContent() method in
    // 3.2.58 changed the generated serialVersionUID of ORecordAbstract, so
    // Java-serialized records could no longer be exchanged between 3.2.57 and
    // 3.2.58/3.2.59 nodes during a rolling upgrade. The UID is pinned to the
    // pre-3.2.58 generated value; if this assertion fails, mixed-version
    // distributed synchronization breaks again.
    assertEquals(
        -900310739843435279L,
        ObjectStreamClass.lookup(ORecordAbstract.class).getSerialVersionUID());
  }

  @Test
  public void testDeserializationSave() throws IOException, ClassNotFoundException {
    ODocument doc = new ODocument("Test");
    doc.field("test", "Some Value");
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    ObjectOutputStream oos = new ObjectOutputStream(baos);
    oos.writeObject(doc);
    byte[] ser = baos.toByteArray();

    try (OrientDB ctx = new OrientDB("embedded:", OrientDBConfig.defaultConfig())) {
      ctx.execute(
          "create database "
              + DocumentIndependentJavaSerializationTest.class.getSimpleName()
              + " memory users (admin identified by 'adminpwd' role admin)");
      try (ODatabaseDocument db =
          ctx.open(
              DocumentIndependentJavaSerializationTest.class.getSimpleName(),
              "admin",
              "adminpwd")) {

        OClass clazz = db.getMetadata().getSchema().createClass("Test");
        clazz.createProperty("test", OType.STRING);
        ObjectInputStream input = new ObjectInputStream(new ByteArrayInputStream(ser));
        ODocument doc1 = (ODocument) input.readObject();
        assertEquals(doc1.recordFormat, ((ODatabaseDocumentInternal) db).getSerializer());
        assertEquals(doc1.getClassName(), "Test");
        assertEquals(doc1.field("test"), "Some Value");
      }
    }
  }
}
