package com.orientechnologies.orient.core.security;

import static org.junit.Assert.fail;

import com.orientechnologies.BaseMemoryDatabase;
import com.orientechnologies.orient.core.db.ODatabaseSession;
import com.orientechnologies.orient.core.db.OrientDB;
import com.orientechnologies.orient.core.db.OrientDBConfig;
import com.orientechnologies.orient.core.exception.OSecurityAccessException;
import com.orientechnologies.orient.core.exception.OSecurityException;
import com.orientechnologies.orient.core.id.ORID;
import com.orientechnologies.orient.core.metadata.security.OUser;
import com.orientechnologies.orient.core.record.impl.ODocument;
import com.orientechnologies.orient.core.sql.executor.OResultSet;
import java.util.Arrays;
import java.util.HashSet;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;

public class UserPermissionEmbeddedTest extends BaseMemoryDatabase {

  protected ODatabaseSession db;
  protected OrientDB context;
  @Rule public TestName name = new TestName();
  protected String databaseName;

  @Before
  public void beforeTest() {
    context = new OrientDB("embedded:", OrientDBConfig.defaultConfig());
    String dbName = name.getMethodName();
    dbName = dbName.replace('[', '_');
    dbName = dbName.replace(']', '_');
    this.databaseName = dbName;
    context
        .execute(
            "create database "
                + this.databaseName
                + " memory users(admin identified by 'adminpwd' role admin, writer identified by "
                + " 'writerpwd' role writer ) ")
        .close();
    db = context.open(this.databaseName, "writer", "writerpwd");
  }

  @Test
  public void test() throws Exception {
    db.begin();
    ODocument d = new ODocument("V");
    d.field("name", "newadm");
    db.save(d);
    ORID roleId = null;
    try (OResultSet r = db.query("select from ORole where name=\"admin\" limit 1")) {
      roleId = r.next().getIdentity().get();
    }
    d.setClassName("OUser");
    d.field("password", OUser.encryptPassword("apwdcomplexmaybe"));
    d.field("status", "ACTIVE");
    d.field("roles", new HashSet<>(Arrays.asList(roleId)));
    try {
      db.save(d);
    } catch (OSecurityException e) {
    }
    try {
      db.commit();
      fail();
    } catch (OSecurityException e) {
    }
    try {
      context.open(name.getMethodName(), "newadm", "apwdcomplexmaybe");
      fail();
    } catch (OSecurityAccessException e) {
    }
    db.activateOnCurrentThread();
  }

  @After
  public void afterTest() throws Exception {
    db.close();
    context.drop(databaseName);
    context.close();
  }
}
