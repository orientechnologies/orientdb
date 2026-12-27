package com.orientechnologies.orient.server.tx;

import static org.junit.Assert.fail;

import com.orientechnologies.common.io.OFileUtils;
import com.orientechnologies.orient.core.db.ODatabaseDocumentInternal;
import com.orientechnologies.orient.core.db.OrientDB;
import com.orientechnologies.orient.core.db.OrientDBConfig;
import com.orientechnologies.orient.core.exception.OSecurityAccessException;
import com.orientechnologies.orient.core.exception.OSecurityException;
import com.orientechnologies.orient.core.id.ORID;
import com.orientechnologies.orient.core.metadata.security.OUser;
import com.orientechnologies.orient.core.record.impl.ODocument;
import com.orientechnologies.orient.core.sql.executor.OResultSet;
import com.orientechnologies.orient.server.BaseServerMemoryDatabase;
import com.orientechnologies.orient.server.OServer;
import java.io.File;
import java.util.Arrays;
import java.util.HashSet;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;

public class UserPermissionRemoteTest extends BaseServerMemoryDatabase {
  protected ODatabaseDocumentInternal db;
  protected OrientDB context;
  @Rule public TestName name = new TestName();
  protected OServer server;

  @Before
  public void beforeTest() {
    server = new OServer(false);
    try {
      server.startup(getClass().getResourceAsStream("orientdb-server-config.xml"));
      server.activate();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }

    context = new OrientDB("remote:localhost", "root", "root", OrientDBConfig.defaultConfig());
    context
        .execute(
            "create database "
                + name.getMethodName()
                + " memory users(admin identified by 'adminpwd' role admin, writer identified by"
                + " 'writerpwd' role writer ) ")
        .close();
    db = (ODatabaseDocumentInternal) context.open(name.getMethodName(), "writer", "writerpwd");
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
    db.save(d);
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
  }

  @After
  public void afterTest() {
    db.activateOnCurrentThread();
    db.close();
    context.drop(name.getMethodName());
    context.close();
    String directory = server.getDatabaseDirectory();
    server.shutdown();
    OFileUtils.deleteRecursively(new File(directory));
  }
}
