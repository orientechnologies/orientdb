package com.orientechnologies.orient.server.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orientechnologies.common.log.OLogger;
import com.orientechnologies.common.parser.OSystemVariableResolver;
import com.orientechnologies.orient.core.config.OConfig;
import com.orientechnologies.orient.core.config.OConfigAuthentication;
import com.orientechnologies.orient.core.config.OConfigAuthenticator;
import com.orientechnologies.orient.core.config.OConfigCommand;
import com.orientechnologies.orient.core.config.OConfigDistributed;
import com.orientechnologies.orient.core.config.OConfigNetwork;
import com.orientechnologies.orient.core.config.OConfigNetworkDiscovery;
import com.orientechnologies.orient.core.config.OConfigNetworkTls;
import com.orientechnologies.orient.core.config.OConfigPasswordValidator;
import com.orientechnologies.orient.core.config.OConfigPlugins;
import com.orientechnologies.orient.core.config.OConfigProperty;
import com.orientechnologies.orient.core.config.OConfigSecurity;
import com.orientechnologies.orient.core.config.OConfigSecurityAuditing;
import com.orientechnologies.orient.core.config.OConfigUser;
import com.orientechnologies.orient.core.config.OGlobalConfiguration;
import com.orientechnologies.orient.core.config.OHandlerConfig;
import com.orientechnologies.orient.core.config.OHookConfig;
import com.orientechnologies.orient.core.config.OLdapImportConfig;
import com.orientechnologies.orient.core.config.OLdapImportDatabaseConfig;
import com.orientechnologies.orient.core.config.OLdapImportDatabaseDomainConfig;
import com.orientechnologies.orient.core.config.OLdapImportServerListConfig;
import com.orientechnologies.orient.core.config.OLdapImportUserConfig;
import com.orientechnologies.orient.core.record.impl.ODocument;
import com.orientechnologies.orient.server.config.distributed.OServerDistributedConfiguration;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.xml.sax.SAXException;

public class OServerConfigurationRewrite {
  private static final OLogger logger = OLogger.get(OServerConfigurationRewrite.class);

  public static void rewrite(String file) throws IOException {
    var loader = new OServerConfigurationLoaderXml(OServerConfiguration.class, new File(file));
    OServerConfiguration load = loader.load();
    migrateDistributed(load, false);
    loader.save(load);
  }

  public static OConfig convertToOConfig(OServerConfiguration configuration)
      throws IOException, ParserConfigurationException, SAXException {
    OConfig config = new OConfig();
    config.setDatabases(migrateDatabaseLocation(configuration.getProperties()));
    config.setPlugins(migratePlugins(configuration));
    config.setHandlers(migrateHandlers(configuration.getHandlers()));
    config.setListeners(migrateListeners(configuration.getNetwork()));
    config.setProperties(migrateProperties(configuration.getProperties()));
    config.setSecurity(migrateSecurity(configuration));
    config.setDistributed(migrateDistributed(configuration));
    config.setHooks(migrateHooks(configuration.getHooks()));
    return config;
  }

  private static String migrateDatabaseLocation(OServerEntryConfiguration[] properties) {
    if (properties != null) {
      for (var prop : properties) {
        if (prop.getName().equals(OGlobalConfiguration.SERVER_DATABASE_PATH.getKey())) {
          return prop.getValue();
        }
      }
    }
    return null;
  }

  private static List<OHookConfig> migrateHooks(List<OServerHookConfiguration> hooks) {
    if (hooks == null) {
      return null;
    }
    return hooks.stream()
        .map(
            (h) -> {
              OHookConfig config = new OHookConfig();
              config.setLagecyClass(h.getClazz());
              config.setPosition(h.getPosition());
              ObjectMapper mapper = new ObjectMapper();
              var object = mapper.createObjectNode();
              if (h.getParameters() != null) {
                for (OServerParameterConfiguration param : h.getParameters()) {
                  object.put(param.getName(), param.getValue());
                }
                config.setParameters(object);
              }
              return config;
            })
        .toList();
  }

  private static void readHazelcastConfigs(String file, OConfigDistributed distributed)
      throws IOException, ParserConfigurationException, SAXException {
    var value = OSystemVariableResolver.resolveSystemVariables(file);
    var path = Path.of(value);
    if (path.toFile().exists()) {
      File inputFile = new File(file);
      DocumentBuilderFactory dbFactory = DocumentBuilderFactory.newInstance();
      DocumentBuilder dBuilder = dbFactory.newDocumentBuilder();
      Document doc = dBuilder.parse(inputFile);
      Element hd = (Element) doc.getElementsByTagName("hazelcast").item(0);
      Element gd = (Element) hd.getElementsByTagName("group").item(0);
      String groupName = gd.getElementsByTagName("name").item(0).getTextContent();
      String key = gd.getElementsByTagName("password").item(0).getTextContent();
      distributed.setGroup(groupName);
      distributed.setKey(key);
    }
  }

  private static OConfigDistributed migrateDistributed(OServerConfiguration configuration)
      throws IOException, ParserConfigurationException, SAXException {
    OConfigDistributed distributed = new OConfigDistributed();
    if (configuration.getHandlers() != null) {
      Iterator<OServerHandlerConfiguration> iter = configuration.getHandlers().iterator();
      while (iter.hasNext()) {
        OServerHandlerConfiguration handler = iter.next();
        if (handler
            .getClazz()
            .equals("com.orientechnologies.orient.server.distributed.impl.ODistributedPlugin")) {

          var network = new OConfigNetworkDiscovery();
          network.setMode("hazelcast");
          network.setConfig(createHazelcastDiscovery(handler.getParameters()));
          distributed.setDiscovery(List.of(network));
          for (OServerParameterConfiguration par : handler.getParameters()) {
            if ("enabled".equalsIgnoreCase(par.getName())) {
              distributed.setEnabled(Boolean.valueOf(par.getValue()));
            }
            if ("nodeName".equalsIgnoreCase(par.getName())) {
              distributed.setNode(par.getValue());
            }

            if ("configuration.hazelcast".equalsIgnoreCase(par.getName())) {
              readHazelcastConfigs(par.getValue(), distributed);
            }
            if ("configuration.db.default".equalsIgnoreCase(par.getName())) {
              var value = OSystemVariableResolver.resolveSystemVariables(par.getValue());
              var path = Path.of(value);
              if (path.toFile().exists()) {
                String config = Files.readString(path);
                var c = new ODocument();
                c.fromJSON(config);
                String quorumValue = c.getProperty("writeQuorum");
                if ("majority".equals(quorumValue)) {
                  distributed.setNetworkMinimumQuorum(1);
                } else {
                  try {
                    distributed.setNetworkMinimumQuorum(1);
                  } catch (NumberFormatException e) {
                  }
                }
                if (distributed.getNetworkMinimumQuorum() <= 0) {
                  distributed.setNetworkMinimumQuorum(1);
                }
              }
            }
          }
        }
      }
    }

    return distributed;
  }

  private static OConfigSecurity migrateSecurity(OServerConfiguration configuration)
      throws IOException {
    String configFile =
        OSystemVariableResolver.resolveSystemVariables("${ORIENTDB_HOME}/config/security.json");
    OConfigSecurity config;
    var ssf = configuration.getProperty(OGlobalConfiguration.SERVER_SECURITY_FILE.getKey());
    if (ssf != null) configFile = ssf;
    var path = Path.of(configFile);
    if (path.toFile().exists()) {
      String content = Files.readString(path);
      var configDoc = new ODocument();
      configDoc.fromJSON(content, "noMap");
      var newConfig = migrateConfigSecurity(configDoc);
      config = newConfig;
    } else {
      config = new OConfigSecurity();
    }
    var users = configuration.getUsers();
    if (users != null) {
      for (var user : users) {
        var newUsers = config.getUsers();
        if (newUsers == null) {
          newUsers = new ArrayList<>();
        }
        newUsers.add(new OConfigUser(user.getName(), user.getPassword(), user.getResources()));
        config.setUsers(newUsers);
      }
    }
    var sec = configuration.getSecurity();
    if (sec != null) {
      if (sec.getUsers() != null) {
        for (var user : sec.getUsers()) {
          var newUsers = config.getUsers();
          if (newUsers == null) {
            newUsers = new ArrayList<>();
          }
          newUsers.add(new OConfigUser(user.getName(), user.getPassword(), user.getResources()));
          config.setUsers(newUsers);
        }
      }
    }
    return config;
  }

  protected void migrateUsers(OConfigSecurity config, OServerUserConfiguration[] users) {
    for (var user : users) {
      var newUsers = config.getUsers();
      if (newUsers == null) {
        newUsers = new ArrayList<>();
      }
      newUsers.add(new OConfigUser(user.getName(), user.getPassword(), user.getResources()));
      config.setUsers(newUsers);
    }
  }

  private static OConfigSecurity migrateConfigSecurity(ODocument configDoc) {
    var newConfig = new OConfigSecurity();
    if (configDoc.hasProperty("enabled")) {
      newConfig.setEnabled(configDoc.getProperty("enabled"));
    }
    if (configDoc.hasProperty("debug")) {
      newConfig.setDebug(configDoc.getProperty("debug"));
    }
    if (configDoc.hasProperty("auditing")) {
      newConfig.setAuditing(migrateAditingConfig((ODocument) configDoc.getProperty("auditing")));
    }
    if (configDoc.hasProperty("server")) {
      var server = (ODocument) configDoc.getProperty("server");
      if (server.hasProperty("storePasswords")) {
        newConfig.setStorePasswords(server.getProperty("storePasswords"));
      }
    }
    List<OConfigUser> foundUsers = new ArrayList<>();
    if (configDoc.hasProperty("authentication")) {
      newConfig.setAuthentication(
          migrateAuthentication((ODocument) configDoc.getProperty("authentication"), foundUsers));
    }
    newConfig.setUsers(foundUsers);
    if (configDoc.hasProperty("passwordValidator")) {
      newConfig.setPasswordValidator(
          migratePasswordValidator((ODocument) configDoc.getProperty("passwordValidator")));
    }
    if (configDoc.hasProperty("ldapImporter")) {
      newConfig.setLdapImporter(
          migrateLdapConfig((ODocument) configDoc.getProperty("ldapImporter")));
    }

    return newConfig;
  }

  private static OLdapImportConfig migrateLdapConfig(ODocument source) {
    OLdapImportConfig config = new OLdapImportConfig();
    if (source.hasProperty("debug")) {
      config.setDebug(source.getProperty("debug"));
    }

    if (source.hasProperty("enabled")) {
      config.setEnabled(source.getProperty("enabled"));
    }

    if (source.hasProperty("period")) {
      config.setPeriod(source.getProperty("period"));
    }

    if (source.hasProperty("databases")) {
      List<ODocument> list = source.getProperty("databases");
      final List<OLdapImportDatabaseConfig> databases = new ArrayList<OLdapImportDatabaseConfig>();
      for (ODocument dbDoc : list) {
        if (dbDoc.hasProperty("database")) {

          String dbName = dbDoc.getProperty("database");
          boolean ignoreLocal = true;

          if (dbDoc.hasProperty("ignoreLocal")) {
            ignoreLocal = dbDoc.getProperty("ignoreLocal");
          }

          if (dbDoc.hasProperty("domains")) {
            final List<OLdapImportDatabaseDomainConfig> dbDomainsList =
                new ArrayList<OLdapImportDatabaseDomainConfig>();

            final List<ODocument> dbdList = dbDoc.getProperty("domains");

            for (ODocument dbDomainDoc : dbdList) {
              String domain = null;

              // "domain" is mandatory.
              if (dbDomainDoc.hasProperty("domain")) {
                domain = dbDomainDoc.getProperty("domain");

                // If authenticator is null, it defaults to OLDAPImporter's primary
                // OSecurityAuthenticator.
                String authenticator = null;

                if (dbDomainDoc.hasProperty("authenticator")) {
                  authenticator = dbDomainDoc.getProperty("authenticator");
                }

                if (dbDomainDoc.hasProperty("servers")) {
                  final List<OLdapImportServerListConfig> ldapServerList =
                      new ArrayList<OLdapImportServerListConfig>();

                  final List<ODocument> ldapServers = dbDomainDoc.getProperty("servers");

                  for (ODocument ldapServerDoc : ldapServers) {
                    final String url = ldapServerDoc.getProperty("url");

                    boolean isAlias = false;

                    if (ldapServerDoc.hasProperty("isAlias"))
                      isAlias = ldapServerDoc.getProperty("isAlias");

                    ldapServerList.add(new OLdapImportServerListConfig(url, isAlias));
                  }

                  //
                  final List<OLdapImportUserConfig> userList =
                      new ArrayList<OLdapImportUserConfig>();

                  final List<ODocument> userDocList = dbDomainDoc.getProperty("users");

                  // userDocList can be null if only the oldapUserClass is used instead
                  // security.json.
                  if (userDocList != null) {
                    for (ODocument userDoc : userDocList) {
                      if (userDoc.hasProperty("baseDN") && userDoc.hasProperty("filter")) {
                        if (userDoc.hasProperty("roles")) {
                          final String baseDN = userDoc.getProperty("baseDN");
                          final String filter = userDoc.getProperty("filter");

                          final List<String> roleList = userDoc.getProperty("roles");

                          final OLdapImportUserConfig User =
                              new OLdapImportUserConfig(baseDN, filter, roleList);

                          userList.add(User);
                        }
                      }
                    }
                  }

                  OLdapImportDatabaseDomainConfig dbd =
                      new OLdapImportDatabaseDomainConfig(
                          domain, ldapServerList, userList, authenticator);

                  dbDomainsList.add(dbd);
                }
              }
            }

            if (dbName != null) {
              OLdapImportDatabaseConfig database =
                  new OLdapImportDatabaseConfig(dbName, ignoreLocal, dbDomainsList);
              databases.add(database);
            }
          }
        }
      }
    }
    return null;
  }

  private static OConfigPasswordValidator migratePasswordValidator(ODocument confDoc) {
    OConfigPasswordValidator newConfig = new OConfigPasswordValidator();
    if (confDoc.hasProperty("enabled")) {
      newConfig.setEnabled(confDoc.getProperty("enabled"));
    }

    if (confDoc.hasProperty("class")) {
      String cls = confDoc.getProperty("class");
      switch (cls) {
        case "com.orientechnologies.agent.EnterprisePasswordValidator" -> {}
        case "com.orientechnologies.security.password.ODefaultPasswordValidator" -> {
          if (confDoc.hasProperty("ignoreUUID")) {
            newConfig.setIgnoreUUID(confDoc.getProperty("ignoreUUID"));
          }

          if (confDoc.hasProperty("minimumLength")) {
            newConfig.setMinimumLength(confDoc.getProperty("minimumLength"));
          }

          if (confDoc.hasProperty("numberRegEx")) {
            newConfig.setNumberRegEx(confDoc.getProperty("numberRegEx"));
          }

          if (confDoc.hasProperty("specialRegEx")) {
            newConfig.setSpecialRegEx(confDoc.getProperty("specialRegEx"));
          }

          if (confDoc.hasProperty("uppercaseRegEx")) {
            newConfig.setUppercaseRegEx(confDoc.getProperty("uppercaseRegEx"));
          }
        }
        default -> throw new UnsupportedOperationException("unsupported conversion of type:" + cls);
      }
    }

    return newConfig;
  }

  private static OConfigAuthentication migrateAuthentication(
      ODocument confDoc, List<OConfigUser> foundUsers) {
    OConfigAuthentication config = new OConfigAuthentication();

    if (confDoc.hasProperty("allowDefault")) {
      config.setAllowDefault(confDoc.getProperty("allowDefault"));
    }
    if (confDoc.hasProperty("authenticators")) {
      List<ODocument> authMethodsList = confDoc.getProperty("authenticators");
      List<OConfigAuthenticator> auths = new ArrayList<>();
      for (var auth : authMethodsList) {
        auths.add(migrateAuthenticator(auth, foundUsers));
      }
      config.setAuthenticators(auths);
    }
    return config;
  }

  private static OConfigAuthenticator migrateAuthenticator(
      ODocument auth, List<OConfigUser> foundUsers) {
    OConfigAuthenticator authenticator = new OConfigAuthenticator();
    if (auth.hasProperty("name")) {
      authenticator.setName(auth.getProperty("name"));
    }

    if (auth.hasProperty("enabled")) {
      authenticator.setEnabled(auth.getProperty("enabled"));
    }

    if (auth.hasProperty("caseSensitive")) {
      authenticator.setCaseSensitive(auth.getProperty("caseSensitive"));
    }

    if (auth.hasProperty("debug")) {
      authenticator.setDebug(auth.getProperty("debug"));
    }

    if (auth.hasProperty("class")) {
      String cls = auth.getProperty("class");
      var type =
          switch (cls) {
            case "com.orientechnologies.orient.core.security.authenticator.ODatabaseUserAuthenticator" -> {
              yield "database-users";
            }
            case "com.orientechnologies.orient.core.security.authenticator.ODefaultPasswordAuthenticator" -> {
              yield "default";
            }
            case "com.orientechnologies.orient.server.security.authenticator.ODefaultPasswordAuthenticator" -> {
              if (auth.hasProperty("users")) {
                fillUsers((List<ODocument>) auth.getProperty("users"), foundUsers);
              }
              yield "default";
            }
            case "com.orientechnologies.agent.security.authenticator.OSecuritySymmetricKeyAuth" -> {
              yield "symmetric-key";
            }
            case "com.orientechnologies.orient.core.security.authenticator.OSystemUserAuthenticator" -> {
              yield "system-users";
            }
            case "com.orientechnologies.orient.server.security.authenticator.OSystemUserAuthenticator" -> {
              yield "system-users";
            }
            case "com.orientechnologies.orient.server.security.authenticator.OServerConfigAuthenticator" -> {
              yield "server-config";
            }
            case "com.orientechnologies.orient.core.security.authenticator.OServerConfigAuthenticator" -> {
              yield "server-config";
            }
            case "com.orientechnologies.agent.security.authenticator.OSystemSymmetricKeyAuth" -> {
              yield "system-symmetric-key";
            }

            default ->
                throw new UnsupportedOperationException("unsupported conversion of type:" + cls);
          };
      authenticator.setType(type);
    }

    return authenticator;
  }

  private static void fillUsers(List<ODocument> property, List<OConfigUser> foundUsers) {
    for (ODocument user : property) {
      foundUsers.add(
          new OConfigUser(
              user.getProperty("username"),
              user.getProperty("password"),
              user.getProperty("resources")));
    }
  }

  private static OConfigSecurityAuditing migrateAditingConfig(ODocument configDoc) {
    OConfigSecurityAuditing auditing = new OConfigSecurityAuditing();
    if (configDoc.hasProperty("enabled")) {
      auditing.setEnabled(configDoc.getProperty("enabled"));
    }
    if (configDoc.hasProperty("class")
        && "com.orientechnologies.security.auditing.ODefaultAuditingLoader"
            .equals(configDoc.getProperty("class"))) {
      auditing.setEngine("default");

      ObjectMapper mapper = new ObjectMapper();
      var object = mapper.createObjectNode();
      if (configDoc.hasProperty("retentionDays")) {
        object.put("retentionDays", (int) configDoc.getProperty("retentionDays"));
      }
      if (configDoc.hasProperty("distributed")) {
        var distributed = mapper.createObjectNode();
        var configDocDistributed = (ODocument) configDoc.getProperty("distributed");
        if (configDocDistributed.hasProperty("onNodeJoinedEnabled")) {
          distributed.put(
              "onNodeJoinedEnabled",
              (Boolean) configDocDistributed.getProperty("onNodeJoinedEnabled"));
        }

        if (configDocDistributed.hasProperty("onNodeJoinedMessage")) {
          distributed.put(
              "onNodeJoinedMessage",
              (String) configDocDistributed.getProperty("onNodeJoinedMessage"));
        }

        if (configDocDistributed.hasProperty("onNodeLeftEnabled")) {
          distributed.put(
              "onNodeLeftEnabled", (Boolean) configDocDistributed.getProperty("onNodeLeftEnabled"));
        }

        if (configDocDistributed.hasProperty("onNodeLeftMessage")) {
          distributed.put(
              "onNodeLeftMessage", (String) configDocDistributed.getProperty("onNodeLeftMessage"));
        }
        object.set("distributed", distributed);
      }

      if (configDoc.hasProperty("systemImport")) {
        var systemImport = mapper.createObjectNode();
        var configDocSystemImport = (ODocument) configDoc.getProperty("systemImport");
        if (configDocSystemImport.hasProperty("enabled")) {
          systemImport.put("enabled", (Boolean) configDocSystemImport.getProperty("enabled"));
        }

        if (configDocSystemImport.hasProperty("databases")) {
          var values = mapper.createArrayNode();
          ((List<String>) configDocSystemImport.getProperty("databases")).forEach(values::add);
          systemImport.set("databases", values);
        }

        if (configDocSystemImport.hasProperty("limit")) {
          systemImport.put("limit", (int) configDocSystemImport.getProperty("limit"));
        }

        if (configDocSystemImport.hasProperty("sleepPeriod")) {
          systemImport.put("sleepPeriod", (int) configDocSystemImport.getProperty("sleepPeriod"));
        }
        object.set("systemImport", systemImport);
      }
    }
    return auditing;
  }

  private static List<OHandlerConfig> migrateHandlers(List<OServerHandlerConfiguration> handlers)
      throws IOException {
    if (handlers == null) {
      return List.of();
    }
    List<OHandlerConfig> newHandlers = new ArrayList<>();
    for (var handler : handlers) {
      var config =
          switch (handler.getClazz()) {
            case "com.orientechnologies.orient.server.handler.OAutomaticBackup" -> {
              yield new OHandlerConfig(
                  "automaticBackup", createAtomaticBackup(handler.getParameters()));
            }
            case "com.orientechnologies.orient.server.handler.OCustomSQLFunctionPlugin" -> {
              yield new OHandlerConfig(
                  "custom-sql-functions-manager",
                  customSQLFunctionPluginConfig(handler.getParameters()));
            }
            case "com.orientechnologies.security.syslog.ODefaultSyslog" -> {
              yield new OHandlerConfig("syslog", createSyslogConfig(handler.getParameters()));
            }
            case "com.orientechnologies.orient.server.distributed.impl.ODistributedPlugin" -> {
              // Migrated to the new distributed config structure.
              //              yield new OHandlerConfig("cluster",
              // createDistributedConfig(handler.getParameters()));
              yield null;
            }
            case "com.orientechnologies.agent.OEnterpriseAgent" -> {
              yield new OHandlerConfig("enterprise-agent", null);
            }
            case "com.orientechnologies.orient.etl.OETLPlugin" -> {
              yield new OHandlerConfig("etl", null);
            }
            case "com.orientechnologies.tinkerpop.handler.OGraphServerHandler" -> {
              yield new OHandlerConfig("graph", null);
            }
            case "com.orientechnologies.orient.graph.handler.OGraphServerHandler" -> {
              yield new OHandlerConfig("graph", null);
            }
            case "com.orientechnologies.tinkerpop.server.OGremlinServerPlugin" -> {
              yield new OHandlerConfig("gremlin-server", null);
            }
            case "com.orientechnologies.orient.server.handler.OJMXPlugin" -> {
              yield new OHandlerConfig("jmx", createJmxConfig(handler.getParameters()));
            }
            case "com.orientechnologies.orient.server.distributed.impl.proxy.OProxyServer" -> {
              yield new OHandlerConfig("proxy", createProxyConfig(handler.getParameters()));
            }
            case "com.orientechnologies.security.OSecurityPlugin" -> {
              yield new OHandlerConfig("security-plugin", null);
            }

            case "com.orientechnologies.orient.server.OServerFailingOnStarupPluginStub" -> {
              yield new OHandlerConfig("failStart", null);
            }
            case "com.orientechnologies.orient.server.handler.OServerSideScriptInterpreter" -> {
              yield new OHandlerConfig(
                  "script-interpreter", serverSideInterpreter(handler.getParameters()));
            }

            default ->
                throw new UnsupportedOperationException(
                    "unsupported conversion of type:" + handler.getClazz());
          };
      if (config != null) {
        for (var par : handler.getParameters()) {
          if (par.getName().equals("enabled")) {
            config.setEnabled(Boolean.valueOf(par.getValue()));
          }
        }
        newHandlers.add(config);
      }
    }

    return newHandlers;
  }

  private static JsonNode createHazelcastDiscovery(OServerParameterConfiguration[] parameters) {
    if (parameters.length == 0) {
      return null;
    }
    ObjectMapper mapper = new ObjectMapper();
    var object = mapper.createObjectNode();

    for (OServerParameterConfiguration param : parameters) {
      if (param.getName().startsWith("configuration.hazelcast")) {
        object.put("hazelcast", param.getValue());
      }
    }

    return object;
  }

  private static JsonNode createDistributedConfig(OServerParameterConfiguration[] parameters) {
    if (parameters.length == 0) {
      return null;
    }
    ObjectMapper mapper = new ObjectMapper();
    var object = mapper.createObjectNode();

    for (OServerParameterConfiguration param : parameters) {
      if (param.getName().equalsIgnoreCase("nodeName")) {
        object.put("nodeName", param.getValue());
      } else if (param.getName().startsWith("configuration.db.default")) {
        object.put("config", param.getValue());
      } else if (param.getName().startsWith("configuration.hazelcast")) {
        object.put("hazelcast", param.getValue());
      }
    }

    return object;
  }

  private static JsonNode createJmxConfig(OServerParameterConfiguration[] parameters) {
    if (parameters.length == 0) {
      return null;
    }
    ObjectMapper mapper = new ObjectMapper();
    var object = mapper.createObjectNode();
    for (var param : parameters) {
      if (param.getName().equalsIgnoreCase("enabled")) {
        object.put("enabled", Boolean.parseBoolean(param.getValue()));
      } else if (param.getName().equalsIgnoreCase("profilerManaged")) {
        object.put("profilerManaged", Boolean.parseBoolean(param.getValue()));
      }
    }
    return object;
  }

  private static JsonNode createProxyConfig(OServerParameterConfiguration[] parameters) {
    if (parameters.length == 0) {
      return null;
    }

    ObjectMapper mapper = new ObjectMapper();
    var object = mapper.createObjectNode();
    for (OServerParameterConfiguration param : parameters) {
      if (param.getName().equalsIgnoreCase("enabled"))
        object.put("enabled", Boolean.parseBoolean(param.getValue()));
      else if (param.getName().equalsIgnoreCase("remoteHost")) {
        object.put("remoteHost", param.getValue());
      } else if (param.getName().equalsIgnoreCase("tracing")) {
        object.put("tracing", param.getValue());
      } else if (param.getName().equalsIgnoreCase("ports")) {
        String portsAsString = param.getValue();
        var array = mapper.createArrayNode();
        final String[] pairs = portsAsString.split(",");
        for (String pair : pairs) {
          array.add(pair);
        }
        object.set("ports", array);
      }
    }
    return object;
  }

  private static JsonNode serverSideInterpreter(OServerParameterConfiguration[] parameters) {
    if (parameters.length == 0) {
      return null;
    }
    ObjectMapper mapper = new ObjectMapper();
    var object = mapper.createObjectNode();
    for (OServerParameterConfiguration param : parameters) {
      if (param.getName().equalsIgnoreCase("enabled")) {
        object.put("enabled", Boolean.parseBoolean(param.getValue()));
      } else if (param.getName().equalsIgnoreCase("allowedLanguages")) {
        var array = mapper.createArrayNode();
        for (var single : param.getValue().toLowerCase(Locale.ENGLISH).split(",")) {
          array.add(single);
        }
        object.set("allowedLanguages", array);
      } else if (param.getName().equalsIgnoreCase("allowedPackages")) {
        var array = mapper.createArrayNode();
        for (var single : param.getValue().split(",")) {
          array.add(single);
        }
        object.set("allowedPackages", array);
      }
    }
    return object;
  }

  private static JsonNode createAtomaticBackup(OServerParameterConfiguration[] parameters)
      throws IOException {
    if (parameters == null || parameters.length == 0) {
      return null;
    }
    for (var param : parameters) {
      if (param.getName().equalsIgnoreCase("config")) {
        var value = OSystemVariableResolver.resolveSystemVariables(param.getValue());
        var path = Path.of(value);
        if (path.toFile().exists()) {
          String config = Files.readString(path);
          var c = new ODocument();
          c.fromJSON(config);
          var vals =
              c.toMap().entrySet().stream()
                  .collect(Collectors.toMap(p -> p.getKey(), p -> p.getValue().toString()));
          return createAutomaticBackupConfig(vals);
        }
      }
    }
    var vals =
        Arrays.stream(parameters).collect(Collectors.toMap(p -> p.getName(), p -> p.getValue()));
    return createAutomaticBackupConfig(vals);
  }

  private static JsonNode createAutomaticBackupConfig(Map<String, String> vals) {
    ObjectMapper mapper = new ObjectMapper();
    var object = mapper.createObjectNode();
    for (var param : vals.entrySet()) {
      if (param.getKey().equalsIgnoreCase("enabled")) {
        object.put("enabled", Boolean.parseBoolean(param.getValue()));
      } else if (param.getKey().equalsIgnoreCase("delay")) {
        object.put("delay", param.getValue());
      } else if (param.getKey().equalsIgnoreCase("firstTime")) {
        object.put("firstTime", param.getValue());
      } else if (param.getKey().equalsIgnoreCase("target.directory")) {
        object.put("targetDirectory", param.getValue());
      } else if (param.getKey().equalsIgnoreCase("db.include")
          && param.getValue().trim().length() > 0) {
        var array = mapper.createArrayNode();
        for (var val : param.getValue().split(",")) {
          array.add(val);
        }
        object.set("dbInclude", array);
      } else if (param.getKey().equalsIgnoreCase("db.exclude")
          && param.getValue().trim().length() > 0) {
        var array = mapper.createArrayNode();
        for (var val : param.getValue().split(",")) {
          array.add(val);
        }
        object.set("dbExclude", array);
      } else if (param.getKey().equalsIgnoreCase("target.fileName")) {
        object.put("targetFileName", param.getValue());
      } else if (param.getKey().equalsIgnoreCase("bufferSize")) {
        object.put("bufferSize", Integer.parseInt(param.getValue()));
      } else if (param.getKey().equalsIgnoreCase("compressionLevel")) {
        object.put("compressionLevel ", Integer.parseInt(param.getValue()));
      } else if (param.getKey().equalsIgnoreCase("mode")) {
        object.put("mode ", param.getValue());
      } else if (param.getKey().equalsIgnoreCase("exportOptions")) {
        object.put("exportOptions", param.getValue());
      }
    }
    return object;
  }

  private static JsonNode createSyslogConfig(OServerParameterConfiguration[] parameters) {
    if (parameters.length == 0) {
      return null;
    }
    ObjectMapper mapper = new ObjectMapper();
    var object = mapper.createObjectNode();
    for (var param : parameters) {
      if (param.getName().equalsIgnoreCase("enabled")) {
        object.put("enabled", Boolean.parseBoolean(param.getValue()));
      } else if (param.getName().equalsIgnoreCase("debug")) {
        object.put("debug", Boolean.parseBoolean(param.getValue()));
      } else if (param.getName().equalsIgnoreCase("hostname")) {
        object.put("hostname", param.getValue());
      } else if (param.getName().equalsIgnoreCase("port")) {
        object.put("port", Integer.parseInt(param.getValue()));
      } else if (param.getName().equalsIgnoreCase("appName")) {
        object.put("appName", param.getValue());
      }
    }
    return object;
  }

  private static JsonNode customSQLFunctionPluginConfig(
      OServerParameterConfiguration[] parameters) {
    for (var param : parameters) {
      if (param.getName().equalsIgnoreCase("config")) {
        ObjectMapper mapper = new ObjectMapper();
        var object = mapper.createObjectNode();
        object.put("config", param.getValue());
        return object;
      }
    }
    return null;
  }

  private static Set<String> ignorePropertyKey() {
    Set<String> ignored = new HashSet<>();
    ignored.add(OGlobalConfiguration.SERVER_DATABASE_PATH.getKey());
    return ignored;
  }

  private static List<OConfigProperty> migrateProperties(OServerEntryConfiguration[] properties) {
    List<OConfigProperty> props = new ArrayList<>();
    if (properties != null) {
      for (var prop : properties) {
        if (ignorePropertyKey().contains(prop.getName())) {
          logger.info("ignored property '%s' already migrated to another setting", prop.getName());
          continue;
        }
        if (OGlobalConfiguration.findByKey(prop.getName()) != null) {
          props.add(new OConfigProperty(prop.getName(), prop.getValue()));
        } else {
          logger.info("property '%s' do not exist anymore, ignoring migration", prop.getName());
        }
      }
    }
    if (props.isEmpty()) {
      return null;
    }
    return props;
  }

  private static List<OConfigNetwork> migrateListeners(OServerNetworkConfiguration network) {
    if (network == null) {
      return List.of();
    }
    Map<String, OServerSocketFactoryConfiguration> sockets = new HashMap<>();
    if (network.getSockets() != null) {
      for (var fact : network.getSockets()) {
        sockets.put(fact.getName(), fact);
      }
    }

    List<OConfigNetwork> listeners = new ArrayList<>();
    for (var listener : network.getListeners()) {
      OConfigNetwork newListener = new OConfigNetwork();
      newListener.setPortRange(listener.getPortRange());
      newListener.setHost(listener.getIpAddress());
      newListener.setProtocol(listener.getProtocol());
      var sock = sockets.get(listener.getSocket());
      if (sock != null) {
        newListener.setTls(migrateTlsConfig(sock.getParameters()));
      }
      listeners.add(newListener);
      if (listener.getProtocol().equals("http")) {
        var commands = listener.getCommands();
        List<OConfigCommand> newConfig = new ArrayList<>();
        for (var command : commands) {
          var comm =
              switch (command.getImplementation()) {
                case "com.orientechnologies.orient.server.network.protocol.http.command.get.OServerCommandGetGephi" -> {
                  yield new OConfigCommand("gephi", command.getPattern(), null);
                }
                case "com.orientechnologies.orient.server.network.protocol.http.command.get.OServerCommandGetStaticContent" -> {
                  Map<String, String> pars = new HashMap<>();
                  for (var par : command.getParameters()) {
                    pars.put(par.getName(), par.getValue());
                  }
                  yield new OConfigCommand("static-content", command.getPattern(), pars);
                }

                default ->
                    throw new UnsupportedOperationException(
                        "unsupported conversion of type:" + command.getImplementation());
              };
          newConfig.add(comm);
        }
        newListener.setCommands(newConfig);
      }
    }
    return listeners;
  }

  private static OConfigNetworkTls migrateTlsConfig(OServerParameterConfiguration[] parameters) {
    if (parameters.length == 0) {
      return null;
    }
    OConfigNetworkTls tls = new OConfigNetworkTls();

    for (OServerParameterConfiguration param : parameters) {
      if (param.getName().equalsIgnoreCase("network.ssl.clientAuth")) {
        tls.setClientAuth(Boolean.parseBoolean(param.getValue()));
      } else if (param.getName().equalsIgnoreCase("network.ssl.keyStore")) {
        tls.setKeyStorePath(param.getValue());
      } else if (param.getName().equalsIgnoreCase("network.ssl.keyStorePassword")) {
        tls.setKeyStorePassword(param.getValue());
      } else if (param.getName().equalsIgnoreCase("network.ssl.keyStoreType")) {
        tls.setKeyStoreType(param.getValue());
      } else if (param.getName().equalsIgnoreCase("network.ssl.trustStore")) {
        tls.setTrustStorePath(param.getValue());
      } else if (param.getName().equalsIgnoreCase("network.ssl.trustStorePassword")) {
        tls.setTrustStorePassword(param.getValue());
      } else if (param.getName().equalsIgnoreCase("network.ssl.trustStoreType")) {
        tls.setTrustStoreType(param.getValue());
      }
    }

    return tls;
  }

  private static OConfigPlugins migratePlugins(OServerConfiguration configuration) {
    OConfigPlugins plugins = new OConfigPlugins();
    plugins.setDirectory("plugins");
    if (configuration.getProperties() != null) {
      for (OServerEntryConfiguration p : configuration.getProperties()) {
        if (p.getName().equals("plugin.hotReload")) {
          plugins.setHotReload(Boolean.parseBoolean(p.getValue()));
        } else if (p.getName().equals("plugin.dynamic")) {
          plugins.setDynamic(Boolean.parseBoolean(p.getValue()));
        } else if (p.getName().equals("plugin.directory")) {
          plugins.setDirectory(p.getValue());
        } else if (p.getName().equals("plugin.loadAtStartup")) {
          plugins.setLoadAtStartup(Boolean.parseBoolean(p.getValue()));
        }
      }
    }

    return plugins;
  }

  private static void migrateDistributed(OServerConfiguration load, boolean removeOld)
      throws IOException {
    Iterator<OServerHandlerConfiguration> iter = load.getHandlers().iterator();
    while (iter.hasNext()) {
      OServerHandlerConfiguration handler = iter.next();
      if (handler
          .getClazz()
          .equals("com.orientechnologies.orient.server.distributed.impl.ODistributedPlugin")) {
        if (removeOld) {
          iter.remove();
        }
        load.setDistributed(new OServerDistributedConfiguration());

        for (OServerParameterConfiguration par : handler.getParameters()) {
          if ("enabled".equalsIgnoreCase(par.getName())) {
            load.getDistributed().setEnabled(Boolean.valueOf(par.getValue()));
          }
          if ("nodeName".equalsIgnoreCase(par.getName())) {
            load.getDistributed().setNodeName(par.getValue());
          }
          if ("configuration.db.default".equalsIgnoreCase(par.getName())) {
            String config = Files.readString(Path.of(par.getValue()));
            var c = new ODocument();
            c.fromJSON(config);
            String quorumValue = c.getProperty("writeQuorum");
            if ("majority".equals(quorumValue)) {
              load.getDistributed().setQuorum(2);
            } else {
              try {
                load.getDistributed().setQuorum(Integer.valueOf(quorumValue));
              } catch (NumberFormatException e) {
              }
            }
            if (load.getDistributed().getQuorum() == 0) {
              load.getDistributed().setQuorum(2);
            }
          }
        }
      }
    }
  }
}
