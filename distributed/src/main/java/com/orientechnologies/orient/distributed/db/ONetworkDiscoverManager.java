package com.orientechnologies.orient.distributed.db;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orientechnologies.common.log.OLogger;
import com.orientechnologies.common.util.OClassLoaderHelper;
import com.orientechnologies.orient.core.config.OConfigNetworkDiscovery;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class ONetworkDiscoverManager {

  private static final OLogger logger = OLogger.get(ONetworkDiscoverManager.class);

  private static final Map<String, ONetworkDiscoveryPlugin<?>> plugins = loadPresentPlugins();

  private static Map<String, ONetworkDiscoveryPlugin<?>> loadPresentPlugins() {
    var plugins = new HashMap<String, ONetworkDiscoveryPlugin<?>>();
    OClassLoaderHelper.lookupProviderWithOrientClassLoader(ONetworkDiscoveryPlugin.class)
        .forEachRemaining((x) -> plugins.put(x.getName(), x));
    return plugins;
  }

  private final ONetworkDiscover discover;
  private final List<ODiscoveryHandle> handles = new ArrayList<>();

  public ONetworkDiscoverManager(ONetworkDiscover discover) {
    this.discover = discover;
  }

  public void start(List<OConfigNetworkDiscovery> list) {
    if (list != null) {
      for (var modeConf : list) {
        ONetworkDiscoveryPlugin plugin = plugins.get(modeConf.getMode());
        ObjectMapper mapper = new ObjectMapper();
        var reader = mapper.readerFor(plugin.getConfigClass());
        try {
          var pluginConf = reader.readValue(modeConf.getConfig());
          var handle = plugin.startDiscover(discover, pluginConf);
          handles.add(handle);
        } catch (IOException e) {
          logger.error("Error starting network discover plugin %s ", e, modeConf.getMode());
        }
      }
    }
  }

  public void shutdown() {
    for (var h : handles) {
      h.shutdown();
    }
  }
}
