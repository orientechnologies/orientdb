package com.orientechnologies.orient.distributed.db;

import com.orientechnologies.common.util.OClassLoaderHelper;
import com.orientechnologies.orient.distributed.ONodeConfig;
import java.util.ArrayList;
import java.util.List;

public class ONetworkDiscoverManager {

  private static final List<ONetworkDiscoveryPlugin<?>> plugins = loadPresentPlugins();

  private static List<ONetworkDiscoveryPlugin<?>> loadPresentPlugins() {
    var plugins = new ArrayList<ONetworkDiscoveryPlugin<?>>();
    OClassLoaderHelper.lookupProviderWithOrientClassLoader(ONetworkDiscoveryPlugin.class)
        .forEachRemaining(plugins::add);
    return plugins;
  }

  private final ONetworkDiscover discover;
  private final List<ODiscoveryHandle> handles = new ArrayList<>();

  public ONetworkDiscoverManager(ONetworkDiscover discover) {
    this.discover = discover;
  }

  public void start(ONodeConfig conf) {
    for (var plugin : plugins) {
      // TODO: provide config from paresed configuration
      var handle = plugin.startDiscover(discover, conf, null);
      handles.add(handle);
    }
  }

  public void shutdown() {
    for (var h : handles) {
      h.shutdown();
    }
  }
}
