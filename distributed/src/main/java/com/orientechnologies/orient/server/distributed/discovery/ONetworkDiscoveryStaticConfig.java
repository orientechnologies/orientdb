package com.orientechnologies.orient.server.distributed.discovery;

import java.util.List;

public class ONetworkDiscoveryStaticConfig {

  private List<String> hosts;

  public List<String> getHosts() {
    return hosts;
  }

  public void setHosts(List<String> hosts) {
    this.hosts = hosts;
  }
}
