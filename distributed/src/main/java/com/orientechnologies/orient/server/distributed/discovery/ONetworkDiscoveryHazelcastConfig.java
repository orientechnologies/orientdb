package com.orientechnologies.orient.server.distributed.discovery;

public class ONetworkDiscoveryHazelcastConfig {

  private String config;
  private String hazelcast;

  public String getHazelcast() {
    return hazelcast;
  }

  public void setHazelcast(String hazelcast) {
    this.hazelcast = hazelcast;
  }

  public String getConfig() {
    return config;
  }

  public void setConfig(String config) {
    this.config = config;
  }
}
