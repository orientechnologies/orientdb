package com.orientechnologies.orient.core.db.config;

import com.orientechnologies.orient.core.config.OConfigNetworkDiscovery;
import java.util.List;
import java.util.UUID;

public class ONodeConfigurationBuilder {

  private int quorum = 2;
  private String nodeName = UUID.randomUUID().toString();
  private String groupName = "OrientDB";
  private Integer tcpPort = null;
  private String groupPassword = "OrientDB";
  private OMulticastConfguration multicastConfguration;
  private OUDPUnicastConfiguration unicastConfiguration;
  private OLocalBinaryListenersConfig listeners;
  private List<OConfigNetworkDiscovery> network;

  protected ONodeConfigurationBuilder() {}

  public ONodeConfigurationBuilder setQuorum(int quorum) {
    this.quorum = quorum;
    return this;
  }

  public ONodeConfigurationBuilder setNodeName(String nodeName) {
    this.nodeName = nodeName;
    return this;
  }

  public ONodeConfigurationBuilder setGroupName(String groupName) {
    this.groupName = groupName;
    return this;
  }

  public ONodeConfigurationBuilder setTcpPort(int tcpPort) {
    this.tcpPort = tcpPort;
    return this;
  }

  public ONodeConfigurationBuilder setGroupPassword(String groupPassword) {
    this.groupPassword = groupPassword;
    return this;
  }

  public ONodeConfigurationBuilder setMulticast(OMulticastConfguration multicast) {
    multicastConfguration = multicast;
    return this;
  }

  public ONodeConfigurationBuilder setUnicast(OUDPUnicastConfiguration config) {
    this.unicastConfiguration = config;
    return this;
  }

  public ONodeConfigurationBuilder setListeners(OLocalBinaryListenersConfig listeners) {
    this.listeners = listeners;
    return this;
  }

  public ONodeConfigurationBuilder setNetwork(List<OConfigNetworkDiscovery> network) {
    this.network = network;
    return this;
  }

  public ONodeConfiguration build() {
    if (multicastConfguration != null) {
      return new ONodeConfiguration(
          nodeName,
          groupName,
          groupPassword,
          quorum,
          tcpPort,
          multicastConfguration,
          listeners,
          network);
    } else if (unicastConfiguration != null) {
      return new ONodeConfiguration(
          nodeName,
          groupName,
          groupPassword,
          quorum,
          tcpPort,
          unicastConfiguration,
          listeners,
          network);
    } else {
      // empty multicast as fallback... review...
      return new ONodeConfiguration(
          nodeName,
          groupName,
          groupPassword,
          quorum,
          tcpPort,
          new OMulticastConfguration(),
          listeners,
          network);
    }
  }
}
