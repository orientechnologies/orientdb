package com.orientechnologies.orient.distributed.db;

import com.orientechnologies.common.concur.OOfflineNodeException;
import com.orientechnologies.common.concur.lock.OInterruptedException;
import com.orientechnologies.common.exception.OException;
import com.orientechnologies.common.thread.OCompletedFuture;
import com.orientechnologies.common.thread.OSourceTraceExecutorService;
import com.orientechnologies.common.thread.OThreadPoolExecutors;
import com.orientechnologies.orient.core.OConstants;
import com.orientechnologies.orient.core.Orient;
import com.orientechnologies.orient.core.command.OCommandDistributedReplicateRequest;
import com.orientechnologies.orient.core.config.OConfigNetworkDiscovery;
import com.orientechnologies.orient.core.config.OGlobalConfiguration;
import com.orientechnologies.orient.core.db.OCreateDatabaseParameters;
import com.orientechnologies.orient.core.db.ODatabaseDocumentEmbeddedPooled;
import com.orientechnologies.orient.core.db.ODatabaseDocumentInternal;
import com.orientechnologies.orient.core.db.ODatabaseLifecycleListener;
import com.orientechnologies.orient.core.db.ODatabasePoolInternal;
import com.orientechnologies.orient.core.db.ODatabaseRecordThreadLocal;
import com.orientechnologies.orient.core.db.ODatabaseSession;
import com.orientechnologies.orient.core.db.ODatabaseType;
import com.orientechnologies.orient.core.db.ONetworkMessage;
import com.orientechnologies.orient.core.db.OSharedContextEmbedded;
import com.orientechnologies.orient.core.db.OSystemDatabase;
import com.orientechnologies.orient.core.db.OrientDBConfig;
import com.orientechnologies.orient.core.db.OrientDBEmbedded;
import com.orientechnologies.orient.core.db.config.OAddNodeInfo;
import com.orientechnologies.orient.core.db.config.ONodeConfiguration;
import com.orientechnologies.orient.core.db.document.ODatabaseDocumentEmbedded;
import com.orientechnologies.orient.core.exception.ODatabaseException;
import com.orientechnologies.orient.core.exception.OSecurityAccessException;
import com.orientechnologies.orient.core.exception.OStorageException;
import com.orientechnologies.orient.core.id.ODatabaseId;
import com.orientechnologies.orient.core.id.OGroupId;
import com.orientechnologies.orient.core.id.ONodeId;
import com.orientechnologies.orient.core.storage.OStorage;
import com.orientechnologies.orient.core.transaction.ONodeRole;
import com.orientechnologies.orient.core.transaction.OTransactionId;
import com.orientechnologies.orient.core.transaction.OTransactionIdPromise;
import com.orientechnologies.orient.core.tx.OTransactionSequenceStatus;
import com.orientechnologies.orient.distributed.ONodeConfig;
import com.orientechnologies.orient.distributed.ONodeListenerConfig;
import com.orientechnologies.orient.distributed.ONodeListenerConfig.Protocol;
import com.orientechnologies.orient.distributed.context.ONodeState;
import com.orientechnologies.orient.distributed.context.OStatsManager;
import com.orientechnologies.orient.distributed.context.coordination.OCoordinatedDistributedOps;
import com.orientechnologies.orient.distributed.context.coordination.OVersion;
import com.orientechnologies.orient.distributed.context.coordination.action.OCompleteAction;
import com.orientechnologies.orient.distributed.context.coordination.action.OMergeCompleteAction;
import com.orientechnologies.orient.distributed.context.coordination.action.ORecoordinateCompleteAction;
import com.orientechnologies.orient.distributed.context.coordination.action.OStandardCompleteAction;
import com.orientechnologies.orient.distributed.context.coordination.dbs.OCanSyncResult;
import com.orientechnologies.orient.distributed.context.coordination.dbs.ODatabaseState;
import com.orientechnologies.orient.distributed.context.coordination.dbs.ODatabaseStateChangeListener;
import com.orientechnologies.orient.distributed.context.coordination.dbs.ODatabasesTopology;
import com.orientechnologies.orient.distributed.context.coordination.message.OCanSync;
import com.orientechnologies.orient.distributed.context.coordination.message.OCanSyncAccept;
import com.orientechnologies.orient.distributed.context.coordination.message.OConfirmedOps;
import com.orientechnologies.orient.distributed.context.coordination.message.OConfirmedRetryOp;
import com.orientechnologies.orient.distributed.context.coordination.message.ODistributedMessage;
import com.orientechnologies.orient.distributed.context.coordination.message.OMergeRequest;
import com.orientechnologies.orient.distributed.context.coordination.message.OMergeResult;
import com.orientechnologies.orient.distributed.context.coordination.message.ONextBuffer;
import com.orientechnologies.orient.distributed.context.coordination.message.ONodeFirstConnect;
import com.orientechnologies.orient.distributed.context.coordination.message.ONodeInfo;
import com.orientechnologies.orient.distributed.context.coordination.message.ONodeInfoListener;
import com.orientechnologies.orient.distributed.context.coordination.message.ONodeStatsNotify;
import com.orientechnologies.orient.distributed.context.coordination.message.OProposeOp;
import com.orientechnologies.orient.distributed.context.coordination.message.ORetryProposeOp;
import com.orientechnologies.orient.distributed.context.coordination.message.OSendTransactions;
import com.orientechnologies.orient.distributed.context.coordination.message.OStartSync;
import com.orientechnologies.orient.distributed.context.coordination.message.OStructuralMessage;
import com.orientechnologies.orient.distributed.context.coordination.message.OSyncData;
import com.orientechnologies.orient.distributed.context.coordination.message.OSyncRequest;
import com.orientechnologies.orient.distributed.context.coordination.message.OTopologyPing;
import com.orientechnologies.orient.distributed.context.coordination.message.operation.OEstablishTopology;
import com.orientechnologies.orient.distributed.context.coordination.message.operation.OMergeNode;
import com.orientechnologies.orient.distributed.context.coordination.message.operation.OOperationContext;
import com.orientechnologies.orient.distributed.context.coordination.message.operation.OOperationMessage;
import com.orientechnologies.orient.distributed.context.coordination.message.state.ONodeStateNetwork;
import com.orientechnologies.orient.distributed.context.coordination.result.OAcceptResult;
import com.orientechnologies.orient.distributed.context.coordination.result.ONoTransactionSequencialAvailable;
import com.orientechnologies.orient.distributed.context.coordination.sync.OSyncId;
import com.orientechnologies.orient.distributed.context.coordination.sync.OSyncInfo;
import com.orientechnologies.orient.distributed.context.coordination.sync.OSyncMode;
import com.orientechnologies.orient.distributed.context.coordination.sync.OSyncMode.Delta;
import com.orientechnologies.orient.distributed.context.coordination.sync.OSyncMode.NonBlockingBackup;
import com.orientechnologies.orient.distributed.context.coordination.sync.OSyncState;
import com.orientechnologies.orient.distributed.context.coordination.topology.ODiscoverAction;
import com.orientechnologies.orient.distributed.context.retryable.OAddDatabaseMembersRetryOperation;
import com.orientechnologies.orient.distributed.context.retryable.ODeclareDatabaseRetryOperation;
import com.orientechnologies.orient.distributed.context.retryable.ODiscoverActionRetryOperation;
import com.orientechnologies.orient.distributed.context.retryable.ODropRetryOperation;
import com.orientechnologies.orient.distributed.context.retryable.OInitRetryOperation;
import com.orientechnologies.orient.distributed.context.retryable.ORemoveMemberRetryOperation;
import com.orientechnologies.orient.distributed.context.retryable.ORetryInfo;
import com.orientechnologies.orient.distributed.context.retryable.ORetryOperation;
import com.orientechnologies.orient.distributed.context.retryable.OSetDatabaseNodeRoleRetryOperation;
import com.orientechnologies.orient.distributed.context.retryable.OSetDatabaseQuorumRetryOperation;
import com.orientechnologies.orient.distributed.context.retryable.OSetDatabaseStateRetryOperation;
import com.orientechnologies.orient.server.OServer;
import com.orientechnologies.orient.server.OServerAware;
import com.orientechnologies.orient.server.distributed.ODistributedConfiguration;
import com.orientechnologies.orient.server.distributed.ODistributedDatabase;
import com.orientechnologies.orient.server.distributed.ODistributedException;
import com.orientechnologies.orient.server.distributed.ODistributedLifecycleListener;
import com.orientechnologies.orient.server.distributed.ODistributedMessageService;
import com.orientechnologies.orient.server.distributed.ODistributedRequest;
import com.orientechnologies.orient.server.distributed.ODistributedRequestId;
import com.orientechnologies.orient.server.distributed.ODistributedResponse;
import com.orientechnologies.orient.server.distributed.ODistributedResponseManager;
import com.orientechnologies.orient.server.distributed.ODistributedResponseManagerFactory;
import com.orientechnologies.orient.server.distributed.ODistributedResponseManagerImpl;
import com.orientechnologies.orient.server.distributed.ODistributedServerManager;
import com.orientechnologies.orient.server.distributed.ODistributedServerManager.DB_STATUS;
import com.orientechnologies.orient.server.distributed.ODistributedStrategy;
import com.orientechnologies.orient.server.distributed.OLoggerDistributed;
import com.orientechnologies.orient.server.distributed.OModifiableDistributedConfiguration;
import com.orientechnologies.orient.server.distributed.ORemoteServerAvailabilityCheck;
import com.orientechnologies.orient.server.distributed.ORemoteServerController;
import com.orientechnologies.orient.server.distributed.ORemoteTaskFactoryManager;
import com.orientechnologies.orient.server.distributed.OWriteOperationNotPermittedException;
import com.orientechnologies.orient.server.distributed.config.OClusterConfiguration;
import com.orientechnologies.orient.server.distributed.impl.ODatabaseDocumentDistributed;
import com.orientechnologies.orient.server.distributed.impl.ODatabaseDocumentDistributedPooled;
import com.orientechnologies.orient.server.distributed.impl.ODefaultDistributedStrategy;
import com.orientechnologies.orient.server.distributed.impl.ODistributedConfigurationManager;
import com.orientechnologies.orient.server.distributed.impl.ODistributedDatabaseImpl;
import com.orientechnologies.orient.server.distributed.impl.ODistributedMessageServiceImpl;
import com.orientechnologies.orient.server.distributed.impl.ODistributedOutput;
import com.orientechnologies.orient.server.distributed.impl.ODistributedPlugin;
import com.orientechnologies.orient.server.distributed.impl.ONewDeltaSyncImporter;
import com.orientechnologies.orient.server.distributed.impl.ORemoteServerManager;
import com.orientechnologies.orient.server.distributed.impl.metadata.OSharedContextDistributed;
import com.orientechnologies.orient.server.distributed.impl.task.ORestartServerTask;
import com.orientechnologies.orient.server.distributed.impl.task.OStopServerTask;
import com.orientechnologies.orient.server.distributed.impl.task.OUpdateDatabaseSequenceStatusTask;
import com.orientechnologies.orient.server.distributed.task.OAbstractRemoteTask;
import com.orientechnologies.orient.server.distributed.task.ODistributedOperationException;
import com.orientechnologies.orient.server.distributed.task.ORemoteTask;
import com.orientechnologies.orient.server.network.OServerNetworkListener;
import com.orientechnologies.orient.server.network.protocol.binary.ONetworkProtocolBinary;
import com.orientechnologies.orient.server.network.protocol.http.ONetworkProtocolHttpDb;
import java.io.BufferedOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/** Created by tglman on 08/08/17. */
public class OrientDBDistributed extends OrientDBEmbedded
    implements OServerAware, ODatabaseStateChangeListener, OOperationContext, ONetworkDiscover {
  private static final OLoggerDistributed logger =
      OLoggerDistributed.logger(OrientDBDistributed.class);
  private volatile OServer server;
  private volatile ODistributedPlugin plugin;
  private final ConcurrentHashMap<String, ODistributedConfigurationManager> configurations =
      new ConcurrentHashMap<>();

  private final ODistributedMessageServiceImpl messageService;
  private ONodeState nodeState = null;
  private String nodeName;
  private ORemoteServerManager remoteServerManager;
  // LOCAL MSG COUNTER FOR LEGACY IMPLEMENTATIONS WILL BE REMOVED IN FUTURE
  protected AtomicLong localMessageIdCounter = new AtomicLong();
  protected ODistributedStrategy defaultStrategy = new ODefaultDistributedStrategy();
  protected List<ODistributedLifecycleListener> listeners =
      Collections.synchronizedList(new ArrayList<>());
  private final ONetworkDiscoverManager networkDiscoverManager;

  public OrientDBDistributed(String directoryPath, OrientDBConfig config, Orient instance) {
    super(directoryPath, config, instance);
    this.messageService = new ODistributedMessageServiceImpl(this);
    this.networkDiscoverManager = new ONetworkDiscoverManager(this);
    Optional<ONodeConfiguration> nodeConfig = config.getNodeConfiguration();
    if (nodeConfig.isPresent()) {
      initDistributed(nodeConfig.get());
    }
  }

  private ExecutorService newNetIoExecutor() {
    int ioSize = excutorMaxSize(OGlobalConfiguration.EXECUTOR_POOL_MAX_SIZE);
    ExecutorService exec = OThreadPoolExecutors.newThreadPool("NetIO", allGroups, ioSize, ioSize);
    if (getContextConfigurations().executorDebugTraceSource()) {
      exec = new OSourceTraceExecutorService(exec);
    }
    return exec;
  }

  @Override
  public void init(OServer server) {
    // Cannot get the plugin from here, is too early, doing it lazy
    this.server = server;
  }

  public void initDistributed(ONodeConfiguration config) {
    initDistributed(
        config.getNodeName(),
        config.getGroupName(),
        config.getQuorum(),
        config.getGroupPassword(),
        config.getNetwork());
  }

  public void initDistributed(
      String nodeName,
      String groupIdPar,
      int miminumQuorum,
      String password,
      List<OConfigNetworkDiscovery> list) {
    this.nodeName = nodeName;
    ONodeId nodeId = new ONodeId(nodeName);
    OGroupId groupId = new OGroupId(groupIdPar);

    getSecuritySystem().addTemporaryUser(groupIdPar, password, "*");
    OSystemStateStore store = new OSystemStateStore(getSystemDatabase());
    this.nodeState = new ONodeState(nodeId, groupId, miminumQuorum, store, this);
    var check =
        new ORemoteServerAvailabilityCheck() {

          @Override
          public void nodeDisconnected(ONodeId node) {
            closeRemoteServer(node);
            disconnected(nodeId);
          }

          @Override
          public boolean isNodeAvailable(ONodeId node) {
            return false;
          }

          @Override
          public void networkConnected(ONodeId node, String url) {
            sendFirstConnect(node);
          }
        };

    this.remoteServerManager =
        new ORemoteServerManager(nodeId, check, newNetIoExecutor(), groupIdPar, password);
    ODiscoverAction action = this.nodeState.initFromStore();

    action.execute(this, null, newExectution(new OInitRetryOperation(action), newRetryInfo(1, 0)));

    reconciliateState();

    this.nodeState.getOps().executeOnEnstablish(() -> execute(this::loadAllDatabases));

    this.networkDiscoverManager.start(list);

    var period = getContextConfigurations().distributedCheckHealthEvery();
    if (period <= 0) {
      logger.warn("invalid value for health check period using default value");
      period = 10000l;
    }
    periodicExecute(this::sendTopologyPing, period);
    periodicExecute(this::sendDatabasesPing, period);
    periodicExecute(this::checkDisconnectedNodes, period);
    periodicExecute(this::checkOperationsTimeout, period);

    var statsPeriod = period * 10;
    periodicExecute(this::sendStats, statsPeriod);
  }

  private void sendDatabasesPing() {
    if (isDistributedDisabled() || !getOps().getNetworkTopology().isSelfEnstablished()) return;
    execute(
        () -> {
          var dbTopology = getOps().getDatabaseTopology();

          for (var dbId : dbTopology.getDatabases()) {
            if (dbTopology.isOnline(dbId, getNodeId())) continue;
            var dbName = dbTopology.getDatabaseName(dbId);
            try {
              var status =
                  getSharedDatabaseContext(dbName)
                      .map(x -> x.getTransactionSequence().currentStatus());
              final List<ONodeId> servers = getOnlineNodesNotLocalId(dbName);
              if (status.isPresent() && !servers.isEmpty()) {
                ORemoteTask task = new OUpdateDatabaseSequenceStatusTask(dbName, status.get());
                sendRequest(dbName, servers, task);
              }
            } catch (ODistributedException | ODistributedOperationException e) {
              logger.debugNode(getNodeId(), "Error on sending request for cluster health check", e);
            }
          }
        });
  }

  private void sendStats() {
    final long maxMem = Runtime.getRuntime().maxMemory();
    final long totMem = Runtime.getRuntime().totalMemory();
    final long freeMem = Runtime.getRuntime().freeMemory();
    final long usedMem = totMem - freeMem;

    var members = getNodeState().getOps().getNetworkTopology().getMembers();
    sendMessage(
        members,
        new ONodeStatsNotify(
            getNodeId(),
            bootTime,
            maxMem,
            totMem,
            freeMem,
            usedMem,
            getMessageService().getNodesLatencies(),
            getMessageService().getNodesMessages()));
  }

  public void reconciliateState() {
    ODatabasesTopology dt = this.nodeState.getDatabaseTopology();
    var dbs = dt.getDatabases();
    for (var db : dbs) {
      var dbName = dt.getDatabaseName(db);
      if (!this.exists(dbName, null, null)) {
        this.nodeState.getOps().dbRemovedFromDiskWhenOffline(db);
      }
    }
  }

  private OStandardCompleteExecution newExectution(ORetryOperation operation) {
    ORetryInfo retryInfo = newRetryInfo();
    return newExectution(operation, retryInfo);
  }

  protected OStandardCompleteExecution newExectution(
      ORetryOperation operation, ORetryInfo retryInfo) {
    return new OStandardCompleteExecution(this, operation, retryInfo);
  }

  @Override
  public void onStateChange(ODatabaseId dbId, ONodeId nodeId, ODatabaseState state) {
    autoDeployIfNeed();
    syncIfNeeded(dbId);
    // TODO: temporally disable auto-allocation to re-enable when handled concurrency with sync
    //    autoAssignAllocation(dbId);
    dumpNodeInfo();
    notifyLegacyStateListener(dbId, nodeId, state);
  }

  private void notifyLegacyStateListener(ODatabaseId dbId, ONodeId nodeId, ODatabaseState state) {
    String db = getNodeState().getOps().getDatabaseTopology().getDatabaseName(dbId);
    execute(
        () -> {
          for (ODistributedLifecycleListener l : listeners) {
            try {
              l.onDatabaseChangeStatus(nodeId, db, state.toStatus());
            } catch (Exception e) {
              // IGNORE IT
              logger.debug("Exception on ODistributedLifecycleListener invoke", e);
            }
            notifyClients(db);
          }
        });
  }

  @Override
  public void notifyNeworkState() {
    execute(this::notifyAllDatabasesToClents);
  }

  private void notifyAllDatabasesToClents() {
    for (var db : listLodadedDatabases()) {
      notifyClients(db);
    }
  }

  public void notifyClients(String databaseName) {
    OCoordinatedDistributedOps ops = getOps();
    if (ops != null) {
      List<String> hosts = new ArrayList<>();
      for (ONodeId name : ops.getNetworkTopology().getMembers()) {
        ONodeConfig memberConfig = getNodeConfiguration(name);
        if (memberConfig != null) {
          final Collection<ONodeListenerConfig> listeners = memberConfig.getListeners();
          if (listeners != null)
            for (ONodeListenerConfig listener : listeners) {
              if (listener.getProtocol().equals(ONodeListenerConfig.Protocol.BINARY)) {
                hosts.add(listener.getListen());
              }
            }
        }
      }
      server.getPushManager().pushDistributedConfig(databaseName, hosts);
    }
  }

  public void dumpNodeInfo() {
    logger.info("%s", ODistributedOutput.formatServerStatus(this));
  }

  private void syncIfNeeded(ODatabaseId dbId) {
    if (getNodeState().getDatabaseTopology().shouldSink(dbId, getNodeId())) {
      sync(dbId, Optional.empty());
    }
  }

  public void autoAssignAllocation(ODatabaseId dbId) {
    ODatabasesTopology databaseTopology = getNodeState().getDatabaseTopology();
    if (!isDistributedDisabled()
        && databaseTopology.isQuorumOnline(dbId)
        && databaseTopology.isOnline(dbId, getNodeId())
        && !databaseTopology.isSynching(dbId)) {
      var name = databaseTopology.getDatabaseName(dbId);
      executeNoAuthorizationOnActive(
          name, db -> ((ODatabaseDocumentInternal) db).autoAssignAllocations(false));
    }
  }

  private void syncIfNeededAll() {
    var dbp = getNodeState().getDatabaseTopology();
    for (var dbId : dbp.getDatabases()) {
      if (dbp.shouldSink(dbId, getNodeId())) {
        sync(dbId, Optional.empty());
      }
    }
  }

  @Override
  public void loadAllDatabases() {
    List<String> dbs = new ArrayList<>(this.listDatabases(null, null));
    Collections.sort(dbs);
    for (final String databaseName : dbs) {
      if (!OSystemDatabase.SYSTEM_DB_NAME.equals(databaseName)) {
        try (ODatabaseDocumentEmbedded db = openNoAuthorization(databaseName)) {
          logger.infoNode(getNodeName(), "Opening database '%s'...", databaseName);
          if (this.nodeState.getDatabaseTopology().getDatabaseId(databaseName).isEmpty()) {
            declareDatabaseFlow(databaseName, db.getStorage().getDatabaseId(), null).get();
            setDatabaseState(db.getStorage().getDatabaseId(), getNodeId(), ODatabaseState.Online);
          } else {
            setDatabaseState(db.getStorage().getDatabaseId(), getNodeId(), ODatabaseState.Online);
          }
        } catch (Exception e) {
          logger.warn("Exception on first inizialization of database '%s'", e, databaseName);
        }
      }
    }
  }

  public ODistributedPlugin getPlugin() {
    if (plugin == null && server != null) {
      synchronized (this) {
        if (plugin == null) {
          if (server != null && server.isActive()) {
            plugin = server.getPlugin("cluster");
          }
        }
      }
    }
    return plugin;
  }

  @Override
  protected OSharedContextEmbedded createSharedContext(OStorage storage) {
    if (isDistributedDisabled(storage.getName())) {
      return new OSharedContextEmbedded(storage, this);
    }
    return new OSharedContextDistributed(storage, this);
  }

  @Override
  protected ODatabaseDocumentEmbedded newSessionInstance(
      OSharedContextEmbedded sharedContext, OrientDBConfig config) {
    ODatabaseDocumentEmbedded embedded;
    if (isDistributedDisabled(sharedContext.getStorage().getName())) {
      embedded = new ODatabaseDocumentEmbedded(sharedContext);
      embedded.init(config);
    } else {
      embedded = new ODatabaseDocumentDistributed(sharedContext);
      embedded.init(config);
    }
    return embedded;
  }

  public boolean isDistributedDisabled(String storage) {
    if (OSystemDatabase.SYSTEM_DB_NAME.equals(storage)) {
      return true;
    } else {
      return isDistributedDisabled();
    }
  }

  protected boolean isDistributedDisabled() {
    if (plugin == null || !plugin.isEnabled()) {
      return nodeState == null;
    } else {
      return false;
    }
  }

  @Override
  protected ODatabaseDocumentEmbedded newCreateSessionInstance(
      OStorage storage, OrientDBConfig config) {
    ODatabaseDocumentEmbedded embedded;

    OSharedContextEmbedded sharedContext =
        sharedContexts.computeIfAbsent(storage.getName(), k -> createSharedContext(storage));
    if (isDistributedDisabled(storage.getName())) {
      embedded = new ODatabaseDocumentEmbedded(sharedContext);
      embedded.internalCreate(config, sharedContext);
    } else {
      embedded = new ODatabaseDocumentDistributed(sharedContext);
      embedded.internalCreate(config, sharedContext);
    }
    return embedded;
  }

  @Override
  protected ODatabaseDocumentEmbedded onlyOpenNoAuthorization(String name) {
    checkDatabaseName(name);
    try {
      final ODatabaseDocumentEmbedded embedded;
      checkOpen();
      OSharedContextEmbedded sharedContext = sharedContexts.get(name);
      if (sharedContext != null
          && sharedContext.isLoaded()
          && sharedContext.getStorage().isOpen()) {
        if (isDistributedDisabled(sharedContext.getStorage().getName())) {
          embedded = new ODatabaseDocumentEmbedded(sharedContext);
        } else {
          embedded = new ODatabaseDocumentDistributed(sharedContext);
        }
        OrientDBConfig config = solveConfig(null);
        embedded.init(config);
        return embedded;
      } else {
        return null;
      }
    } catch (Exception e) {
      throw OException.wrapException(
          new ODatabaseException("Cannot open database '" + name + "'"), e);
    }
  }

  @Override
  protected ODatabaseDocumentEmbedded newPooledSessionInstance(
      ODatabasePoolInternal pool, String name) {
    OSharedContextEmbedded sharedContext =
        getOrCreateSharedContext(name, getConfigurations().getConfigurations());
    ODatabaseDocumentEmbedded embedded;
    if (isDistributedDisabled(name)) {
      embedded = new ODatabaseDocumentEmbeddedPooled(pool, sharedContext);
      embedded.init(pool.getConfig());
    } else {
      embedded = new ODatabaseDocumentDistributedPooled(pool, sharedContext);
      embedded.init(pool.getConfig());
    }
    return embedded;
  }

  public void setPlugin(ODistributedPlugin plugin) {
    this.plugin = plugin;
  }

  public boolean nonBlockingSync(
      String name, ODatabaseId databaseId, InputStream backupStream, OrientDBConfig config) {

    if (!isOpen()) {
      return false;
    }
    OSharedContextEmbedded context =
        sharedContexts.computeIfAbsent(
            name,
            k -> {
              var storage =
                  getDefaultEngine()
                      .createForRestoreLocal(this, databaseId, k, config.getConfigurations());
              return createSharedContext(storage);
            });
    boolean restored = context.nonBlockingSync(backupStream);
    if (restored) {
      return true;
    } else {
      sharedContexts.remove(name);
      return false;
    }
  }

  @Override
  public void internalDrop(String name) {
    if (!exists(name, null, null)) {
      return;
    }
    synchronized (this) {
      checkOpen();
      // This is a temporary fix for distributed drop that avoid scheduled view update to re-open
      // the distributed database while is dropped
      OSharedContextEmbedded sharedContext = sharedContexts.get(name);
      if (sharedContext != null) {
        sharedContext.getViewManager().close();
      }
    }

    ODatabaseDocumentInternal current = ODatabaseRecordThreadLocal.instance().getIfDefined();
    try (ODatabaseDocumentInternal db = openNoAuthenticate(name, null)) {

      for (Iterator<ODatabaseLifecycleListener> it = getDbLifecycleListeners(); it.hasNext(); ) {
        it.next().onDrop(db);
      }
      db.callOnDropListeners();
    } catch (OStorageException | ODatabaseException e) {
      logger.warnNoDb("Error opening %s for drop hook call ", name, e);
    } finally {
      ODatabaseRecordThreadLocal.instance().set(current);
    }

    unregisterDatabase(name);
    synchronized (this) {
      if (exists(name, null, null)) {
        OSharedContextEmbedded sharedContext =
            getOrCreateSharedContext(name, getConfigurations().getConfigurations());
        sharedContext.close();
        sharedContext.getStorage().delete();
        dropStorageFiles(sharedContext.getStorage());
        sharedContexts.remove(name);
      }
    }
  }

  @Override
  public void drop(String name, String user, String password) {
    if (isDistributedDisabled(name)) {
      super.drop(name, user, password);
    } else {
      dropFlow(name);
    }
  }

  private void dropFlow(String name) {
    OCoordinatedDistributedOps ops = getNodeState().getOps();
    var id = ops.getDatabaseTopology().getDatabaseId(name);
    if (id.isPresent()) {
      Future<Optional<OAcceptResult>> droped = retryOperation(new ODropRetryOperation(id.get()));
      try {
        droped.get(10, TimeUnit.MINUTES);
      } catch (InterruptedException | ExecutionException | TimeoutException e) {
        logger.debug("fail wait on drop", e);
      }
    } else {
      logger.warn("no database defined with name %s", name);
    }
  }

  public void sendMessage(Set<ONodeId> set, OStructuralMessage op) {
    ONetworkMessageStructural message = new ONetworkMessageStructural(this, op);
    ORemoteServerManager remote = remoteServerManager;
    for (ONodeId node : set) {
      if (node.equals(getNodeState().getNodeId())) {
        this.receiveMessage(op);
      } else {
        ORemoteServerController rem = remote.getRemoteServer(node);
        if (rem != null) {
          rem.sendMessage(message);
        } else {
          logger.warn("Node %s offline could not send message %s ", node, op);
        }
      }
    }
  }

  public void sendMessage(ONodeId node, OStructuralMessage op) {
    ONetworkMessageStructural message = new ONetworkMessageStructural(this, op);
    ORemoteServerManager remote = remoteServerManager;
    if (node.equals(getNodeState().getNodeId())) {
      this.receiveMessage(op);
    } else {
      ORemoteServerController rem = remote.getRemoteServer(node);
      if (rem != null) {
        rem.sendMessage(message);
      } else {
        logger.warn("Node %s offline could not send message %s ", node, op);
      }
    }
  }

  public void receiveMessage(OStructuralMessage op) {
    logger.debugNode(getNodeId(), "scheduling execution of received message %s", op);
    this.execute(() -> op.execute(this));
  }

  private boolean checkDbAvailableOpen(String name) {
    long waitTime = getContextConfigurations().distributedDatabaseOnlineGracePeriod();
    try {
      if (this.nodeState == null) {
        return true;
      } else {
        return this.nodeState.getOps().waitSelfOnline(name, Optional.of(waitTime));
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  @Override
  public ODatabaseDocumentInternal open(String name, String user, String password) {
    if (checkDbAvailableOpen(name)) {
      return super.open(name, user, password);
    } else {
      if (exists(name, user, password)) {
        return super.open(name, user, password);
      }
      throw new OOfflineNodeException("database " + name + " not online on " + getNodeName());
    }
  }

  @Override
  public ODatabaseDocumentInternal open(
      String name, String user, String password, OrientDBConfig config) {

    if (checkDbAvailableOpen(name)) {
      return super.open(name, user, password, config);
    } else {
      if (exists(name, user, password)) {
        return super.open(name, user, password, config);
      }
      throw new OOfflineNodeException("database " + name + " not online on " + getNodeName());
    }
  }

  public static void dropStorageFiles(OStorage storage) {
    Optional<Path> path = storage.getPath();
    if (path.isPresent()) {
      Path p = path.get();
      // REMOVE distributed-config.json and distributed-sync.json files to allow removal of
      // directory
      final File dCfg = new File(p + "/" + ODistributedServerManager.FILE_DISTRIBUTED_DB_CONFIG);

      try {
        if (dCfg.exists()) {
          for (int i = 0; i < 10; ++i) {
            if (dCfg.delete()) break;
            Thread.sleep(100);
          }
        }

      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  @Override
  public boolean deltaSync(String dbName, InputStream backupStream, OrientDBConfig config) {
    if (ONewDeltaSyncImporter.importDelta(this, dbName, backupStream, getNodeName())) {
      getDatabase(dbName).setOnline();
      return true;
    } else {
      return false;
    }
  }

  public String getNodeName() {
    return this.nodeName;
  }

  private void offlineOnShutdown() {
    if (isDistributedDisabled()) {
      return;
    }

    for (var db : getNodeState().getDatabaseTopology().getDatabases()) {
      setDatabaseStateNoRetry(db, getNodeId(), ODatabaseState.Offline);
    }
  }

  public ODistributedDatabaseImpl getDatabase(final String iDatabaseName) {
    OSharedContextDistributed ctx = (OSharedContextDistributed) sharedContexts.get(iDatabaseName);
    if (ctx != null) {
      return ctx.getDistributedContext();
    } else {
      return null;
    }
  }

  public Optional<OSharedContextEmbedded> getSharedDatabaseContext(String database) {
    return Optional.ofNullable(sharedContexts.get(database));
  }

  public ODistributedDatabaseImpl unregisterDatabase(final String iDatabaseName) {
    final ODistributedDatabaseImpl db = getDatabase(iDatabaseName);
    if (db != null) {
      db.onDropShutdown();
    }
    return db;
  }

  @Override
  public void create(
      String name,
      String user,
      String password,
      ODatabaseType type,
      ODatabaseId id,
      OrientDBConfig config,
      OCreateDatabaseParameters createParameters) {

    if (isDistributedDisabled(name)) {
      super.create(name, user, password, type, id, config, createParameters);
    } else {
      createDatabaseFlow(name, user, password, type, id, config, createParameters);
    }
  }

  private void createDatabaseFlow(
      String name,
      String user,
      String password,
      ODatabaseType type,
      ODatabaseId dbId,
      OrientDBConfig config,
      OCreateDatabaseParameters createOps) {
    try {
      declareDatabaseFlow(name, dbId, createOps).get(10, TimeUnit.MINUTES);
      super.create(name, user, password, type, dbId, config, createOps);
      setDatabaseState(dbId, getNodeState().getNodeId(), ODatabaseState.Online);
      getNodeState().getOps().waitOnlineAll(dbId, Optional.of(10 * 60 * 1000L));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw OException.wrapException(new OInterruptedException("wait for online interrupted"), e);
    } catch (ExecutionException | TimeoutException e) {
      throw OException.wrapException(
          new ODatabaseException("Failed execution of declare database"), e);
    }
  }

  public Future<Optional<OAcceptResult>> declareDatabaseFlow(
      String name, ODatabaseId dbId, OCreateDatabaseParameters createOps) {
    return retryOperation(new ODeclareDatabaseRetryOperation(dbId, name, createOps));
  }

  public Future<Optional<OAcceptResult>> retryOperation(ORetryOperation operation) {
    OStandardCompleteExecution exec = newExectution(operation, newRetryInfo());
    execute(() -> operation.execute(this, exec, Optional.empty()));
    return exec.getResult();
  }

  public Future<Optional<OAcceptResult>> noRetryOperation(ORetryOperation operation) {
    OStandardCompleteExecution exec = newExectution(operation, newRetryInfo(1, 0));
    execute(() -> operation.execute(this, exec, Optional.empty()));
    return exec.getResult();
  }

  public void retryExecution(
      ORetryOperation operation,
      OCompleteExecution exec,
      int delay,
      Optional<OAcceptResult> result) {
    delayExecute(() -> operation.execute(this, exec, result), delay);
  }

  public Future<Optional<OAcceptResult>> setDatabaseState(
      ODatabaseId dbId, ONodeId node, ODatabaseState state) {
    return retryOperation(new OSetDatabaseStateRetryOperation(node, dbId, state));
  }

  private Future<Optional<OAcceptResult>> setDatabaseStateNoRetry(
      ODatabaseId dbId, ONodeId node, ODatabaseState state) {
    return noRetryOperation(new OSetDatabaseStateRetryOperation(node, dbId, state));
  }

  public ODatabaseState getDatabaseState(ODatabaseId dbId, ONodeId node) {
    return this.getNodeState().getDatabaseTopology().getState(dbId, node);
  }

  public boolean isDatabaseOnline(String dbName) {
    ODatabasesTopology dbTopology = getNodeState().getDatabaseTopology();
    Optional<ODatabaseId> dbID = dbTopology.getDatabaseId(dbName);
    if (dbID.isPresent()) {
      return dbTopology.isOnline(dbID.get(), getNodeId());
    } else {
      return false;
    }
  }

  public Set<String> getActiveDatabases() {
    return listLodadedDatabases();
  }

  public Collection<ODistributedDatabaseImpl> getDistributedDatabases() {
    return this.sharedContexts.values().stream()
        .map(x -> ((OSharedContextDistributed) x).getDistributedContext())
        .toList();
  }

  public ODistributedConfiguration getOrInitDistributedConfiguration(ODatabaseSession session) {
    return getOrInitConfigurationManager(session.getName()).getDistributedConfiguration(session);
  }

  public ODistributedConfigurationManager getOrInitConfigurationManager(String database) {
    return configurations.computeIfAbsent(
        database, key -> new ODistributedConfigurationManager(this, plugin, key));
  }

  public ODistributedConfigurationManager getConfigurationManager(String database) {
    return configurations.get(database);
  }

  private interface ConfigOp<T> {
    T op(ODistributedConfigurationManager cm, ODatabaseSession session);
  }

  public <T> T configOp(ODistributedConfigurationManager cm, String database, ConfigOp<T> op) {
    ODatabaseDocumentInternal db = ODatabaseRecordThreadLocal.instance().getIfDefined();
    if (db != null && !db.isClosed() && db.isDistributed() && db.getName().equals(database)) {
      return op.op(cm, db);
    } else if (exists(database, null, null)) {
      try (ODatabaseSession session = openNoAuthorization(database)) {
        return op.op(cm, session);
      } finally {
        if (db != null && !db.isClosed()) {
          ODatabaseRecordThreadLocal.instance().set(db);
        }
      }
    } else {
      return op.op(cm, null);
    }
  }

  public ODistributedConfiguration getExistingDistributedConfiguration(String database) {
    ODistributedConfigurationManager cm = getConfigurationManager(database);
    if (cm != null) {
      return cm.getExistingDistributedConfiguration();
    } else {
      return null;
    }
  }

  public ODistributedConfiguration getDefaultDistributedConfiguration(String database) {
    ODistributedConfigurationManager cm = getOrInitConfigurationManager(database);
    return cm.getDefaultConfiguration();
  }

  public ODistributedConfiguration getDistributedConfiguration(String database) {
    ODistributedConfigurationManager cm = getConfigurationManager(database);
    if (cm != null) {
      if (cm.getExistingDistributedConfiguration() != null) {
        return cm.getExistingDistributedConfiguration();
      } else {
        return configOp(cm, database, (m, s) -> m.getDistributedConfiguration(s));
      }
    } else {
      return null;
    }
  }

  public void setDistributedConfiguration(
      String database, final OModifiableDistributedConfiguration distributedConfiguration) {
    ODistributedConfigurationManager cm = getOrInitConfigurationManager(database);
    configOp(
        cm,
        database,
        (m, s) -> {
          m.setDistributedConfiguration(s, distributedConfiguration);
          return null;
        });
  }

  public void saveDatabaseConfiguration(String database) {
    ODistributedConfigurationManager cm = getOrInitConfigurationManager(database);
    configOp(
        cm,
        database,
        (m, s) -> {
          m.saveDatabaseConfiguration(s);
          return null;
        });
  }

  public boolean tryUpdatingDatabaseConfigurationLocally(
      final String database, final OModifiableDistributedConfiguration cfg) {
    ODistributedConfigurationManager cm = getConfigurationManager(database);
    if (cm != null) {
      return configOp(cm, database, (m, s) -> m.tryUpdatingDatabaseConfigurationLocally(s, cfg));
    } else {
      return false;
    }
  }

  @Override
  public void close() {
    if (!isOpen()) return;
    offlineOnShutdown();
    this.networkDiscoverManager.shutdown();
    this.threadsGroup.interrupt();
    this.messageService.shutdown();
    if (this.remoteServerManager != null) {
      this.remoteServerManager.closeAll();
    }
    super.close();
  }

  public int getActiveDatabaseCount() {
    return this.sharedContexts.size();
  }

  public ODistributedMessageService getMessageService() {
    return messageService;
  }

  public ORemoteServerManager getRemoteServerManager() {
    return remoteServerManager;
  }

  public OStandardCompleteAction newCompleteAction(
      OOperationMessage operation, OCompleteExecution execution) {
    return new OStandardCompleteAction(this, operation, execution);
  }

  public ORecoordinateCompleteAction newRecoordinateAction(OOperationMessage operation) {
    return new ORecoordinateCompleteAction(this, operation);
  }

  public ORetryInfo newRetryInfo() {
    int retryCountDown = getContextConfigurations().distributedConcurrentTxMaxAutoretry();
    int delay = getContextConfigurations().distributedConcurrentTxAutoretryDelay();
    return newRetryInfo(retryCountDown, delay);
  }

  public ORetryInfo newRetryInfo(int retryCountDown, int delay) {
    return new ORetryInfo(retryCountDown, delay);
  }

  private void sendOperation(OOperationMessage operation, OCompleteAction action) {
    logger.debugNode(getNodeId(), "starting operation %s", operation);
    var startOp = getNodeState().start(action);
    if (startOp.isPresent()) {
      var start = startOp.get();
      OProposeOp propose = new OProposeOp(start.promise(), operation);
      sendMessage(start.nodes(), propose);
    } else {
      action.complete(null, null, Optional.of(new ONoTransactionSequencialAvailable()));
    }
  }

  public void retryOperation(OOperationMessage operation, OCompleteAction action, int delay) {
    delayExecute(() -> sendOperation(operation, action), delay);
  }

  public void coordinatedOperation(OOperationMessage operation, OCompleteExecution execution) {
    OCompleteAction action = newCompleteAction(operation, execution);
    sendOperation(operation, action);
  }

  public ONodeState getNodeState() {
    return this.nodeState;
  }

  public OCoordinatedDistributedOps getOps() {
    var ns = getNodeState();
    if (ns != null) {
      return ns.getOps();
    } else {
      return null;
    }
  }

  @Override
  public void apllied(OTransactionIdPromise promise) {
    getNodeState().apllied(promise);
  }

  @Override
  public ONetworkMessage newNetworkMessage() {
    return new ONetworkMessageStructural(this);
  }

  public void firstConnect(ONodeId nodeId, ONodeStateNetwork state, boolean merge, ONodeInfo info) {
    if (nodeId.equals(getNodeId())) {
      return;
    }
    if (this.remoteServerManager != null) {
      this.remoteServerManager.registerRemoteAddresses(nodeId, info.listeners());
    }
    ODiscoverAction action = getNodeState().getOps().nodeJoinStart(nodeId, state, merge);
    logger.debugNode(getNodeId(), "executing node join action %s", action);
    retryOperation(new ODiscoverActionRetryOperation(action, state));
  }

  public void connected(String url) {
    try {
      connectRemoteServer(url);
    } catch (IOException e) {
      logger.warn("failing to connect to remote host with address:'%s'", url, e);
    }
  }

  private void sendFirstConnect(ONodeId nodeId) {
    sendFirstConnects(Collections.singleton(nodeId));
  }

  public void registerNode(ONodeId node, OVersion version, OTransactionIdPromise promise) {
    getNodeState().getOps().registerNode(node, version, promise);
    // This should make aware of the added node of the fact it joined the network
    sendFirstConnect(node);
    autoDeployIfNeed();
    dumpNodeInfo();
    notifyLegacyNodeJoinListener(node);
  }

  private void notifyLegacyNodeJoinListener(ONodeId node) {
    execute(
        () -> {
          for (ODistributedLifecycleListener l : listeners) l.onNodeJoined(node);
        });
  }

  private void notifyLegacyNodeLeftListener(ONodeId node) {
    execute(
        () -> {
          for (ODistributedLifecycleListener l : listeners) l.onNodeLeft(node);
        });
  }

  public void declareDatabase(
      OTransactionIdPromise promise,
      ODatabaseId dbId,
      String database,
      Set<OAddNodeInfo> partecipants,
      int minimumQuorum) {
    getNodeState().getOps().declareDatabase(promise, dbId, database, partecipants, minimumQuorum);
    getNodeState().getOps().executeOnOneOnline(dbId, () -> syncIfNeeded(dbId));
  }

  private Optional<Future<Boolean>> sync(
      ODatabaseId dbId, Optional<OTransactionSequenceStatus> tx) {
    Optional<OSyncInfo> sync = getNodeState().getOps().newSync(dbId);
    if (sync.isPresent()) {
      logger.debugNode(
          getNodeId(),
          "Requesting sync of %s to %s syncId %s receiver %s",
          dbId,
          sync.get().targets(),
          sync.get().syncId(),
          getNodeId());
      OSyncMode mode;
      if (tx.isPresent()) {
        mode = new OSyncMode.Delta(tx.get());
      } else {
        // TODO: here should check if it support the incremental, also that at the receiving side.
        mode = new OSyncMode.BlockingBackup();
      }
      var req = new OSyncRequest(sync.get().syncId(), mode);
      sendMessage(sync.get().targets(), req);
      return Optional.of(sync.get().finished());
    } else {
      logger.warnNode(getNodeId(), "Failed to start database sync  %s", dbId);
      return Optional.empty();
    }
  }

  public void acceptSync(OSyncId syncId, OSyncMode mode) {
    OCoordinatedDistributedOps ops = getNodeState().getOps();
    boolean accepted = ops.acceptSync(getNodeState().getNodeId(), syncId);
    OCanSyncAccept accept;
    String dbName = ops.getDatabaseTopology().getDatabaseName(syncId.getDbId());
    if (accepted && exists(dbName, null, null)) {
      logger.debugNode(getNodeId(), "Accepted sync %s sender %s ", syncId, getNodeId());

      if (mode instanceof NonBlockingBackup) {
        OStorage storage = getStorage(dbName);
        if (!storage.supportIncremental()) {
          accept = new OCanSyncAccept.BlockingSync();
        } else {
          // TODO: check with the engine
          accept = new OCanSyncAccept.NonBlockingSync();
        }
      } else if (mode instanceof Delta d) {
        var dbCtx = (OSharedContextDistributed) sharedContexts.get(dbName);

        List<OTransactionId> missing = null;
        if (dbCtx != null) {
          if (dbCtx.getTransactionSequence().missingDDL(d.status())) {
            accept = defaultFullSync();
          } else {
            missing = dbCtx.getTransactionSequence().missingTransactions(d.status());
            if (missing == null || missing.isEmpty()) {
              accept = new OCanSyncAccept.NotAccepted();
            } else {
              accept = new OCanSyncAccept.DeltaSync(d.status());
            }
          }
        } else {
          accept = new OCanSyncAccept.NotAccepted();
        }
      } else {
        // Default not instanceof...
        accept = defaultFullSync();
      }
    } else {
      accept = new OCanSyncAccept.NotAccepted();
    }

    sendMessage(syncId.getReceiver(), new OCanSync(getNodeId(), syncId, accept));
  }

  private OCanSyncAccept defaultFullSync() {
    return new OCanSyncAccept.BlockingSync();
  }

  public void canSync(ONodeId sender, OSyncId syncId, OCanSyncAccept canSync) {
    OCoordinatedDistributedOps ops = getNodeState().getOps();
    Optional<OCanSyncResult> state = ops.canSync(sender, syncId, canSync);

    if (state.isPresent()) {
      logger.debugNode(getNodeId(), "Receiving sync %s sender %s ", syncId, sender);
      // Send a close to the other nodes in case they accepted the sync
      sendMessage(state.get().others(), new ONextBuffer(syncId, true));

      OSyncState st = state.get().state();
      sendMessage(sender, new OStartSync(syncId, canSync));

      String dbName = getDbName(syncId.getDbId());
      OReceiverInputStream input = new OReceiverInputStream(this::requestNext, st);
      st.setReceiverStream(input);
      runOnThread(() -> receiveSync(dbName, st, input, getConfigurations()));
    } else {
      logger.infoNode(
          getNodeId(),
          "Not starting sync %s from %s missing database or already syncing",
          syncId.getDbId(),
          sender);
    }
  }

  public boolean receiveSync(
      String dbName, OSyncState state, InputStream inputStream, OrientDBConfig conf) {
    boolean success = false;
    try (InputStream input = inputStream) {
      setDatabaseState(state.getDbId(), state.getReceiver(), ODatabaseState.Offline)
          .get(10, TimeUnit.MINUTES);

      if (state.getAcceptMode() instanceof OCanSyncAccept.NonBlockingSync) {
        success = nonBlockingSync(dbName, state.getDbId(), input, conf);
      } else if (state.getAcceptMode() instanceof OCanSyncAccept.BlockingSync) {
        success = networkRestore(dbName, state.getDbId(), input);
      } else if (state.getAcceptMode() instanceof OCanSyncAccept.DeltaSync) {
        success = deltaSync(dbName, input, conf);
      }

      if (success) {
        setDatabaseState(state.getDbId(), state.getReceiver(), ODatabaseState.Online)
            .get(10, TimeUnit.MINUTES);
      } else {
        setDatabaseState(state.getDbId(), state.getReceiver(), ODatabaseState.Offline)
            .get(10, TimeUnit.MINUTES);
      }
      return success;
    } catch (IOException | InterruptedException | ExecutionException | TimeoutException e) {
      logger.debugNode(getNodeId(), "Error on sync", e);
      return false;
    } catch (Exception e) {
      logger.errorNode(getNodeId(), "Error on sync", e);
      return false;
    } finally {
      logger.debugNode(getNodeId(), "Completing sync %s", state.getSyncId());
      getNodeState().getOps().completeSync(state.getSyncId(), success);
    }
  }

  public void sendDatabase(OSyncId syncId, OCanSyncAccept mode) {
    logger.debugNode(getNodeId(), "Sending sync %s sender %s ", syncId, getNodeId());
    Optional<OSyncState> state =
        getNodeState().getOps().startSend(getNodeState().getNodeId(), syncId, mode);
    if (state.isPresent()) {
      var st = state.get();
      String name = getDbName(st.getDbId());
      runOnThread(() -> syncBackup(name, st, new OutputStreamMessages(this::sendBuffer, st)));
    } else {
      logger.debugNode(getNodeId(), "No sync %s present, closing ", syncId);
      sendMessage(syncId.getReceiver(), new OSyncData(syncId, new byte[] {}, 0, true));
    }
  }

  public void syncBackup(String name, OSyncState state, OutputStream output) {
    boolean success = false;
    try (OutputStream out = new BufferedOutputStream(output, 8096);
        var db = openNoAuthorization(name)) {
      var context = sharedContexts.get(name);
      OStorage storage = context.getStorage();

      if (state.getAcceptMode() instanceof OCanSyncAccept.NonBlockingSync) {
        storage.incrementalSync(out);
      } else if (state.getAcceptMode() instanceof OCanSyncAccept.BlockingSync) {
        int compression = getContextConfigurations().distributedDeploydbTaskCompression();
        storage.backup(out, null, null, null, compression, 0);
      } else if (state.getAcceptMode() instanceof OCanSyncAccept.DeltaSync d) {
        List<OTransactionId> transactions =
            context.getTransactionSequence().missingTransactions(d.status());
        storage.backupTransactions(out, transactions);
      } else {
        throw new ODatabaseException("Cannot start sync with mode " + state.getAcceptMode());
      }
      success = true;
    } catch (IOException e) {
      logger.infoNode(getNodeId(), "exception while sending backup data", e);
    } finally {
      getNodeState().getOps().completeSync(state.getSyncId(), success);
    }
  }

  private String getDbName(ODatabaseId dbId) {
    return this.getNodeState().getDatabaseTopology().getDatabaseName(dbId);
  }

  public void sendBuffer(OSyncState state, byte[] data, long sequential, boolean finished) {
    logger.debug(
        "Sending buffer %s syncId %s sender %s receiver %s finished %b",
        state.getDbId(), state.getSyncId(), state.getSender(), state.getReceiver(), finished);

    if (state.isClose()) {
      // receiver sent close, drop the data.
      return;
    }
    sendMessage(state.getReceiver(), new OSyncData(state.getSyncId(), data, sequential, finished));
    state.transaferd(data.length);
    if (!finished) {
      try {
        state.waitForNext();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  public void receiveSyncData(OSyncId syncId, byte[] data, long sequential, boolean finished) {
    var state = this.getNodeState().getOps().getSyncState(syncId);
    if (state.isPresent()) {
      var st = state.get();
      logger.debug(
          "Receiving buffer %s syncId %s sender %s receiver %s",
          st.getDbId(), st.getSyncId(), st.getSender(), st.getReceiver());
      st.receiveData(data, sequential, finished);
    } else {
      logger.warn("Receiving buffer syncId %s finished:%s no sync state", syncId, finished);
    }
  }

  public void requestNext(OSyncState state, boolean close) {
    sendMessage(state.getSender(), new ONextBuffer(state.getSyncId(), close));
  }

  public void nextBuffer(OSyncId syncId, boolean close) {
    this.getNodeState().getOps().requestNext(syncId, close);
  }

  public ONodeId getNodeId() {
    if (nodeState != null) {
      return nodeState.getNodeId();
    } else {
      return super.getNodeId();
    }
  }

  public void closeRemoteServer(String node) {
    closeRemoteServer(getNodeId(node));
  }

  @Override
  public void nodeLeft(ONodeId node) {
    closeRemoteServer(node);
  }

  public void closeRemoteServer(ONodeId node) {
    if (remoteServerManager != null) {
      remoteServerManager.closeRemoteServer(node);
    }
  }

  public ORemoteServerController getRemoteServer(ONodeId nodeId) {
    if (remoteServerManager != null) {
      return remoteServerManager.getRemoteServer(nodeId);
    }
    return null;
  }

  public ORemoteServerController getRemoteServer(String rNodeName) {
    return getRemoteServer(getNodeId(rNodeName));
  }

  public ORemoteServerController connectRemoteServer(String url) throws IOException {
    if (remoteServerManager != null) {
      return remoteServerManager.connectRemoteServer(url);
    } else {
      logger.warn("failed to connect server manager not initialized");
    }
    return null;
  }

  public void setDatabaseStatus(ONodeId nodeId, String dbName, DB_STATUS status) {
    Optional<ODatabaseId> dbID = getNodeState().getDatabaseTopology().getDatabaseId(dbName);
    if (dbID.isPresent()) {
      setDatabaseState(dbID.get(), nodeId, ODatabaseState.from(status));
    } else {
      logger.warn("setting database status to %s, for not defined db %s", status, dbName);
    }
  }

  public void setDatabaseStatus(String dbName, DB_STATUS status) {
    var pre = getDatabaseStatus(dbName);
    if (pre != null && pre.equals(status)) {
      return;
    }
    Optional<ODatabaseId> dbID = getNodeState().getDatabaseTopology().getDatabaseId(dbName);
    if (dbID.isPresent()) {
      setDatabaseState(dbID.get(), getNodeId(), ODatabaseState.from(status));
    } else {
      logger.warn("setting database status to %s, for not defined db %s", status, dbName);
    }
  }

  public ODatabaseState getDatabaseState(ONodeId nodeId, String dbName) {
    Optional<ODatabaseId> dbID = getNodeState().getDatabaseTopology().getDatabaseId(dbName);
    if (dbID.isPresent()) {
      ODatabaseState status = getDatabaseState(dbID.get(), nodeId);
      if (status != null) {
        return status;
      }
    }
    return ODatabaseState.NotAvailable;
  }

  public ODatabaseState getDatabaseState(String node, String dbName) {
    return getDatabaseState(getNodeId(node), dbName);
  }

  public DB_STATUS getDatabaseStatus(ONodeId nodeId, String dbName) {
    Optional<ODatabaseId> dbID = getNodeState().getDatabaseTopology().getDatabaseId(dbName);
    if (dbID.isPresent()) {
      ODatabaseState status = getDatabaseState(dbID.get(), nodeId);
      if (status != null) {
        return status.toStatus();
      }
    }
    return DB_STATUS.NOT_AVAILABLE;
  }

  public DB_STATUS getDatabaseStatus(String node, String dbName) {
    return getDatabaseStatus(getNodeId(node), dbName);
  }

  public DB_STATUS getDatabaseStatus(String dbName) {
    Optional<ODatabaseId> dbID = getNodeState().getDatabaseTopology().getDatabaseId(dbName);
    if (dbID.isPresent()) {
      ODatabaseState status = getDatabaseState(dbID.get(), getNodeId());
      if (status != null) {
        return status.toStatus();
      } else {
        return DB_STATUS.NOT_AVAILABLE;
      }
    } else {
      return DB_STATUS.NOT_AVAILABLE;
    }
  }

  public OServer getServer() {
    return server;
  }

  public long getNextMessageIdCounter() {
    return localMessageIdCounter.getAndIncrement();
  }

  public Future<Boolean> installDatabase(
      String databaseName, boolean force, boolean tryWithDeltaFirst) {
    Optional<ODatabaseId> id = getNodeState().getDatabaseTopology().getDatabaseId(databaseName);
    if (id.isPresent()) {
      Optional<OTransactionSequenceStatus> deltaInfo = Optional.empty();
      if (tryWithDeltaFirst && exists(databaseName, null, null)) {
        var dbContext = this.sharedContexts.get(databaseName);
        if (dbContext != null) {
          var transactionSequence = dbContext.getTransactionSequence();
          deltaInfo = Optional.of(transactionSequence.currentStatus());
        }
      }
      var res = sync(id.get(), deltaInfo);
      if (res.isPresent()) {
        return res.get();
      } else {
        return new OCompletedFuture<>(false);
      }
    } else {
      return new OCompletedFuture<>(false);
    }
  }

  public Set<String> getAvailableNodeNames(String name) {
    Optional<ODatabaseId> id = getNodeState().getDatabaseTopology().getDatabaseId(name);
    if (id.isPresent()) {
      return getNodeState().getDatabaseTopology().getOnlineNodes(id.get()).stream()
          .map(ONodeId::getNode)
          .collect(Collectors.toSet());
    } else {
      return getNodeState().getNetworkMembers().stream()
          .map(ONodeId::getNode)
          .collect(Collectors.toSet());
    }
  }

  public Set<ONodeId> getAvailableNodeNotLocalIds(String name) {
    Set<ONodeId> nodes = getAvailableNodeIds(name);
    nodes.remove(getNodeId());
    return nodes;
  }

  public Set<ONodeId> getAvailableNodeIds(String name) {
    Optional<ODatabaseId> id = getNodeState().getDatabaseTopology().getDatabaseId(name);
    if (id.isPresent()) {
      return getNodeState().getDatabaseTopology().getOnlineNodes(id.get()).stream()
          .collect(Collectors.toSet());
    } else {
      return getNodeState().getNetworkMembers().stream().collect(Collectors.toSet());
    }
  }

  public Set<ONodeId> getOnlineMainsId(ODatabaseId db) {
    ODatabasesTopology databaseTopology = getNodeState().getDatabaseTopology();
    return databaseTopology.getOnlineNodes(db).stream()
        .filter(x -> databaseTopology.isMain(db, x))
        .collect(Collectors.toSet());
  }

  public int getOnlineMains(String databaseName) {
    ODatabasesTopology databaseTopology = getNodeState().getDatabaseTopology();
    Optional<ODatabaseId> id = databaseTopology.getDatabaseId(databaseName);
    if (id.isPresent()) {
      return (int)
          databaseTopology.getOnlineNodes(id.get()).stream()
              .filter(x -> databaseTopology.isMain(id.get(), x))
              .count();
    } else {
      return 0;
    }
  }

  public void establish(OGroupId groupId, Set<ONodeId> candidates, OTransactionIdPromise promise) {
    Set<ONodeId> allNodes = getNodeState().getOps().establish(groupId, candidates, promise);
    for (ONodeId node : allNodes) {
      sendFirstConnect(node);
    }
    dumpNodeInfo();
  }

  public void sendFirstConnects(Set<ONodeId> nodes) {
    ONodeStateNetwork st = getNodeState().getNetworkState();
    ONodeFirstConnect msg =
        new ONodeFirstConnect(getNodeState().getNodeId(), getNodeInfo(), st, false);
    this.sendMessage(nodes, msg);
  }

  public List<String> getOnlineNodesNotLocal(String dbName) {
    Optional<ODatabaseId> id = getNodeState().getDatabaseTopology().getDatabaseId(dbName);
    List<String> result;
    if (id.isPresent()) {
      result =
          getNodeState().getDatabaseTopology().getOnlineNodes(id.get()).stream()
              .map(ONodeId::getNode)
              .collect(Collectors.toList());
    } else {
      result =
          getNodeState().getNetworkMembers().stream()
              .map(ONodeId::getNode)
              .collect(Collectors.toList());
    }
    result.remove(getNodeName());
    return result;
  }

  public List<ONodeId> getOnlineNodesNotLocalId(String dbName) {
    Optional<ODatabaseId> id = getNodeState().getDatabaseTopology().getDatabaseId(dbName);
    List<ONodeId> result;
    if (id.isPresent()) {
      result =
          getNodeState().getDatabaseTopology().getOnlineNodes(id.get()).stream()
              .collect(Collectors.toList());
    } else {
      result = getNodeState().getNetworkMembers().stream().collect(Collectors.toList());
    }
    result.remove(getNodeId());
    return result;
  }

  /** Returns the nodes with the requested status. */
  public int getNodesWithStatus(
      final Collection<ONodeId> iNodes,
      final String databaseName,
      final ODatabaseState... statuses) {
    Optional<ODatabaseId> id = getNodeState().getDatabaseTopology().getDatabaseId(databaseName);
    ODatabasesTopology topology = getNodeState().getDatabaseTopology();
    for (Iterator<ONodeId> it = iNodes.iterator(); it.hasNext(); ) {
      final ONodeId node = it.next();
      ODatabaseState state = topology.getState(id.get(), node);
      boolean matchState = false;
      for (ODatabaseState st : statuses) {
        if (state == st) matchState = true;
      }
      if (!matchState) it.remove();
    }
    return iNodes.size();
  }

  public boolean isNodeOnline(String targetNode, String databaseName) {
    return ODatabaseState.Online.equals(getDatabaseState(targetNode, databaseName));
  }

  public void sendMergeOperation(ONodeId requestToMerge, OCompleteExecution execution) {
    ONodeState ns = getNodeState();
    ONodeFirstConnect msg =
        new ONodeFirstConnect(ns.getNodeId(), getNodeInfo(), ns.getNetworkState(), true);
    sendMessage(requestToMerge, msg);
  }

  public void autoDeployIfNeed() {
    Set<ONodeId> members = getNodeState().getNetworkMembers();
    ODatabasesTopology databaseTopology = getNodeState().getDatabaseTopology();
    Collection<ODatabaseId> dbs = databaseTopology.getDatabases();
    for (ODatabaseId id : dbs) {
      // TODO: check autodeploy setting
      List<OAddNodeInfo> nodes = new ArrayList<>();
      for (ONodeId node : members) {
        ODatabaseState state = databaseTopology.getState(id, node);
        if (ODatabaseState.NotAvailable.equals(state)) {
          nodes.add(OAddNodeInfo.main(node));
        }
      }
      if (!nodes.isEmpty()) {
        retryOperation(new OAddDatabaseMembersRetryOperation(nodes, id));
      }
    }
  }

  public void sendEstablish(
      OGroupId groupId, Set<ONodeId> candidates, OCompleteExecution execution) {
    OEstablishTopology operation = new OEstablishTopology(groupId, candidates);
    Optional<OTransactionIdPromise> promise =
        getNodeState().getOps().startEstablish(candidates, newCompleteAction(operation, execution));
    if (promise.isPresent()) {
      sendMessage(candidates, new OProposeOp(promise.get(), operation));
    } else {
      execution.complete(Optional.of(new ONoTransactionSequencialAvailable()));
    }
  }

  public void sendMergeNodeAction(
      ONodeId node, ONodeStateNetwork state, OCompleteExecution execution) {
    // This should do a two phase operation in the current network, but also ask for
    // permission to the merging node, to avoid in a two network and a node case to make
    // the node join both networks.
    OCoordinatedDistributedOps ops = getNodeState().getOps();
    if (ops.getNetworkTopology().getMembers().contains(node)) {
      execution.complete(Optional.empty());
      return;
    }
    var mergedState = ops.createMergedState(state);
    if (mergedState.isPresent()) {
      var newState = mergedState.get();
      var operation = new OMergeNode(node, newState, ops.getNetworkState());
      OCompleteAction action =
          new OMergeCompleteAction(this, operation, newState, state, execution, node);
      logger.debugNode(getNodeId(), "starting operation %s", operation);
      sendMergeOperationMessages(node, newState, state, operation, action);
    } else {
      logger.debugNode(getNodeId(), "incompatible network cannot merge with node %s", node);
    }
  }

  public void retryMergeOperationMessages(
      ONodeId mergeNode,
      ONodeStateNetwork mergedState,
      ONodeStateNetwork original,
      OOperationMessage operation,
      OCompleteAction action,
      int delay) {
    delayExecute(
        () -> sendMergeOperationMessages(mergeNode, mergedState, original, operation, action),
        delay);
  }

  private void sendMergeOperationMessages(
      ONodeId mergeNode,
      ONodeStateNetwork mergedState,
      ONodeStateNetwork original,
      OOperationMessage operation,
      OCompleteAction action) {
    OCoordinatedDistributedOps ops = this.getNodeState().getOps();
    var startOp = ops.start(action);
    if (startOp.isPresent()) {
      var start = startOp.get();
      OProposeOp propose = new OProposeOp(start.promise(), operation);
      sendMessage(start.nodes(), propose);
      OMergeRequest op =
          new OMergeRequest(start.promise(), ops.getGroupId(), mergedState, original);
      sendMessage(mergeNode, op);
    } else {
      action.complete(null, null, Optional.of(new ONoTransactionSequencialAvailable()));
    }
  }

  public void validateMergeToNetwork(
      OGroupId group,
      ONodeStateNetwork state,
      ONodeStateNetwork original,
      OTransactionIdPromise promise) {
    var accepted = getNodeState().getOps().validateMergeToNetwork(group, state, original, promise);
    sendMessage(promise.getCoordinator(), new OMergeResult(getNodeId(), promise, accepted));
  }

  public void cancelMergeToNetwork(OTransactionIdPromise promise) {
    getNodeState().getOps().cancelMergeToNetwork(promise);
  }

  public void mergeToNetwork(OTransactionIdPromise promise) {
    getNodeState().getOps().mergeToNetwork(promise);
    dumpNodeInfo();
  }

  public void mergeNodeResult(
      ONodeId node, OTransactionIdPromise promise, Optional<OAcceptResult> accepted) {
    getNodeState().getOps().nodeMergeResult(node, promise, accepted);
  }

  public void disconnected(ONodeId node) {
    notifyLegacyNodeLeftListener(node);
    var action = getNodeState().getOps().nodeDisconnected(node);
    action.execute(this);
  }

  public void recoordinateOperation(OTransactionIdPromise promise, OOperationMessage op) {
    OCompleteAction action = newRecoordinateAction(op);

    conseunsusOperation(promise, op, action);
  }

  private void conseunsusOperation(
      OTransactionIdPromise prePromise, OOperationMessage op, OCompleteAction action) {
    var startOp = getNodeState().getOps().restart(prePromise, action);
    if (startOp.isPresent()) {
      var promise = startOp.get().promise();
      var nodes = startOp.get().nodes();
      ORetryProposeOp propose = new ORetryProposeOp(promise, op);
      sendMessage(nodes, propose);
    }
  }

  private void sendTopologyPing() {
    var members = getNodeState().getOps().getNetworkTopology().getMembers();
    sendMessage(
        members,
        new OTopologyPing(getNodeId(), getNodeState().getOps().getTransactionSequenceState()));
  }

  public void receivePing(ONodeId nodeId, OTransactionSequenceStatus status) {
    var missingTransactios = getNodeState().getOps().receivePing(nodeId, status);
    if (missingTransactios) {
      requestTransactions(nodeId, getNodeState().getOps().getTransactionSequenceState());
    }
  }

  private void requestTransactions(ONodeId nodeId, OTransactionSequenceStatus transactions) {
    sendMessage(nodeId, new OSendTransactions(getNodeId(), transactions));
  }

  private void checkDisconnectedNodes() {
    var time = getContextConfigurations().distributedHeartbeatTimeout();
    var offlineNodes = getNodeState().getOps().checkOffline(time);
    for (var offlineNode : offlineNodes) {
      disconnected(offlineNode);
    }
  }

  private void checkOperationsTimeout() {
    var timeOutSync = getContextConfigurations().distributedDeploydbTaskSynchTimeout();
    getNodeState().getOps().checkTimeoutSync(timeOutSync);
  }

  public void checkNodeIsMaster(ONodeId localNodeId, String name, String operation) {
    Optional<ODatabaseId> dbID = getNodeState().getDatabaseTopology().getDatabaseId(name);
    if (dbID.isPresent()) {

      ONodeRole role = getNodeState().getDatabaseTopology().getRole(dbID.get(), localNodeId);
      if (role != ONodeRole.Main)
        throw new OWriteOperationNotPermittedException(
            "Cannot execute write operation ("
                + operation
                + ") on node '"
                + localNodeId
                + "' because is non a master");
    } else {
      throw new OWriteOperationNotPermittedException(
          "Cannot execute write operation ("
              + operation
              + ") on node '"
              + localNodeId
              + "' because does not define database "
              + name);
    }
  }

  public boolean isNodeMaster(ONodeId node, String databaseName) {
    ODatabasesTopology databaseTopology = getNodeState().getDatabaseTopology();
    Optional<ODatabaseId> id = databaseTopology.getDatabaseId(databaseName);
    if (id.isPresent()) {
      return databaseTopology.isMain(id.get(), node);
    } else {
      return false;
    }
  }

  public boolean removeDatabaseMember(ODatabaseId databaseId, ONodeId node) {
    Future<Optional<OAcceptResult>> future =
        retryOperation(new ORemoveMemberRetryOperation(databaseId, List.of(node)));

    try {
      return future.get(10, TimeUnit.MINUTES).isEmpty();
    } catch (InterruptedException | ExecutionException | TimeoutException e) {
      return false;
    }
  }

  public void distributedDrop(ODatabaseId dbId, OVersion version, OTransactionIdPromise promise) {
    String dbName = getDbName(dbId);
    if (dbName != null) {
      this.internalDrop(dbName);
    }
    this.getNodeState().getOps().dropDatabase(dbId, version, promise);
    dumpNodeInfo();
  }

  @Override
  public boolean waitOnline(String database) throws InterruptedException {
    if (isDistributedDisabled()) {
      return true;
    }
    long waitTime = getContextConfigurations().distributedDatabaseOnlineGracePeriod();
    return getNodeState().getOps().waitSelfOnline(database, Optional.of(waitTime));
  }

  public void mergeNode(
      ONodeId node,
      ONodeStateNetwork state,
      ONodeStateNetwork original,
      OTransactionIdPromise promise) {
    getNodeState().getOps().mergeNode(node, state, original, promise);
    syncIfNeededAll();
    dumpNodeInfo();
  }

  public Future<Optional<OAcceptResult>> setDatabaseNodeRole(
      ODatabaseId databaseId, String serverName, String role) {
    var r = ONodeRole.fromString(role);
    return retryOperation(
        new OSetDatabaseNodeRoleRetryOperation(databaseId, getNodeId(serverName), r));
  }

  public Future<Optional<OAcceptResult>> setDatabaseQuorum(ODatabaseId databaseId, int newQuorum) {
    return retryOperation(new OSetDatabaseQuorumRetryOperation(databaseId, newQuorum));
  }

  @Override
  public void gracefulWaitFullStartup() throws InterruptedException {
    long waitTime = getContextConfigurations().distributedDatabaseOnlineGracePeriod();
    if (nodeState != null) {
      this.nodeState.getOps().waitForEnstablish(Optional.of(waitTime));
    }
  }

  @Override
  public boolean isDistributedOnline() {
    if (isOpen() && getNodeState() != null) {
      return getNodeState().getOps().getNetworkTopology().isSelfEnstablished();
    } else {
      return false;
    }
  }

  public ONodeInfo getNodeInfo() {
    final long maxMem = Runtime.getRuntime().maxMemory();
    final long totMem = Runtime.getRuntime().totalMemory();
    final long freeMem = Runtime.getRuntime().freeMemory();
    final long usedMem = totMem - freeMem;
    List<ONodeInfoListener> listeners = new ArrayList<>();
    if (server != null) {
      for (OServerNetworkListener listener : server.getNetworkListeners()) {
        listeners.add(
            new ONodeInfoListener(
                listener.getProtocolType().getName(), listener.getListeningAddress(true)));
      }
    }

    return new ONodeInfo(OConstants.getRawVersion(), listeners, usedMem, freeMem, maxMem);
  }

  public OClusterConfiguration getClusterConfiguration() {
    OClusterConfiguration cc = new OClusterConfiguration();
    cc.setLocalName(getNodeName());
    cc.setLocalId(getSystemDatabase().getServerId());

    var networkTopology = getNodeState().getOps().getNetworkTopology();
    var databaseTopology = getNodeState().getOps().getDatabaseTopology();
    // INSERT MEMBERS
    for (var member : networkTopology.getMembers()) {
      ONodeConfig nodeConfig = getNodeConfiguration(member);
      final String nodeName = member.getNode();
      final Map<String, String> dbStatus = new HashMap<>();
      for (var db : databaseTopology.getDatabases()) {
        var dbName = databaseTopology.getDatabaseName(db);
        final DB_STATUS nodeDbState = getDatabaseStatus(nodeName, dbName);
        dbStatus.put(dbName, nodeDbState.toString());
      }
      nodeConfig.setDatabasesStatus(dbStatus);
      cc.addMember(nodeConfig);
    }

    return cc;
  }

  public ONodeConfig getNodeConfiguration(ONodeId member) {
    // TODO: collect more informations
    ONodeConfig nodeCfg = new ONodeConfig(member);
    nodeCfg.setName(member.getNode());
    //    nodeCfg.setUuid();

    if (getNodeState() != null) {
      ODatabasesTopology databaseTopology = getNodeState().getDatabaseTopology();
      var dbIds = databaseTopology.getDatabases();
      var dbs = dbIds.stream().map(databaseTopology::getDatabaseName).collect(Collectors.toSet());
      nodeCfg.setDatabases(dbs);
    }

    List<ONodeListenerConfig> listeners = new ArrayList<>();
    for (var listener : remoteServerManager.getRemoteAddresses(member)) {
      listeners.add(new ONodeListenerConfig(Protocol.BINARY, listener.address()));
    }
    nodeCfg.setListeners(listeners);

    if (getNodeState() != null) {
      ODatabasesTopology databaseTopology = getNodeState().getDatabaseTopology();
      var dbIds = databaseTopology.getDatabases();
      var dbs =
          dbIds.stream()
              .filter(d -> databaseTopology.getState(d, member) != ODatabaseState.NotAvailable)
              .map(databaseTopology::getDatabaseName)
              .collect(Collectors.toSet());
      nodeCfg.setDatabases(dbs);

      OStatsManager stats = getNodeState().getStats();
      var nodeStats = stats.getStats(member);
      if (nodeStats.isPresent()) {
        var ns = nodeStats.get();
        nodeCfg.setStartedOn(new Date(ns.getBootTime()));
        nodeCfg.setUsedMemory(ns.getUsedMem());
        nodeCfg.setFreeMemory(ns.getFreeMem());
        nodeCfg.setMaxMemory(ns.getMaxMem());

        nodeCfg.setLatencies(ns.getNodesLatencies());
        nodeCfg.setMessages(ns.getNodesMessages());
      }
      // TODO: handle cpu for third party, not shared and optional
    }

    return nodeCfg;
  }

  public ONodeConfig getLocalNodeConfiguration() {
    ONodeConfig nodeCfg = new ONodeConfig(getNodeId());
    nodeCfg.setUuid(getSystemDatabase().getServerId());
    nodeCfg.setName(nodeName);
    nodeCfg.setVersion(OConstants.getRawVersion());
    nodeCfg.setStartedOn(new Date(bootTime));
    nodeCfg.setStatus(getNodeState().getOps().getNetworkTopology().getState().toString());
    if (server != null) {
      nodeCfg.setConnections(server.getClientConnectionManager().getTotal());
    }

    List<ONodeListenerConfig> listeners = new ArrayList<>();
    if (server != null) {
      for (OServerNetworkListener listener : server.getNetworkListeners()) {
        if (listener
            .getProtocolType()
            .getClassName()
            .equals(ONetworkProtocolBinary.class.getName())) {
          listeners.add(
              new ONodeListenerConfig(Protocol.BINARY, listener.getListeningAddress(true)));
        } else if (listener
            .getProtocolType()
            .getClassName()
            .equals(ONetworkProtocolHttpDb.class.getName()))
          listeners.add(new ONodeListenerConfig(Protocol.HTTP, listener.getListeningAddress(true)));
      }
    }
    nodeCfg.setListeners(listeners);

    if (getNodeState() != null) {
      ODatabasesTopology databaseTopology = getNodeState().getDatabaseTopology();
      var dbIds = databaseTopology.getDatabases();
      var dbs =
          dbIds.stream()
              .filter(d -> databaseTopology.getState(d, getNodeId()) != ODatabaseState.NotAvailable)
              .map(databaseTopology::getDatabaseName)
              .collect(Collectors.toSet());
      nodeCfg.setDatabases(dbs);
    }

    final long maxMem = Runtime.getRuntime().maxMemory();
    final long totMem = Runtime.getRuntime().totalMemory();
    final long freeMem = Runtime.getRuntime().freeMemory();
    final long usedMem = totMem - freeMem;

    nodeCfg.setUsedMemory(usedMem);
    nodeCfg.setFreeMemory(freeMem);
    nodeCfg.setMaxMemory(maxMem);

    nodeCfg.setLatencies(getMessageService().getNodesLatencies());
    nodeCfg.setMessages(getMessageService().getNodesMessages());

    for (Iterator<ODatabaseLifecycleListener> it = getDbLifecycleListeners(); it.hasNext(); ) {
      final ODatabaseLifecycleListener listener = it.next();
      if (listener != null) listener.onLocalNodeConfigurationRequest(nodeCfg);
    }

    return nodeCfg;
  }

  @Override
  public ONetworkMessage newNetworkMessageRequest() {
    return new ONetworkRequestMessage(this);
  }

  @Override
  public ONetworkMessage newNetworkMessageResponse() {
    return new ONetworkResponseMessage(this);
  }

  public void validateDatabaseStatus(String databaseName, OTransactionSequenceStatus status) {
    var context = getSharedDatabaseContext(databaseName);
    if (context.isPresent()) {
      List<OTransactionId> res = context.get().getTransactionSequence().checkSelfStatus(status);
      ((OSharedContextDistributed) context.get()).getDistributedContext().removeRunning(res);
      if (!res.isEmpty()) {
        execute(() -> installDatabase(databaseName, true, true));
      }
    }
  }

  public void sendTopologyTransactions(ONodeId nodeId, OTransactionSequenceStatus transactions) {
    var messages = this.getNodeState().recover(transactions);
    var ops =
        messages.stream().map(m -> new OConfirmedRetryOp(m.getPromiseId(), m.getOp())).toList();
    sendMessage(nodeId, new OConfirmedOps(ops));
  }

  public void receiveRecovery(List<OConfirmedRetryOp> ops) {
    this.getNodeState().recover(ops, this);
  }

  public ODistributedRequestId nextRequestId() {
    return new ODistributedRequestId(getNodeId(), getNextMessageIdCounter());
  }

  public void stopNode(final String iNode) {
    logger.warnNode(nodeName, "Sending request of stopping node '%s'...", iNode);

    var task =
        remoteServerManager
            .getTaskFactoryManager()
            .getFactoryByServerId(getNodeId(iNode))
            .createTask(OStopServerTask.FACTORYID);
    var request = new ODistributedRequest(getTaskFactoryManager(), nextRequestId(), null, task);
    var remoteNode = getRemoteServer(iNode);
    if (remoteNode != null) {
      remoteNode.sendRequest(request);
    } else {
      logger.warnNode(
          nodeName, "Impossible to send message '%s' to node '%s' no channel", request, iNode);
    }
  }

  public void restartNode(final String iNode) {
    logger.warnNode(nodeName, "Sending request of restarting node '%s'...", iNode);

    var task =
        remoteServerManager
            .getTaskFactoryManager()
            .getFactoryByServerId(getNodeId(iNode))
            .createTask(ORestartServerTask.FACTORYID);
    var request = new ODistributedRequest(getTaskFactoryManager(), nextRequestId(), null, task);

    var remoteNode = getRemoteServer(iNode);
    if (remoteNode != null) {
      remoteNode.sendRequest(request);
    } else {
      logger.warnNode(
          nodeName, "Impossible to send message '%s' to node '%s' no channel", request, iNode);
    }
  }

  public ORemoteTaskFactoryManager getTaskFactoryManager() {
    return remoteServerManager.getTaskFactoryManager();
  }

  @Override
  public boolean isDistributed() {
    return !isDistributedDisabled();
  }

  public void executeDistributedRequest(ODistributedRequest req) {
    final String dbName = req.getDatabaseName();
    ODistributedDatabase ddb = null;
    boolean online = false;
    if (dbName != null) {
      try {
        online = waitOnline(dbName);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      if (req.getTask().isNodeOnlineRequired()) {
        ddb = getDatabase(dbName);
        if (online && ddb == null) {
          openNoAuthorization(dbName);
        }
        ddb = getDatabase(dbName);
        if (ddb == null) {
          logger.warnNode(
              getNodeId(),
              "Message %s require online database, but offline, dropping execution",
              req.toString());
          return;
        }
      }
    }
    if (ddb != null) {
      ddb.processRequest(req, true);
    } else {
      ODistributedDatabaseImpl.executeNoDb(req, this);
    }
  }

  @Override
  public ONodeId getNodeId(String name) {
    var node = getNodeState().getOps().getNetworkTopology().getNodeId(name);
    return node.orElse(null);
  }

  @Override
  public ONodeId resolveNodeId(String name) {
    var node = getNodeState().getOps().getNetworkTopology().getNodeId(name);
    return node.orElse(null);
  }

  @Override
  public Optional<OAcceptResult> propose(ODistributedMessage message) {
    return getNodeState().propose(message, this);
  }

  @Override
  public void confirm(OTransactionIdPromise promise) {
    getNodeState().confirm(promise, this);
  }

  @Override
  public void cancel(OTransactionIdPromise promise) {
    getNodeState().cancel(promise, this);
  }

  @Override
  public void checkMissing(ONodeId requestTo) {
    requestTransactions(requestTo, getNodeState().getOps().getTransactionSequenceState());
  }

  public ODistributedResponse sendRequest(
      final String iDatabaseName, final Collection<ONodeId> iTargetNodes, final ORemoteTask iTask) {
    return sendRequest(iDatabaseName, iTargetNodes, iTask, nextRequestId(), null, null);
  }

  public ODistributedResponse sendSingleRequest(
      String databaseName, ONodeId node, ORemoteTask iTask) {
    return sendRequest(
        databaseName, Collections.singletonList(node), iTask, nextRequestId(), null, null);
  }

  public ODistributedResponse sendRequest(
      final String iDatabaseName,
      final Collection<ONodeId> iTargetNodes,
      final ORemoteTask iTask,
      final ODistributedRequestId reqId,
      final Object localResult,
      ODistributedResponseManagerFactory responseManagerFactory) {
    final ODistributedRequest req =
        new ODistributedRequest(getTaskFactoryManager(), reqId, iDatabaseName, iTask);

    if (iTargetNodes == null || iTargetNodes.isEmpty()) {
      logger.errorOut(
          getNodeName(),
          null,
          "No nodes configured for partition '%s' request: %s",
          iDatabaseName,
          req);
      throw new ODistributedException(
          "No nodes configured '" + iDatabaseName + "' request: " + req);
    }

    getMessageService().updateMessageStats(iTask.getName());
    if (responseManagerFactory != null) {
      return send2Nodes(req, iTargetNodes, localResult, responseManagerFactory);
    } else {
      return send2Nodes(req, iTargetNodes, localResult);
    }
  }

  protected void checkForServerOnline(final ODistributedRequest iRequest)
      throws ODistributedException {

    if (!isDistributedOnline()) {
      logger.errorOut(
          getNodeName(), null, "Local server is not online. Request %s will be ignored", iRequest);
      throw new OOfflineNodeException(
          "Local server is not online. Request " + iRequest + " will be ignored");
    }
  }

  public ODistributedResponse send2Nodes(
      final ODistributedRequest request,
      Collection<ONodeId> nodes,
      final Object localResult,
      ODistributedResponseManagerFactory responseManagerFactory) {
    try {
      checkForServerOnline(request);

      final String databaseName = request.getDatabaseName();

      if (nodes.isEmpty()) {
        logger.errorOut(
            getNodeName(),
            null,
            "No nodes configured for database '%s' request: %s",
            databaseName,
            request);
        throw new ODistributedException(
            "No nodes configured for partition '" + databaseName + "' request: " + request);
      }
      final ORemoteTask task = request.getTask();
      final boolean checkNodesAreOnline = task.isNodeOnlineRequired();

      final Set<ONodeId> nodesConcurToTheQuorum;
      int availableNodes = nodes.size();
      int onlineMasters;
      if (databaseName != null) {
        nodesConcurToTheQuorum =
            defaultStrategy.getNodesConcurInQuorum(this, databaseName, request, nodes);

        // AFTER COMPUTED THE QUORUM, REMOVE THE OFFLINE NODES TO HAVE THE LIST OF REAL AVAILABLE
        // NODES

        if (checkNodesAreOnline) {
          availableNodes = getNodesWithStatus(nodes, databaseName, ODatabaseState.Online);
        }

        // all online masters
        onlineMasters = getOnlineMains(databaseName);
      } else {
        nodesConcurToTheQuorum = new HashSet<>(nodes);
        onlineMasters = availableNodes;
      }

      final int expectedResponses = localResult != null ? availableNodes + 1 : availableNodes;

      final int quorum =
          calculateQuorum(
              task.getQuorumType(),
              null,
              expectedResponses,
              nodesConcurToTheQuorum.size(),
              onlineMasters,
              checkNodesAreOnline,
              getNodeName());

      final boolean groupByResponse =
          task.getResultStrategy() != OAbstractRemoteTask.RESULT_STRATEGY.UNION;

      final boolean waitLocalNode = waitForLocalNode(null, nodes);

      // CREATE THE RESPONSE MANAGER
      final ODistributedResponseManager currentResponseMgr =
          responseManagerFactory.newResponseManager(
              request,
              nodes,
              task,
              nodesConcurToTheQuorum,
              availableNodes,
              expectedResponses,
              quorum,
              groupByResponse,
              waitLocalNode);

      if (localResult != null && currentResponseMgr.setLocalResult(getNodeId(), localResult)) {
        // COLLECT LOCAL RESULT ONLY
        return currentResponseMgr.getFinalResponse();
      }

      // SORT THE NODE TO GUARANTEE THE SAME ORDER OF DELIVERY
      if (!(nodes instanceof List)) nodes = new ArrayList<ONodeId>(nodes);
      if (nodes.size() > 1) Collections.sort((List<ONodeId>) nodes);

      getMessageService().registerRequest(request.getId().getMessageId(), currentResponseMgr);

      for (ONodeId node : nodes) {
        // CATCH ANY EXCEPTION LOG IT AND IGNORE TO CONTINUE SENDING REQUESTS TO OTHER NODES
        try {
          if (getNodeId().equals(node)) {
            executeDistributedRequest(request);
          } else {
            final ORemoteServerController remoteServer = getRemoteServer(node);
            if (remoteServer != null) {
              remoteServer.sendRequest(request);
            } else {
              logger.warnNode(getNodeId(), "Can't send message to node %s no connection ", node);
            }
          }

        } catch (Exception e) {
          currentResponseMgr.removeServerBecauseUnreachable(node);

          String reason = e.getMessage();
          if (e instanceof ODistributedException && e.getCause() instanceof IOException) {
            // CONNECTION ERROR: REMOVE THE CONNECTION
            reason = e.getCause().getMessage();
            closeRemoteServer(node);

          } else if (e instanceof OSecurityAccessException) {
            // THE CONNECTION COULD BE STALE, CREATE A NEW ONE AND RETRY
            closeRemoteServer(node);
            try {
              final ORemoteServerController remoteServer = getRemoteServer(node);
              remoteServer.sendRequest(request);
              continue;

            } catch (Exception ex) {
              // IGNORE IT BECAUSE MANAGED BELOW
            }
          }

          logger.warnOut(
              getNodeName(),
              node.getNode(),
              "Error on sending distributed request %s (err=%s). Active nodes: %s",
              request,
              reason,
              getAvailableNodeNames(databaseName));
        }
      }

      if (currentResponseMgr.getExpectedNodes().isEmpty())
        // NO SERVER TO SEND A MESSAGE
        throw new ODistributedException(
            "No server active for distributed request ("
                + request
                + ") against database '"
                + databaseName
                + "' to nodes "
                + nodes);

      if (databaseName != null) {
        ODistributedDatabaseImpl shared = getDatabase(databaseName);
        if (shared != null) {
          shared.incSentRequest();
        }
      }

      return waitForResponse(request, currentResponseMgr);

    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw OException.wrapException(
          new ODistributedException(
              "Error on executing distributed request ("
                  + request
                  + ") against database '"
                  + getNodeName()
                  + "' to nodes "
                  + nodes),
          e);
    }
  }

  protected ODistributedResponse waitForResponse(
      final ODistributedRequest iRequest, final ODistributedResponseManager currentResponseMgr)
      throws InterruptedException {
    final long beginTime = System.currentTimeMillis();

    // WAIT FOR THE MINIMUM SYNCHRONOUS RESPONSES (QUORUM)
    if (!currentResponseMgr.waitForSynchronousResponses()) {
      final long elapsed = System.currentTimeMillis() - beginTime;

      if (elapsed > currentResponseMgr.getSynchTimeout()) {

        logger.warnIn(
            getNodeName(),
            null,
            "Timeout (%dms) on waiting for synchronous responses from nodes=%s responsesSoFar=%s"
                + " request=(%s)",
            elapsed,
            currentResponseMgr.getExpectedNodes(),
            currentResponseMgr.getRespondingNodes(),
            iRequest);
      }
    }

    return currentResponseMgr.getFinalResponse();
  }

  protected int calculateQuorum(
      final OCommandDistributedReplicateRequest.QUORUM_TYPE quorumType,
      final ODistributedConfiguration cfg,
      final int totalServers,
      final int totalMasterServers,
      int onlineMasters,
      final boolean checkNodesAreOnline,
      final String localNodeName) {

    int quorum = 1;

    int totalServerInQuorum = totalServers;
    int clusterQuorum = 0;
    switch (quorumType) {
      case NONE:
        // IGNORE IT
        break;
      case READ:
        if (cfg != null) {
          clusterQuorum = cfg.getReadQuorum(totalServers, localNodeName);
        } else {
          clusterQuorum = 1;
        }
        break;
      case WRITE:
        if (cfg != null) {
          clusterQuorum = cfg.getWriteQuorum(totalMasterServers, localNodeName);
          totalServerInQuorum = totalMasterServers;
        } else {
          clusterQuorum = totalMasterServers / 2 + 1;
          totalServerInQuorum = totalMasterServers;
        }
        break;
      case WRITE_ALL_MASTERS:
        if (cfg != null) {
          int cfgQuorum = cfg.getWriteQuorum(totalMasterServers, localNodeName);
          clusterQuorum = Math.max(cfgQuorum, onlineMasters);
        } else {
          clusterQuorum = totalMasterServers;
          totalServerInQuorum = totalMasterServers;
        }
        break;
      case ALL:
        clusterQuorum = totalServers;
        break;
    }
    quorum = Math.max(quorum, clusterQuorum);

    if (quorum < 0) quorum = 0;

    if (checkNodesAreOnline && quorum > totalServerInQuorum)
      throw new ODistributedException(
          "Quorum ("
              + quorum
              + ") cannot be reached on server '"
              + localNodeName
              + "' database '"
              + getNodeName()
              + "' because it is major than available nodes ("
              + totalServerInQuorum
              + ")");

    return quorum;
  }

  private long adjustTimeoutWithLatency(
      final Collection<ONodeId> iNodes, final long timeout, final ODistributedRequestId requestId) {
    long delta = 0;
    if (iNodes != null)
      for (ONodeId n : iNodes) {
        // UPDATE THE TIMEOUT WITH THE CURRENT SERVER LATENCY
        final long l = getMessageService().getCurrentLatency(n);
        delta = Math.max(delta, l);
      }

    return timeout + delta;
  }

  public ODistributedResponse send2Nodes(
      final ODistributedRequest iRequest, Collection<ONodeId> iNodes, final Object localResult) {
    return send2Nodes(
        iRequest,
        iNodes,
        localResult,
        (iRequest1,
            iNodes1,
            task,
            nodesConcurToTheQuorum,
            availableNodes,
            expectedResponses,
            quorum,
            groupByResponse,
            waitLocalNode) ->
            new ODistributedResponseManagerImpl(
                this,
                iRequest,
                iNodes,
                nodesConcurToTheQuorum,
                quorum,
                waitLocalNode,
                adjustTimeoutWithLatency(
                    iNodes, task.getSynchronousTimeout(expectedResponses), iRequest.getId()),
                groupByResponse));
  }

  protected boolean waitForLocalNode(
      final ODistributedConfiguration cfg, final Collection<ONodeId> iNodes) {
    boolean waitLocalNode = false;
    var localId = getNodeId();
    if (iNodes.contains(localId)) {
      if (cfg != null) {
        if (cfg.isReadYourWrites(null)) waitLocalNode = true;
      } else {
        waitLocalNode = true;
      }
    }
    return waitLocalNode;
  }

  public void registerLifecycleListener(ODistributedLifecycleListener iListener) {
    if (iListener == null) {
      throw new NullPointerException();
    }
    listeners.add(iListener);
  }

  public void unregisterLifecycleListener(ODistributedLifecycleListener iListener) {
    listeners.remove(iListener);
  }

  public void notifyNodeJoined(ONodeId joinedNodeName) {
    for (ODistributedLifecycleListener l : listeners) l.onNodeJoined(joinedNodeName);
  }

  public void notifyNodeLeft(ONodeId joinedNodeName) {
    for (ODistributedLifecycleListener l : listeners) l.onNodeLeft(joinedNodeName);
  }
}
