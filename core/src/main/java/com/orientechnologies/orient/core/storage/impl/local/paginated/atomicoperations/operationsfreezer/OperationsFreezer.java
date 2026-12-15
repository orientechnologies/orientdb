package com.orientechnologies.orient.core.storage.impl.local.paginated.atomicoperations.operationsfreezer;

import com.orientechnologies.common.concur.lock.OInterruptedException;
import com.orientechnologies.common.exception.OException;
import com.orientechnologies.common.log.OLogManager;
import com.orientechnologies.common.log.OLogger;
import com.orientechnologies.common.types.OModifiableInteger;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;

public final class OperationsFreezer {
  private static final OLogger logger = OLogManager.instance().logger(OperationsFreezer.class);
  private final LongAdder operationsCount = new LongAdder();
  private volatile int freezeRequests = 0;

  private final WaitingList operationsWaitingList = new WaitingList();

  private final AtomicLong freezeIdGen = new AtomicLong();
  private final ConcurrentMap<Long, FreezeParameters> freezeParametersIdMap =
      new ConcurrentHashMap<>();

  private final ThreadLocal<OModifiableInteger> operationDepth =
      ThreadLocal.withInitial(OModifiableInteger::new);

  public void startOperation() {
    final OModifiableInteger operationDepth = this.operationDepth.get();
    if (operationDepth.value == 0) {
      operationsCount.increment();

      synchronized (this) {
        while (freezeRequests > 0) {
          assert freezeRequests >= 0;

          operationsCount.decrement();

          throwFreezeExceptionIfNeeded();

          final Thread thread = Thread.currentThread();

          operationsWaitingList.addThreadInWaitingList(thread);

          if (freezeRequests > 0) {
            try {
              this.wait();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw OException.wrapException(
                  new OInterruptedException("Thread interrupted during waiting frozen database"),
                  e);
            }
          }

          operationsCount.increment();
        }
      }

      assert freezeRequests >= 0;
    }

    operationDepth.increment();
  }

  public void endOperation() {
    final OModifiableInteger operationDepth = this.operationDepth.get();
    if (operationDepth.value <= 0) {
      throw new IllegalStateException("Invalid operation depth " + operationDepth.value);
    } else {
      operationDepth.value--;
    }

    if (operationDepth.value == 0) {
      operationsCount.decrement();
    }
  }

  public long freezeOperations(
      final Class<? extends OException> exceptionClass, final String message) {
    final long id = freezeIdGen.incrementAndGet();
    synchronized (this) {
      freezeRequests += 1;
    }

    if (exceptionClass != null) {
      freezeParametersIdMap.put(id, new FreezeParameters(message, exceptionClass));
    }

    while (operationsCount.sum() > 0) {
      Thread.yield();
    }

    return id;
  }

  public void releaseOperations(final long id) {
    if (id >= 0) {
      freezeParametersIdMap.remove(id);
    }

    final Map<Long, FreezeParameters> freezeParametersMap = new HashMap<>(freezeParametersIdMap);
    int requests = -1;
    synchronized (this) {
      if (freezeRequests > 0) {
        requests = freezeRequests -= 1;
      }
      if (requests == 0) {
        this.notifyAll();
      }
    }

    if (requests == 0) {
      for (Long freezeId : freezeParametersMap.keySet()) {
        freezeParametersIdMap.remove(freezeId);
      }

      WaitingListNode node = operationsWaitingList.cutWaitingList();

      while (node != null) {
        LockSupport.unpark(node.item);
        node = node.next;
      }
    }
  }

  private void throwFreezeExceptionIfNeeded() {
    for (FreezeParameters freezeParameters : freezeParametersIdMap.values()) {
      assert freezeParameters.exceptionClass != null;

      if (freezeParameters.message != null) {
        try {
          final Constructor<? extends OException> mConstructor =
              freezeParameters.exceptionClass.getConstructor(String.class);
          throw mConstructor.newInstance(freezeParameters.message);
        } catch (InstantiationException
            | IllegalAccessException
            | NoSuchMethodException
            | SecurityException
            | InvocationTargetException ie) {
          logger.error(
              "Can not create instance of exception %s "
                  + " with message will try empty constructor instead",
              ie, freezeParameters.exceptionClass);
          throwFreezeExceptionWithoutMessage(freezeParameters);
        }
      } else {
        throwFreezeExceptionWithoutMessage(freezeParameters);
      }
    }
  }

  private void throwFreezeExceptionWithoutMessage(FreezeParameters freezeParameters) {
    try {
      //noinspection deprecation
      throw freezeParameters.exceptionClass.newInstance();
    } catch (InstantiationException | IllegalAccessException ie) {
      logger.error(
          "Can not create instance of exception %s"
              + " will park thread instead of throwing of exception",
          ie, freezeParameters.exceptionClass);
    }
  }

  private static final class FreezeParameters {
    private final String message;
    private final Class<? extends OException> exceptionClass;

    private FreezeParameters(String message, Class<? extends OException> exceptionClass) {
      this.message = message;
      this.exceptionClass = exceptionClass;
    }
  }
}
