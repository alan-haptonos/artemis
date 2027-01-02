/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.artemis.tests.unit.core.persistence.impl;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.activemq.artemis.core.config.Configuration;
import org.apache.activemq.artemis.core.config.impl.ConfigurationImpl;
import org.apache.activemq.artemis.core.persistence.impl.journal.JournalStorageManager;
import org.apache.activemq.artemis.core.server.JournalType;
import org.apache.activemq.artemis.utils.Wait;
import org.apache.activemq.artemis.utils.ArtemisCloseable;
import org.apache.activemq.artemis.utils.ExecutorFactory;
import org.apache.activemq.artemis.utils.actors.OrderedExecutorFactory;
import org.apache.activemq.artemis.utils.critical.CriticalAnalyzer;
import org.apache.activemq.artemis.utils.critical.CriticalAnalyzerImpl;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class JournalStorageManagerTryLockTest {

   private ExecutorService executorService;

   private JournalStorageManager storageManager;

   @BeforeEach
   public void setUp() {
      executorService = Executors.newFixedThreadPool(2);
      ExecutorFactory executorFactory = new OrderedExecutorFactory(executorService);
      Configuration configuration = new ConfigurationImpl().setJournalType(JournalType.NIO);
      CriticalAnalyzer analyzer = new CriticalAnalyzerImpl();
      assertTrue(analyzer.isMeasuring());
      storageManager = new JournalStorageManager(configuration, analyzer, executorFactory, executorFactory);
   }

   @AfterEach
   public void tearDown() {
      executorService.shutdownNow();
   }

   /**
    * The page writer asks for the lock without waiting, and tries again later when it is not available. Not getting
    * the lock must not leave the storage manager measured as being inside a critical path, otherwise the critical
    * analyzer takes it as not responsive once its timeout is over.
    */
   @Test
   public void testFailedTryLockIsNotMeasuredAsCritical() throws Exception {
      CountDownLatch locked = new CountDownLatch(1);
      CountDownLatch unlock = new CountDownLatch(1);
      CountDownLatch unlocked = new CountDownLatch(1);
      // what the start of a replication does, for instance
      executorService.execute(() -> {
         storageManager.writeLock();
         try {
            locked.countDown();
            unlock.await(10, TimeUnit.SECONDS);
         } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
         } finally {
            storageManager.writeUnlock();
            unlocked.countDown();
         }
      });
      assertTrue(locked.await(10, TimeUnit.SECONDS));

      assertNull(storageManager.closeableReadLock(true));

      unlock.countDown();
      assertTrue(unlocked.await(10, TimeUnit.SECONDS));

      // nothing is inside the storage manager: it cannot be expired, even with the shortest timeout
      assertFalse(Wait.waitFor(() -> storageManager.checkExpiration(1, false), 200, 10), "the storage manager is taken as not responsive");

      // and the next use of the lock is measured again
      try (ArtemisCloseable lock = storageManager.closeableReadLock(true)) {
         assertNotNull(lock);
         Wait.assertTrue(() -> storageManager.checkExpiration(1, false), 5000, 10);
      }
      assertFalse(storageManager.checkExpiration(1, false));
   }
}
