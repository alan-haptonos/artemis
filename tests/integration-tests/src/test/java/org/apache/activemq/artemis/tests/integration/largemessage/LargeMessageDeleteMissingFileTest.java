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
package org.apache.activemq.artemis.tests.integration.largemessage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.invoke.MethodHandles;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.activemq.artemis.api.core.QueueConfiguration;
import org.apache.activemq.artemis.api.core.RoutingType;
import org.apache.activemq.artemis.api.core.client.ActiveMQClient;
import org.apache.activemq.artemis.api.core.client.ClientMessage;
import org.apache.activemq.artemis.api.core.client.ClientProducer;
import org.apache.activemq.artemis.api.core.client.ClientSession;
import org.apache.activemq.artemis.api.core.client.ClientSessionFactory;
import org.apache.activemq.artemis.api.core.client.ServerLocator;
import org.apache.activemq.artemis.core.persistence.impl.journal.LargeServerMessageImpl;
import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.core.server.Queue;
import org.apache.activemq.artemis.tests.util.ActiveMQTestBase;
import org.apache.activemq.artemis.utils.FileUtil;
import org.apache.activemq.artemis.utils.Wait;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Deleting a large message whose file is already gone must not take the broker down.
 */
public class LargeMessageDeleteMissingFileTest extends ActiveMQTestBase {

   private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

   private static final String QUEUE = "LargeMessageDeleteMissingFileTest";

   private ActiveMQServer server;

   private final AtomicReference<Throwable> criticalError = new AtomicReference<>();

   @BeforeEach
   @Override
   public void setUp() throws Exception {
      super.setUp();
      server = createServer(true);
      server.start();
      watchCriticalErrors();
   }

   private void watchCriticalErrors() {
      server.registerIOCriticalErrorListener((cause, message, file) -> {
         logger.debug("Critical IO error: message={}, file={}", message, file, cause);
         criticalError.compareAndSet(null, cause);
      });
   }

   private File largeMessagesDir() {
      return server.getConfiguration().getLargeMessagesLocation();
   }

   private File largeMessageFile(long messageID) {
      return new File(largeMessagesDir(), messageID + ".msg");
   }

   /**
    * Writes a large message file, the way the broker would have left it on disk.
    */
   private void storeLargeMessage(long messageID) throws Exception {
      LargeServerMessageImpl stored = new LargeServerMessageImpl(server.getStorageManager());
      stored.setMessageID(messageID);
      stored.setDurable(true);
      stored.addBytes(new byte[1024]);
      stored.releaseResources(true, false);
      assertTrue(largeMessageFile(messageID).exists());
   }

   /**
    * A large message as it looks after being reloaded from the journal or from a page: it knows its ID, but it has
    * no file handle yet.
    */
   private LargeServerMessageImpl reloadedLargeMessage(long messageID) {
      LargeServerMessageImpl reloaded = new LargeServerMessageImpl(server.getStorageManager());
      reloaded.setMessageID(messageID);
      reloaded.setDurable(true);
      return reloaded;
   }

   /**
    * Waits for what this thread left pending on the storage. A critical error stops the broker, which may leave the
    * wait unanswered: the result is not asserted here, as {@link #assertNoCriticalError()} reports that case better.
    */
   private void waitForPendingOperations() throws Exception {
      boolean completed = server.getStorageManager().getContext().waitCompletion(5000);
      logger.debug("pending operations completed={}", completed);
   }

   private void assertNoCriticalError() {
      Throwable error = criticalError.get();
      if (error != null) {
         StringWriter trace = new StringWriter();
         error.printStackTrace(new PrintWriter(trace));
         assertNull(error, "The broker raised a critical IO error while deleting a large message:\n" + trace);
      }
      assertTrue(server.isStarted());
   }

   @Test
   public void testDeleteWhenFileIsAlreadyGone() throws Exception {
      final long messageID = 1001;
      storeLargeMessage(messageID);
      LargeServerMessageImpl message = reloadedLargeMessage(messageID);

      assertTrue(largeMessageFile(messageID).delete());

      // the file is removed by a task that needs the read lock: holding the write lock shows what the delete leaves
      // on the folder before that task runs
      server.getStorageManager().writeLock();
      try {
         message.deleteFile();
         assertFalse(largeMessageFile(messageID).exists(), "Deleting a large message whose file was gone created the file again");
      } finally {
         server.getStorageManager().writeUnlock();
      }

      waitForPendingOperations();
      Wait.assertFalse(largeMessageFile(messageID)::exists, 5000, 10);
      assertNoCriticalError();
   }

   @Test
   public void testDeleteWhenFileCannotBeCreated() throws Exception {
      final long messageID = 1003;
      storeLargeMessage(messageID);
      LargeServerMessageImpl message = reloadedLargeMessage(messageID);

      // without its folder the file is gone, and it cannot be created again either
      assertTrue(FileUtil.deleteDirectory(largeMessagesDir()));
      assertFalse(largeMessagesDir().exists());

      message.deleteFile();

      waitForPendingOperations();
      assertNoCriticalError();
   }

   @Test
   public void testPurgeQueueWhenFileIsAlreadyGone() throws Exception {
      purgeQueueAfterLosingLargeMessage(false);
   }

   @Test
   public void testPurgeQueueWhenFileCannotBeCreated() throws Exception {
      purgeQueueAfterLosingLargeMessage(true);
   }

   private void purgeQueueAfterLosingLargeMessage(boolean removeFolder) throws Exception {
      server.createQueue(QueueConfiguration.of(QUEUE).setRoutingType(RoutingType.ANYCAST));

      ServerLocator locator = createInVMNonHALocator();
      ClientSessionFactory sf = createSessionFactory(locator);
      try (ClientSession session = sf.createSession(false, true, true)) {
         ClientProducer producer = session.createProducer(QUEUE);
         ClientMessage clientMessage = session.createMessage(true);
         clientMessage.setBodyInputStream(createFakeLargeStream(2 * ActiveMQClient.DEFAULT_MIN_LARGE_MESSAGE_SIZE));
         producer.send(clientMessage);
      }
      sf.close();
      locator.close();

      // after a restart the message is known to the broker by its journal record alone
      server.stop();
      server.start();
      watchCriticalErrors();

      Queue queue = server.locateQueue(QUEUE);
      assertNotNull(queue);
      Wait.assertEquals(1L, queue::getMessageCount, 5000, 10);

      File[] files = largeMessagesDir().listFiles((dir, name) -> name.endsWith(".msg"));
      assertNotNull(files);
      assertEquals(1, files.length);

      if (removeFolder) {
         assertTrue(FileUtil.deleteDirectory(largeMessagesDir()));
         assertFalse(largeMessagesDir().exists());
      } else {
         assertTrue(files[0].delete());
      }

      assertEquals(1, queue.deleteAllReferences());

      // the file of the message is deleted after the commit, by the operations this waits for
      waitForPendingOperations();
      assertNoCriticalError();
      Wait.assertEquals(0L, queue::getMessageCount, 5000, 10);
   }
}
