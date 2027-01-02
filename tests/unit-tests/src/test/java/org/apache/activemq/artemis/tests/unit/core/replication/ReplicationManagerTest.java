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
package org.apache.activemq.artemis.tests.unit.core.replication;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.core.io.IOCallback;
import org.apache.activemq.artemis.core.persistence.OperationContext;
import org.apache.activemq.artemis.core.persistence.impl.journal.OperationContextImpl;
import org.apache.activemq.artemis.core.protocol.core.Channel;
import org.apache.activemq.artemis.core.protocol.core.CoreRemotingConnection;
import org.apache.activemq.artemis.core.replication.ReplicationManager;
import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.spi.core.remoting.Connection;
import org.apache.activemq.artemis.utils.ExecutorFactory;
import org.apache.activemq.artemis.utils.Wait;
import org.apache.activemq.artemis.utils.actors.OrderedExecutorFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class ReplicationManagerTest {

   private ExecutorService executorService;

   private ExecutorFactory executorFactory;

   private CoreRemotingConnection remotingConnection;

   private Channel channel;

   private ReplicationManager manager;

   @BeforeEach
   public void setUp() throws Exception {
      executorService = Executors.newFixedThreadPool(2);
      executorFactory = new OrderedExecutorFactory(executorService);

      remotingConnection = Mockito.mock(CoreRemotingConnection.class);
      channel = Mockito.mock(Channel.class);
      Mockito.when(remotingConnection.getChannel(Mockito.anyLong(), Mockito.anyInt())).thenReturn(channel);
      Mockito.when(remotingConnection.getTransportConnection()).thenReturn(Mockito.mock(Connection.class));
      Mockito.when(channel.getConnection()).thenReturn(remotingConnection);

      OperationContextImpl.clearContext();
      manager = new ReplicationManager(Mockito.mock(ActiveMQServer.class), remotingConnection, 1000, 1000, executorFactory);
      manager.start();
   }

   @AfterEach
   public void tearDown() throws Exception {
      OperationContextImpl.clearContext();
      manager.stop();
      executorService.shutdownNow();
   }

   /**
    * The connection to the backup fails, and the manager is stopped, while a packet is on its way to be sent: the
    * operation waiting for that packet has to complete, as no reply will ever arrive for it.
    */
   @Test
   public void testPacketSentWhileStoppingIsCompleted() throws Exception {
      CountDownLatch aboutToSend = new CountDownLatch(1);
      CountDownLatch stopped = new CountDownLatch(1);
      Mockito.when(remotingConnection.blockUntilWritable(Mockito.anyLong())).thenAnswer(invocation -> {
         aboutToSend.countDown();
         stopped.await(10, TimeUnit.SECONDS);
         return true;
      });

      OperationContext context = OperationContextImpl.getContext(executorFactory);
      manager.pageClosed(SimpleString.of("store"), 1);

      assertTrue(aboutToSend.await(10, TimeUnit.SECONDS));
      // what the failure listener does when the connection to the backup is lost
      manager.stop();
      stopped.countDown();

      CountDownLatch completed = new CountDownLatch(1);
      context.executeOnCompletion(new IOCallback() {
         @Override
         public void done() {
            completed.countDown();
         }

         @Override
         public void onError(int errorCode, String errorMessage) {
            completed.countDown();
         }
      });

      assertTrue(completed.await(10, TimeUnit.SECONDS), "the operation is waiting for a backup that is gone: " + context);
      assertEquals(0, manager.getActiveTokens().size());
   }

   /**
    * When the broker itself is stopping, the manager is stopped without clearing the tokens, so that clients are not
    * told about operations the backup never received. A packet sent at that moment has to stay pending as well.
    */
   @Test
   public void testPacketSentWhileStoppingWithoutClearingStaysPending() throws Exception {
      CountDownLatch aboutToSend = new CountDownLatch(1);
      CountDownLatch stopped = new CountDownLatch(1);
      Mockito.when(remotingConnection.blockUntilWritable(Mockito.anyLong())).thenAnswer(invocation -> {
         aboutToSend.countDown();
         stopped.await(10, TimeUnit.SECONDS);
         return true;
      });

      OperationContext context = OperationContextImpl.getContext(executorFactory);
      manager.pageClosed(SimpleString.of("store"), 1);

      assertTrue(aboutToSend.await(10, TimeUnit.SECONDS));
      manager.stop(false);
      stopped.countDown();

      CountDownLatch completed = new CountDownLatch(1);
      context.executeOnCompletion(new IOCallback() {
         @Override
         public void done() {
            completed.countDown();
         }

         @Override
         public void onError(int errorCode, String errorMessage) {
            completed.countDown();
         }
      });

      Wait.assertEquals(1, () -> manager.getActiveTokens().size());
      assertFalse(completed.await(100, TimeUnit.MILLISECONDS), "the operation was completed although the tokens were to be kept: " + context);

      manager.clearReplicationTokens();
      assertTrue(completed.await(10, TimeUnit.SECONDS));
   }
}
