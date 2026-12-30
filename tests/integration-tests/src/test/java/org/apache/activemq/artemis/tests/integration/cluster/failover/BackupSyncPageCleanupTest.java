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
package org.apache.activemq.artemis.tests.integration.cluster.failover;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.apache.activemq.artemis.api.core.QueueConfiguration;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.api.core.TransportConfiguration;
import org.apache.activemq.artemis.api.core.client.ClientConsumer;
import org.apache.activemq.artemis.api.core.client.ClientMessage;
import org.apache.activemq.artemis.api.core.client.ClientProducer;
import org.apache.activemq.artemis.api.core.client.ClientSession;
import org.apache.activemq.artemis.core.client.impl.ClientSessionFactoryInternal;
import org.apache.activemq.artemis.core.client.impl.ServerLocatorInternal;
import org.apache.activemq.artemis.core.config.Configuration;
import org.apache.activemq.artemis.core.config.impl.SecurityConfiguration;
import org.apache.activemq.artemis.core.paging.PagingStore;
import org.apache.activemq.artemis.core.paging.PagingStoreFactory;
import org.apache.activemq.artemis.core.paging.cursor.PageCursorProvider;
import org.apache.activemq.artemis.core.paging.cursor.impl.PageCursorProviderImpl;
import org.apache.activemq.artemis.core.paging.impl.Page;
import org.apache.activemq.artemis.core.paging.impl.PagingStoreFactoryNIO;
import org.apache.activemq.artemis.core.paging.impl.PagingStoreImpl;
import org.apache.activemq.artemis.core.persistence.StorageManager;
import org.apache.activemq.artemis.core.replication.ReplicationManager;
import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.core.server.NodeManager;
import org.apache.activemq.artemis.core.server.impl.ActiveMQServerImpl;
import org.apache.activemq.artemis.core.settings.impl.AddressFullMessagePolicy;
import org.apache.activemq.artemis.core.settings.impl.AddressSettings;
import org.apache.activemq.artemis.spi.core.security.ActiveMQJAASSecurityManager;
import org.apache.activemq.artemis.spi.core.security.jaas.InVMLoginModule;
import org.apache.activemq.artemis.tests.integration.cluster.util.BackupSyncDelay;
import org.apache.activemq.artemis.tests.util.TransportConfigurationUtils;
import org.apache.activemq.artemis.tests.util.Wait;
import org.apache.activemq.artemis.utils.actors.ArtemisExecutor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The cleanup of a page store deletes the files of the pages that were consumed, while a backup that arrives is sent
 * the page files of the primary. These two must not meet on the same file: on file systems that do not allow a file
 * being deleted to be opened, or a file being read to be deleted, one of them fails.
 */
public class BackupSyncPageCleanupTest extends FailoverTestBase {

   private static final int BACKUP_WAIT_TIME = 60;

   private static final int MESSAGES = 30;

   private ClientSessionFactoryInternal sessionFactory;

   private BackupSyncDelay syncDelay;

   private final Gate beforeCleanup = new Gate();

   private final Gate beforeDeletingPages = new Gate();

   private final Gate beforeSendingPages = new Gate();

   private final CountDownLatch cleanupDone = new CountDownLatch(1);

   private final Set<Integer> pagesTakenByCleanup = new ConcurrentSkipListSet<>();

   private final Set<Integer> pagesListedBySync = new ConcurrentSkipListSet<>();

   /**
    * Holds whoever passes while it is closed, and tells when someone got there.
    */
   private static final class Gate {

      private final CountDownLatch reached = new CountDownLatch(1);

      private final CountDownLatch opened = new CountDownLatch(1);

      private volatile boolean closed;

      void close() {
         closed = true;
      }

      void open() {
         closed = false;
         opened.countDown();
      }

      void pass() {
         if (closed) {
            reached.countDown();
            try {
               opened.await(1, TimeUnit.MINUTES);
            } catch (InterruptedException e) {
               Thread.currentThread().interrupt();
            }
         }
      }

      void awaitReached() throws InterruptedException {
         assertTrue(reached.await(30, TimeUnit.SECONDS));
      }
   }

   private final class GatedCursorProvider extends PageCursorProviderImpl {

      GatedCursorProvider(PagingStore pagingStore, StorageManager storageManager) {
         super(pagingStore, storageManager);
      }

      @Override
      protected void cleanup() {
         beforeCleanup.pass();
         super.cleanup();
         if (ADDRESS.equals(pagingStore.getAddress())) {
            cleanupDone.countDown();
         }
      }

      @Override
      protected void finishCleanup(List<Page> depagedPages) {
         if (!depagedPages.isEmpty()) {
            depagedPages.forEach(page -> pagesTakenByCleanup.add((int) page.getPageId()));
            beforeDeletingPages.pass();
         }
         super.finishCleanup(depagedPages);
      }
   }

   @Override
   protected ActiveMQServer createInVMFailoverServer(final boolean realFiles,
                                                     final Configuration configuration,
                                                     final NodeManager nodeManager,
                                                     final int id) {
      configuration.setPersistenceEnabled(realFiles);
      ActiveMQJAASSecurityManager securityManager = new ActiveMQJAASSecurityManager(InVMLoginModule.class.getName(), new SecurityConfiguration());
      ActiveMQServer server = addServer(new ActiveMQServerImpl(configuration, ManagementFactory.getPlatformMBeanServer(), securityManager) {
         @Override
         protected NodeManager createNodeManager(final File directory, boolean replicatingBackup) {
            return nodeManager;
         }

         @Override
         protected PagingStoreFactory getPagingStoreFactory() throws Exception {
            PagingStoreFactoryNIO original = (PagingStoreFactoryNIO) super.getPagingStoreFactory();
            return new PagingStoreFactoryNIO(original.getStorageManager(), original.getDirectory(), original.getSyncTimeout(), getScheduledPool(), original.getExecutorFactory(), original.isSyncNonTransactional(), original.getCritialErrorListener()) {
               @Override
               public PageCursorProvider newCursorProvider(PagingStore store,
                                                           StorageManager storageManager,
                                                           AddressSettings addressSettings,
                                                           ArtemisExecutor executor) {
                  return new GatedCursorProvider(store, storageManager);
               }

               @Override
               public synchronized PagingStore newStore(final SimpleString address, final AddressSettings settings) {
                  return new PagingStoreImpl(address, getScheduledPool(), getSyncTimeout(), getPagingManager(), getStorageManager(), null, this, address, settings, getExecutorFactory().getExecutor().setFair(true), isSyncNonTransactional()) {
                     @Override
                     public void sendPages(ReplicationManager replicator, Collection<Integer> pageIds) throws Exception {
                        if (!pageIds.isEmpty()) {
                           pagesListedBySync.addAll(pageIds);
                           beforeSendingPages.pass();
                        }
                        super.sendPages(replicator, pageIds);
                     }
                  };
               }
            };
         }
      });
      server.setIdentity("Server " + id);
      server.getAddressSettingsRepository().addMatch("#", new AddressSettings().setMaxSizeBytes(PAGE_MAX).setPageSizeBytes(PAGE_SIZE).setAddressFullMessagePolicy(AddressFullMessagePolicy.PAGE).setMaxReadPageBytes(-1));
      return server;
   }

   @Override
   protected void createConfigs() throws Exception {
      createReplicatedConfigs();
   }

   @Override
   protected TransportConfiguration getAcceptorTransportConfiguration(boolean primary) {
      return TransportConfigurationUtils.getInVMAcceptor(primary);
   }

   @Override
   protected TransportConfiguration getConnectorTransportConfiguration(boolean primary) {
      return TransportConfigurationUtils.getInVMConnector(primary);
   }

   @Override
   @BeforeEach
   public void setUp() throws Exception {
      startBackupServer = false;
      super.setUp();
      ServerLocatorInternal locator = (ServerLocatorInternal) getServerLocator().setBlockOnNonDurableSend(true).setBlockOnDurableSend(true).setReconnectAttempts(15).setRetryInterval(200);
      sessionFactory = createSessionFactoryAndWaitForTopology(locator, 1);
      syncDelay = new BackupSyncDelay(backupServer, primaryServer);
   }

   @Override
   @AfterEach
   public void tearDown() throws Exception {
      beforeCleanup.open();
      beforeDeletingPages.open();
      beforeSendingPages.open();
      super.tearDown();
   }

   private Set<Integer> pageFiles(ActiveMQServer server) throws Exception {
      Set<Integer> ids = new TreeSet<>();
      File pagingDirectory = server.getConfiguration().getPagingLocation();
      if (pagingDirectory.exists()) {
         try (Stream<Path> files = Files.walk(pagingDirectory.toPath())) {
            files.map(file -> file.getFileName().toString()).filter(name -> name.endsWith(".page")).forEach(name -> ids.add(Integer.parseInt(name.substring(0, name.indexOf('.')))));
         }
      }
      return ids;
   }

   /**
    * Leaves the address with pages whose messages were all consumed, which is what the cleanup deletes. The cleanup
    * is disabled on the returned store, for the test to say when it runs.
    */
   private PagingStore sendAndConsumePagedMessages() throws Exception {
      try (ClientSession session = sessionFactory.createSession(true, true, 0)) {
         session.createQueue(QueueConfiguration.of(ADDRESS));
         PagingStore store = primaryServer.getServer().getPagingManager().getPageStore(ADDRESS);
         assertNotNull(store);
         store.disableCleanup();

         try (ClientProducer producer = session.createProducer(ADDRESS)) {
            for (int i = 0; i < MESSAGES; i++) {
               ClientMessage message = session.createMessage(true);
               message.getBodyBuffer().writeBytes(new byte[PAGE_SIZE / 2]);
               producer.send(message);
            }
         }
         assertTrue(store.isPaging());
         assertTrue(pageFiles(primaryServer.getServer()).size() > 2);

         session.start();
         try (ClientConsumer consumer = session.createConsumer(ADDRESS)) {
            for (int i = 0; i < MESSAGES; i++) {
               ClientMessage message = consumer.receive(5000);
               assertNotNull(message, "message " + i);
               message.acknowledge();
            }
         }
         return store;
      }
   }

   private void startBackupAndWaitForSync() throws Exception {
      syncDelay.deliverUpToDateMsg();
      backupServer.start();
      waitForRemoteBackup(sessionFactory, BACKUP_WAIT_TIME, true, backupServer.getServer());
   }

   private void assertPagesAreDeletedOnBothServers(Set<Integer> pages) throws Exception {
      Wait.assertTrue(() -> Collections.disjoint(pageFiles(primaryServer.getServer()), pages), 10_000);
      Wait.assertTrue(() -> Collections.disjoint(pageFiles(backupServer.getServer()), pages), 10_000);
      assertTrue(primaryServer.getServer().isStarted());
      assertTrue(backupServer.getServer().isStarted());
   }

   /**
    * The cleanup has taken pages out of the store and is about to delete their files when the backup arrives. These
    * pages are not sent to the backup.
    */
   @Test
   public void testPagesBeingDeletedAreNotSynchronized() throws Exception {
      PagingStore store = sendAndConsumePagedMessages();
      beforeDeletingPages.close();
      store.enableCleanup();
      beforeDeletingPages.awaitReached();

      Set<Integer> beingDeleted = new TreeSet<>(pagesTakenByCleanup);
      assertFalse(beingDeleted.isEmpty());
      assertTrue(pageFiles(primaryServer.getServer()).containsAll(beingDeleted));

      startBackupAndWaitForSync();

      assertTrue(pageFiles(primaryServer.getServer()).containsAll(beingDeleted), "the files were not supposed to be deleted yet");
      Set<Integer> sentToBackup = pageFiles(backupServer.getServer());
      sentToBackup.retainAll(beingDeleted);
      assertTrue(sentToBackup.isEmpty(), "pages that are about to be deleted were sent to the backup: " + sentToBackup);

      beforeDeletingPages.open();

      assertPagesAreDeletedOnBothServers(beingDeleted);
   }

   /**
    * A cleanup is already on its way when the backup arrives, and it only gets to look at the pages after the primary
    * has listed the pages it is going to send. It leaves the pages alone until the synchronization is over.
    */
   @Test
   public void testCleanupDoesNotDeletePagesListedForSynchronization() throws Exception {
      PagingStore store = sendAndConsumePagedMessages();
      beforeCleanup.close();
      store.enableCleanup();
      beforeCleanup.awaitReached();

      beforeSendingPages.close();
      syncDelay.deliverUpToDateMsg();
      backupServer.start();
      beforeSendingPages.awaitReached();

      Set<Integer> listed = new TreeSet<>(pagesListedBySync);
      assertFalse(listed.isEmpty());

      beforeCleanup.open();
      assertTrue(cleanupDone.await(30, TimeUnit.SECONDS));

      assertTrue(pagesTakenByCleanup.isEmpty(), "pages were taken to be deleted while they were about to be sent to the backup: " + pagesTakenByCleanup);
      assertTrue(pageFiles(primaryServer.getServer()).containsAll(listed));

      beforeSendingPages.open();
      waitForRemoteBackup(sessionFactory, BACKUP_WAIT_TIME, true, backupServer.getServer());

      // the cleanup is back once the synchronization is over
      assertPagesAreDeletedOnBothServers(listed);
   }
}
