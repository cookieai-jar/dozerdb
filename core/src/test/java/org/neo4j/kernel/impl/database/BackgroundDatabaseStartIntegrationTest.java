/*
 * Copyright (c) DozerDB
 * ALL RIGHTS RESERVED.
 *
 * DozerDb is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 */
package org.neo4j.kernel.impl.database;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.kernel.impl.factory.DbmsInfo.ENTERPRISE;

import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.neo4j.configuration.Config;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.dbms.api.DatabaseManagementServiceBuilderImplementation;
import org.neo4j.graphdb.GraphDatabaseService;
import org.neo4j.graphdb.Result;
import org.neo4j.graphdb.Transaction;
import org.neo4j.graphdb.event.DatabaseEventContext;
import org.neo4j.graphdb.event.DatabaseEventListenerAdapter;
import org.neo4j.graphdb.factory.module.GlobalModule;
import org.neo4j.graphdb.factory.module.edition.AbstractEditionModule;
import org.neo4j.graphdb.factory.module.edition.DozerDbEditionModule;
import org.neo4j.kernel.impl.factory.DbmsInfo;

/**
 * Verifies that non-default databases start in the background after a restart: a slow-starting database
 * (standing in for slow crash recovery) must not hold back the DBMS or the default database.
 */
class BackgroundDatabaseStartIntegrationTest {

    private static final String SLOW_DB = "slowdb";

    @TempDir
    Path home;

    @Test
    @Timeout(value = 3, unit = TimeUnit.MINUTES)
    void slowDatabaseDoesNotBlockStartupOrDefaultDatabase() throws Exception {
        // --- First boot: create a secondary database with data, left ONLINE in the system graph ---
        DatabaseManagementService dbms = builder(null).build();
        try {
            execute(dbms.database("system"), "CREATE DATABASE " + SLOW_DB);
            awaitCurrentStatus(dbms, SLOW_DB, "online");
            execute(dbms.database(SLOW_DB), "CREATE (:Marker)");
        } finally {
            dbms.shutdown();
        }

        // --- Second boot: the secondary database's start blocks until released ---
        final BlockingStartListener blocker = new BlockingStartListener(SLOW_DB);
        final CompletableFuture<DatabaseManagementService> boot =
                CompletableFuture.supplyAsync(() -> builder(blocker).build());
        try {
            dbms = boot.get(60, TimeUnit.SECONDS);
            assertThat(blocker.reached.await(60, TimeUnit.SECONDS))
                    .as("slowdb start should have been attempted")
                    .isTrue();

            execute(dbms.database("neo4j"), "RETURN 1");
            assertThat(currentStatus(dbms, SLOW_DB)).isNotEqualTo("online");

            blocker.release.countDown();
            awaitCurrentStatus(dbms, SLOW_DB, "online");
            assertThat(countMarkers(dbms.database(SLOW_DB))).isEqualTo(1L);
        } finally {
            blocker.release.countDown();
            if (boot.isDone() && !boot.isCompletedExceptionally()) {
                boot.get().shutdown();
            }
        }
    }

    @Test
    @Timeout(value = 3, unit = TimeUnit.MINUTES)
    void shutdownWaitsForAnInFlightBackgroundStart() throws Exception {
        DatabaseManagementService dbms = builder(null).build();
        try {
            execute(dbms.database("system"), "CREATE DATABASE " + SLOW_DB);
            awaitCurrentStatus(dbms, SLOW_DB, "online");
        } finally {
            dbms.shutdown();
        }

        final BlockingStartListener blocker = new BlockingStartListener(SLOW_DB);
        final DatabaseManagementService restarted = builder(blocker).build();
        assertThat(blocker.reached.await(60, TimeUnit.SECONDS)).isTrue();

        final CompletableFuture<Void> shutdown = CompletableFuture.runAsync(restarted::shutdown);
        // Shutdown must not complete (or race the start) while slowdb is mid-start.
        Thread.sleep(1_000);
        assertThat(shutdown).isNotDone();

        blocker.release.countDown();
        shutdown.get(60, TimeUnit.SECONDS);
    }

    private DatabaseManagementServiceBuilderImplementation builder(final BlockingStartListener listener) {
        final DatabaseManagementServiceBuilderImplementation builder =
                new DatabaseManagementServiceBuilderImplementation(home) {
                    @Override
                    protected DbmsInfo getDbmsInfo(final Config config) {
                        return ENTERPRISE;
                    }

                    @Override
                    protected Function<GlobalModule, AbstractEditionModule> getEditionFactory(final Config config) {
                        return DozerDbEditionModule::new;
                    }
                };
        if (listener != null) {
            builder.addDatabaseListener(listener);
        }
        return builder;
    }

    /** Blocks the start of one database, inside {@code Database.start()}, until {@link #release} is counted down. */
    private static final class BlockingStartListener extends DatabaseEventListenerAdapter {
        private final String databaseName;
        final CountDownLatch reached = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        BlockingStartListener(final String databaseName) {
            this.databaseName = databaseName;
        }

        @Override
        public void databaseStart(final DatabaseEventContext eventContext) {
            if (databaseName.equals(eventContext.getDatabaseName())) {
                reached.countDown();
                try {
                    release.await(2, TimeUnit.MINUTES);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private static void execute(final GraphDatabaseService db, final String cypher) {
        try (Transaction tx = db.beginTx()) {
            tx.execute(cypher).resultAsString();
            tx.commit();
        }
    }

    private static long countMarkers(final GraphDatabaseService db) {
        try (Transaction tx = db.beginTx()) {
            return (long)
                    tx.execute("MATCH (m:Marker) RETURN count(m) AS c").next().get("c");
        }
    }

    private static String currentStatus(final DatabaseManagementService dbms, final String name) {
        try (Transaction tx = dbms.database("system").beginTx()) {
            final Result result = tx.execute(
                    "SHOW DATABASES YIELD name, currentStatus WHERE name = $name RETURN currentStatus",
                    Map.of("name", name));
            return result.hasNext() ? (String) result.next().get("currentStatus") : null;
        }
    }

    private static void awaitCurrentStatus(final DatabaseManagementService dbms, final String name, final String status)
            throws InterruptedException {
        final long deadline = System.currentTimeMillis() + 60_000;
        String last = null;
        while (System.currentTimeMillis() < deadline) {
            last = currentStatus(dbms, name);
            if (status.equals(last)) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Database '" + name + "' did not reach '" + status + "'; last status: " + last);
    }
}
