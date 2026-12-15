/*
 * Copyright (c) DozerDB
 * ALL RIGHTS RESERVED.
 *
 * DozerDb is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 */

package org.neo4j.dbms.database;

import static org.neo4j.function.ThrowingAction.executeAll;
import static org.neo4j.kernel.database.NamedDatabaseId.NAMED_SYSTEM_DATABASE_ID;
import static org.neo4j.kernel.database.NamedDatabaseId.SYSTEM_DATABASE_NAME;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.neo4j.dbms.api.DatabaseManagementException;
import org.neo4j.dbms.api.DatabaseNotFoundHelper;
import org.neo4j.dbms.systemgraph.TopologyGraphDbmsModel;
import org.neo4j.kernel.database.NamedDatabaseId;
import org.neo4j.kernel.lifecycle.Lifecycle;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.logging.Log;
import org.neo4j.logging.LogProvider;

/**
 * Manages the lifecycle operations (creation, initialization, starting, and stopping) for multiple
 * databases within a Neo4j instance.
 *
 * <p>This service coordinates the startup and shutdown ordering of databases:</p>
 * <ol>
 *   <li>System database is created and started first via {@link SystemDatabaseStarter}.</li>
 *   <li>Default database is initialized and started via {@link DefaultDatabaseStarter}.</li>
 *   <li>All other databases are registered via {@link AllDatabasesStarter}. ONLINE ones are then started on a
 *       background thread so they do not delay the default database or DBMS startup.</li>
 *   <li>On shutdown, all databases are stopped with the system database stopped last via {@link AllDatabaseStopper}.</li>
 * </ol>
 *
 * @see MultiDatabaseManager
 * @see DatabaseRepository
 */
public final class MultiDatabaseLifecycleService {
    private final DatabaseRepository<StandaloneDatabaseContext> databaseRepository;
    private final String defaultGdbName;

    private final Log log;

    private final MultiDatabaseManager multiDatabaseManager;

    /**
     * Starts ONLINE non-default databases after boot. A single thread keeps starts sequential so they do not
     * compete with each other for memory and IO.
     */
    private final ExecutorService backgroundStarter = Executors.newSingleThreadExecutor(runnable -> {
        final Thread thread = new Thread(runnable, "dozerdb-background-database-start");
        thread.setDaemon(true);
        return thread;
    });

    private volatile boolean shuttingDown;

    /**
     * Constructs a new {@code MultiDatabaseLifecycleService}.
     *
     * @param multiDatabaseManager the manager responsible for create/start/stop/drop operations
     * @param databaseRepository   the repository holding all registered database contexts
     * @param defaultGdbName       the name of the default graph database
     * @param logProvider          the log provider for internal logging
     */
    public MultiDatabaseLifecycleService(
            final MultiDatabaseManager multiDatabaseManager,
            final DatabaseRepository<StandaloneDatabaseContext> databaseRepository,
            final String defaultGdbName,
            final LogProvider logProvider) {
        this.multiDatabaseManager = multiDatabaseManager;
        this.databaseRepository = databaseRepository;
        this.defaultGdbName = defaultGdbName;
        this.log = logProvider.getLog(getClass());
    }

    /**
     * Returns a lifecycle adapter that creates the system database on init and starts it on start.
     *
     * @return a lifecycle for the system database
     */
    public Lifecycle systemDatabaseStarter() {
        return new SystemDatabaseStarter();
    }

    /**
     * Returns a lifecycle adapter that initializes and starts the default database.
     *
     * @return a lifecycle for the default database
     */
    public Lifecycle defaultDatabaseStarter() {
        return new DefaultDatabaseStarter();
    }

    /**
     * Returns a lifecycle adapter that registers all non-system, non-default databases and starts the ONLINE
     * ones in the background. Register it after the default database starter, so the background starts begin
     * only once the default database is up, and after {@link #allDatabaseShutdown()}, so it is stopped first.
     *
     * @return a lifecycle for starting all other databases
     */
    public Lifecycle allDatabaseStarter() {
        return new AllDatabasesStarter();
    }

    /**
     * Returns a lifecycle adapter that stops all databases on shutdown, with the system database stopped last.
     *
     * @return a lifecycle for shutting down all databases
     */
    public Lifecycle allDatabaseShutdown() {
        return new AllDatabaseStopper();
    }

    /**
     * Retrieves the system database context from the repository.
     *
     * @return the system database context
     * @throws org.neo4j.dbms.api.DatabaseNotFoundException if the system database is not registered
     */
    private StandaloneDatabaseContext getSystemDatabaseContext() {
        return databaseRepository
                .getDatabaseContext(NAMED_SYSTEM_DATABASE_ID)
                .orElseThrow(() -> DatabaseNotFoundHelper.databaseNotFound(SYSTEM_DATABASE_NAME));
    }

    /**
     * Retrieves the default database context from the repository, if it exists.
     *
     * @return an Optional containing the default database context, or empty if not yet created
     */
    private java.util.Optional<StandaloneDatabaseContext> getDefaultDatabaseContext() {
        return databaseRepository.getDatabaseContext(defaultGdbName);
    }

    /**
     * Initializes and starts the default database. Called once during startup.
     *
     * @throws DatabaseManagementException if the default database context already exists
     * @throws org.neo4j.dbms.api.DatabaseNotFoundException if the default database ID is not found
     */
    private synchronized void initDefaultDatabase() {
        final var defaultDatabaseId = databaseRepository
                .databaseIdRepository()
                .getByName(defaultGdbName)
                .orElseThrow(() -> DatabaseNotFoundHelper.databaseNotFound(defaultGdbName));
        if (databaseRepository.getDatabaseContext(defaultDatabaseId).isPresent()) {
            throw new DatabaseManagementException(
                    "Default Graph Database Initialization failure. The databaseId with ID: " + defaultDatabaseId
                            + " already exists.");
        }
        final var context = multiDatabaseManager.createDatabase(defaultDatabaseId);
        multiDatabaseManager.startDatabase(context);
    }

    /**
     * Registers all non-system, non-default databases and schedules the ONLINE ones to start in the background.
     *
     * <p>Every database is registered synchronously, so it is visible to {@code SHOW DATABASES} (as not yet online)
     * as soon as the DBMS accepts connections; only the start is deferred. ONLINE databases start in name order so
     * the start sequence is predictable in the logs.</p>
     *
     * <p>Note: In the future, this method should check whether a database is already started
     * before attempting to start it, similar to {@link #initDefaultDatabase()}.</p>
     */
    private synchronized void startOtherDatabases() {
        // --- Register ONLINE databases; start them in the background ---
        final List<StandaloneDatabaseContext> toStart = new ArrayList<>();
        try {
            multiDatabaseManager.listAllNamedDatabaseIds(TopologyGraphDbmsModel.DatabaseStatus.ONLINE).stream()
                    .filter(namedDatabaseId -> !namedDatabaseId.isSystemDatabase()
                            && !namedDatabaseId.name().equals(defaultGdbName))
                    .sorted(Comparator.comparing(NamedDatabaseId::name))
                    .forEach(namedDatabaseId -> toStart.add(multiDatabaseManager.createDatabase(namedDatabaseId)));
        } catch (Exception e) {
            log.error("An error occurred trying to register ONLINE databases.", e);
        }

        // --- Register OFFLINE databases ---
        try {
            multiDatabaseManager
                    .listAllNamedDatabaseIds(TopologyGraphDbmsModel.DatabaseStatus.OFFLINE)
                    .forEach(namedDatabaseId -> {
                        if (!namedDatabaseId.isSystemDatabase()
                                && !namedDatabaseId.name().equals(defaultGdbName)) {
                            multiDatabaseManager.createDatabase(namedDatabaseId);
                        }
                    });
        } catch (Exception e) {
            log.error("An error occurred trying to register OFFLINE databases.", e);
        }

        if (toStart.isEmpty()) {
            return;
        }
        log.info("Starting %d database(s) in the background.", toStart.size());
        backgroundStarter.execute(() -> {
            for (final StandaloneDatabaseContext context : toStart) {
                if (shuttingDown) {
                    log.info("Shutdown requested; skipping the remaining background database starts.");
                    return;
                }
                // Safe alongside a concurrent START DATABASE (Database.start() is synchronized and idempotent).
                multiDatabaseManager.startDatabase(context);
            }
            log.info("Background database start finished.");
        });
    }

    /**
     * Stops scheduling background starts and waits for an in-flight start to finish, so that shutdown
     * never races a database that is still starting.
     */
    private void stopBackgroundStarts() throws InterruptedException {
        shuttingDown = true;
        backgroundStarter.shutdown();
        if (!backgroundStarter.awaitTermination(10, TimeUnit.MINUTES)) {
            log.warn("A background database start did not finish within 10 minutes; continuing shutdown.");
        }
    }

    /**
     * Lifecycle adapter that creates the system database on {@code init} and starts it on {@code start}.
     */
    private class SystemDatabaseStarter extends LifecycleAdapter {
        @Override
        public void init() {
            multiDatabaseManager.createDatabase(NAMED_SYSTEM_DATABASE_ID);
        }

        @Override
        public void start() {
            multiDatabaseManager.startDatabase(getSystemDatabaseContext());
        }
    }

    /**
     * Lifecycle adapter that stops all databases on shutdown.
     *
     * <p>Stops the default database first, then iterates over all remaining non-system,
     * non-default databases, and finally stops the system database last.</p>
     */
    private class AllDatabaseStopper extends LifecycleAdapter {
        @Override
        public void stop() throws Exception {
            // Safety net: AllDatabasesStarter.stop() normally runs first and has already done this.
            stopBackgroundStarts();
            final var standaloneDatabaseContext = getDefaultDatabaseContext();
            standaloneDatabaseContext.ifPresent(multiDatabaseManager::stopDatabase);

            final StandaloneDatabaseContext systemContext = getSystemDatabaseContext();
            multiDatabaseManager.stopDatabase(systemContext);

            // Stop all remaining databases except system and default (already stopped above)
            databaseRepository.registeredDatabases().forEach((namedDatabaseId, databaseContext) -> {
                if (!namedDatabaseId.isSystemDatabase()
                        && !namedDatabaseId.name().equals(defaultGdbName)) {
                    multiDatabaseManager.stopDatabase(databaseContext);
                }
            });

            executeAll(
                    () -> standaloneDatabaseContext.ifPresent(this::throwIfUnableToStop),
                    () -> throwIfUnableToStop(systemContext));
        }

        /**
         * Throws a {@link DatabaseManagementException} if the given context is in a failed state,
         * unless the failure was caused by an {@link UnableToStartDatabaseException} (in which case
         * a compounded stop-failure error would be misleading).
         *
         * @param ctx the database context to check
         * @throws DatabaseManagementException if the context is in a failed state
         */
        private void throwIfUnableToStop(final StandaloneDatabaseContext ctx) {
            if (!ctx.isFailed()) {
                return;
            }

            // If we have not been able to start the database instance, then
            // we do not want to add a compounded error due to not being able
            // to stop the database.
            if (ctx.failureCause() instanceof UnableToStartDatabaseException) {
                return;
            }

            throw new DatabaseManagementException(
                    "Failed to stop " + ctx.database().getNamedDatabaseId().name() + " database.", ctx.failureCause());
        }
    }

    /**
     * Lifecycle adapter that starts all non-system, non-default databases on {@code start}.
     */
    private class AllDatabasesStarter extends LifecycleAdapter {
        @Override
        public void start() {
            startOtherDatabases();
        }

        @Override
        public void stop() throws InterruptedException {
            stopBackgroundStarts();
        }
    }

    /**
     * Lifecycle adapter that initializes and starts the default database on {@code start}.
     */
    private class DefaultDatabaseStarter extends LifecycleAdapter {
        @Override
        public void start() {
            initDefaultDatabase();
        }
    }
}
