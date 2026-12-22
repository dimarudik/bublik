package dev.bublik.core.storage;

import dev.bublik.core.constants.TransferMode;
import dev.bublik.core.model.*;
import dev.bublik.core.service.Source;
import dev.bublik.core.service.StorageService;
import dev.bublik.core.service.Target;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

import static dev.bublik.core.constants.ChunkStatus.*;
import static dev.bublik.core.constants.TransferMode.COPY;
import static dev.bublik.core.constants.TransferMode.UPSERT;
import static dev.bublik.core.util.Utils.getStackTrace;

public abstract class Storage implements StorageService, Wrapper, AutoCloseable, Source, Target {
    private static final System.Logger log = System.getLogger(Storage.class.getName());
    private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);
    protected final AtomicBoolean resourcesClosed = new AtomicBoolean(false);
    private volatile ExecutorService batchService;
    private volatile Thread runnerThread;
    private final String instanceUuid;
//    private final Properties properties;
    protected final boolean clusterMode;
    protected final TransferMode transferMode;

    protected int threadCount;
    private final ConnectionProperty connectionProperty;
    protected Table outboxTable;
    private Map<Table, Table> tables;
    protected boolean isManaged;
    protected int storageMajorVersion;
    protected final boolean ignorePrimaryKeyFailures;
    private boolean isSuccessful;

    protected Storage(Properties properties, ConnectionProperty connectionProperty, boolean clusterMode) {
        this(properties, connectionProperty, null, clusterMode, null);
    }

    protected Storage(Properties properties, ConnectionProperty connectionProperty, boolean clusterMode, TransferMode transferMode) {
        this(properties, connectionProperty, null, clusterMode, transferMode);
    }

    protected Storage(Properties properties,
                      ConnectionProperty connectionProperty,
                      Table outboxTable,
                      boolean clusterMode,
                      TransferMode transferMode) {
//        this.properties = properties;
        this.connectionProperty = connectionProperty;
        this.outboxTable = outboxTable;
        this.clusterMode = clusterMode;
        this.transferMode = transferMode;
        this.instanceUuid = clusterMode ? java.util.UUID.randomUUID().toString() : "";
        this.ignorePrimaryKeyFailures = Boolean.parseBoolean(
                connectionProperty.getToProperty().getProperty("ignorePrimaryKeyFailures", "false"));
    }

    protected Storage(Builder<?, ?> builder) {
//        this.properties = null;
        this.connectionProperty = null;
        this.tables = null;
        this.clusterMode = builder.clusterMode;
        this.instanceUuid = this.clusterMode ? java.util.UUID.randomUUID().toString() : "";
        this.threadCount = builder.threadCount;
        this.outboxTable = builder.outboxTable;
        this.ignorePrimaryKeyFailures = builder.ignorePrimaryKeyFailures;
        this.transferMode = builder.transferMode;
    }

    // Curiously Recurring Template Pattern (CRTP)
    protected static abstract class Builder<C extends Storage, B extends Builder<C, B>> {
        protected int threadCount;
        private Table outboxTable;
        private boolean ignorePrimaryKeyFailures;
        private boolean clusterMode;
        private TransferMode transferMode;

        protected abstract B self();

        public abstract C build();

        public B threadCount(int threadCount) {
            this.threadCount = threadCount;
            return self();
        }

        public B outboxTable(Table outboxTable) {
            this.outboxTable = outboxTable;
            return self();
        }

        public B ignorePrimaryKeyFailures(boolean ignorePrimaryKeyFailures) {
            this.ignorePrimaryKeyFailures = ignorePrimaryKeyFailures;
            return self();
        }

        public B clusterMode(boolean clusterMode) {
            this.clusterMode = clusterMode;
            return self();
        }

        public B transferMode(TransferMode transferMode) {
            this.transferMode = transferMode;
            return self();
        }

        protected void validate() {
        }
    }

    public Map<Table, Table> getTables() {
        return tables;
    }

    public void setTables(Map<Table, Table> tables) {
        this.tables = tables;
    }

    public ConnectionProperty getConnectionProperty() {
        return connectionProperty;
    }

    public int getThreadCount() {
        return threadCount;
    }

    public Table getOutboxTable() {
        return outboxTable;
    }

    public void setOutboxTable(Table outboxTable) {
        this.outboxTable = outboxTable;
    }

    @Override
    public void start(Storage targetStorage, List<Config> cfgs, int rows) throws SQLException {
        start(targetStorage, cfgs, rows, COPY);
    }

    @Override
    public void start(Storage targetStorage, List<Config> cfgs, int rows, TransferMode mode) throws SQLException {
        int errorCounter = 0;
        int transientBatchErrors = 0;
        int limitChunkRetries = 0;
        this.runnerThread = Thread.currentThread();
        List<Config> configs = copyConfigs(cfgs);

        if (getOutboxTable() == null || getOutboxTable().getTableName() == null) {
            setOutboxTable(getDefaultSourceOutboxTable());
            log.log(System.Logger.Level.INFO, "Chunk table is not set. Using default name: {0}", getOutboxTable().tableToString());
        }
        if (targetStorage.getOutboxTable() == null || targetStorage.getOutboxTable().getTableName() == null) {
            targetStorage.setOutboxTable(targetStorage.getDefaultTargetOutboxTable());
            log.log(System.Logger.Level.INFO, "Outbox table is not set. Using default name: {0}", targetStorage.getOutboxTable().tableToString());
        }
        getAnchorPoint();
        if (rows > 0) {
            if (!clusterMode) {
                initInfrastructure(targetStorage, configs, rows);
            } else {
                long lockId = Math.abs((long) (configs.getFirst().fromTaskName() + getOutboxTable().getTableName()).hashCode());
                waitOrInitializeCluster(targetStorage, configs, rows, lockId);
            }
        }

        printVersion(targetStorage);
        Throwable lastSubmittedException = null;
        List<TableMigrationContext> migrationContexts = getTableMigrationContexts(configs, targetStorage);

        getSnapshot();
        try {
            do {
                if (shutdownRequested.get()) {
                    break;
                }
                List<Chunk<?, ?, ?, ?>> chunks;
                try {
                    chunks = getChunkList(migrationContexts, targetStorage);
                } catch (SQLException e) {
                    if ("42P01".equals(e.getSQLState()) || e.getErrorCode() == 942) {
                        break;
                    }
                    try {
                        Thread.sleep(1_000);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(ie);
                    }
                    continue;
                }
                // проверяем, что в очереди нет чанков для обработки и все чанки уже обработаны
                log.log(System.Logger.Level.INFO, "CHUNKS: {0}", chunks.size());
                if (clusterMode) {
                    if (chunks.isEmpty()) {
                        if (ignorePrimaryKeyFailures && isMigrationFinished()) {
                            break;
                        }
                        if (!isMigrationFullyFinished()) {
                            if (limitChunkRetries > 70) {
                                log.log(System.Logger.Level.ERROR, "CRITICAL: Cluster deadlock detected! Coordinated workers vanished or got stuck.");
                                break;
                            }
                            log.log(System.Logger.Level.INFO, "No unassigned chunks, but cluster is still running. Waiting for ghost tasks...");
                            try {
                                Thread.sleep(1200);
                            } catch (InterruptedException ie) {
                                Thread.currentThread().interrupt();
                                throw new RuntimeException(ie);
                            }
                            limitChunkRetries++;
                            continue;
                        }
                        log.log(System.Logger.Level.INFO, "All chunks are processed");
                        break;
                    }
                } else {
                    if (chunks.isEmpty()) break;
                }
                limitChunkRetries = 0;
                ExecutorService currentBatchService = Executors.newFixedThreadPool(threadCount);
                this.batchService = currentBatchService;
                List<Callable<Chunk<?, ?, ?, ?>>> tasks = new ArrayList<>();

                for (Chunk<?, ?, ?, ?> chunk : chunks) {
                    tasks.add(() -> {
                        if (shutdownRequested.get() || Thread.currentThread().isInterrupted()) {
                            throw new InterruptedException("Shutdown requested before chunk start");
                        }
                        try {
                            return chunk.allStages(mode, getOutboxTable());
                        } catch (Exception e) {
                            if (shutdownRequested.get() || Thread.currentThread().isInterrupted()) {
                                if (this instanceof JDBCStorage && chunk.getSourceSession() != null) {
                                    try {
                                        chunk.getSourceSession().close();
                                    } catch (Exception ignored) {
                                    }
                                }
                                if (targetStorage instanceof JDBCStorage && chunk.getTargetSession() != null) {
                                    try {
                                        chunk.getTargetSession().close();
                                    } catch (Exception ignored) {
                                    }
                                }
                                throw new RuntimeException("ChunkId = " + chunk.getId() + " interrupted by shutdown signal", e);
                            }

                            Throwable rootCause = e;
                            while (rootCause.getCause() != null && !(rootCause instanceof SQLException)) {
                                rootCause = rootCause.getCause();
                            }

                            // Обрабатываем ошибку, если чанк уже перелит
                            String cleanOutboxName = targetStorage.getOutboxTable().getTableName().replace("\"", "").toLowerCase();
                            String outboxPkConstraint = "\"" + cleanOutboxName + "_pkey\"";
                            if (rootCause instanceof SQLException sqlEx
                                    && "23505".equals(sqlEx.getSQLState())
                                    && sqlEx.getMessage() != null
                                    && (sqlEx.getMessage().contains("Chunk has already been copied")
                                    || sqlEx.getMessage().toLowerCase().contains(outboxPkConstraint))) {
                                log.log(System.Logger.Level.WARNING,
                                        "The chunk has already been copied. Chunk ID: {0}", chunk.getId());

                                try {
                                    chunk.interStageSaveChunkStatus(PROCESSED, false, null, null, getOutboxTable().tableToString());
                                } catch (SQLException ignored) {
                                }

                                if (this instanceof JDBCStorage) {
                                    try {
                                        chunk.getSourceSession().close();
                                    } catch (SQLException ignored) {
                                    }
                                }
                                if (targetStorage instanceof JDBCStorage) {
                                    try {
                                        chunk.getTargetSession().close();
                                    } catch (SQLException ignored) {
                                    }
                                }

                                return chunk;
                            }

                            if (isTransientDatabaseError(rootCause)) {
//                                log.log(System.Logger.Level.ERROR, "Transient error occurred. Chunk: {0}", chunk.getId(), e);
                                if (rootCause instanceof SQLException sqlEx) {
                                    log.log(System.Logger.Level.ERROR, "Transient error occurred. ChunkId = {0} {1}.{2} failed SQLState: {3}",
                                            chunk.getId(),
                                            chunk.getT2t().sourceTable().getSchemaName(),
                                            chunk.getT2t().sourceTable().getTableName(),
                                            sqlEx.getSQLState(), e);
                                }
                                try {
                                    chunk.interStageSaveChunkStatus(UNASSIGNED, false, null, null, getOutboxTable().tableToString());
                                } catch (SQLException ignored) {
                                }
                                if (this instanceof JDBCStorage && chunk.getSourceSession() != null) {
                                    try {
                                        chunk.getSourceSession().close();
                                    } catch (SQLException ignored) {
                                    }
                                }
                                if (targetStorage instanceof JDBCStorage && chunk.getTargetSession() != null) {
                                    try {
                                        chunk.getTargetSession().close();
                                    } catch (SQLException ignored) {
                                    }
                                }
                                throw new RuntimeException("Transient DB error on ChunkId = " + chunk.getId(), e);
                            }

                            // Подавляем ошибку для первичных ключей, если ignorePrimaryKeyFailures = true
                            if (rootCause instanceof SQLException sqlEx
                                    && "23505".equals(sqlEx.getSQLState())
                                    && sqlEx.getMessage() != null
                                    && sqlEx.getMessage().contains("duplicate key value violates unique constraint")
                                    && targetStorage.ignorePrimaryKeyFailures) {
                                log.log(System.Logger.Level.WARNING,
                                        "Duplicate key violation suppressed. Chunk ID: {0} {1}",
                                        chunk.getId(), sqlEx.getMessage());

                                try {
                                    chunk.interStageSaveChunkStatus(PROCESSED_WITH_ERROR, false, null,
                                            getStackTrace(e), getOutboxTable().tableToString());
                                } catch (SQLException ex) {
                                    log.log(System.Logger.Level.ERROR, "Error while saving chunk status: {0}", PROCESSED_WITH_ERROR);
                                }

                                if (this instanceof JDBCStorage) {
                                    try {
                                        chunk.getSourceSession().close();
                                    } catch (SQLException ignored) {
                                    }
                                }
                                if (targetStorage instanceof JDBCStorage) {
                                    try {
                                        chunk.getTargetSession().close();
                                    } catch (SQLException ignored) {
                                    }
                                }

                                return chunk;
                            }

                            if (rootCause instanceof SQLException sqlEx) {
                                log.log(System.Logger.Level.ERROR, "ChunkId = {0} {1}.{2} failed SQLState: {3}", chunk.getId(),
                                        chunk.getT2t().sourceTable().getSchemaName(),
                                        chunk.getT2t().sourceTable().getTableName(),
                                        sqlEx.getSQLState(), e);
                            } else {
                                log.log(System.Logger.Level.ERROR, "ChunkId = {0} {1}.{2} ", chunk.getId(),
                                        chunk.getT2t().sourceTable().getSchemaName(),
                                        chunk.getT2t().sourceTable().getTableName(), e);
                            }
                            try {
                                chunk.interStageSaveChunkStatus(PROCESSED_WITH_ERROR, false, null,
                                        getStackTrace(e), getOutboxTable().tableToString());
                            } catch (SQLException ex) {
                                log.log(System.Logger.Level.ERROR,
                                        "Error while saving error info for chunk {0}", chunk.getId(), ex);
                            }
                            if (this instanceof JDBCStorage) {
                                try {
                                    (chunk.getSourceSession()).close();
                                    log.log(System.Logger.Level.WARNING, "Source session has been closed due to error");
                                } catch (SQLException ex) {
                                    log.log(System.Logger.Level.ERROR,
                                            "Error while closing source session. ChunkId = {0} {1}.{2} {3}",
                                            chunk.getId(), chunk.getT2t().sourceTable().getSchemaName(),
                                            chunk.getT2t().sourceTable().getTableName(), getStackTrace(ex));
                                }
                            }
                            if (targetStorage instanceof JDBCStorage) {
                                try {
                                    (chunk.getTargetSession()).close();
                                    log.log(System.Logger.Level.WARNING, "Target session has been closed due to error");
                                } catch (SQLException ex) {
                                    log.log(System.Logger.Level.ERROR,
                                            "Error while closing target session. ChunkId = {0} {1}.{2} {3}",
                                            chunk.getId(), chunk.getT2t().sourceTable().getSchemaName(),
                                            chunk.getT2t().sourceTable().getTableName(), getStackTrace(ex));
                                }
                            }
                            throw new RuntimeException("ChunkId = " + chunk.getId() + " " + e.getMessage(), e);
                        }
                    });
                }

                boolean hasFatalErrors = false;
                boolean hasTransientErrors = false;
                try {
                    List<Future<Chunk<?, ?, ?, ?>>> futures = currentBatchService.invokeAll(tasks);
                    for (Future<Chunk<?, ?, ?, ?>> future : futures) {
                        try {
                            Chunk<?, ?, ?, ?> chunk = future.get();
                        } catch (Exception e) {
//                            log.log(System.Logger.Level.ERROR, "Error while processing chunk", e);
                            if (shutdownRequested.get()) {
                                break;
                            }
                            Throwable cause = (e.getCause() != null) ? e.getCause() : e;
                            lastSubmittedException = cause;
                            if (isTransientDatabaseError(cause)) {
                                hasTransientErrors = true;
                            } else {
                                hasFatalErrors = true;
                                errorCounter++;
                            }
                        }
                    }
                } catch (InterruptedException e) {
                    currentBatchService.shutdownNow();
                    Thread.currentThread().interrupt();
                    if (shutdownRequested.get()) {
                        break;
                    }
                    log.log(System.Logger.Level.ERROR, "Migration thread was interrupted", e);
                    throw new RuntimeException(e);
                } finally {
                    this.batchService = null;
                    if (shutdownRequested.get()) {
                        currentBatchService.shutdownNow();
                        try {
                            currentBatchService.awaitTermination(3, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    } else {
                        currentBatchService.shutdown();
                        try {
                            if (!currentBatchService.awaitTermination(5, TimeUnit.MINUTES)) {
                                currentBatchService.shutdownNow();
                            }
                        } catch (InterruptedException e) {
                            currentBatchService.shutdownNow();
                            Thread.currentThread().interrupt();
                        }
                    }
                }

                if (shutdownRequested.get()) {
                    break;
                }

                if (hasFatalErrors) {
                    if (errorCounter > (threadCount * 2)) {
                        log.log(System.Logger.Level.ERROR,
                                "Critical error threshold reached ({0}/{1}). Finishing pipeline...",
                                errorCounter, threadCount * 2, lastSubmittedException);
                        setSuccessful(false);
                        throw new RuntimeException("Unrecoverable error in migration pipeline " + getInstanceUuid(),
                                lastSubmittedException);
                    } else {
                        log.log(System.Logger.Level.WARNING,
                                "Batch execution had fatal errors. Total accumulated errors: {0}. Proceeding to next batch... {1}",
                                errorCounter, getInstanceUuid());
                    }
                } else if (hasTransientErrors) {
                    transientBatchErrors++;
                    if (transientBatchErrors > 20) {
                        log.log(System.Logger.Level.ERROR,
                                "Database failover timeout exceeded after {0} batch retries {1}.",
                                transientBatchErrors, getInstanceUuid());
                        setSuccessful(false);
                        throw new RuntimeException("Unrecoverable database connection loss", lastSubmittedException);
                    }
                    log.log(System.Logger.Level.WARNING,
                            "Transient DB failover error in batch (attempt {0}/20). Waiting 1.5s ...", transientBatchErrors);
                    try {
                        Thread.sleep(1_500);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        if (shutdownRequested.get()) {
                            break;
                        }
                        throw new RuntimeException(ie);                    }
                } else {
                    errorCounter = 0;
                    transientBatchErrors = 0;
                }

                if (shutdownRequested.get()) {
                    break;
                }
                tasks.clear();
                chunks.clear();
                printMemInfo();
                printChunkStatus();
            } while (true);

            if (shutdownRequested.get()) {
                setSuccessful(false);
                return;
            }

            if (!clusterMode) {
                finalizeMigration(targetStorage, configs, mode);
            } else {
                long cleanupLockId = Math.abs((long) (configs.getFirst().fromTaskName() + getOutboxTable().getTableName()).hashCode() + 999);
                Connection cleanupLockConn = acquireDistributedLock(cleanupLockId);
                try {
                    finalizeMigration(targetStorage, configs, mode);
                } finally {
                    releaseDistributedLock(cleanupLockConn, cleanupLockId);
                }
            }

        } finally {
            this.runnerThread = null;
        }
    }

    private boolean isTransientDatabaseError(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof SQLException sqlEx) {
                String state = sqlEx.getSQLState();
                if (state != null && (state.startsWith("08")       // Connection Exception
                        || "57P01".equals(state)                   // admin_shutdown
                        || "57P02".equals(state)                   // crash_recovery
                        || "57P03".equals(state)                   // cannot_connect_now (starting up)
                        || "57P04".equals(state)                   // database_dropped / shutting down
                        || "25006".equals(state)                   // read_only_sql_transaction (реплика ещё промоутится)
                        || "40P01".equals(state))) {               // deadlock_detected при массовом угоне чанков
                    return true;
                }
                String msg = sqlEx.getMessage();
                if (msg != null && (msg.contains("Connection is closed")
                        || msg.contains("Connection is not available")
                        || msg.contains("terminating connection")
                        || msg.contains("targetServerType: primary")
                        || msg.contains("read-only transaction")
                        || msg.contains("database system is starting up")
                        || msg.contains("database system is shutting down"))) {
                    return true;
                }
            }
            current = current.getCause();
        }
        return false;
    }

    private void waitOrInitializeCluster(Storage targetStorage, List<Config> configs, int rows, long lockId) throws SQLException {
        int attempts = 0;
        while (attempts < 120) {
            // 1. Сначала проверяем, не завершил ли лидер уже инициализацию и нарезку чанков
            if (isInfrastructureReady(targetStorage, configs)) {
                log.log(System.Logger.Level.INFO, "Infrastructure and chunks are verified and ready. Proceeding to migration.");
                return;
            }

            // 2. Если инфраструктура еще не готова — пробуем стать лидером (или перехватить лидерство, если прошлый лидер упал!)
            try {
                Connection lockConnection = tryDistributedLock(lockId);
                if (lockConnection != null) {
                    try {
                        if (!isInfrastructureReady(targetStorage, configs)) {
                            log.log(System.Logger.Level.INFO, "Winner is {0}. Starting initialization... {1}",
                                    getInstanceUuid(), getPodName());
                            initInfrastructure(targetStorage, configs, rows);
                        }
                        return;
                    } finally {
                        releaseDistributedLock(lockConnection, lockId);
                    }
                }
            } catch (SQLException e) {
                if (!isTransientDatabaseError(e)) {
                    throw e; // Фатальную ошибку (например, нет прав или неверный SQL) пробрасываем сразу
                }
                log.log(System.Logger.Level.WARNING,
                        "Transient DB error during cluster initialization (attempt {0}/120): {1}. Retrying...",
                        attempts + 1, e.getMessage());
            }

            // 3. Лидер жив и работает — ждем 500 мс
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Infrastructure readiness polling interrupted", e);
            }
            attempts++;
        }
        throw new RuntimeException("Timeout exceeded for table creation by the Cluster Leader (1 min)!");
    }

    private void initInfrastructure(Storage targetStorage, List<Config> configs, int rows) throws SQLException {
        preChecks(configs);
        createChunkTable(configs, rows);
        fulfillChunks(configs, false, rows);
        if (targetStorage instanceof JDBCStorage) {
            targetStorage.createGlobalOutbox();
        }
    }

    private boolean isInfrastructureReady(Storage targetStorage, List<Config> configs) {
        String taskName = configs.getFirst().fromTaskName();
        String checkChunksSql = "SELECT 1 FROM " + getOutboxTable().tableToString() + " WHERE task_name = ? LIMIT 1";

        try (Connection sourceConnection = getPoolConnection()) {
            // 1. Проверяем, что таблица чанков создана и лидер уже закоммитил в неё нарезанные чанки
            if (!getOutboxTable().exists(sourceConnection)) {
                return false;
            }
            try (PreparedStatement ps = sourceConnection.prepareStatement(checkChunksSql)) {
                ps.setString(1, taskName);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return false;
                    }
                }
            }

            // 2. Если приемник — JDBC, проверяем наличие таблицы outbox на целевой стороне
            if (targetStorage instanceof JDBCStorage) {
                try (Connection targetConnection = targetStorage.getPoolConnection()) {
                    if (!targetStorage.getOutboxTable().exists(targetConnection)) {
                        return false;
                    }
                }
            }

            return true;
        } catch (Exception e) {
            // Если таблица еще не создана или транзакция не завершена — возвращаем false для продолжения ожидания
            return false;
        }
    }


    private void finalizeMigration(Storage targetStorage, List<Config> configs, TransferMode mode) throws SQLException {
        if (isMigrationFullyFinished()) {
            log.log(System.Logger.Level.INFO,
                    "Pod {0} confirmed cluster completion. Dropping metadata tables...", getPodName());
            dropChunkTable(configs);
            if (targetStorage instanceof JDBCStorage) {
                targetStorage.dropOutboxTable(false);
            }
            log.log(System.Logger.Level.INFO, "Infrastructure cleanup finished successfully.");
            setSuccessful(true);
            printFinalizeInfo(mode);
        } else if (ignorePrimaryKeyFailures && isMigrationFinished()) {
            setSuccessful(!hasFailures());
            printFinalizeInfo(mode);
        } else {
            log.log(System.Logger.Level.WARNING,
                    "Other pods are still processing chunks. Pod {0} skips table deletion.", getPodName());
        }
    }


    private String getPodName() {
        String podName = System.getenv("HOSTNAME");
        return podName != null ? podName : "standalone-pod";
    }


    @Override
    public void printChunkStatus() {

    }

    private List<TableMigrationContext> getTableMigrationContexts(List<Config> configs, Storage targetStorage) throws SQLException {
        List<TableMigrationContext> migrationContexts = new ArrayList<>();
        for (Config config : configs) {
            Table sourceTable = this.configToTable(config.fromSchemaName(), config.fromTableName());
            Table targetTable = targetStorage.configToTable(config.toSchemaName(), config.toTableName());

            this.enrichTable(sourceTable);
            targetStorage.enrichTable(sourceTable, targetTable);

            List<Column2Column> c2c = getColumn2Column(sourceTable, targetTable, config);
            Table2Table t2t = getTable2Table(sourceTable, targetTable, c2c, config);

            String chunkLookupSql = buildStartEndOfChunk(config, sourceTable);
            log.log(System.Logger.Level.INFO, "Chunk lookup SQL: {0}", chunkLookupSql);
            String fetchQuery = buildFetchStatement(config, t2t);
            String orderByClause = targetTable.buildOrderBy(config);
            log.log(System.Logger.Level.INFO,"Fetch query for table {0}.{1}: {2} {3}",
                    t2t.sourceTable().getSchemaName(), t2t.sourceTable().getTableName(), fetchQuery, orderByClause);

            migrationContexts.add(new TableMigrationContext(config, t2t, chunkLookupSql, fetchQuery, orderByClause));
        }
        return migrationContexts;
    }

    private void printMemInfo() {
        Runtime runtime = Runtime.getRuntime();
        long byteToMb = 1024L * 1024L;
        long maxMemory = runtime.maxMemory();
        long totalMemory = runtime.totalMemory();
        long freeMemory = runtime.freeMemory();
        long usedMemory = totalMemory - freeMemory;
        log.log(System.Logger.Level.INFO, "=================== MEMORY INFO =========================");
        log.log(System.Logger.Level.INFO, "Max Heap Size (-Xmx):   {0} MB", maxMemory == Long.MAX_VALUE ? "Unlimited" : String.valueOf(maxMemory / byteToMb));
        log.log(System.Logger.Level.INFO, "Allocated Heap Size:    {0} MB", String.valueOf(totalMemory / byteToMb));
        log.log(System.Logger.Level.INFO, "Used Heap Memory:       {0} MB", String.valueOf(usedMemory / byteToMb));
        log.log(System.Logger.Level.INFO, "Free Heap Memory:       {0} MB", String.valueOf((maxMemory - usedMemory) / byteToMb));
        log.log(System.Logger.Level.INFO, "==========================================================");
    }

    public Column columnFromAvro(Map<String, Object> avroSchema, String avroFieldName, int position) {
        if (avroSchema == null || !avroSchema.containsKey("fields")) {
            throw new IllegalArgumentException("Invalid avroSchema structure: 'fields' block not found.");
        }

        List<Map<String, Object>> fields = (List<Map<String, Object>>) avroSchema.get("fields");

        Map<String, Object> avroField = fields.stream()
                .filter(f -> avroFieldName.equalsIgnoreCase(String.valueOf(f.get("name"))))
                .findFirst()
                .orElseThrow(() -> new RuntimeException("Field '" + avroFieldName + "' not found in avroSchema configuration"));

        Object typeObj = avroField.get("type");
        String columnType = "string";
        int isNullable = 1;

        if (typeObj instanceof List) {
            List<?> typeList = (List<?>) typeObj;
            isNullable = typeList.contains("null") ? 1 : 0;

            columnType = typeList.stream()
                    .map(String::valueOf)
                    .filter(t -> !"null".equalsIgnoreCase(t))
                    .findFirst()
                    .orElse("string");
        } else if (typeObj instanceof String) {
            columnType = (String) typeObj;
            isNullable = "null".equalsIgnoreCase(columnType) ? 1 : 0;
        }

        Object defaultObj = avroField.get("default");
        String defaultValue = (defaultObj != null) ? defaultObj.toString() : null;

        int dataType = java.sql.Types.VARCHAR; // Дефолт
        dataType = switch (columnType.toLowerCase()) {
            case "int" -> java.sql.Types.INTEGER;
            case "long" -> java.sql.Types.BIGINT;
            case "double" -> java.sql.Types.DOUBLE;
            case "float" -> java.sql.Types.FLOAT;
            case "boolean" -> java.sql.Types.BOOLEAN;
            case "bytes" -> java.sql.Types.BLOB;
            default -> dataType;
        };

        return new Column(
                position,
                avroFieldName,
                columnType,
                dataType,
                isNullable,
                defaultValue
        );
    }

    public void forceStop() {
        if (shutdownRequested.compareAndSet(false, true)) {
            log.log(System.Logger.Level.WARNING,
                    "{0} Immediate shutdown requested (SIGINT/SIGTERM). Interrupting active transfers...",
                    getInstanceUuid());
            ExecutorService currentBatch = this.batchService;
            if (currentBatch != null) {
                currentBatch.shutdownNow();
            }
            Thread runner = this.runnerThread;
            if (runner != null) {
                runner.interrupt();
            }
        }
    }

    private void printVersion(Storage targetStorage) {
        log.log(System.Logger.Level.INFO, "SOURCE version: {0}", getStorageVersion());
        log.log(System.Logger.Level.INFO, "TARGET version: {0}", targetStorage.getStorageVersion());
        log.log(System.Logger.Level.INFO, "THREADS: {0}", threadCount);
        log.log(System.Logger.Level.INFO, "FETCH_SIZE: {0}", String.valueOf(getFetchSize()));
    }

    public boolean isShutdownRequested() {
        return shutdownRequested.get();
    }

    public String getInstanceUuid() {
        return this.instanceUuid;
    }

    public boolean isClusterMode() {
        return clusterMode;
    }

    public boolean isSuccessful() {
        return isSuccessful;
    }

    public void setSuccessful(boolean successful) {
        isSuccessful = successful;
    }

    @Override
    public void printFinalizeInfo(TransferMode mode) {}
    @Override
    public boolean isMigrationFinished() { return false; }
    @Override
    public boolean hasFailures() { return false; }
    @Override
    public void getAnchorPoint() throws SQLException {}
    @Override
    public void holdInstanceSignalLock() throws SQLException {}
    @Override
    public void getSnapshot() throws SQLException {}
    @Override
    public boolean isMigrationFullyFinished() {return true;}
    @Override
    public Connection tryDistributedLock(long lockId) throws SQLException {return null;}
    @Override
    public Connection acquireDistributedLock(long lockId) throws SQLException {return null;}
    @Override
    public void releaseDistributedLock(Connection connection, long lockId) throws SQLException {}
    @Override
    public void waitForTablesToExist(Storage targetStorage, List<Config> configs) throws SQLException {}
}
