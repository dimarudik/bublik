package dev.bublik.core.service;

import dev.bublik.core.constants.TransferMode;
import dev.bublik.core.model.*;
import dev.bublik.core.storage.Storage;

import java.io.IOException;
import java.net.InetAddress;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

public interface StorageService {
    System.Logger log = System.getLogger(StorageService.class.getName());

    void start(Storage targetStorage, List<Config> configs, int rows) throws SQLException;
    void start(Storage targetStorage, List<Config> configs, int rows, TransferMode mode) throws SQLException;
    void validate(Storage targetStorage, List<Config> configs) throws SQLException;
    void createGlobalOutbox() throws SQLException;
    <K, T, S extends AutoCloseable, R, V> void insertColumnValue(List<ColumnValue<V>> columnValues, Chunk<K, T, S, R> chunk) throws SQLException;
    <K, T, S extends AutoCloseable, R, W> W getWriter(Chunk<K, T, S, R> chunk, String tableName) throws SQLException;
    <K, T, S extends AutoCloseable, R> void closeWriter(Chunk<K, T, S, R> chunk, String tableName);
    <K, T, S extends AutoCloseable, R> void flushBuffer(Chunk<K, T, S, R> chunk);
    void insertProcessedChunkInfo(Chunk <?, ?, ?, ?> chunk) throws SQLException;
    boolean isChunkProcessed(Chunk<?, ?, ?, ?> chunk) throws SQLException;
    void dropOutboxTable(boolean sync) throws SQLException;
    List<Config> copyConfigs(List<Config> cfgs);
    Chunk<?, ?, ?, ?> getChunk(ResultSet rs, TableMigrationContext ctx, Storage targetStorage) throws SQLException;
    List<Chunk<?, ?, ?, ?>> getChunkList(List<TableMigrationContext> migrationContexts, Storage targetStorage) throws SQLException;
    String buildStartEndOfChunk(Config config, Table sourceTable);
    <K, T, S extends AutoCloseable, R> LogMessage transfer(Chunk<K, T, S, R> chunk, String tableName, TransferMode mode) throws SQLException;
    void closeStorage();
    String buildFetchStatement(Config config, Table2Table t2t);
    Map<String, Column> readTargetColumnsAndTypes(Connection connectionTo, Chunk<?, ?, ?, ?> chunk);
    Table configToTable(String schemaName, String tableName);
    Table getTargetTableBySourceTable(Table table);
    Table getSourceTableByTargetTable(Table table);
    <S extends AutoCloseable> S getPoolConnection() throws SQLException;
    <S extends AutoCloseable> S getSession();
    String getStorageVersion();
    int getStorageMajorVersion();
    <S extends AutoCloseable> void setSession(S session);
    void enrichTable(Table sourceTable) throws SQLException;
    void enrichTable(Table sourceTable, Table targetTable) throws SQLException;
    List<Column2Column> getColumn2Column(Table sourceTable, Table targetTable, Config config);
    Table2Table getTable2Table(Table sourceTable, Table targetTable, List<Column2Column> c2c, Config config);
    Column columnFromAvro(Map<String, Object> avroSchema, String avroFieldName, int position);
    int getFetchSize();
    Table getDefaultSourceOutboxTable();
    Table getDefaultTargetOutboxTable();
    Connection tryDistributedLock(long lockId) throws SQLException;
    Connection acquireDistributedLock(long lockId) throws SQLException;
    void releaseDistributedLock(Connection connection, long lockId) throws SQLException;
    void waitForTablesToExist(Storage targetStorage, List<Config> configs) throws SQLException;
    void getAnchorPoint() throws SQLException;
    void holdInstanceSignalLock() throws SQLException;
    void getSnapshot() throws SQLException;
    void printChunkStatus();
    void printFinalizeInfo(TransferMode mode);

    static Storage getStorage(Properties properties,
                              ConnectionProperty connectionProperty,
                              Table outboxTable,
                              boolean clusterMode,
                              boolean isSource,
                              TransferMode transferMode) {

        ServiceLoader<StorageFactory> loader = ServiceLoader.load(StorageFactory.class);
        int pluginCount = 0;
        for (StorageFactory factory : loader) {
            if (factory.supports(properties)) {
                pluginCount++;
                try {
                    log.log(System.Logger.Level.INFO, "Detected Plugin: {0} | Version: {1}",
                            factory.getClass().getSimpleName().replace("StorageFactory", ""),
                            factory.getVersion());
                    return factory.create(properties, connectionProperty, outboxTable, clusterMode, isSource, transferMode);
                } catch (SQLException e) {
                    throw new RuntimeException("Error while creating storage via factory: " + factory.getClass().getName(), e);
                }
            }
        }
        if (pluginCount == 0) {
            log.log(System.Logger.Level.WARNING, "No database plugin libraries found on the classpath!");
        }

        String identifier = properties.getProperty("url") != null ? properties.getProperty("url") : properties.getProperty("class");
        throw new RuntimeException("StorageFactory not found for identifier: " + identifier);
    }

    static Storage2Storage init(ConnectionProperty property, List<Config> configs, int rows) throws SQLException, IOException {
        return init(property, configs, rows, (Table) null);
    }

    static Storage2Storage init(ConnectionProperty property, List<Config> configs, int rows, boolean clusterMode) throws SQLException, IOException {
        return init(property, configs, rows, (Table) null, clusterMode);
    }

    static Storage2Storage init(ConnectionProperty property, List<Config> configs, int rows, Table chunkTable) throws SQLException, IOException {
        return init(property, configs, rows, chunkTable, null);
    }

    static Storage2Storage init(ConnectionProperty property, List<Config> configs, int rows, Table chunkTable, boolean clusterMode) throws SQLException, IOException {
        return init(property, configs, rows, chunkTable, null, clusterMode);
    }

    static Storage2Storage init(ConnectionProperty property, List<Config> configs, TransferMode mode) throws SQLException, IOException {
        return init(property, configs, 0, null, null, mode);
    }

    static Storage2Storage init(ConnectionProperty property, List<Config> configs, int rows, TransferMode mode) throws SQLException, IOException {
        return init(property, configs, rows, null, null, mode);
    }

    static Storage2Storage init(ConnectionProperty property, List<Config> configs, int rows, TransferMode mode, boolean clusterMode) throws SQLException, IOException {
        return init(property, configs, rows, null, null, mode, clusterMode);
    }

    static Storage2Storage init(ConnectionProperty property, List<Config> configs, int rows, Table chunkTable, Table outboxTable) throws SQLException, IOException {
        return init(property, configs, rows, chunkTable, outboxTable, TransferMode.COPY, false);
    }

    static Storage2Storage init(ConnectionProperty property, List<Config> configs, int rows, Table chunkTable, Table outboxTable, TransferMode mode) throws SQLException, IOException {
        return init(property, configs, rows, chunkTable, outboxTable, mode, false);
    }

    static Storage2Storage init(ConnectionProperty property, List<Config> configs, int rows, Table chunkTable, Table outboxTable, boolean clusterMode) throws SQLException, IOException {
        return init(property, configs, rows, chunkTable, outboxTable, TransferMode.COPY, clusterMode);
    }

    static Storage2Storage init(ConnectionProperty property, List<Config> configs, int rows, Table chunkTable, Table outboxTable, TransferMode mode, boolean clusterMode) throws SQLException, IOException {
        printBublikHeader(property, rows, mode, clusterMode);
        try (Storage sourceStorage = getStorage(property.getFromProperty(), property, chunkTable, clusterMode, true, mode);
             Storage targetStorage = getStorage(property.getToProperty(), property, outboxTable,  clusterMode, false, mode)) {

            Thread migrationThread = Thread.currentThread();
            AtomicBoolean finishedNormally = new AtomicBoolean(false);

            Thread shutdownHook = new Thread(() -> {
                if (!finishedNormally.get()) {
                    if (sourceStorage != null) {
                        sourceStorage.forceStop();
                    }
                    try {
                        migrationThread.join(3_000);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        if (sourceStorage != null) {
                            sourceStorage.closeStorage();
                        }
                        if (targetStorage != null) {
                            targetStorage.closeStorage();
                        }
                        log.log(System.Logger.Level.INFO, "External storage resources have been forcefully closed on shutdown.");
                    }
                }
            }, "bublik-shutdown-hook");

            Runtime.getRuntime().addShutdownHook(shutdownHook);

            try {
                assert sourceStorage != null;
                sourceStorage.start(targetStorage, configs, rows, mode);
                finishedNormally.set(true);
                return new Storage2Storage(sourceStorage, targetStorage);
            } finally {
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdownHook);
                } catch (IllegalStateException ignored) {}
            }
        } catch (SQLException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    static void printBublikHeader(ConnectionProperty property, int rows, TransferMode mode, boolean clusterMode) throws IOException {
        log.log(System.Logger.Level.INFO, "Bublik starting... TIMEZONE: {0} ({1})",
                java.time.ZoneId.systemDefault(),
                java.time.ZonedDateTime.now().format(java.time.format.DateTimeFormatter. ISO_OFFSET_DATE_TIME));
        String isolationLevel = property.getFromProperties().get("snapshotIsolationEnabled");
        boolean isSnapshotEnabled = Boolean.parseBoolean(isolationLevel);
        log.log(System.Logger.Level.INFO, "MODE: {0} {1}", mode, isSnapshotEnabled ? "| SNAPSHOT ISOLATION (REPEATABLE READ) ENABLED" : "");
        if (rows > 0) log.log(System.Logger.Level.INFO, "Expected chunk size: {0}", String.valueOf(rows));
        log.log(System.Logger.Level.INFO, "VERSION : {0}", getVersion());
        try {
            log.log(System.Logger.Level.INFO, "WORKSTATION: {0}", InetAddress.getLocalHost().getHostName());
        } catch (Exception e) {
            log.log(System.Logger.Level.INFO, "Unknown workstation");
        }
        Runtime runtime = Runtime.getRuntime();
        int vCPU = runtime.availableProcessors();
        log.log(System.Logger.Level.INFO, "===================== CPU INFO ============================");
        log.log(System.Logger.Level.INFO, "CPU onboard: {0}", vCPU);
        if (vCPU <= 4 && vCPU < property.getThreadCount()) {
            property.setThreadCount(vCPU);
            log.log(System.Logger.Level.INFO, "Thread count throttled to {0}", property.getThreadCount());
        } else {
            log.log(System.Logger.Level.INFO, "Thread count: {0}", property.getThreadCount());
        }
        long byteToMb = 1024L * 1024L;
        long maxMemory = runtime.maxMemory();
        long totalMemory = runtime.totalMemory();
        long freeMemory = runtime.freeMemory();
        long usedMemory = totalMemory - freeMemory;
        log.log(System.Logger.Level.INFO, "=================== MEMORY INFO =========================");
        log.log(System.Logger.Level.INFO, "Max Heap Size (-Xmx):   {0} MB", maxMemory == Long.MAX_VALUE ? "Unlimited" : maxMemory / byteToMb);
        log.log(System.Logger.Level.INFO, "Allocated Heap Size:    {0} MB", totalMemory / byteToMb);
        log.log(System.Logger.Level.INFO, "Used Heap Memory:       {0} MB", usedMemory / byteToMb);
        log.log(System.Logger.Level.INFO, "Free Heap Memory:       {0} MB", (maxMemory - usedMemory) / byteToMb);
        log.log(System.Logger.Level.INFO, "==========================================================");

        String sourceUrl = property.getFromProperty().getProperty("url");
        String sourceHosts = property.getFromProperty().getProperty("hosts");
        log.log(System.Logger.Level.INFO, "SOURCE: {0}", sourceUrl == null ? sourceHosts : sourceUrl);
        log.log(System.Logger.Level.INFO, "SOURCE USERNAME: {0}", property.getFromProperty().getProperty("user"));
        String targetUrl = property.getToProperty().getProperty("url");
        String targetHosts = property.getToProperty().getProperty("hosts");
        log.log(System.Logger.Level.INFO, "TARGET: {0}", targetUrl == null ? targetHosts : targetUrl);
        log.log(System.Logger.Level.INFO, "TARGET USERNAME: {0}", property.getToProperty().getProperty("user"));
    }

    static String getVersion() throws IOException {
        try {
            final Properties properties = new Properties();
            properties.load(StorageService.class.getClassLoader().getResourceAsStream("project.properties"));
            return properties.getProperty("version");
        } catch (NullPointerException npe) {
            return "unknown";
        }
    }
}
