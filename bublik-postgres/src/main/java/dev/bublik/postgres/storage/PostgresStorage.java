package dev.bublik.postgres.storage;

import com.zaxxer.hikari.HikariConfig;
import dev.bublik.core.constants.ChunkStatus;
import dev.bublik.core.constants.PGKeywords;
import dev.bublik.core.constants.TransferMode;
import dev.bublik.core.exception.SourceSQLException;
import dev.bublik.core.exception.TargetSQLException;
import dev.bublik.core.model.*;
import dev.bublik.core.storage.JDBCStorage;
import dev.bublik.core.storage.Storage;
import dev.bublik.postgres.model.PGChunk;
import dev.bublik.postgres.model.PGTable;
import dev.bublik.postgres.model.PgIntervalComponents;
import org.postgresql.PGConnection;
import org.postgresql.copy.PGCopyOutputStream;
import org.postgresql.largeobject.LargeObject;
import org.postgresql.largeobject.LargeObjectManager;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.util.PSQLException;

import javax.sql.DataSource;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.*;
import java.sql.Date;
import java.time.*;
import java.util.*;

import static dev.bublik.core.constants.CLassConstants.ORACLE_STORAGE_CLASS_NAME;
import static dev.bublik.core.util.ColumnUtil.*;
import static dev.bublik.core.util.Utils.getStackTrace;
import static dev.bublik.postgres.constants.SQLConstants.*;
import static dev.bublik.postgres.util.ColumnUtil.*;

public class PostgresStorage extends JDBCStorage {
    private static final System.Logger log = System.getLogger(PostgresStorage.class.getName());
    private volatile String targetLsn;
    private volatile String xMin;

    public PostgresStorage(Properties properties,
                           ConnectionProperty connectionProperty,
                           Table outboxTable,
                           boolean clusterMode,
                           TransferMode transferMode) throws SQLException {
        super(properties, connectionProperty, outboxTable, clusterMode, transferMode);
    }

    private PostgresStorage(Builder builder) {
        super(builder);
    }

    public static class Builder extends JDBCStorage.Builder<PostgresStorage, Builder> {

        public Builder(DataSource dataSource) {
            super(dataSource);
        }

        @Override
        protected Builder self() {
            return this;
        }

        @Override
        public PostgresStorage build() {
            validate();
            return new PostgresStorage(this);
        }
    }

    public static Table getDefaultTableName(String schemaName, String tableName) {
        return new PGTable.Builder(schemaName, tableName).build();
    }

    @Override
    public Table getDefaultSourceOutboxTable() {
        return PostgresStorage.getDefaultTableName("public", "bublik_chunk");
    }

    @Override
    public Table getDefaultTargetOutboxTable() {
        return PostgresStorage.getDefaultTableName("public", "bublik_outbox");
    }

/*
    @Override
    public void resetProcessedChunks(Storage targetStorage) throws SQLException {
        try (Connection connection = this.getPoolConnection();
             Statement statement = connection.createStatement()){
            statement.executeUpdate(SQL_RESET_CHUNKS
                    .replace("$tableName", getOutboxTable().tableToString()));
            connection.commit();
        }
        try (Connection connection = targetStorage.getPoolConnection();
             Statement statement = connection.createStatement()){
            statement.executeUpdate(SQL_RESET_OUTBOX
                    .replace("$tableName", targetStorage.getOutboxTable().tableToString()));
            connection.commit();
        }
    }
*/

    @Override
    public Connection tryDistributedLock(long lockId) throws SQLException {
        String sql = "SELECT pg_try_advisory_lock(?)";
        Connection conn = this.getPoolConnection();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, lockId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next() && rs.getBoolean(1)) {
                    return conn;
                }
            }
            conn.close();
            return null;
        }
    }

    @Override
    public void releaseDistributedLock(Connection connection, long lockId) throws SQLException {
        if (connection == null) return;
        String sql = "SELECT pg_advisory_unlock(?)";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setLong(1, lockId);
            ps.execute();
        } finally {
            connection.close();
        }
    }

    @Override
    public Connection acquireDistributedLock(long lockId) throws SQLException {
        String sql = "SELECT pg_advisory_lock(?)";
        Connection conn = this.getPoolConnection();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, lockId);
            ps.execute(); // Ждет освобождения блокировки, если её держит другой под
            return conn;
        } catch (SQLException e) {
            try { conn.close(); } catch (Exception ignored) {}
            throw e;
        }
    }

    @Override
    public boolean isMigrationFullyFinished() {
        try (Connection conn = this.getPoolConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_IS_MIGRATION_FULLY_FINISHED
                     .replace("$tableName", getOutboxTable().tableToString()));
             ResultSet rs = ps.executeQuery()) {
            if (rs.next()) {
                return rs.getInt(1) == 0;
            }
        } catch (SQLException e) {
            log.log(System.Logger.Level.ERROR, "Error while checking migration status", e);
        }
        return false;
    }

    @Override
    public boolean hasFailures() {
        try (Connection conn = this.getPoolConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_IS_MIGRATION_HAS_FAILURES
                     .replace("$tableName", getOutboxTable().tableToString()));
             ResultSet rs = ps.executeQuery()) {
            if (rs.next()) {
                return !(rs.getInt(1) == 0);
            }
        } catch (SQLException e) {
            log.log(System.Logger.Level.ERROR, "Error while checking migration status", e);
        }
        return false;
    }

    @Override
    public boolean isMigrationFinished() {
        try (Connection conn = this.getPoolConnection();
             PreparedStatement ps = conn.prepareStatement(SQL_IS_MIGRATION_FINISHED
                     .replace("$tableName", getOutboxTable().tableToString()));
             ResultSet rs = ps.executeQuery()) {
            if (rs.next()) {
                return rs.getInt(1) == 0;
            }
        } catch (SQLException e) {
            log.log(System.Logger.Level.ERROR, "Error while checking migration status", e);
        }
        return false;
    }

    @Override
    public List<Chunk<?, ?, ?, ?>> getChunkList(List<TableMigrationContext> contexts,
                                                Storage targetStorage) throws SQLException {
        List<Chunk<?, ?, ?, ?>> chunks = new ArrayList<>();
        Connection connection = null;
        int attempts = 0;

        while (connection == null) {
            try {
                connection = this.getPoolConnection();
                if (!connection.isValid(2)) throw new SQLException("Connection is not valid");
            } catch (SQLException e) {
                attempts++;
                if (attempts >= 5) throw e;
                log.log(System.Logger.Level.WARNING, "Trying to reconnect. Try: {0}/5", attempts);
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt(); throw new RuntimeException(ie);
                }
            }
        }

        try {
            if (!clusterMode) {
                for (TableMigrationContext ctx : contexts) {
                    try (PreparedStatement ps = connection.prepareStatement(ctx.chunkLookupSql())) {
                        ps.setString(1, ctx.config().fromTaskName());
                        try (ResultSet rs = ps.executeQuery()) {
                            while (rs.next()) {
                                chunks.add(getChunk(rs, ctx, targetStorage));
                            }
                        }
                    }
                }
            } else {
                holdInstanceSignalLock();

                String chunkTableName = getOutboxTable().tableToString();
                String findForeignPodsSql = "SELECT DISTINCT uuid FROM " + chunkTableName +
                        " WHERE status IN ('ASSIGNED', 'LOCKED') AND uuid <> ? ";

                // Тут поток помечает заблокированными на себя чанки погибшего пода
                try (PreparedStatement psFind = connection.prepareStatement(findForeignPodsSql)) {
                    psFind.setString(1, this.getInstanceUuid());

                    try (ResultSet rsFind = psFind.executeQuery()) {
                        while (rsFind.next()) {
                            String foreignUuid = rsFind.getString("uuid");

                            String checkLockSql = "SELECT pg_try_advisory_xact_lock(hashtext(?))";
                            try (PreparedStatement psCheck = connection.prepareStatement(checkLockSql)) {
                                psCheck.setString(1, foreignUuid);
                                try (ResultSet rsLock = psCheck.executeQuery()) {
                                    if (rsLock.next() && rsLock.getBoolean(1)) {
                                        String stealSql = "UPDATE " + chunkTableName +
                                                " SET uuid = ?, status = 'LOCKED' " +
                                                " WHERE status IN ('ASSIGNED', 'LOCKED') AND uuid = ? ";
                                        try (PreparedStatement psSteal = connection.prepareStatement(stealSql)) {
                                            psSteal.setString(1, this.getInstanceUuid());
                                            psSteal.setString(2, foreignUuid);
                                            int stolenCount = psSteal.executeUpdate();
                                            log.log(System.Logger.Level.WARNING, "Failover: Успешно угнано {0} чанков у погибшего пода {1}", stolenCount, foreignUuid);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }

                // Тут поток помечает заблокированными на себя свободные чанки
                for (TableMigrationContext ctx : contexts) {
                    List<Long> capturedIds = new ArrayList<>();
                    try (PreparedStatement ps = connection.prepareStatement(ctx.chunkLookupSql())) {
                        ps.setString(1, ctx.config().fromTaskName());
                        try (ResultSet rs = ps.executeQuery()) {
                            while (rs.next()) {
                                Chunk<?, ?, ?, ?> chunk = getChunk(rs, ctx, targetStorage);
                                chunks.add(chunk);
                                capturedIds.add((Long) chunk.getId());
                            }
                        }
                    }

                    if (!capturedIds.isEmpty()) {
                        try (PreparedStatement psUpdate = connection.prepareStatement(
                                DML_UPDATE_STATUS_CHUNK_TABLE_LOCKED.replace("$tableName", chunkTableName))) {
                            for (Long id : capturedIds) {
                                psUpdate.setString(1, this.getInstanceUuid());
                                psUpdate.setLong(2, id);
                                psUpdate.addBatch();
                            }
                            psUpdate.executeBatch();
                        }
                    }
                }
                connection.commit();
            }
        } catch (SQLException e) {
            try { connection.rollback(); } catch (Exception ex) {}
            throw e;
        } finally {
            try { connection.close(); } catch (Exception e) {}
        }
        return chunks;
    }

    @Override
    public void holdInstanceSignalLock() throws SQLException {
        if (!clusterMode) return;

        // Если сигнальное соединение уже открыто и валидно — блокировка уже удерживается на текущем мастере
        if (this.signalConnection != null) {
            try {
                if (!this.signalConnection.isClosed() && this.signalConnection.isValid(1)) {
                    return;
                }
            } catch (SQLException ignored) {
            }
            // Старое соединение умерло (например, при failover БД) — закрываем и пересоздаём
            try {
                this.signalConnection.close();
            } catch (SQLException ignored) {
            }
            this.signalConnection = null;
        }

        this.signalConnection = this.getPoolConnection();
        String sql = "SELECT pg_advisory_lock(hashtext(?))";
        try (PreparedStatement ps = this.signalConnection.prepareStatement(sql)) {
            ps.setString(1, getInstanceUuid());
            ps.executeQuery();
            log.log(System.Logger.Level.INFO, "Pod {0} acquired instance signal lock on primary.", getInstanceUuid());
        } catch (SQLException e) {
            try {
                this.signalConnection.close();
            } catch (SQLException ignored) {
            }
            this.signalConnection = null;
            throw e;
        }
    }

/*
    @Override
    public void holdInstanceSignalLock() throws SQLException {
        signalConnection = this.getPoolConnection();
        String sql = "SELECT pg_advisory_lock(hashtext(?))";
        try (PreparedStatement ps = signalConnection.prepareStatement(sql)) {
            ps.setString(1, getInstanceUuid());
            ps.executeQuery();
        }
    }
*/

    @Override
    public void waitForTablesToExist(Storage targetStorage, List<Config> configs) throws SQLException {
        if (!clusterMode) return;
        String taskName = configs.getFirst().fromTaskName();
        String checkChunksSql = "SELECT 1 FROM " + getOutboxTable().tableToString() + " WHERE task_name = ? LIMIT 1";

        int attempts = 0;
        while (attempts < 120) {
            try (Connection sourceConnection = getPoolConnection()) {
                // 1. Проверяем, что таблица чанков существует И лидер уже закоммитил в неё нарезанные чанки
                boolean chunksReady = false;
                if (getOutboxTable().exists(sourceConnection)) {
                    try (PreparedStatement ps = sourceConnection.prepareStatement(checkChunksSql)) {
                        ps.setString(1, taskName);
                        try (ResultSet rs = ps.executeQuery()) {
                            chunksReady = rs.next();
                        }
                    }
                }

                // 2. Проверяем outbox на приемнике, только если приемник — JDBC
                boolean outboxReady = true;
                if (targetStorage instanceof JDBCStorage jdbcTarget) {
                    try (Connection targetConnection = jdbcTarget.getPoolConnection()) {
                        outboxReady = jdbcTarget.getOutboxTable().exists(targetConnection);
                    }
                }

                if (chunksReady && outboxReady) {
                    log.log(System.Logger.Level.INFO, "Infrastructure and chunks are verified and ready. Proceeding to migration.");
                    return;
                }
            } catch (Exception ignored) {
                // Игнорируем ошибки (например, если таблица еще не создана) и ждем следующую попытку
            }

            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Infrastructure readiness polling interrupted", e);
            }
            attempts++;
        }
        throw new RuntimeException("Timeout exceeded for table and chunks creation by the Cluster Leader (1 min)!");
    }

    @Override
    public void getAnchorPoint() throws SQLException {
        long xMin;
        String snapshotSql = "WITH snap AS (SELECT pg_current_snapshot() AS s) " +
                "SELECT s::text, pg_snapshot_xmin(s)::text::bigint FROM snap";
        try (Connection connection = this.getPoolConnection();
             Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(snapshotSql)) {
            rs.next();
            setTransactionalCheckpointId(rs.getString(1));
            xMin = rs.getLong(2);
            setxMin(String.valueOf(xMin));
        } catch (SQLException e) {
            log.log(System.Logger.Level.ERROR, "Error while getting current XMIN", e);
            throw e;
        }
    }

    @Override
    public void getSnapshot() throws SQLException {
        if (!this.snapshotIsolationEnabled) {
            return;
        }

        if (slotName == null || slotName.isEmpty()) {
            snapshotAnchorConnection = getPoolConnection();
            snapshotAnchorConnection.rollback();
            snapshotAnchorConnection.setAutoCommit(false);
            snapshotAnchorConnection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);

            String exportSql = "SELECT pg_current_wal_lsn()::text, pg_export_snapshot()";
            try (Statement stmt = snapshotAnchorConnection.createStatement();
                 ResultSet rs = stmt.executeQuery(exportSql)) {
                if (rs.next()) {
                    targetLsn = rs.getString(1);
                    setTransactionalCheckpointId(rs.getString(2));
                }
            } catch (SQLException e) {
                log.log(System.Logger.Level.ERROR, "Failed to export standalone global snapshot: {0}", e.getMessage());
                if (snapshotAnchorConnection != null) {
                    try { snapshotAnchorConnection.rollback(); } catch (Exception ignored) {}
                    try { snapshotAnchorConnection.close(); } catch (Exception ignored) {}
                }
                throw e;
            }
        } else {
            String rawUrl = getConnectionProperty().getFromProperties().get("url");
            String baseUrl = rawUrl.contains("?") ? rawUrl.substring(0, rawUrl.indexOf("?")) : rawUrl;

            Properties replProps = new Properties();
            org.postgresql.PGProperty.USER.set(replProps, getConnectionProperty().getFromProperties().get("user"));
            org.postgresql.PGProperty.PASSWORD.set(replProps, getConnectionProperty().getFromProperties().get("password"));
            org.postgresql.PGProperty.REPLICATION.set(replProps, "database");
            org.postgresql.PGProperty.PREFER_QUERY_MODE.set(replProps, "simple");
            org.postgresql.PGProperty.ASSUME_MIN_SERVER_VERSION.set(replProps, "9.4");

            snapshotAnchorConnection = new org.postgresql.Driver().connect(baseUrl, replProps);
//        snapshotAnchorConnection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);

            String createSlotSql = String.format(
                    "CREATE_REPLICATION_SLOT %s LOGICAL pgoutput EXPORT_SNAPSHOT", slotName);
            try (Statement stmt = snapshotAnchorConnection.createStatement();
                 ResultSet rs = stmt.executeQuery(createSlotSql)) {
                if (rs.next()) {
                    // Колонки результата: slot_name (1), consistent_point (2), snapshot_name (3), output_plugin (4)
                    targetLsn = rs.getString(2);
                    setTransactionalCheckpointId(rs.getString(3));
                }
            } catch (SQLException e) {
                if (snapshotAnchorConnection != null) {
                    try { snapshotAnchorConnection.close(); } catch (Exception ignored) {}
                }
                throw e;
            }
        }
    }

    @Override
    public void printFinalizeInfo(TransferMode mode) {
        if (snapshotIsolationEnabled) {
            if (slotName == null || slotName.isEmpty()) {
                log.log(System.Logger.Level.INFO, "\n" +
                        "==========================================================\n" +
                        "  CURRENT XMIN: " + getxMin() + "\n" +
                        "==========================================================\n" +
                        "  BUBLIK MIGRATION IN " + mode + " MODE WITH REPEATABLE READ ISOLATION LEVEL HAS BEEN FINISHED:\n" +
                        "    1. Snapshot ID for workers : " + getTransactionalCheckpointId() + "\n" +
                        "    2. WAL LSN for DBA Advance : " + targetLsn + "\n" +
                        "  Command for DBA after copy:\n" +
                        "  SELECT pg_replication_slot_advance('slot_name', '" + targetLsn + "');\n" +
                        "==========================================================");
            } else {
                log.log(System.Logger.Level.INFO, "\n" +
                        "==========================================================\n" +
                        "  BUBLIK MIGRATION IN " + mode + " MODE WITH REPEATABLE READ ISOLATION LEVEL HAS BEEN FINISHED:\n" +
                        "    1. Logical Slot Name : " + slotName + "\n" +
                        "==========================================================");
            }
        } else {
            if (isSuccessful()) {
                log.log(System.Logger.Level.INFO, "\n" +
                        "==========================================================\n" +
                        "  CURRENT XMIN: " + getxMin() + "\n" +
                        "==========================================================\n" +
                        "  BUBLIK MIGRATION IN " + mode + " MODE HAS BEEN FINISHED\n" +
                        "  HALT CHANGES ON THE SOURCE DB AND DO THE NEXT STEP MANUALLY!\n" +
                        "  STEP:\n" +
                        "   Run Bublik in UPSERT mode (-s|--mode UPSERT) WITH!!! chunk creation (-k,--chunk <rows number>) with row filter in a mapping json file:\n" +
                        "   \"fetchWhereClause\": \"xmin::text::bigint >= <xmin_value>\"\n" +
                        "  TAKE THE XMIN VALUE FROM YOUR FIRST MIGRATION LOG FILE!!!\n" +
                        "==========================================================");
            } else {
                log.log(System.Logger.Level.INFO, "\n" +
                        "==========================================================\n" +
                        "  CURRENT XMIN: " + getxMin() + "\n" +
                        "==========================================================\n" +
                        "  BUBLIK MIGRATION IN " + mode + " MODE HAS BEEN FINISHED WITH WARNINGS!\n" +
                        "  HALT CHANGES ON THE SOURCE DB AND DO THE NEXT TWO STEPS MANUALLY!\n" +
                        "  STEP 1:\n" +
                        "   Run Bublik in UPSERT mode (-s|--mode UPSERT) WITHOUT!!! chunk creation (-k,--chunk <rows number>)\n" +
                        "  STEP 2:\n" +
                        "   Run Bublik in UPSERT mode (-s|--mode UPSERT) WITH!!! chunk creation (-k,--chunk <rows number>) and with row filter in a mapping json file:\n" +
                        "   \"fetchWhereClause\": \"xmin::text::bigint >= <xmin_value>\"\n" +
                        "  TAKE THE XMIN VALUE FROM YOUR FIRST MIGRATION LOG FILE!!!\n" +
                        "==========================================================");
            }
        }
    }

    // Тут формируется список необработанных чанков, принадлежащих данному поду, в количестве threadCount * 4
    @Override
    public String buildStartEndOfChunk(Config config, Table sourceTable) {
        if (!clusterMode) {
            if (ignorePrimaryKeyFailures && transferMode == TransferMode.COPY) {
                return "SELECT chunk_id, uuid, start_page, end_page, task_name, status FROM " +
                        getOutboxTable().tableToString() + " WHERE " +
                        "task_name = ? AND status IN ('UNASSIGNED') " +
                        " LIMIT " + threadCount * 4;
            } else {
                return "SELECT chunk_id, uuid, start_page, end_page, task_name, status FROM " +
                        getOutboxTable().tableToString() + " WHERE " +
                        "task_name = ? AND status IN ('UNASSIGNED', 'PROCESSED_WITH_ERROR') " +
                        " LIMIT " + threadCount * 4;
            }
        } else {
            if (ignorePrimaryKeyFailures && transferMode == TransferMode.COPY) {
                return "SELECT chunk_id, uuid, start_page, end_page, task_name, status FROM " +
                        getOutboxTable().tableToString() + " WHERE " +
                        "task_name = ? " +
                        " AND ( " +
                        "    status IN ('UNASSIGNED') " +
                        "    OR (status IN ('ASSIGNED', 'LOCKED') AND uuid = '" + getInstanceUuid() + "') " +
                        " ) " +
                        " LIMIT " + threadCount * 4 + " FOR UPDATE SKIP LOCKED";
            } else {
                return "SELECT chunk_id, uuid, start_page, end_page, task_name, status FROM " +
                        getOutboxTable().tableToString() + " WHERE " +
                        "task_name = ? " +
                        " AND ( " +
                        "    status IN ('UNASSIGNED', 'PROCESSED_WITH_ERROR') " +
                        "    OR (status IN ('ASSIGNED', 'LOCKED') AND uuid = '" + getInstanceUuid() + "') " +
                        " ) " +
                        " LIMIT " + threadCount * 4 + " FOR UPDATE SKIP LOCKED";
            }
        }
    }

    @Override
    public void configureDataSourceProperties(HikariConfig config) {
        String initSql = "SET tcp_keepalives_idle = 2; " +
                "SET tcp_keepalives_interval = 1; " +
                "SET tcp_keepalives_count = 3;";
        config.setConnectionInitSql(initSql);
        config.addDataSourceProperty("prepareThreshold", "0");
//        config.addDataSourceProperty("recvBufferSize", "65536");
    }

    @Override
    public Chunk<?, ?, ?, ?> getChunk(ResultSet rs, TableMigrationContext ctx, Storage targetStorage) throws SQLException {
        String status = rs.getString("status");
        return new PGChunk<>(
                rs.getLong("chunk_id"),
                rs.getLong("start_page"),
                rs.getLong("end_page"),
                ctx.config(),
                ctx.t2t(),
                ChunkStatus.valueOf(status),
                ctx.fetchQuery(),
                this,
                targetStorage,
                ctx.orderByClause());
    }

    @Override
    public void printChunkStatus() {
        String tableName = getOutboxTable().tableToString();
        try (Connection conn = getPoolConnection();
             Statement stmt = conn.createStatement()) {

            if (!clusterMode) {
                StringJoiner joiner = new StringJoiner(" | ");
                String sql = "SELECT status, count(*) FROM " + tableName + " GROUP BY status ORDER BY status";
                try (ResultSet rs = stmt.executeQuery(sql)) {
                    while (rs.next()) {
                        joiner.add(rs.getString(1) + ": " + rs.getInt(2));
                    }
                }
                if (joiner.length() > 0) {
                    log.log(System.Logger.Level.INFO, "Chunks summary -> [ {0} ]", joiner.toString());
                }
            } else {
                String sql = "SELECT COALESCE(uuid, 'UNASSIGNED') AS pod_uuid, status, count(*) " +
                        "FROM " + tableName + " GROUP BY uuid, status ORDER BY pod_uuid, status";

                Map<String, StringJoiner> podStats = new LinkedHashMap<>();
                Map<String, Integer> totalStats = new TreeMap<>();

                try (ResultSet rs = stmt.executeQuery(sql)) {
                    while (rs.next()) {
                        String podUuid = rs.getString(1);
                        String status = rs.getString(2);
                        int count = rs.getInt(3);

                        totalStats.merge(status, count, Integer::sum);
                        podStats.computeIfAbsent(podUuid, k -> new StringJoiner(" | "))
                                .add(status + ": " + count);
                    }
                }

                if (!totalStats.isEmpty()) {
                    StringJoiner totalJoiner = new StringJoiner(" | ");
                    totalStats.forEach((st, cnt) -> totalJoiner.add(st + ": " + cnt));

                    StringBuilder report = new StringBuilder();
                    report.append("\n=== Cluster Chunks Summary [ ").append(totalJoiner).append(" ] ===");

                    for (Map.Entry<String, StringJoiner> entry : podStats.entrySet()) {
                        String podId = entry.getKey();
                        // Укорачиваем UUID до первых 8 символов для компактности (или оставляем целиком)
                        String label = "UNASSIGNED".equals(podId)
                                ? "Queue (UNASSIGNED)"
                                : (podId.equals(getInstanceUuid()) ? "Pod " + podId + " (self)" : "Pod " + podId);
//                                : (podId.equals(getInstanceUuid()) ? "Pod " + podId.substring(0, 8) + " (self)" : "Pod " + podId.substring(0, 8));
                        report.append("\n  • ").append(String.format("%-47s", label)).append(" -> [ ").append(entry.getValue()).append(" ]");
                    }
                    log.log(System.Logger.Level.INFO, report.toString());
                }
            }
        } catch (Exception ignored) {
        }
    }

/*
    @Override
    public void printChunkStatus() {
        StringJoiner joiner = new StringJoiner(" | ");
        String sql = "SELECT status, count(*) FROM " + getOutboxTable().tableToString() + " GROUP BY status ORDER BY status";
        try (Connection conn = getPoolConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                joiner.add(rs.getString(1) + ": " + rs.getInt(2));
            }

            if (joiner.length() > 0) {
                log.log(System.Logger.Level.INFO, "Chunks summary -> [ {0} ]", joiner.toString());
            }
        } catch (Exception e) {
        }
    }
*/

    @Override
    public Table2Table getTable2Table(Table sourceTable,
                                      Table targetTable,
                                      List<Column2Column> c2c,
                                      Config config) {
        Column ttlColumn = null;
        Column timestampColumn = null;
        if (config.withTTL() != null) {
            ttlColumn = Column.builder()
                    .columnPosition(-1)
                    .columnName("_ttl")
                    .columnType("int")
                    .defaultValue(config.withTTL())
                    .build();
        }
        if (config.timestamp() != null) {
            timestampColumn = Column.builder()
                    .columnPosition(-1)
                    .columnName("_timestamp")
                    .columnType("int")
                    .defaultValue(config.timestamp())
                    .build();
        }
        return new Table2Table(sourceTable, targetTable, c2c, ttlColumn, timestampColumn);
    }

    private void logColumn2Column(List<Column2Column> column2Column) {
        column2Column.forEach(c2c -> log.log(System.Logger.Level.INFO,"Column2Column: {0} {1} {2} -> {3} {4}",
                c2c.sourceExpression(),
                c2c.sourceColumn().columnName(), c2c.sourceColumn().columnType(),
                c2c.targetColumn().columnName(), c2c.targetColumn().columnType()));
    }

    @Override
    public List<Column2Column> getColumn2Column(Table sourceTable, Table targetTable, Config config) {
        List<Column2Column> column2Column = new ArrayList<>();
        if ((config.columnToColumn() == null || config.columnToColumn().isEmpty()) &&
                (config.expressionToColumn() == null || config.expressionToColumn().isEmpty()) &&
                (config.asList() == null || config.asList().isEmpty())) {
            if (sourceTable.getClass() == targetTable.getClass()) {
                sourceTable.getColumns().forEach(c -> column2Column.add(new Column2Column(c, c)));
            } else {
                column2Column.addAll(matchColumns(sourceTable, targetTable));
            }
        }
        if ((config.columnToColumn() != null && !config.columnToColumn().isEmpty()) &&
                (config.avroSchema() == null || config.avroSchema().isEmpty())) {
            for (Map.Entry<String,String> entry : config.columnToColumn().entrySet()) {
                Column sourceColumn = sourceTable.getColumns().stream()
                        .filter(c -> c.getNameWithoutQuotes()
                                .equalsIgnoreCase(entry.getKey().replace("\"", "")))
                        .findFirst()
                        .orElseThrow(() -> new RuntimeException(entry.getKey() + " not found in source table " +
                                sourceTable.getSchemaName() + "." + sourceTable.getTableName()));
                Column targetColumn = targetTable.getColumns().stream()
                        .filter(c -> c.getNameWithoutQuotes()
                                .equalsIgnoreCase(entry.getValue().replace("\"", "")))
                        .findFirst()
                        .orElseThrow(() -> new RuntimeException(entry.getValue() + " not found in target table " +
                                targetTable.getSchemaName() + "." + targetTable.getTableName()));
                column2Column.add(new Column2Column(sourceColumn, targetColumn));
            }
        }
        if ((config.expressionToColumn() != null && !config.expressionToColumn().isEmpty()) &&
                (config.avroSchema() == null || config.avroSchema().isEmpty())) {
            for (Map.Entry<String,String> entry : config.expressionToColumn().entrySet()) {
                Column column = targetTable.getColumns().stream()
                        .filter(c -> c.getNameWithoutQuotes()
                                .equalsIgnoreCase(entry.getValue().replace("\"", "")))
                        .findFirst()
                        .orElseThrow(() -> new RuntimeException(entry.getValue() + " not found in target table " +
                                targetTable.getSchemaName() + "." + targetTable.getTableName()));
                column2Column.add(new Column2Column(column, column, entry.getKey()));
            }
        }
        int avroFieldPosition = 1;
        if ((config.columnToColumn() != null && !config.columnToColumn().isEmpty()) &&
                (config.avroSchema() != null && !config.avroSchema().isEmpty())) {
            for (Map.Entry<String, String> entry : config.columnToColumn().entrySet()) {
                Column sourceColumn = sourceTable.getColumns().stream()
                        .filter(c -> c.getNameWithoutQuotes()
                                .equalsIgnoreCase(entry.getKey().replace("\"", "")))
                        .findFirst()
                        .orElseThrow(() -> new RuntimeException(entry.getKey() + " not found in source table " +
                                sourceTable.getSchemaName() + "." + sourceTable.getTableName()));
                Column targetColumn = columnFromAvro(config.avroSchema(), entry.getValue(), avroFieldPosition++);
                column2Column.add(new Column2Column(sourceColumn, targetColumn, null));
            }
        }
        if ((config.expressionToColumn() != null && !config.expressionToColumn().isEmpty()) &&
                (config.avroSchema() != null && !config.avroSchema().isEmpty())) {
            for (Map.Entry<String, String> entry : config.expressionToColumn().entrySet()) {
                Column targetColumn = columnFromAvro(config.avroSchema(), entry.getValue(), avroFieldPosition++);
                column2Column.add(new Column2Column(targetColumn, targetColumn, entry.getKey()));
            }
        }
        if (config.asList() != null && !config.asList().isEmpty()) {
            for (Map.Entry<String,List<String>> entry : config.asList().entrySet()) {
                String targetColumnName = entry.getKey();
                List<String> sourceColumns = new ArrayList<>();
                int i = 0;
                for (String column : entry.getValue()) {
                    if (isColumnNameWithAsConstruction(column)) {
                        sourceColumns.add(column);
                    } else {
                        sourceColumns.add(column + " as " + targetColumnName + i++);
                    }
                }
                Column targetColumn = targetTable.getColumns().stream()
                        .filter(c -> c.getNameWithoutQuotes()
                                .equalsIgnoreCase(entry.getKey().replace("\"", "")))
                        .findFirst()
                        .orElseThrow(() -> new RuntimeException(entry.getKey() + " not found in target table " +
                                targetTable.getSchemaName() + "." + targetTable.getTableName()));
                column2Column.add(new Column2Column(null, targetColumn, null, sourceColumns, null, null, null));
            }
        }
        if (config.asSet() != null && !config.asSet().isEmpty()) {
            for (Map.Entry<String,List<String>> entry : config.asSet().entrySet()) {
                String targetColumnName = entry.getKey();
                List<String> sourceColumns = new ArrayList<>();
                int i = 0;
                for (String column : entry.getValue()) {
                    if (isColumnNameWithAsConstruction(column)) {
                        sourceColumns.add(column);
                    } else {
                        sourceColumns.add(column + " as " + targetColumnName + i++);
                    }
                }
                Column targetColumn = targetTable.getColumns().stream()
                        .filter(c -> c.getNameWithoutQuotes()
                                .equalsIgnoreCase(entry.getKey().replace("\"", "")))
                        .findFirst()
                        .orElseThrow(() -> new RuntimeException(entry.getKey() + " not found in target table " +
                                targetTable.getSchemaName() + "." + targetTable.getTableName()));
                column2Column.add(new Column2Column(null, targetColumn, null, null, sourceColumns, null, null));
            }
        }
        if (config.asMap() != null && !config.asMap().isEmpty()) {
            for (Map.Entry<String, List<KV>> entry : config.asMap().entrySet()) {
                String targetColumnName = entry.getKey();
                List<KV> sourceColumns = new ArrayList<>();
                int k = 0;
                int v = 0;
                for (KV kv : entry.getValue()) {
                    String key;
                    if (isColumnNameWithAsConstruction(kv.key())) {
                        key = kv.key();
                    } else {
                        key = kv.key() + " as _K_" + targetColumnName + k++;
                    }
                    String value;
                    if (isColumnNameWithAsConstruction(kv.value())) {
                        value = kv.value();
                    } else {
                        value = kv.value() + " as _V_" + targetColumnName + v++;
                    }
                    sourceColumns.add(new KV(key, value));
                }
                Column targetColumn = targetTable.getColumns().stream()
                        .filter(c -> c.getNameWithoutQuotes()
                                .equalsIgnoreCase(entry.getKey().replace("\"", "")))
                        .findFirst()
                        .orElseThrow(() -> new RuntimeException(entry.getKey() + " not found in target table " +
                                targetTable.getSchemaName() + "." + targetTable.getTableName()));
                column2Column.add(new Column2Column(null, targetColumn, null, null, null, sourceColumns, null));
            }
        }
        if (config.asUDT() != null && !config.asUDT().isEmpty()) {
            for (Map.Entry<String,List<String>> entry : config.asUDT().entrySet()) {
                String targetColumnName = entry.getKey();
                List<String> sourceColumns = new ArrayList<>();
                int i = 0;
                for (String column : entry.getValue()) {
                    if (isColumnNameWithAsConstruction(column)) {
                        sourceColumns.add(column);
                    } else {
                        sourceColumns.add(column + " as " + targetColumnName + i++);
                    }
                }
                Column targetColumn = targetTable.getColumns().stream()
                        .filter(c -> c.getNameWithoutQuotes()
                                .equalsIgnoreCase(entry.getKey().replace("\"", "")))
                        .findFirst()
                        .orElseThrow(() -> new RuntimeException(entry.getKey() + " not found in target table " +
                                targetTable.getSchemaName() + "." + targetTable.getTableName()));
                column2Column.add(new Column2Column(null, targetColumn, null, null, null, null, sourceColumns));
            }
        }
        return column2Column;
    }

    @Override
    public <K, T, S extends AutoCloseable, R> LogMessage transfer(Chunk<K, T, S, R> chunk, String tableName, TransferMode mode)
            throws SQLException, SourceSQLException, TargetSQLException {
        if (chunk.getSourceStorage() instanceof JDBCStorage) {
            ResultSet fetchResultSet = (ResultSet) chunk.getResultSet();

            if (fetchResultSet == null) {
                return new LogMessage(chunk.getStartTime(), System.currentTimeMillis(), "NO ROWS FETCH");
            }

            Connection connectionTo = (Connection) chunk.getTargetSession();
            try {
                switch (mode) {
                    case COPY -> { return fetchAndCopy(fetchResultSet, chunk); }
                    case UPSERT -> { return fetchAndUpsert(fetchResultSet, chunk); }
                    default -> throw new SQLException("Unknown transfer mode: " + mode);
                }
            } catch (SQLException e) {
                connectionTo.rollback();
                throw e;
            } catch (IOException e) {
                throw new RuntimeException(e);
            }

        } else {
            return chunk.getSourceStorage().transfer(chunk, tableName, mode);
        }
    }

    private LogMessage fetchAndUpsert(ResultSet fetchResultSet, Chunk<?, ?, ?, ?> chunk) throws SQLException, IOException {
        int recordCount = 0;
        Connection connectionTo = (Connection) chunk.getTargetSession();

        if (!isChunkProcessed(chunk)) {
            List<Column2Column> columnToColumnList = chunk.getT2t().column2Columns();

            List<String> columnNames = columnToColumnList.stream()
                    .map(Column2Column::targetColumn)
                    .map(Column::columnName)
                    .toList();

            String sqlUpsert = buildUpsertSql(columnNames, chunk);
//            log.log(System.Logger.Level.INFO, "Upsert SQL: " + sqlUpsert);

            int batchCounter = 0;
            int batchSize = 1000;

            int[] sourceColumnIndices = new int[columnToColumnList.size()];
            int[] sourceColumnTypes = new int[columnToColumnList.size()];
            ResultSetMetaData meta = fetchResultSet.getMetaData();
            for (int i = 0; i < columnToColumnList.size(); i++) {
                String sourceColumnName = columnToColumnList.get(i).sourceColumn().columnName().replace("\"", "");
                int index = fetchResultSet.findColumn(sourceColumnName);
                sourceColumnIndices[i] = index;
                sourceColumnTypes[i] = meta.getColumnType(index);
            }

            if (chunk.getSourceStorage() instanceof PostgresStorage) {
                try (PreparedStatement ps = connectionTo.prepareStatement(sqlUpsert)) {
                    while (fetchResultSet.next()) {

                        writeValueToStatement(columnToColumnList, sourceColumnIndices, sourceColumnTypes, fetchResultSet, chunk, ps);

                        ps.addBatch();
                        batchCounter++;

                        if (batchCounter >= batchSize) {
                            ps.executeBatch();
                            batchCounter = 0;
                        }
                        recordCount++;
                    }

                    if (batchCounter > 0) {
                        ps.executeBatch();
                    }
                }
            } else {
                try (PreparedStatement ps = connectionTo.prepareStatement(sqlUpsert)) {
                    while (fetchResultSet.next()) {

                        writeValueToStatementFromOthers(columnToColumnList, sourceColumnIndices, sourceColumnTypes, fetchResultSet, chunk, ps);

                        ps.addBatch();
                        batchCounter++;

                        if (batchCounter >= batchSize) {
                            ps.executeBatch();
                            batchCounter = 0;
                        }
                        recordCount++;
                    }

                    if (batchCounter > 0) {
                        ps.executeBatch();
                    }
                }
            }

            chunk.setCopied(recordCount);
            insertProcessedChunkInfo(chunk); // Записываем chunk_id в outbox приемника строго в этой же транзакции! [1.12]

            connectionTo.commit(); // Атомарный коммит дельты данных и метаданных! [1.12]

            return new LogMessage(chunk.getStartTime(), System.currentTimeMillis(), "PostgreSQL Delta UPSERT");
        } else {
            throw new SQLException("Chunk has already been copied (Duplicate detected during failover promote lag)", "23505");
        }
    }

    private String buildUpsertSql(List<String> columnNames, Chunk<?, ?, ?, ?> chunk) {
        Table targetTable = chunk.getT2t().targetTable();
        List<Column> pkColumnNames = targetTable.getPkColumns();
        UniqueConstraint uniqueConstraint = targetTable.getUniqueConstraints() == null ? null :
                targetTable.getUniqueConstraints().stream().filter(uc -> !uc.isNullable()).findFirst().orElse(null);
        List<Column> ucColumnNames = uniqueConstraint == null ? null : uniqueConstraint.getColumns().values().stream().toList();
        String tableName = targetTable.getSchemaName() + "." + targetTable.getFinalTableName(true);

        if ((pkColumnNames == null || pkColumnNames.isEmpty()) &&
                (ucColumnNames == null || ucColumnNames.isEmpty())) {
            throw new IllegalArgumentException("!!! To make UPSERT (Delta) for table " + tableName +
                    " must have Primary Key or Unique Not Null Constraint !!!");
        }

        List<String> upsertKeys = (pkColumnNames != null && !pkColumnNames.isEmpty()) ?
                pkColumnNames.stream().map(Column::columnName).toList() :
                ucColumnNames.stream().map(Column::columnName).toList();

        StringBuilder sql = new StringBuilder("INSERT INTO ").append(tableName).append(" (");
        sql.append(String.join(", ", columnNames)).append(") VALUES (");

        List<String> placeholders = columnNames.stream().map(c -> "?").toList();
        sql.append(String.join(", ", placeholders)).append(") ");

        sql.append("ON CONFLICT (").append(String.join(", ", upsertKeys)).append(") DO UPDATE SET ");

        List<String> updateClauses = new ArrayList<>();
        for (String col : columnNames) {
            if (!upsertKeys.contains(col)) {
                updateClauses.add(col + " = EXCLUDED." + col);
            }
        }

        sql.append(String.join(", ", updateClauses));
        if (chunk.getConfig().upsertWhereClause() != null && !chunk.getConfig().upsertWhereClause().isEmpty()) {
            sql.append(" WHERE ").append(chunk.getConfig().upsertWhereClause());
        }
//        log.log(System.Logger.Level.INFO, "Upsert SQL: " + sql);
        return sql.toString();
    }

    private void writeValueToStatement(List<Column2Column> columnToColumnList,
                                       int[] sourceColumnIndices,
                                       int[] sourceColumnTypes,
                                       ResultSet rs,
                                       Chunk<?, ?, ?, ?> chunk,
                                       PreparedStatement ps) throws SQLException, IOException {

        for (int i = 0; i < columnToColumnList.size(); i++) {
            int colIndex = sourceColumnIndices[i];
            int paramIndex = i + 1;

            Object value = rs.getObject(colIndex);
            if (value == null) {
                ps.setNull(paramIndex, sourceColumnTypes[i]);
                continue;
            }

            ps.setObject(paramIndex, value);
        }
    }

    private void writeValueToStatementFromOthers(List<Column2Column> columnToColumnList,
                                       int[] sourceColumnIndices,
                                       int[] sourceColumnTypes,
                                       ResultSet rs,
                                       Chunk<?, ?, ?, ?> chunk,
                                       PreparedStatement ps) throws SQLException, IOException {

        boolean isOracle = chunk.getSourceStorage().getClass().getName().equals(ORACLE_STORAGE_CLASS_NAME);
        for (int i = 0; i < columnToColumnList.size(); i++) {
            Column2Column entry = columnToColumnList.get(i);
            String targetType = entry.targetColumn().columnType();
            int sourceSqlType = entry.sourceColumn().dataType();
            int targetSqlType = entry.targetColumn().dataType();
            int colIndex = sourceColumnIndices[i];
            int paramIndex = i + 1;

            Object value = rs.getObject(colIndex);
            if (value == null) {
                ps.setNull(paramIndex, targetSqlType);
                continue;
            }

            // Приводим проприетарные типы Oracle (oracle.sql.TIMESTAMP, DATE и др.) к стандартным JDBC типам
            String className = value.getClass().getName();
            switch (targetType) {
                case "timestamp": {
                    ps.setTimestamp(paramIndex, rs.getTimestamp(colIndex));
                    break;
                }
                case "timestamptz": {
                    if (className.startsWith("oracle.sql.")) {
                        ps.setTimestamp(paramIndex, rs.getTimestamp(colIndex));
                    } else {
                        ps.setObject(paramIndex, value);
                    }
                    break;
                }
                case "date": {
                    ps.setDate(paramIndex, rs.getDate(colIndex));
                    break;
                }
                case "time": {
                    ps.setTime(paramIndex, rs.getTime(colIndex));
                    break;
                }
                case "json", "jsonb": {
                    org.postgresql.util.PGobject pgObject = new org.postgresql.util.PGobject();
                    pgObject.setType(targetType);
                    pgObject.setValue(value.toString());
                    ps.setObject(paramIndex, pgObject);
                    break;
                }
                case "uuid": {
                    if (value instanceof java.util.UUID) {
                        ps.setObject(paramIndex, value);
                    } else {
                        ps.setObject(paramIndex, java.util.UUID.fromString(value.toString()));
                    }
                    break;
                }
                case "bytea", "blob", "BINARY": {
                    byte[] bytes;
                    if (isOracle) {
                        bytes = switch (sourceSqlType) {
                            // RAW (-3), LONG RAW (-4)
                            case -3, -4 -> rs.getBytes(colIndex);
                            // BLOB (2004)
                            case 2004 -> convertBlobToBytes(rs, colIndex);
                            default -> rs.getBytes(colIndex);
                        };
                    } else {
                        if (value instanceof byte[]) {
                            bytes = (byte[]) value;
                        } else {
                            bytes = rs.getBytes(colIndex);
                        }
                    }
                    ps.setBytes(paramIndex, bytes);
                    break;
                }
                case "text": {
                    String s;
                    if (isOracle) {
                        if (sourceSqlType == 2005) {
                            s = convertClobToString(rs, colIndex);
                        } else {
                            s = value.toString();
                        }
                    } else {
                        s = value.toString();
                    }
                    ps.setString(paramIndex, s.replace("\u0000", ""));
                    break;
                }
                default: {
                    // Защита на случай, если Oracle вернул oracle.sql.TIMESTAMP для другого типа колонки
                    if ("oracle.sql.TIMESTAMP".equals(className) || "oracle.sql.TIMESTAMPTZ".equals(className)) {
                        ps.setTimestamp(paramIndex, rs.getTimestamp(colIndex));
                    } else if ("oracle.sql.DATE".equals(className)) {
                        ps.setDate(paramIndex, rs.getDate(colIndex));
                    } else {
                        ps.setObject(paramIndex, value);
                    }
                    break;
                }
            }
        }
    }

    @Deprecated
    @Override
    public Map<String, Column> readTargetColumnsAndTypes(Connection connectionTo, Chunk<?, ?, ?, ?> chunk) {
        Map<String, Column> columnMap = new HashMap<>();
        try {
            ResultSet resultSet = connectionTo.getMetaData().getColumns(
                    null,
                    chunk.getT2t().targetTable().getSchemaName().toLowerCase(),
                    chunk.getT2t().targetTable().getTableNameWithoutQuotes(),
                    null);
            Map<String, String> columnToColumnMap = chunk.getConfig().columnToColumn();
            Map<String, String> expressionToColumnMap = chunk.getConfig().expressionToColumn();
            Map<String, List<String>> columnFromManyMap = chunk.getConfig().columnFromMany();

            log.log(System.Logger.Level.INFO,
                    "Target table: {0}.{1}",
                    chunk.getT2t().targetTable().getSchemaName().toLowerCase(),
                    chunk.getT2t().targetTable().getTableNameWithoutQuotes());

            while (resultSet.next()) {
                String columnName = resultSet.getString(4);
                Integer dataType = resultSet.getInt(5);
                String columnType = resultSet.getString(6);
                Integer columnPosition = resultSet.getInt(17);

                log.log(System.Logger.Level.INFO, "columnName: {0}, dataType: {1}, columnType: {2}, columnPosition: {3}",
                       columnName, dataType, columnType, columnPosition);

                if (columnToColumnMap != null) {
                    columnToColumnMap
                            .entrySet()
                            .stream()
                            .filter(s -> s.getValue().replaceAll("\"", "").equalsIgnoreCase(columnName))
                            .forEach(i -> columnMap.put(i.getKey(),
                                    new Column(
                                            columnPosition,
                                            i.getValue(),
                                            columnType.equals("bigserial") ? "bigint" : columnType,
                                            dataType, null, null, null, null, 0, null, 0, null, false, false, false)));
                } else if (expressionToColumnMap == null) {
                    Table sourceTable = chunk.getT2t().sourceTable();
                    sourceTable.getColumns().forEach(column -> columnMap.put(column.columnName(), column));
                }

                if (expressionToColumnMap != null) {
                    expressionToColumnMap
                            .entrySet()
                            .stream()
                            .filter(s -> s.getValue().replaceAll("\"", "").equalsIgnoreCase(columnName))
                            .forEach(i -> columnMap.put(columnName,
                                    new Column(
                                            columnPosition,
                                            i.getValue(),
                                            columnType.equals("bigserial") ? "bigint" : columnType,
                                            dataType, null, null, null, null, 0 , null, 0, null, false, false, false)));
                }

                if (columnFromManyMap != null) {
                    columnFromManyMap
                            .entrySet()
                            .stream()
                            .filter(s -> s.getKey().replaceAll("\"", "").equalsIgnoreCase(columnName))
                            .forEach(i -> columnMap.put(i.getKey(),
                                    new Column(
                                            columnPosition,
                                            i.getKey(),
                                            columnType.equals("bigserial") ? "bigint" : columnType,
                                            dataType, null, null, null, null, 0 , null, 0, null, false, false, false)));
                }
            }
            resultSet.close();
        } catch (SQLException e) {
            log.log(System.Logger.Level.ERROR, "", e);
//            log.error("{}", e.getMessage());
        }
        return columnMap;
    }

    private LogMessage fetchAndCopy(ResultSet fetchResultSet,
                                    Chunk<?, ?, ?, ?> chunk) throws SQLException, SourceSQLException, IOException {
        int recordCount = 0;
        Connection connectionTo = (Connection) chunk.getTargetSession();

        if (!isChunkProcessed(chunk)) {
            List<Column2Column> columnToColumnList = chunk.getT2t().column2Columns();
            int[] sourceColumnIndices = new int[columnToColumnList.size()];
            int[] sourceColumnTypes = new int[columnToColumnList.size()];
            ResultSetMetaData meta = fetchResultSet.getMetaData();
            for (int i = 0; i < columnToColumnList.size(); i++) {
                String sourceColumnName = columnToColumnList.get(i).sourceColumn().columnName().replace("\"", "");
                int index = fetchResultSet.findColumn(sourceColumnName);
                sourceColumnIndices[i] = index;
                sourceColumnTypes[i] = meta.getColumnType(index);
            }
            List<String> columnNames = columnToColumnList.stream().map(Column2Column::targetColumn).map(Column::columnName).toList();

            String tableNameWithSchema = chunk.getT2t().targetTable().getSchemaName() + "." +
                    chunk.getT2t().targetTable().getFinalTableName(true);
            String sqlCopy = "COPY " + tableNameWithSchema + " (" + String.join(", ", columnNames) + ") FROM STDIN BINARY";

            int pgStreamBufferSize = 1024 * 1024;
            int javaBufferSize = 64 * 1024;
            PGConnection pgConnection = connectionTo.unwrap(PGConnection.class);

            try (PGCopyOutputStream os = new PGCopyOutputStream(pgConnection, sqlCopy, pgStreamBufferSize);
                 PgBinaryWriter writer = new PgBinaryWriter(os, javaBufferSize)) {
                while (fetchResultSet.next()) {
                    writer.startRow((short) columnNames.size());
                    writeValue(columnToColumnList, sourceColumnIndices, sourceColumnTypes, fetchResultSet, chunk, writer);
                    recordCount++;
                }
            } catch (Exception e) {
                Throwable current = e;
                while (current != null) {
                    if (current instanceof PSQLException psqlex) {
                        throw new SQLException(psqlex.getMessage(), psqlex.getSQLState());
                    }
                    current = current.getCause();
                }
                throw e;
            }

            chunk.setCopied(recordCount);
            insertProcessedChunkInfo(chunk);
            connectionTo.commit();

            return new LogMessage(chunk.getStartTime(), System.currentTimeMillis(), "PostgreSQL COPY");
        } else {
            throw new SQLException("Chunk has already been copied (Duplicate detected during failover promote lag)", "23505");
        }
    }

    private void writeValue(List<Column2Column> columnToColumnList,
                            int[] sourceColumnIndices,
                            int[] sourceColumnTypes,
                            ResultSet rs,
                            Chunk<?, ?, ?, ?> chunk,
                            PgBinaryWriter writer) throws SQLException, IOException {
        boolean isOracle = chunk.getSourceStorage().getClass().getName().equals(ORACLE_STORAGE_CLASS_NAME);
        for (int i = 0; i < columnToColumnList.size(); i++) {
            Column2Column entry = columnToColumnList.get(i);
            String sourceColumn = entry.sourceColumn().columnName().replace("\"", "");
            String targetColumn = entry.targetColumn().columnName().replace("\"", "");
            String targetType = entry.targetColumn().columnType();

            int colIndex = sourceColumnIndices[i];
            int sourceSqlType = sourceColumnTypes[i];

            Object value = rs.getObject(colIndex);
            if (value == null) {
                writer.writeNull();
                continue;
            }

            switch (targetType) {
                case "json", "varchar", "bpchar", "char", "character": {
                    String s;
                    if (value instanceof org.postgresql.util.PGobject pgObject) {
                        s = pgObject.getValue();
                    } else if (value instanceof java.sql.SQLXML sqlXml) {
                        s = sqlXml.getString();
                    } else {
                        s = value.toString();
                    }
                    writer.writeString(s != null ? s.replace("\u0000", "") : "");
                    break;
                }

                case "xml": {
                    String s;
                    if (value instanceof java.sql.SQLXML sqlXml) {
                        s = sqlXml.getString();
                    } else if (value instanceof org.postgresql.util.PGobject pgObject) {
                        s = pgObject.getValue();
                    } else {
                        s = value.toString();
                    }
                    writer.writeXml(s != null ? s.replace("\u0000", "") : "");
                    break;
                }

                case "_text": {
                    String[] arr;
                    if (value instanceof java.sql.Array) {
                        arr = (String[]) ((java.sql.Array) value).getArray();
                    } else {
                        arr = (String[]) value;
                    }
                    writer.writeTextArray(arr);
                    break;
                }

                case "_varchar": {
                    String[] arr;
                    if (value instanceof java.sql.Array) {
                        arr = (String[]) ((java.sql.Array) value).getArray();
                    } else {
                        arr = (String[]) value;
                    }
                    writer.writeVarcharArray(arr);
                    break;
                }

                case "text": {
                    String s;
                    if (isOracle) {
                        if (sourceSqlType == 2005) {
                            s = convertClobToString(rs, sourceColumn);
                        } else {
                            s = value.toString();
                        }
                    } else {
                        s = value.toString();
                    }
                    writer.writeString(s != null ? s.replace("\u0000", "") : "");
                    break;
                }

                case "jsonb": {
                    String s;
                    if (isOracle) {
                        s = switch (sourceSqlType) {
                            case 2005, 2011 -> convertClobToString(rs, sourceColumn).replace("\u0000", "");
                            default -> (value instanceof org.postgresql.util.PGobject pgo ?
                                    pgo.getValue() : value.toString()).replace("\u0000", "");
                        };
                    } else {
                        if (value instanceof org.postgresql.util.PGobject pgObject) {
                            s = pgObject.getValue();
                        } else {
                            s = (String) value;
                        }
                    }
                    writer.writeJsonb(s);
                    break;
                }

                case "_jsonb", "jsonb[]": {
                    String[] jsonStrings = null;

                    if (value instanceof java.sql.Array sqlArray) {
                        Object arrayData = sqlArray.getArray();
                        if (arrayData instanceof Object[] objArray) {
                            jsonStrings = new String[objArray.length];
                            for (int idx = 0; idx < objArray.length; idx++) {
                                Object elem = objArray[idx];
                                if (elem == null) {
                                    jsonStrings[idx] = null;
                                } else if (elem instanceof org.postgresql.util.PGobject pgObj) {
                                    jsonStrings[idx] = pgObj.getValue();
                                } else {
                                    jsonStrings[idx] = elem.toString();
                                }
                            }
                        }
                    } else if (value instanceof String[] strArray) {
                        jsonStrings = strArray;
                    } else if (value instanceof String strValue) {
                        // Текстовый fallback, если данные пришли в виде строки '{...}'
                        if (strValue.startsWith("{") && strValue.endsWith("}")) {
                            strValue = strValue.substring(1, strValue.length() - 1);
                            jsonStrings = strValue.split(",");
                        } else {
                            jsonStrings = new String[]{strValue};
                        }
                    }

                    // Обязательно вычищаем нулл-байты, чтобы бинарный COPY не ругался на некорректные строки
                    if (jsonStrings != null) {
                        for (int idx = 0; idx < jsonStrings.length; idx++) {
                            if (jsonStrings[idx] != null) {
                                jsonStrings[idx] = jsonStrings[idx].replace("\u0000", "");
                            }
                        }
                    }

                    writer.writeJsonbArray(jsonStrings);
                    break;
                }


                case "money", "numeric", "decimal", "NUMBER": {
                    if (value instanceof BigDecimal bd) {
                        writer.writeNumeric(bd);
                    } else if (value instanceof Number num) {
                        writer.writeNumeric(new BigDecimal(num.toString()));
                    } else {
                        writer.writeNumeric(new BigDecimal(value.toString()));
                    }
                    break;
                }

                case "int", "serial", "int4": {
                    if (value instanceof Number number) {
                        writer.writeInt(number.intValue());
                    } else {
                        writer.writeInt(Integer.parseInt(value.toString()));
                    }
                    break;
                }

                case "oid": {
                    int targetLoid;

                    if (value instanceof Number number) {
                        long sourceLoid = number.longValue();
                        if (sourceLoid == 0) {
                            writer.writeNull();
                            break;
                        }

                        Connection connectionFrom = rs.getStatement().getConnection();
                        PGConnection pgConnFrom = connectionFrom.unwrap(PGConnection.class);
                        LargeObjectManager lobjManagerFrom = pgConnFrom.getLargeObjectAPI();

                        try (Connection loWriteConnection = chunk.getTargetStorage().getPoolConnection()) {
                            loWriteConnection.setAutoCommit(false);
                            try (LargeObject lobjFrom = lobjManagerFrom.open(sourceLoid, LargeObjectManager.READ);
                                 InputStream is = lobjFrom.getInputStream()) {
                                targetLoid = createPostgresLargeObject(loWriteConnection, is);
                            }
                            loWriteConnection.commit();
                        }

                    } else {
                        throw new SQLException("Cannot convert " + value.getClass().getName() + " to OID");
                    }

                    writer.writeInt(targetLoid);
                    break;
                }

                case "smallserial", "int2": {
                    if (value instanceof Number number) {
                        writer.writeShort(number.shortValue());
                    } else {
                        writer.writeShort(Short.parseShort(value.toString()));
                    }
                    break;
                }

                case "bigint", "int8": {
                    if (value instanceof Number number) {
                        writer.writeLong(number.longValue());
                    } else {
                        writer.writeLong(Long.parseLong(value.toString()));
                    }
                    break;
                }

                case "float4", "real" : {
                    if (value instanceof Number number) {
                        writer.writeFloat(number.floatValue());
                    } else {
                        writer.writeFloat(Float.parseFloat(value.toString()));
                    }
                    break;
                }

                case "float8", "double precision": {
                    if (value instanceof Boolean bool) {
                        writer.writeBoolean(bool);
                    } else if (value instanceof Number number) {
                        writer.writeDouble(number.doubleValue());
                    } else {
                        writer.writeDouble(Double.parseDouble(value.toString()));
                    }
                    break;
                }

                case "bool": {
                    if (value instanceof Number number) {
                        writer.writeBoolean(number.intValue() > 0);
                    } else {
                        writer.writeBoolean(Boolean.parseBoolean(value.toString()));
                    }
                    break;
                }

                case "uuid": {
                    UUID uuid = null;
                    try {
                        uuid = (UUID) value;
                    } catch (ClassCastException e) {
                        try {
                            uuid = UUID.fromString((String) value);
                        } catch (Exception e1) {
                            log.log(System.Logger.Level.ERROR, "{0}.{1} : {2} {3} {4}",
                                    chunk.getT2t().targetTable().getSchemaName(),
                                    chunk.getT2t().targetTable().getTableName(),
                                    targetColumn, value, getStackTrace(e1));
                        }
                    }
                    writer.writeUuid(uuid);
                    break;
                }

                case "date": {
                    switch (value) {
                        case Timestamp timestamp -> writer.writeDate(timestamp.toLocalDateTime().toLocalDate());
                        case Date sqlDate -> writer.writeDate(sqlDate.toLocalDate());
                        case LocalDate localDate -> writer.writeDate(localDate);
                        default ->
                                throw new SQLException("Cannot map " + value.getClass().getName() + " to PostgreSQL DATE");
                    }
                    break;
                }

                case "timestamp", "timestamp without time zone": {
                    LocalDateTime ldt = null;
                    try {
                        ldt = rs.getObject(sourceColumn, LocalDateTime.class);
                    } catch (Exception ex) {
                        java.sql.Timestamp ts = rs.getTimestamp(sourceColumn);
                        if (ts != null) {
                            ldt = ts.toLocalDateTime();
                        }
                    }

                    if (ldt == null) {
                        writer.writeNull();
                    } else {
                        writer.writeTimestamp(ldt);
                    }
                    break;
                }

                case "timestamptz", "timestamp with time zone": {
                    OffsetDateTime odt = null;
                    try {
                        odt = rs.getObject(sourceColumn, OffsetDateTime.class);
                    } catch (Exception ex) {
                        Timestamp ts = rs.getTimestamp(sourceColumn);
                        if (ts != null) {
                            odt = ts.toInstant().atZone(java.time.ZoneId.systemDefault()).toOffsetDateTime();
                        }
                    }

                    if (odt == null) {
                        writer.writeNull();
                    } else {
                        writer.writeTimestampTz(odt);
                    }
                    break;
                }

                case "time", "time without time zone": {
                    if (value instanceof java.sql.Time sqlTime) {
                        writer.writeTime(sqlTime.toLocalTime());
                    } else if (value instanceof LocalTime localTime) {
                        writer.writeTime(localTime);
                    }
                    break;
                }

                case "bytea", "blob", "BINARY": {
                    byte[] bytes = null; // По умолчанию null

                    if (isOracle) {
                        bytes = switch (sourceSqlType) {
                            // RAW (-3), LONG RAW (-4)
                            case -3, -4 -> rs.getBytes(sourceColumn);
                            // BLOB (2004)
                            case 2004 -> convertBlobToBytes(rs, sourceColumn);
                            default -> rs.getBytes(sourceColumn);
                        };
                    } else {
                        if (value instanceof byte[]) {
                            bytes = (byte[]) value;
                        } else {
                            bytes = rs.getBytes(sourceColumn);
                        }
                    }
                    if (bytes == null) {
                        writer.writeNull();
                    } else {
                        writer.writeBytea(bytes);
                    }
                    break;
                }

                case "inet": {
                    java.net.InetAddress inetAddress;
                    if (value instanceof java.net.InetAddress) {
                        inetAddress = (java.net.InetAddress) value;
                    } else {
                        String ipStr = value.toString().trim();
                        inetAddress = java.net.InetAddress.getByName(ipStr);
                    }
                    writer.writeInet(inetAddress);
                    break;
                }

                case "hstore": {
                    java.util.Map<String, String> hstoreMap;
                    if (value instanceof java.util.Map) {
                        @SuppressWarnings("unchecked")
                        java.util.Map<String, String> castedMap = (java.util.Map<String, String>) value;
                        hstoreMap = castedMap;
                    } else {
                        hstoreMap = parseHstoreString(value.toString());
                    }
                    writer.writeHstore(hstoreMap);
                    break;
                }

                case "_bigint", "_int8": {
                    Long[] arr;
                    switch (value) {
                        case Array sqlArray -> {
                            Object innerArray = sqlArray.getArray();
                            if (innerArray instanceof long[] primitiveArr) {
                                arr = Arrays.stream(primitiveArr).boxed().toArray(Long[]::new);
                            } else if (innerArray instanceof Number[] numberArr) {
                                arr = Arrays.stream(numberArr).map(Number::longValue).toArray(Long[]::new);
                            } else {
                                arr = (Long[]) innerArray;
                            }
                        }
                        case long[] primitiveArr -> arr = Arrays.stream(primitiveArr).boxed().toArray(Long[]::new);
                        case Number[] numberArr ->
                                arr = Arrays.stream(numberArr).map(Number::longValue).toArray(Long[]::new);
                        default -> arr = (Long[]) value;
                    }
                    writer.writeLongArray(arr);
                    break;
                }

                case "_uuid": {
                    UUID[] arr;
                    if (value instanceof java.sql.Array sqlArray) {
                        arr = (UUID[]) sqlArray.getArray();
                    } else if (value instanceof String[] strArr) {
                        arr = java.util.Arrays.stream(strArr).map(s -> s != null ? UUID.fromString(s) : null).toArray(UUID[]::new);
                    } else {
                        arr = (UUID[]) value;
                    }
                    writer.writeUuidArray(arr);
                    break;
                }

                case "tstzrange": {
                    String rangeStr = null;

                    if (value instanceof org.postgresql.util.PGobject pgObject) {
                        rangeStr = pgObject.getValue();
                    } else {
                        rangeStr = value.toString();
                    }

                    if (rangeStr == null || rangeStr.equalsIgnoreCase("empty")) {
                        writer.writeEmptyRange();
                        break;
                    }

                    boolean lowerInclusive = rangeStr.startsWith("[");
                    boolean upperInclusive = rangeStr.endsWith("]");

                    String content = rangeStr.substring(1, rangeStr.length() - 1);

                    String[] parts = content.split(",");

                    ZonedDateTime lowerBound = null;
                    ZonedDateTime upperBound = null;

                    if (parts.length > 0 && !parts[0].trim().isEmpty() && !parts[0].contains("infinity")) {
                        String lowerStr = parts[0].replace("\"", "").trim();
                        if (lowerStr.contains(" ") && !lowerStr.contains("T")) {
                            lowerStr = lowerStr.replace(" ", "T");
                        }
                        lowerBound = java.time.OffsetDateTime.parse(lowerStr).toZonedDateTime();
                    }

                    if (parts.length > 1 && !parts[1].trim().isEmpty() && !parts[1].contains("infinity")) {
                        String upperStr = parts[1].replace("\"", "").trim();
                        if (upperStr.contains(" ") && !upperStr.contains("T")) {
                            upperStr = upperStr.replace(" ", "T");
                        }
                        upperBound = java.time.OffsetDateTime.parse(upperStr).toZonedDateTime();
                    }

                    writer.writeTstzRange(lowerBound, lowerInclusive, upperBound, upperInclusive);
                    break;
                }

                case "interval": {
                    int months = 0;
                    int days = 0;
                    long micros = 0;

                    if (isOracle) {
                        JDBCStorage jdbcSourceStorage = chunk.getSourceStorage().unwrap(JDBCStorage.class);

                        byte[] oracleBytes = rs.getBytes(sourceColumn);
                        if (oracleBytes == null) {
                            writer.writeNull();
                            break;
                        }

                        switch (sourceSqlType) {
                            // INTERVALYM
                            case -103: {
                                byte[] convertedBytes = jdbcSourceStorage.intervalYM2Interval((java.io.Serializable) value);
                                PgIntervalComponents comps = byteArrayYMToInterval(convertedBytes);
                                months = comps.months();
                                break;
                            }
                            // INTERVALDS
                            case -104: {
                                byte[] convertedBytes = jdbcSourceStorage.intervalDS2Interval((java.io.Serializable) value);
                                PgIntervalComponents comps = byteArrayDSToInterval(convertedBytes);
                                days = comps.days();
                                micros = comps.microseconds();
                                break;
                            }
                            default:
                                break;
                        }
                    } else {
                        if (value instanceof org.postgresql.util.PGInterval pgInterval) {
                            months = pgInterval.getYears() * 12 + pgInterval.getMonths();
                            days = pgInterval.getDays();
                            micros = (pgInterval.getHours() * 3600L + pgInterval.getMinutes() * 60L + (int) pgInterval.getSeconds()) * 1_000_000L
                                    + pgInterval.getMicroSeconds();
                        }
                    }

                    writer.writeInterval(months, days, micros);
                    break;
                }

                default:
                    if (chunk.getConfig().tryCharIfAny() != null) {
                        if (chunk.getConfig().tryCharIfAny().contains(targetColumn)) {
                            String s;
                            if (value instanceof org.postgresql.util.PGobject pgObject) {
                                s = pgObject.getValue();
                            } else {
                                s = (String) value;
                            }
                            writer.writeString(s != null ? s.replace("\u0000", "") : "");
                            break;
                        } else {
//                            log.error("There is no handler for type: {}  for column: {}", targetType, targetColumn);
                            throw new RuntimeException("There is no handler for type: " + targetType + "  for column: " + targetColumn);
                        }
                    } else {
                        log.log(System.Logger.Level.ERROR, "tryCharIfAny is NULL for Table: {0}.{1} Column: {2} Type: {3}",
                                chunk.getT2t().targetTable().getSchemaName(),
                                chunk.getT2t().targetTable().getTableName(),
                                targetType, targetColumn);
//                        log.error("tryCharIfAny is NULL for Table: {}.{} Column: {} Type: {}",
//                                chunk.getT2t().targetTable().getSchemaName(),
//                                chunk.getT2t().targetTable().getTableName(),
//                                targetType, targetColumn);
                        throw new RuntimeException("Unsupported type: " + targetType + " for column: " + targetColumn);
                    }
            }
        }
    }

    private int createPostgresLargeObject(Connection pgConnection, InputStream sourceStream) throws SQLException, IOException {
        org.postgresql.PGConnection pgConn = pgConnection.unwrap(org.postgresql.PGConnection.class);
        LargeObjectManager lobjManager = pgConn.getLargeObjectAPI();

        long loidLong = lobjManager.createLO(LargeObjectManager.WRITE);
        int loid = (int) loidLong;

        try (LargeObject lobj = lobjManager.open(loidLong, LargeObjectManager.WRITE)) {
            byte[] buffer = new byte[64 * 1024];
            int bytesRead;
            while ((bytesRead = sourceStream.read(buffer)) != -1) {
                lobj.write(buffer, 0, bytesRead);
            }
        }

        return loid;
    }

    @Override
    public String buildFetchStatement(Config config, Table2Table t2t) {
        List<Column2Column> sortedColumn2Columns = t2t.getSortedColumn2ColumnByTargetColumnPosition();
        List<String> asColumns = new ArrayList<>(sortedColumn2Columns
                .stream()
                .filter(c2c -> c2c.sourceColumn() != null)
                .map(c2c -> c2c.sourceExpression() == null ? c2c.sourceColumn().columnName() : c2c.sourceExpression())
                .toList());
        List<String> asList = t2t.column2Columns()
                .stream()
                .map(Column2Column::asList)
                .filter(Objects::nonNull)
                .flatMap(Collection::stream)
                .distinct()
                .toList();
        List<String> asSet = t2t.column2Columns()
                .stream()
                .map(Column2Column::asSet)
                .filter(Objects::nonNull)
                .flatMap(Collection::stream)
                .distinct()
                .toList();
        List<KV> asMap = t2t.column2Columns()
                .stream()
                .map(Column2Column::asMap)
                .filter(Objects::nonNull)
                .flatMap(Collection::stream)
                .distinct()
                .toList();
        List<String> asUDT = t2t.column2Columns()
                .stream()
                .map(Column2Column::asUDT)
                .filter(Objects::nonNull)
                .flatMap(Collection::stream)
                .distinct()
                .toList();
        Set<String> set = new HashSet<>();
        set.addAll(asList);
        set.addAll(asSet);
        set.addAll(asMap.stream().map(KV::key).toList());
        set.addAll(asMap.stream().map(KV::value).toList());
        set.addAll(asUDT);
        asColumns.addAll(set);
        String columnToColumn = String.join(", ", asColumns);
        return PGKeywords.SELECT + " " +
                columnToColumn + " " +
                (t2t.ttlColumn() == null ? "" : ( ", " + t2t.ttlColumn().defaultValue() + " as " + t2t.ttlColumn().columnName() + " ")) +
                (t2t.timestampColumn() == null ? "" : ( ", " + t2t.timestampColumn().defaultValue() + " as " + t2t.timestampColumn().columnName() + " ")) +
                PGKeywords.FROM + " " +
                config.fromSchemaName() +
                "." +
                config.fromTableName() + " " +
                (config.fromTableAlias() == null ? "" : config.fromTableAlias()) + " " +
                (config.fromTableAdds() == null ? "" : config.fromTableAdds()) + " " +
                PGKeywords.WHERE + " " +
                (config.fetchWhereClause() == null ? "" : " ( " + config.fetchWhereClause() + " ) and ") + " " +
                (config.fromTableAlias() == null ? "" : config.fromTableAlias() + ".") +
                "ctid >= concat('(', ? ,',1)')::tid and " +
                (config.fromTableAlias() == null ? "" : config.fromTableAlias() + ".") +
                "ctid < concat('(', ? ,',1)')::tid";
    }

    @Override
    public void createPrimaryKeys() {
        Map<Table, Table> tables = getTables();
        try (Connection targetConnection = getPoolConnection()) {
            for (Map.Entry<Table, Table> entry : tables.entrySet()) {
                Table targetTable = entry.getValue();
                targetTable.createPrimaryKey(targetConnection);
            }
        } catch (SQLException e) {
            log.log(System.Logger.Level.ERROR, "{0}", getStackTrace(e));
//            log.error("{}", getStackTrace(e));
        }
    }

    @Override
    public void createIndexes() {
        Map<Table, Table> tables = getTables();
        try (Connection targetConnection = getPoolConnection()){
            for (Map.Entry<Table, Table> entry : tables.entrySet()) {
                Table taregtTable = entry.getValue();
                taregtTable.createIndexes(targetConnection);
            }
        } catch (SQLException e) {
            log.log(System.Logger.Level.ERROR, "{0}", getStackTrace(e));
//            log.error("{}", getStackTrace(e));
        }
    }

    @Override
    public void createForeignKeys() {
        Map<Table, Table> tables = getTables();
        try (Connection targetConnection = getPoolConnection()) {
            for (Map.Entry<Table, Table> entry : tables.entrySet()) {
                Table taregtTable = entry.getValue();
                taregtTable.createForeignKeys(targetConnection);
            }
        } catch (SQLException e) {
            log.log(System.Logger.Level.ERROR, "{0}", getStackTrace(e));
        }
    }

    @Override
    public void createUniqueConstraints() {
        Map<Table, Table> tables = getTables();
        try (Connection targetConnection = getPoolConnection()) {
            for (Map.Entry<Table, Table> entry : tables.entrySet()) {
                Table taregtTable = entry.getValue();
                taregtTable.createUniqueConstraints(targetConnection);
            }
        } catch (SQLException e) {
            log.log(System.Logger.Level.ERROR, "{0}", getStackTrace(e));
        }
    }

    @Override
    public Map.Entry<String,Long> getSystemChangeNumberWithTrxId() throws SQLException {
        try (Statement st = ((Connection)getPoolConnection()).createStatement();
             ResultSet rs = st.executeQuery(SQL_PG_CURRENT_LSN_AND_XID)) {
            if (rs.next()) {
                String lsn = rs.getString(1);
                Long xid = rs.getLong(2);
                return Map.entry(LogSequenceNumber.valueOf(lsn).asString(), xid);
            } else {
                return Map.entry(LogSequenceNumber.INVALID_LSN.asString(), 0L);
            }
        }
    }

    @Override
    public void preChecks(List<Config> configs) throws SQLException {
        try (Connection connection = getPoolConnection()) {
            for (Config config : configs) {
                Table table = configToTable(config.fromSchemaName(), config.fromTableName());
                TableAttrs tableAttrs = getTableAttrs(connection, table);
                if (tableAttrs.relkind() == 'p') {
                    throw new SQLException("Partitioned tables are not supported: "
                            + table.getSchemaName() + '.' + table.getTableName());
                }
            }
        }
    }

    @Override
    public void fulfillChunks(List<Config> configs,
                              boolean sync,
                              int required) throws SQLException {
        if (clusterMode) return;
        try (Connection connection = getPoolConnection()) {
            fulfillChunks(configs, required, connection);
            connection.commit();
            log.log(System.Logger.Level.INFO, "Chunk table {0} fulfilled successfully by {1}",
                    getOutboxTable().tableToString(), getInstanceUuid());
        }
    }

    private void fulfillChunks(List<Config> configs,
                               int required,
                               Connection connection) throws SQLException {
        for (Config config : configs) {
            long reltuples = 0;
            long relpages = 0;
            long max_end_page;
            Table table = configToTable(config.fromSchemaName(), config.fromTableName());

            try (PreparedStatement preparedStatement = connection.prepareStatement(SQL_NUMBER_OF_TUPLES)) {
                preparedStatement.setString(1, table.getSchemaName().toLowerCase());
                preparedStatement.setString(2, table.getFinalTableName(false));
                try (ResultSet resultSet = preparedStatement.executeQuery()) {
                    while (resultSet.next()) {
                        reltuples = resultSet.getLong("reltuples");
                        relpages = resultSet.getLong("relpages");
                    }
                }
            }

            long heap_blks_total = getTotalPagesOfTable(connection, table);
            long v = reltuples <= 0 && relpages <= 1 ? relpages + 1 :
                    (int) Math.round(relpages / (reltuples / (double) required));
            long pagesInChunk = Math.min(v, relpages + 1);
            log.log(System.Logger.Level.DEBUG,
                    "{0}.{1} \t\t\t relpages : {2}\t heap_blks_total : {3}\t reltuples : {4}\t rowsInChunk : {5}\t pagesInChunk : {6} ",
                    config.fromSchemaName(),
                    config.fromTableName(),
                    String.valueOf(relpages),
                    String.valueOf(heap_blks_total),
                    String.valueOf(reltuples),
                    String.valueOf((double) required),
                    String.valueOf(pagesInChunk));
            insertCtidChunksV2(connection, config, table, 0, relpages, pagesInChunk,
                    ChunkStatus.UNASSIGNED, required, getOutboxTable().tableToString());

            max_end_page = getMaxEndPageOfChunks(connection, config, getOutboxTable().tableToString());

            // всавка последних чанков
            if (heap_blks_total > max_end_page) {
                insertCtidChunksV2(connection, config, table, max_end_page, heap_blks_total,
                        pagesInChunk, ChunkStatus.UNASSIGNED, required, getOutboxTable().tableToString());
                max_end_page = getMaxEndPageOfChunks(connection, config, getOutboxTable().tableToString());
            }

            // вставка чанка для снапшота
            if (this.snapshotIsolationEnabled) {
                insertCtidChunkForSnapshot(connection, config, table, max_end_page, heap_blks_total,
                        pagesInChunk, ChunkStatus.UNASSIGNED, required, getOutboxTable().tableToString());
            }
        }
    }

    record TableAttrs (long reltuples, long relpages, char relkind){}

    private TableAttrs getTableAttrs(Connection connection, Table table) throws SQLException {
        try (PreparedStatement preparedStatement = connection.prepareStatement(SQL_NUMBER_OF_TUPLES);) {
            preparedStatement.setString(1, table.getSchemaName().toLowerCase());
            preparedStatement.setString(2, table.getFinalTableName(false));
            try (ResultSet resultSet = preparedStatement.executeQuery()) {
                if (resultSet.next()) {
                    return new TableAttrs(
                            resultSet.getLong("reltuples"),
                            resultSet.getLong("relpages"),
                            resultSet.getString("relkind").charAt(0));
                } else {
                    throw new RuntimeException("Table " + table.getSchemaName() + "." + table.getFinalTableName(false) + " not found");
                }
            }
        }
    }

    @Override
    public void createGlobalOutbox() throws SQLException {
        try (Connection connection = getPoolConnection();
             Statement createTable = connection.createStatement()) {
            createTable.executeUpdate(DDL_CREATE_OUTBOX_TABLE.replace("$tableName",
                    getOutboxTable().tableToString()));
            connection.commit();
            log.log(System.Logger.Level.INFO, "Outbox table {0} created successfully", getOutboxTable().tableToString());
        } catch (SQLException e) {
            log.log(System.Logger.Level.WARNING, "Outbox table {0} already exists", getOutboxTable().tableToString());
            throw new SQLException(e);
        }
    }

    @Override
    public void createChunkTable(List<Config> configs, int rows) throws SQLException {
        try (Connection connection = this.getPoolConnection();
             Statement createTable = connection.createStatement()) {
            if (!clusterMode) {
                createTable.executeUpdate(DDL_CREATE_CHUNK_TABLE.replace("$tableName",
                        getOutboxTable().tableToString()));
                connection.commit();
                log.log(System.Logger.Level.INFO, "Chunk table {0} created successfully by {1}",
                        getOutboxTable().tableToString(), getInstanceUuid());
            } else {
                createTable.executeUpdate(DDL_CREATE_CHUNK_TABLE.replace("$tableName",
                        getOutboxTable().tableToString()));
                log.log(System.Logger.Level.INFO, "Chunk table {0} created successfully by {1}",
                        getOutboxTable().tableToString(), getInstanceUuid());
                fulfillChunks(configs, rows, connection);
/*
                try {
                    Thread.sleep(2_000);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
*/
                connection.commit();
            }
        } catch (SQLException e) {
            log.log(System.Logger.Level.ERROR, "Chunk table {0} already exists {1}",
                    getOutboxTable().tableToString(), getInstanceUuid());
            throw new SQLException(e);
        }
    }

    @Override
    public void dropChunkTable(List<Config> configs) throws SQLException {
        try (Connection connection = this.getPoolConnection();
             Statement dropTable = connection.createStatement()) {
            dropTable.executeUpdate(DDL_DROP_CHUNK_TABLE.replace("$tableName", getOutboxTable().tableToString()));
            connection.commit();
        }
    }

    @Override
    public void dropOutboxTable(boolean sync) throws SQLException {
        try (Connection connection = getPoolConnection();
             Statement dropTable = connection.createStatement()){
            dropTable.executeUpdate(DDL_DROP_OUTBOX_TABLE.replace("$tableName",
                    getOutboxTable().tableToString()));
            connection.commit();
        }
    }

    public boolean isChunkProcessed(Chunk<?, ?, ?, ?> chunk) {
        Connection connectionTo = (Connection) chunk.getTargetSession();
        try (PreparedStatement ps = connectionTo.prepareStatement(DML_SELECT_OUTBOX_TABLE.replace(
                     "$tableName", getOutboxTable().tableToString()))) {
            ps.setLong(1, (Long) chunk.getId());
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void insertProcessedChunkInfo(Chunk<?, ?, ?, ?> chunk) throws SQLException {
        try {
            Connection connection = (Connection) chunk.getTargetSession();
            PreparedStatement ps = connection.prepareStatement(DML_INSERT_OUTBOX_TABLE.replace(
                    "$tableName", getOutboxTable().tableToString()));
            ps.setLong(1, (Long) chunk.getId());
            ps.setString(2, chunk.getConfig().fromTaskName());
            ps.setLong(3, chunk.getCopied());
            long r = ps.executeUpdate();
            ps.close();
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public Table configToTable(String schemaName, String tableName) {
        int storageVersion = storageMajorVersion == 0 ? getStorageMajorVersion() : storageMajorVersion;
        return new PGTable(schemaName, tableName, storageVersion);
    }

    @Override
    public void enrichTable(Table table) throws SQLException {
        try (Connection session = getPoolConnection()) {
            table.enrichTable(session);
        }
    }

    @Override
    public void enrichTable(Table sourceTable, Table targetTable) throws SQLException {
        try (Connection session = getPoolConnection()) {
            if (!targetTable.enrichTable(session) && sourceTable.getClass().equals(targetTable.getClass())) {
                targetTable.setOptions(sourceTable.getOptions());
                targetTable.setColumns(sourceTable.getColumns());
                targetTable.create((Connection) session);
            } else {
                targetTable.enrichTable(session);
            }
        }
    }

    @Override
    public  <K, T, S extends AutoCloseable, R, W> W getWriter(Chunk<K, T, S, R> chunk,
                            String tableName) throws SQLException {
        Connection connectionTo = (Connection) chunk.getTargetSession();
        List<Column2Column> columnToColumnMap = chunk.getT2t().column2Columns();
        List<String> columnNames = columnToColumnMap.stream().map(Column2Column::targetColumn).map(Column::columnName).toList();

        String tableNameWithSchema = chunk.getT2t().targetTable().getSchemaName() + "." +
                chunk.getT2t().targetTable().getFinalTableName(true);
        String sql = "COPY " + tableNameWithSchema + " (" + String.join(", ", columnNames) + ") FROM STDIN BINARY";

        int pgStreamBufferSize = 1024 * 1024;
        int javaBufferSize = 64 * 1024;
        PGConnection pgConnection = connectionTo.unwrap(PGConnection.class);
        PGCopyOutputStream os = new PGCopyOutputStream(pgConnection, sql, pgStreamBufferSize);
        try {
            PgBinaryWriter writer = new PgBinaryWriter(os, javaBufferSize);
            return (W) writer;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public <K, T, S extends AutoCloseable, R, V> void insertColumnValue(List<ColumnValue<V>> columnValues,
                                         Chunk<K, T, S, R> chunk) throws SQLException {
        try {
            PgBinaryWriter pgBinaryWriter = (PgBinaryWriter) chunk.getWriter();
            pgBinaryWriter.startRow((short) columnValues.size());
            writeValue(pgBinaryWriter, columnValues, chunk);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private <K, T, S extends AutoCloseable, R, V> void writeValue(PgBinaryWriter writer,
                                                                  List<ColumnValue<V>> columnValues,
                                                                  Chunk<K, T, S, R> chunk) throws IOException, SQLException {
        for (ColumnValue<V> columnValue : columnValues) {
            String targetColumnName = columnValue.targetColumn().columnName();
            String targetType = columnValue.targetColumn().columnType();
            V value = columnValue.value();

            if (value == null) {
                writer.writeNull();
                continue;
            }

            switch (targetType) {
                case "int", "serial", "int4": {
                    if (value instanceof Number number) {
                        writer.writeInt(number.intValue());
                    } else {
                        writer.writeInt(Integer.parseInt(value.toString()));
                    }
                    break;
                }
                case "smallserial", "int2": {
                    if (value instanceof Number number) {
                        writer.writeShort(number.shortValue());
                    } else {
                        writer.writeShort(Short.parseShort(value.toString()));
                    }
                    break;
                }
                case "bigint", "int8": {
                    if (value instanceof Number number) {
                        writer.writeLong(number.longValue());
                    } else {
                        writer.writeLong(Long.parseLong(value.toString()));
                    }
                    break;
                }
                case "money", "numeric", "decimal", "NUMBER": {
                    if (value instanceof BigDecimal bd) {
                        writer.writeNumeric(bd);
                    } else if (value instanceof Number num) {
                        writer.writeNumeric(new BigDecimal(num.toString()));
                    } else {
                        writer.writeNumeric(new BigDecimal(value.toString()));
                    }
                    break;
                }
                case "float4", "real" : {
                    if (value instanceof Number number) {
                        writer.writeFloat(number.floatValue());
                    } else {
                        writer.writeFloat(Float.parseFloat(value.toString()));
                    }
                    break;
                }
                case "float8", "double precision": {
                    if (value instanceof Boolean bool) {
                        writer.writeBoolean(bool);
                    } else if (value instanceof Number number) {
                        writer.writeDouble(number.doubleValue());
                    } else {
                        writer.writeDouble(Double.parseDouble(value.toString()));
                    }
                    break;
                }
                case "_text", "_varchar": {
                    String[] arr = null;

                    switch (value) {
                        case Array sqlArray -> arr = (String[]) sqlArray.getArray();
                        case Collection<?> col -> arr = col.stream()
                                .map(item -> item != null ? item.toString() : null)
                                .toArray(String[]::new);
                        case String[] strArr -> arr = strArr;
                        default -> {
                        }
                    }
                    if (arr == null || arr.length == 0) {
                        writer.writeNull();
                    } else {
                        if (targetType.equals("_text")) {
                            writer.writeTextArray(arr);
                        } else {
                            writer.writeVarcharArray(arr);
                        }
                    }
                    break;
                }
                case "json", "varchar", "bpchar", "char", "character": {
                    String s;
                    if (value instanceof org.postgresql.util.PGobject pgObject) {
                        s = pgObject.getValue();
                    } else {
                        s = value.toString();
                    }
                    writer.writeString(s != null ? s.replace("\u0000", "") : "");
                    break;
                }
                case "text": {
                    String s;
                    if (value instanceof org.postgresql.util.PGobject pgObject) {
                        s = pgObject.getValue();
                    } else {
                        s = value.toString();
                    }
                    writer.writeString(s != null ? s.replace("\u0000", "") : "");
                    break;
                }
                case "jsonb": {
                    String s;
                    if (value instanceof org.postgresql.util.PGobject pgObject) {
                        s = pgObject.getValue();
                    } else {
                        s = (String) value;
                    }
                    writer.writeJsonb(s);
                    break;
                }
                case "time", "time without time zone": {
                    if (value instanceof java.sql.Time sqlTime) {
                        writer.writeTime(sqlTime.toLocalTime());
                    } else if (value instanceof LocalTime localTime) {
                        writer.writeTime(localTime);
                    }
                    break;
                }
/*
                case "timestamp", "timestamp without time zone": {
                    ZonedDateTime zonedDateTime = ZonedDateTime.ofInstant((Instant) value, ZoneId.of("UTC"));
                    writer.writeTimestamp(zonedDateTime.toLocalDateTime());
                    break;
                }
*/
                case "timestamp", "timestamp without time zone": {
                    if (value instanceof Instant instant) {
                        LocalDateTime localDateTime = instant.atZone(ZoneId.systemDefault()).toLocalDateTime();
                        writer.writeTimestamp(localDateTime);
                    } else if (value instanceof LocalDateTime ldt) {
                        writer.writeTimestamp(ldt);
                    }
                    break;
                }
                case "timestamptz", "timestamp with time zone": {
                    if (value instanceof Instant instant) {
                        OffsetDateTime odt = instant.atOffset(java.time.ZoneOffset.UTC);
                        writer.writeTimestampTz(odt);
                    }
                    break;
                }
                case "date": {
                    if (value instanceof java.sql.Date sqlDate) {
                        writer.writeDate(sqlDate.toLocalDate());
                    } else if (value instanceof LocalDate localDate) {
                        writer.writeDate(localDate);
                    }
                    break;
                }
                case "bytea", "blob", "BINARY": {
                    ByteBuffer buffer = (ByteBuffer) value;
                    writer.writeBytea(buffer.array());
                    break;
                }
                case "bool": {
                    if (value instanceof Number number) {
                        writer.writeBoolean(number.intValue() > 0);
                    } else {
                        writer.writeBoolean(Boolean.parseBoolean(value.toString()));
                    }
                    break;
                }
                case "inet": {
                    java.net.InetAddress inetAddress;
                    if (value instanceof java.net.InetAddress) {
                        inetAddress = (java.net.InetAddress) value;
                    } else {
                        String ipStr = value.toString().trim();
                        inetAddress = java.net.InetAddress.getByName(ipStr);
                    }
                    writer.writeInet(inetAddress);
                    break;
                }
                case "uuid":
                    UUID uuid = null;
                    try {
                        uuid = (UUID) value;
                    } catch (ClassCastException e) {
                        try {
                            uuid = UUID.fromString((String) value);
                        } catch (Exception e1) {
                            log.log(System.Logger.Level.ERROR, "{0}.{1} : {2} {3} {4}",
                                    chunk.getT2t().targetTable().getSchemaName(),
                                    chunk.getT2t().targetTable().getTableName(), targetColumnName, value, getStackTrace(e1));
//                            log.error("{}.{} : {} {} {}", chunk.getT2t().targetTable().getSchemaName(),
//                                    chunk.getT2t().targetTable().getTableName(), targetColumnName, value, getStackTrace(e1));
                        }
                    }
                    writer.writeUuid(uuid);
                    break;
                default:
                    if (chunk.getConfig().tryCharIfAny() != null) {
                        if (chunk.getConfig().tryCharIfAny().contains(targetColumnName)) {
                            String s;
                            if (value instanceof org.postgresql.util.PGobject pgObject) {
                                s = pgObject.getValue();
                            } else {
                                s = (String) value;
                            }
                            writer.writeString(s != null ? s.replace("\u0000", "") : "");
                            break;
                        } else {
                            log.log(System.Logger.Level.ERROR,
                                    "There is no handler for type: {0}  for column: {1}", targetType, targetColumnName);
                        }
                    } else {
                        log.log(System.Logger.Level.ERROR,
                                "tryCharIfAny is NULL for Table: {0}.{1} Column: {2} Type: {3}",
                                chunk.getT2t().targetTable().getSchemaName(),
                                chunk.getT2t().targetTable().getTableName(),
                                targetType, targetColumnName);
                        throw new RuntimeException("Unsupported type: " + targetType + " for column: " + targetColumnName);
                    }
            }
        }
    }

    @Override
    public <K, T, S extends AutoCloseable, R> void closeWriter(Chunk<K, T, S, R> chunk, String tableName) {
        Connection connectionTo = (Connection) chunk.getTargetSession();
        try {
            PgBinaryWriter w = (PgBinaryWriter) chunk.getWriter();
            DataOutputStream os = w.getOut();
            w.close();
            os.close();
            connectionTo.commit();
        } catch (IOException | SQLException e) {
            throw new RuntimeException(e);
        }
    }

    public String getTargetLsn() {
        return targetLsn;
    }

    public String getxMin() {
        return xMin;
    }

    public void setxMin(String xMin) {
        this.xMin = xMin;
    }
}
