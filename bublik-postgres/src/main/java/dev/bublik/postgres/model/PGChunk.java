package dev.bublik.postgres.model;

import dev.bublik.core.constants.ChunkStatus;
import dev.bublik.core.constants.TransferMode;
import dev.bublik.core.model.*;
import dev.bublik.core.storage.JDBCStorage;
import dev.bublik.core.storage.Storage;

import java.sql.*;

import static dev.bublik.postgres.constants.SQLConstants.*;

public class PGChunk<K extends Long, T extends Long, S extends Connection, R extends ResultSet> extends Chunk<K, T, S, R> {
    private static final System.Logger log = System.getLogger(PGChunk.class.getName());

    public PGChunk(K id, T start, T end, Config config, Table2Table t2t,
                   ChunkStatus status, String fetchQuery, Storage sourceStorage,
                   Storage targetStorage, String orderByClause) {
        super(id, start, end, config, t2t, status, fetchQuery, sourceStorage, targetStorage, orderByClause);
    }

    @Override
    public PGChunk<K, T, S, R> interStageSaveChunkStatus(ChunkStatus newStatus, boolean sync, Integer errNum,
                                                         String errMsg, String chunkTableName) throws SQLException {
        Connection connection = getSourceSession();
        if (connection == null) {
            throw new SQLException("Connection is null for chunk: " + getId());
        }
        if (newStatus != null) {
            PreparedStatement updateStatus;
            if (errMsg == null) {
                switch (newStatus) {
                    case UNASSIGNED:
                        updateStatus = connection.prepareStatement(
                                DML_UPDATE_STATUS_CHUNK_TABLE_UNASSIGNED.replace("$tableName", chunkTableName));
                        updateStatus.setString(1, newStatus.toString());
                        updateStatus.setLong(2, this.getId());
                        break;
                    case ASSIGNED:
                        updateStatus = connection.prepareStatement(
                                DML_UPDATE_STATUS_CHUNK_TABLE_ASSIGNED.replace("$tableName", chunkTableName));
                        updateStatus.setString(1, newStatus.toString());
                        updateStatus.setLong(2, this.getId());
                        break;
                    case PROCESSED:
                        updateStatus = connection.prepareStatement(
                                DML_UPDATE_STATUS_CHUNK_TABLE_PROCESSED.replace("$tableName", chunkTableName));
                        updateStatus.setString(1, newStatus.toString());
                        updateStatus.setLong(2, this.getId());
                        break;
                    default:
                        throw new IllegalArgumentException("Unknown status: " + newStatus);
                }
            } else {
                updateStatus = connection.prepareStatement(
                        DML_UPDATE_STATUS_CHUNK_TABLE_WITH_ERRORS.replace("$tableName", chunkTableName));
                updateStatus.setString(1, newStatus.toString());
                updateStatus.setString(2, errMsg.substring(0,
                        errMsg.length() > 2048 ? 2047 : errMsg.length()));
                updateStatus.setLong(3, this.getId());
            }
            int rows = updateStatus.executeUpdate();
            updateStatus.close();
            connection.commit();
        } else {
            throw new SQLException("Chunk: " + getId() + " Connection is not valid");
        }
        return this;
    }

    @Override
    public Chunk<K, T, S, R> interStageSaveChunkRows(int copied, boolean sync, String chunkTableName) throws SQLException {
        Connection connection = this.getSourceSession();
        connection.rollback();
        connection.setAutoCommit(false);
        PreparedStatement updateStatus;
        updateStatus = connection.prepareStatement(DML_UPDATE_UUID_COPIED_CHUNK_TABLE.replace("$tableName", chunkTableName));
        updateStatus.setInt(1, copied);
        updateStatus.setLong(2, this.getId());
        int n = updateStatus.executeUpdate();
        updateStatus.close();
        connection.commit();
        return this;
    }

    @Override
    public Chunk<K, T, S, R> secondStageGetSourceResultSet() throws SQLException {
        setStartTime(System.currentTimeMillis());
        String sql = getFetchQuery() + (getOrderByClause() == null ? "" : getOrderByClause());
        ResultSet resultSet = getData(sql);
        setResultSet((R) resultSet);
        return this;
    }

    @Override
    public R getData(String query) throws SQLException {
        JDBCStorage jdbcStorage = getSourceStorage().unwrap(JDBCStorage.class);
        Connection connection = this.getSourceSession();

        if (jdbcStorage.isSnapshotIsolationEnabled() && jdbcStorage.getTransactionalCheckpointId() != null) {
            try {
                connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);

                String setSnapshotSql = "SET TRANSACTION SNAPSHOT '" + jdbcStorage.getTransactionalCheckpointId() + "'";
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute(setSnapshotSql);
                }

/*
                System.getLogger(PGChunk.class.getName()).log(
                        System.Logger.Level.DEBUG,
                        "PG Worker thread bound chunk {0} to global snapshot {1}",
                        getId(), jdbcStorage.getTransactionalCheckpointId()
                );
*/
            } catch (SQLException e) {
                try { connection.rollback(); } catch (Exception ignored) {}
                throw new SQLException("Failed to bind worker thread to PG Snapshot", e);
            }
        }

        PreparedStatement statement = connection.prepareStatement(query,
                ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY);
        statement.setLong(1, this.getStart());
        statement.setLong(2, this.getEnd());
        statement.setFetchSize(getSourceStorage().getFetchSize());
        return (R) statement.executeQuery();
    }

    @Override
    public Chunk<K, T, S, R> allStages(TransferMode mode, Table tableName) throws SQLException {
        this
                .firstStageAssignSourceSession(this)
                .firstStageAssignTargetSession(this)
                .interStageSaveChunkStatus(ChunkStatus.ASSIGNED, false, null, null, tableName.tableToString())
                .secondStageGetSourceResultSet()
                .mainStageTransfer(tableName.tableToString(), mode)
                .interStageSaveChunkRows(getCopied(), false, tableName.tableToString())
                .interStageSaveChunkStatus(ChunkStatus.PROCESSED, false, null, null, tableName.tableToString())
                .lastStageCloseSourceSession(false);
        logChunkInfo();
        if (getTargetStorage() instanceof JDBCStorage && getTargetSession() != null) {
            try {
                getTargetSession().close();
            } catch (Exception e) {
                log.log(System.Logger.Level.ERROR, "Target session was already closed or cannot be closed", e);
            }
        }
        return this;
    }

/*
    @Override
    public void lastStageCloseSourceSession(boolean sync) throws SQLException {
        JDBCStorage jdbcStorage = getSourceStorage().unwrap(JDBCStorage.class);

        if (getSourceSession() != null) {
            try {
                if (jdbcStorage.isSnapshotIsolationEnabled() && jdbcStorage.getTransactionalCheckpointId() != null) {
                    getSourceSession().rollback();
                }
            } catch (SQLException e) {
                System.getLogger(PGChunk.class.getName()).log(
                        System.Logger.Level.ERROR,
                        "Failed to rollback read-only transaction for chunk {0}: {1}",
                        this.getId(), e.getMessage()
                );
            } finally {
                getSourceSession().close();
            }
        }
    }
*/

    @Override
    public void lastStageCloseSourceSession(boolean sync) throws SQLException{
        getSourceSession().close();
    }

    @Override
    public Chunk<K, T, S, R> mainStageTransfer(String tableName, TransferMode mode) throws SQLException {
        try {
            LogMessage logMessage = this.getTargetStorage().transfer(this, tableName, mode);
            this.setLogMessage(logMessage);
            return this;
        } catch (SQLException | RuntimeException e) {
            this.setLogMessage(new LogMessage (0, 0, " UNREACHABLE TASK "));
            throw e;
        } finally {
            if (getResultSet() != null) {
                ResultSet rs = getResultSet();

                try {
                    Statement stmt = rs.getStatement();
                    if (stmt != null) {
                        stmt.close();
                    }
                } catch (Exception e) {
                    log.log(System.Logger.Level.ERROR, "Error while closing Statement for chunk {0}", getId(), e);
                }

                try {
                    rs.close();
                } catch (Exception e) {
                    log.log(System.Logger.Level.ERROR, "Error while closing source ResultSet for chunk {0}", getId(), e);
                }
            }
        }
    }
}
