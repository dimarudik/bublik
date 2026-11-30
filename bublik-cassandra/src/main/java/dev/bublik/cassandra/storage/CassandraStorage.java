package dev.bublik.cassandra.storage;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.*;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.metadata.token.TokenRange;
import com.datastax.oss.driver.api.core.servererrors.InvalidQueryException;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.bublik.cassandra.model.CSComplexType;
import dev.bublik.cassandra.model.CSTable;
import dev.bublik.cassandra.storage.cassandraaddons.*;
import dev.bublik.core.constants.TransferMode;
import dev.bublik.core.model.*;
import dev.bublik.core.storage.JDBCStorage;
import dev.bublik.core.storage.Storage;

import java.io.IOException;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.*;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static dev.bublik.cassandra.storage.cassandraaddons.MM3.*;
import static dev.bublik.core.util.Utils.getStackTrace;

public class CassandraStorage extends CSStorage {
    private static final System.Logger log = System.getLogger(CassandraStorage.class.getName());

    public CassandraStorage(Properties properties,
                            ConnectionProperty connectionProperty,
                            Table outboxTable,
                            boolean clusterMode,
                            TransferMode transferMode) {
        super(properties, connectionProperty, outboxTable, clusterMode, transferMode);
    }

    private CassandraStorage(Builder builder) {
        super(builder);
    }

    public static class Builder extends CSStorage.Builder<CassandraStorage, Builder> {

        public Builder(CqlSession cqlSession, String keySpace) {
            super(cqlSession, keySpace);
        }

        @Override protected Builder self() {
            return this;
        }

        @Override public CassandraStorage build() {
            return new CassandraStorage(this);
        }
    }

    @Override
    public <K, T, S extends AutoCloseable, R> LogMessage transfer(Chunk<K, T, S, R> chunk,
                                                                  String tableName,
                                                                  TransferMode mode) throws SQLException {
        Storage sourceStorage = chunk.getSourceStorage();
        Storage targetStorage = chunk.getTargetStorage();
        if (sourceStorage instanceof CSStorage) {
            if (targetStorage instanceof CSStorage) {
                return ranged(chunk);
            } else {
                return unRanged(chunk, tableName);
            }
        } else if (sourceStorage instanceof JDBCStorage) {
            return jdbcToCassandra(chunk);
        }
        throw new RuntimeException("Unknown storage type");
    }

    @Override
    public int getFetchSize() {
        return 0;
    }

    public <K, T, S extends AutoCloseable, R, V> LogMessage unRanged(Chunk<K, T, S, R> chunk,
                                                                     String tableName) throws SQLException {
        long start = System.currentTimeMillis();
        Storage targetStorage = chunk.getTargetStorage();
        int recordCount = 0;
        com.datastax.oss.driver.api.core.cql.ResultSet resultSet =
                (com.datastax.oss.driver.api.core.cql.ResultSet) chunk.getResultSet();
        chunk.setWriter(targetStorage.getWriter(chunk, tableName));
        for (Row row : resultSet) {
            List<ColumnValue<V>> columnValues = getRecordValues(row, chunk);
            targetStorage.insertColumnValue(columnValues, chunk);
            recordCount++;
        }
        targetStorage.closeWriter(chunk, tableName);
        targetStorage.flushBuffer(chunk);
        long stop = System.currentTimeMillis();
        chunk.setCopied(recordCount);
        return new LogMessage(start, stop, "Cassandra -> JDBC");
    }

    private <K, T, S extends AutoCloseable, R, V> List<ColumnValue<V>> getRecordValues(Row row,
                                                                                       Chunk<K, T, S, R> chunk) {
        List<Column2Column> columnToColumnList = chunk.getT2t().column2Columns();
        List<ColumnValue<V>> columnValues = new ArrayList<>();
        for (Column2Column entry : columnToColumnList) {
            Column sourceColumn = entry.sourceColumn();
            Column targetColumn = entry.targetColumn();
            String sourceColumnName = sourceColumn.columnName();
            String targetType = targetColumn.columnType().toLowerCase().trim();
            if (targetType.startsWith("nullable(") && targetType.endsWith(")")) {
                targetType = targetType.substring(9, targetType.length() - 1).trim();
            }
            switch (targetType) {
                case "int", "serial", "int4", "int32", "uint32": {
                    Object o = row.getObject(sourceColumnName);
                    if (o == null) {
                        columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, null));
                        break;
                    }
                    Integer v = (Integer) o;
                    columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    break;
                }
                case "smallserial", "int2", "int16", "uint16": {
                    Object o = row.getObject(sourceColumnName);
                    if (o == null) {
                        columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, null));
                        break;
                    }
                    if (sourceColumn.columnType().equals("tinyint")) {
                        Integer v = (int) row.getByte(sourceColumnName);
                        columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    } else {
                        Short v = (Short) o;
                        columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    }
                    break;
                }
                case "bigint", "int8", "int64", "uint64": {
                    Object o = row.getObject(sourceColumnName);
                    if (o == null) {
                        columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, null));
                        break;
                    }
                    if (sourceColumn.columnType().equals("varint")) {
                        BigInteger v = row.getBigInteger(sourceColumnName);
                        columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    } else {
                        Long v = (Long) o;
                        columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    }
                    break;
                }
                case "numeric", "decimal": {
                    Object o = row.getObject(sourceColumnName);
                    if (o == null) {
                        columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, null));
                        break;
                    }
                    Number v = row.getBigDecimal(sourceColumnName);
                    columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    break;
                }
                case "float4", "float32", "bfloat16": {
                    Object o = row.getObject(sourceColumnName);
                    if (o == null) {
                        columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, null));
                        break;
                    }
                    Float v = (Float) o;
                    columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    break;
                }
                case "float8", "double precision", "float64": {
                    Object o = row.getObject(sourceColumnName);
                    if (o == null) {
                        columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, null));
                        break;
                    }
                    if (sourceColumn.columnType().equals("float")) {
                        Float v = (Float) o;
                        columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    } else {
                        Double v = (Double) o;
                        columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    }
                    break;
                }
                case "json", "varchar", "text", "bpchar", "jsonb", "string": {
                    String v = row.getString(sourceColumnName);
                    columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    break;
                }
                case "time": {
                    LocalTime v = row.getLocalTime(sourceColumnName);
                    columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    break;
                }
                case "timestamp", "timestamp without time zone", "timestamptz", "timestamp with time zone": {
                    Instant v = row.getInstant(sourceColumnName);
                    columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    break;
                }
                case "date": {
                    LocalDate v = row.getLocalDate(sourceColumnName);
                    columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    break;
                }
                case "bytea": {
                    ByteBuffer v = row.getByteBuffer(sourceColumnName);
                    columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    break;
                }
                case "bool": {
                    Object o = row.getObject(sourceColumnName);
                    if (o == null) {
                        columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, null));
                        break;
                    }
                    Boolean v = (Boolean) o;
                    columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    break;
                }
                case "inet": {
                    InetAddress v = row.getInetAddress(sourceColumnName);
                    columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    break;
                }
                case "uuid": {
                    UUID v = row.getUuid(sourceColumnName);
                    columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                    break;
                }
                case "_text": {
                    String sourceType = sourceColumn.columnType();
                    switch (sourceType) {
                        case "list<text>": {
                            List<String> v = row.getList(sourceColumnName, String.class);
                            columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                            break;
                        }
                        case "set<text>": {
                            Set<String> v = row.getSet(sourceColumnName, String.class);
                            columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                            break;
                        }
                        default: {
                            List<Object> v = row.getList(sourceColumnName, Object.class);
                            columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                            break;
                        }
                    }
                    break;
                }
                default:
                    boolean handled = false;
                    if (chunk.getConfig().tryCharIfAny() != null) {
                        if (chunk.getConfig().tryCharIfAny().contains(targetColumn.columnName())) {
                            String v = row.getString(sourceColumnName);
                            columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, (V) v));
                            handled = true;
                        }
                    }
                    if (!handled) {
                        columnValues.add(new ColumnValue<>(sourceColumn, targetColumn, null));
                    }
                    break;
            }
        }
/*
        columnValues
                .stream()
                .map(v -> v.sourceColumn().columnName() + "." + v.sourceColumn().columnType() +
                        " -> " + v.targetColumn().columnName() + "." + v.targetColumn().columnType() + " = " + v.value())
                .forEach(System.out::println);
*/
        return columnValues;
    }

    public <K, T, S extends AutoCloseable, R> LogMessage jdbcToCassandra(Chunk<K, T, S, R> chunk) throws SQLException {
        int recordCount = 0;
        int batchCount = 0;
        long start = System.currentTimeMillis();
        CqlSession cqlSession = (CqlSession) chunk.getTargetSession();

        Set<TokenRange> tokenRangeSet = getCsPool().tokenRanges();
        MM3Batch mm3Batch = MM3Batch.createMM3Batch();
        mm3Batch.initMM3Batch(tokenRangeSet);
        Map<TokenRange, BatchEntity> tokenRangeBatchEntityMap = mm3Batch.getTokenRangeMap();

        ResultSet resultSet = (ResultSet) chunk.getResultSet();
        while (resultSet.next()) {
            CSRecord csRecord = getCSRecord(
                    resultSet,
                    chunk.getT2t(),
                    tokenRangeSet);
            BatchEntity batchEntity = tokenRangeBatchEntityMap.get(csRecord.tokenRange());
            BatchStatementBuilder batchStatementBuilder = batchEntity.getBatchStatementBuilder();

            List<Object> objects = new ArrayList<>(csRecord.values().stream().map(CSValue::value).toList());
            Integer ttl = csRecord.attribute().ttl();
            Long timestamp = csRecord.attribute().timestamp();
            if (ttl != null) {
                objects.add(ttl);
            }
            if (timestamp != null) {
                objects.add(timestamp);
            }
            String insertQuery = csRecord.buildInsertStatement(chunk);
            PreparedStatement ps = cqlSession.prepare(insertQuery);
            BatchableStatement<?> statement = ps.bind(objects.toArray());
            batchStatementBuilder.addStatement(statement);
            batchEntity.increaseCounter();
            recordCount++;
            // batch_size_fail_threshold_in_kb: 50
            if (batchEntity.getCounter() == batchSize) {
                batchApply(batchStatementBuilder, cqlSession);
                batchEntity.resetCounter();
                batchCount++;
            }
        }

        for (Map.Entry<TokenRange, BatchEntity> entry : mm3Batch.getTokenRangeMap().entrySet()) {
            if (entry.getValue().getCounter() > 0) {
                batchApply(entry.getValue().getBatchStatementBuilder(), cqlSession);
                batchCount++;
            }
        }
        long stop = System.currentTimeMillis();
        chunk.setCopied(recordCount);
        return new LogMessage(start, stop, "(batches: " + batchCount + ")");
    }

    private void batchApply(BatchStatementBuilder batchStatementBuilder, CqlSession cqlSession) {
        try {
            executeBatch(batchStatementBuilder
                    .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM)
                    .setTimeout(Duration.ofSeconds(20))
                    .build(),
                    cqlSession);
            batchStatementBuilder.clearStatements();
        } catch (Exception e) {
            log.log(System.Logger.Level.ERROR, "{0}", getStackTrace(e));
            throw new RuntimeException(e);
        }
    }

    // batch_size_fail_threshold_in_kb: 50 — a batch of large rows (e.g. frozen UDT)
    // can be rejected by size; split it recursively, an oversized single statement goes as a plain write
    private void executeBatch(BatchStatement batchStatement, CqlSession cqlSession) {
        try {
            cqlSession.execute(batchStatement);
        } catch (InvalidQueryException e) {
            String message = e.getMessage() == null ? "" : e.getMessage().toLowerCase();
            if (!message.contains("batch too large") && !message.contains("exceeding maximum")) {
                throw e;
            }
            if (batchStatement.size() > 1) {
                List<BatchableStatement<?>> statements = new ArrayList<>();
                batchStatement.forEach(statements::add);
                int middle = statements.size() / 2;
                executeBatch(newBatch(batchStatement.getBatchType(), statements.subList(0, middle)), cqlSession);
                executeBatch(newBatch(batchStatement.getBatchType(), statements.subList(middle, statements.size())), cqlSession);
            } else {
                Statement<?> single = batchStatement.iterator().next();
                if (single instanceof BoundStatement boundStatement) {
                    single = boundStatement
                            .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM)
                            .setTimeout(Duration.ofSeconds(20));
                }
                cqlSession.execute(single);
            }
        }
    }

    private BatchStatement newBatch(BatchType batchType, List<BatchableStatement<?>> statements) {
        return BatchStatement.newInstance(batchType, statements)
                .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM)
                .setTimeout(Duration.ofSeconds(20));
    }

    public <K, T, S extends AutoCloseable, R> LogMessage ranged(Chunk<K, T, S, R> chunk) {
        int recordCount = 0;
        int batchCount = 0;
        int sourceStorageMajorVersion = chunk.getSourceStorage().getStorageMajorVersion();
        long start = System.currentTimeMillis();
        CqlSession cqlSession = (CqlSession) chunk.getTargetSession();
        Set<TokenRange> tokenRangeSet = getCsPool().tokenRanges();
        MM3Batch mm3Batch = MM3Batch.createMM3Batch();
        mm3Batch.initMM3Batch(tokenRangeSet);
        Map<TokenRange, BatchEntity> tokenRangeBatchEntityMap = mm3Batch.getTokenRangeMap();

        com.datastax.oss.driver.api.core.cql.ResultSet resultSet =
                (com.datastax.oss.driver.api.core.cql.ResultSet) chunk.getResultSet();

        for (Row row : resultSet) {
            CSRecord csRecord = getCSRecord(row, chunk.getT2t(), tokenRangeSet, sourceStorageMajorVersion);

            BatchEntity batchEntity = tokenRangeBatchEntityMap.get(csRecord.tokenRange());
            BatchStatementBuilder batchStatementBuilder = batchEntity.getBatchStatementBuilder();

            Map<CSValueAttribute, List<CSValue>> map = csRecord.values()
                    .stream()
                    .filter(CSValue::isRegular)
                    .collect(Collectors.groupingBy(CSValue::groupByAttribute));

            if (!map.isEmpty()) {
                for (Map.Entry<CSValueAttribute, List<CSValue>> entry : map.entrySet()) {
                    List<CSValue> csValues = new ArrayList<>(entry.getValue());
                    csValues.addAll(csRecord.values()
                            .stream()
                            .filter(CSValue::isNonRegular)
                            .toList()
                    );
                    Integer ttl = entry.getKey().ttl();
                    Long timestamp = entry.getKey().timestamp();
                    CSRecord record = new CSRecord(csRecord.tokenRange(), csValues, new CSValueAttribute(ttl, timestamp));
                    String insertQuery = record.buildInsertStatement(chunk);
                    List<Object> objects = new ArrayList<>(record.values().stream().map(CSValue::value).toList());
                    if (ttl != null) {
                        objects.add(ttl);
                    }
                    if (timestamp != null) {
                        objects.add(timestamp);
                    }
//                    System.out.println(insertQuery);
//                    System.out.println(objects);
//                        log.info("{} : {}", recordCount, objects.getFirst());

                    PreparedStatement ps = cqlSession.prepare(insertQuery);
                    BatchableStatement<?> statement = ps.bind(objects.toArray());
                    batchStatementBuilder.addStatement(statement);
                    batchEntity.increaseCounter();

                    // batch_size_fail_threshold_in_kb: 50
                    if (batchEntity.getCounter() == batchSize) {
                        batchApply(batchStatementBuilder, cqlSession);
                        batchEntity.resetCounter();
                        batchCount++;
                    }

                }
            } else {
                String insertQuery = csRecord.buildInsertStatement(chunk);
                List<Object> objects = new ArrayList<>(csRecord.values().stream().map(CSValue::value).toList());
                PreparedStatement ps = cqlSession.prepare(insertQuery);
                BatchableStatement<?> statement = ps.bind(objects.toArray());

                batchStatementBuilder.addStatement(statement);
                batchEntity.increaseCounter();

                // batch_size_fail_threshold_in_kb: 50
                if (batchEntity.getCounter() == batchSize) {
                    batchApply(batchStatementBuilder, cqlSession);
                    batchEntity.resetCounter();
                    batchCount++;
                }
            }
            recordCount++;
        }

        // тут должно быть другое условие
        for (Map.Entry<TokenRange, BatchEntity> entry : mm3Batch.getTokenRangeMap().entrySet()) {
            if (entry.getValue().getCounter() > 0) {
                batchApply(entry.getValue().getBatchStatementBuilder(), cqlSession);
                batchCount++;
            }
        }

        long stop = System.currentTimeMillis();
        chunk.setCopied(recordCount);
        return new LogMessage(start, stop, "(batches: " + batchCount + ")");
    }

    private record CSObj(Object object, byte[] bytes) {
    }

    private <C1, C2> CSObj getCSObj(ResultSet resultSet, Column targetColumn, String sClmName) throws SQLException {
        Object v = null;
        byte[] bytes = null;
        String targetType = targetColumn.columnType();
        switch (targetType) {
            case "tinyint": {
                v = (byte) resultSet.getInt(sClmName);
                if (targetColumn.isPartitionKey()) {
                    bytes = byteToBytes((byte) v);
                }
                break;
            }
            case "smallint": {
                v = resultSet.getShort(sClmName);
                if (targetColumn.isPartitionKey()) {
                    bytes = smallIntToBytes((short) v);
                }
                break;
            }
            case "int": {
                v = resultSet.getInt(sClmName);
                if (targetColumn.isPartitionKey()) {
                    bytes = intToBytes((Integer) v);
                }
                break;
            }
            case "bigint": {
                v = resultSet.getLong(sClmName);
                if (targetColumn.isPartitionKey()) {
                    bytes = longToBytes((Long) v);
                }
                break;
            }
            case "text", "ascii": {
                v = resultSet.getString(sClmName);
                if (targetColumn.isPartitionKey() && v != null) {
                    bytes = stringToBytes((String) v);
                }
                break;
            }
            case "date": {
                Timestamp t = resultSet.getTimestamp(sClmName);
                long l = t.getTime();
                v = Instant.ofEpochMilli(l).atZone(ZoneId.systemDefault()).toLocalDate();
                break;
            }
            case "timestamp": {
                v = resultSet.getTimestamp(sClmName).toInstant();
                if (targetColumn.isPartitionKey() && v != null) {
                    bytes = timestampToBytes((Instant) v);
                }
                break;
            }
            case "boolean": {
                v = resultSet.getBoolean(sClmName);
                break;
            }
            case "blob": {
                byte[] bs = resultSet.getBytes(sClmName);
                if (bs != null) {
                    v = ByteBuffer.wrap(bs);
                }
                break;
            }
            case "float": {
                v = resultSet.getFloat(sClmName);
                break;
            }
            case "decimal": {
                v = resultSet.getBigDecimal(sClmName);
                break;
            }
            case "uuid": {
                Object tmp = resultSet.getObject(sClmName);
                try {
                    v = tmp;
                } catch (ClassCastException e) {
                    v = UUID.fromString((String) tmp);
                }
                if (targetColumn.isPartitionKey() && v != null) {
                    bytes = uuidToBytes((UUID) v);
                }
                break;
            }
            default:
                String tmp;
                Pattern pattern = Pattern.compile("(frozen)<(.*)>>");
                Matcher matcher = pattern.matcher(targetType);
                if (targetType.contains("frozen") && matcher.find()) {
                    tmp = targetType.substring(7, targetType.length() - 1);
                } else {
                    tmp = targetType;
                }
                CSComplexType<?> complexType = CSComplexType.of(tmp);
                ObjectMapper mapper = new ObjectMapper();
                mapper.enable(JsonParser.Feature.ALLOW_UNQUOTED_FIELD_NAMES);
                switch (complexType.typeName()) {
                    case "list": {
                        String s = resultSet.getString(sClmName);
                        try {
                            Class<C1> c1 = (Class<C1>) complexType.fieldTypes().getFirst();
                            v = getListOf(c1);
                            ((List<?>) v).addAll(mapper.readValue(s, List.class));
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                        break;
                    }
                    case "set": {
                        String s = resultSet.getString(sClmName);
                        try {
                            Class<C1> c1 = (Class<C1>) complexType.fieldTypes().getFirst();
                            v = getSetOf(c1);
                            ((Set<?>) v).addAll(mapper.readValue(s, Set.class));
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                        break;
                    }
                    case "map": {
                        String s = resultSet.getString(sClmName);
                        try {
                            Class<C1> c1 = (Class<C1>) complexType.fieldTypes().getFirst();
                            Class<C2> c2 = (Class<C2>) complexType.fieldTypes().getLast();
                            if (c1 == Integer.class && c2 == String.class) {
                                v = mapper.readValue(s, new TypeReference<HashMap<Integer, String>>() {
                                });
                            } else if (c1 == String.class && c2 == String.class) {
                                v = mapper.readValue(s, new TypeReference<HashMap<String, String>>() {
                                });
                            } else if (c1 == String.class && c2 == Integer.class) {
                                v = mapper.readValue(s, new TypeReference<HashMap<String, Integer>>() {
                                });
                            } else if (c1 == Integer.class && c2 == Integer.class) {
                                v = mapper.readValue(s, new TypeReference<HashMap<Integer, Integer>>() {
                                });
                            }
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                        break;
                    }
                    default:
                        break;
                }
                break;
        }
        return new CSObj(v, bytes);
    }

    private CSRecord getCSRecord(ResultSet resultSet,
                                 Table2Table t2t,
                                 Set<TokenRange> tokenRangeSet) throws SQLException {
        List<CSValue> objectList = new ArrayList<>();
        Map<Column, Column> column2Column = new HashMap<>();
        t2t.column2Columns()
                .stream()
                .filter(e -> e.sourceColumn() != null)
                .forEach((c) -> column2Column.put(c.sourceColumn(), c.targetColumn()));
        Map<Integer, byte[]> mapBytes = new TreeMap<>();
        Integer ttl = null;
        Long timestamp = null;
        if (t2t.ttlColumn() != null) {
            ttl = resultSet.getInt(t2t.ttlColumn().columnName());
        }
        if (t2t.timestampColumn() != null) {
            timestamp = resultSet.getLong(t2t.timestampColumn().columnName());
        }
        for (Map.Entry<Column, Column> entry : column2Column.entrySet()) {
            Column sourceColumn = entry.getKey();
            Column targetColumn = entry.getValue();
            String sClmName = sourceColumn.columnName();
            CSObj csObj = getCSObj(resultSet, targetColumn, sClmName);
            objectList.add(new CSValue(targetColumn, csObj.object, null));
            if (targetColumn.isPartitionKey()) {
                mapBytes.put(targetColumn.columnPosition(), csObj.bytes);
            }
        }

        byte[][] bytes = new byte[mapBytes.size()][];
        mapBytes.forEach((k, v) -> bytes[k] = v);
        TokenRange tokenRange = getTokenRange(tokenRangeSet, compositeToBytes(bytes));

        Map<List<String>, Column> columns2List = new HashMap<>();
        t2t.column2Columns()
                .stream()
                .filter(e -> e.sourceColumn() == null && e.asList() != null)
                .forEach((c) -> columns2List.put(c.asList(), c.targetColumn()));

        for (Map.Entry<List<String>, Column> entry : columns2List.entrySet()) {
            List<String> sourceExprs = entry.getKey();
            Column targetColumn = entry.getValue();
            List<Object> objects = new ArrayList<>();
            for (String sourceExpr : sourceExprs) {
                String rsColName = sourceExpr.substring(sourceExpr.toLowerCase().lastIndexOf(" as ") + 4);
                objects.add(resultSet.getObject(rsColName));
            }
            objectList.add(new CSValue(targetColumn, objects, null));
        }

        Map<List<String>, Column> columns2Set = new HashMap<>();
        t2t.column2Columns()
                .stream()
                .filter(e -> e.sourceColumn() == null && e.asSet() != null)
                .forEach((c) -> columns2Set.put(c.asSet(), c.targetColumn()));

        for (Map.Entry<List<String>, Column> entry : columns2Set.entrySet()) {
            List<String> sourceExprs = entry.getKey();
            Column targetColumn = entry.getValue();
            Set<Object> objects = new HashSet<>();
            for (String sourceExpr : sourceExprs) {
                String rsColName = sourceExpr.substring(sourceExpr.toLowerCase().lastIndexOf(" as ") + 4);
                objects.add(resultSet.getObject(rsColName));
            }
            objectList.add(new CSValue(targetColumn, objects, null));
        }

        Map<List<KV>, Column> columns2Map = new HashMap<>();
        t2t.column2Columns()
                .stream()
                .filter(e -> e.sourceColumn() == null && e.asMap() != null)
                .forEach((c) -> columns2Map.put(c.asMap(), c.targetColumn()));

        for (Map.Entry<List<KV>, Column> entry : columns2Map.entrySet()) {
            List<KV> sourceExprs = entry.getKey();
            Column targetColumn = entry.getValue();
            Map<Object, Object> objects = new HashMap<>();
            for (KV sourceExpr : sourceExprs) {
                String rsColNameKey = sourceExpr.key().substring(sourceExpr.key().toLowerCase().lastIndexOf(" as ") + 4);
                String rsColNameValue = sourceExpr.value().substring(sourceExpr.value().toLowerCase().lastIndexOf(" as ") + 4);
                Object key = resultSet.getObject(rsColNameKey);
                Object value = resultSet.getObject(rsColNameValue);
//                log.info("targetColumn: {}, rsColNameKey: {} - {}, rsColNameValue: {} - {}", targetColumn.columnName(), rsColNameKey, key, rsColNameValue, value);
                objects.put(key, value);
            }
            objectList.add(new CSValue(targetColumn, objects, null));
        }

        Map<List<String>, Column> columns2UDT = new HashMap<>();
        t2t.column2Columns()
                .stream()
                .filter(e -> e.sourceColumn() == null && e.asUDT() != null)
                .forEach((c) -> columns2UDT.put(c.asUDT(), c.targetColumn()));
        List<CSTable.UDTColumn> udtColumns = ((CSTable)t2t.targetTable()).getUdtColumns();

        for (Map.Entry<List<String>, Column> entry : columns2UDT.entrySet()) {
            List<String> sourceExprs = entry.getKey();
            Column targetColumn = entry.getValue();
            List<Column> typeColumns = targetColumn.udtType().columns();
            UserDefinedType udt = null;
            for (CSTable.UDTColumn udtColumn : udtColumns) {
                if (udtColumn.column().columnName().equals(targetColumn.columnName())) {
                    udt = udtColumn.udt();
                }
            }
            List<Object> objects = new ArrayList<>();
            int i = 0;
            for (String sourceExpr : sourceExprs) {
                String rsColName = sourceExpr.substring(sourceExpr.toLowerCase().lastIndexOf(" as ") + 4);
                Column typeColumn = typeColumns.get(i);
                CSObj csObj = getCSObj(resultSet, typeColumn, rsColName);
                objects.add(csObj.object);
                i++;
            }
            assert udt != null;
            UdtValue v = udt.newValue(objects.toArray());
            objectList.add(new CSValue(targetColumn, v, null));
        }

        return new CSRecord(tokenRange, objectList, new CSValueAttribute(ttl, timestamp));
    }

    private <C> List<C> getListOf(Class<C> c) {
        return new ArrayList<>();
    }

    private <C> Set<C> getSetOf(Class<C> c) {
        return new HashSet<>();
    }

    private CSObj getCSObj(Row row, Column targetColumn, String sClmName) {
        Object v;
        byte[] bytes = null;
        String targetType = targetColumn.columnType();
        switch (targetType) {
            case "tinyint" : {
                v = row.getByte(sClmName);
                if (targetColumn.isPartitionKey()) {
                    bytes = byteToBytes((Byte) v);
                }
                break;
            }
            case "smallint" : {
                v = row.getShort(sClmName);
                if (targetColumn.isPartitionKey()) {
                    bytes = smallIntToBytes((Short) v);
                }
                break;
            }
            case "int" : {
                v = row.getInt(sClmName);
                if (targetColumn.isPartitionKey()) {
                    bytes = intToBytes((Integer) v);
                }
                break;
            }
            case "bigint": {
                v = row.getLong(sClmName);
                if (targetColumn.isPartitionKey()) {
                    bytes = longToBytes((Long) v);
                }
                break;
            }
            case "text": {
                v = row.getString(sClmName);
                if (targetColumn.isPartitionKey() && v != null) {
                    bytes = stringToBytes((String) v);
                }
                break;
            }
            case "date": {
                v = row.getLocalDate(sClmName);
                if (targetColumn.isPartitionKey() && v != null) {
                    bytes = dateToBytes((LocalDate) v);
                }
                break;
            }
            case "timestamp": {
                v = row.getInstant(sClmName);
                if (targetColumn.isPartitionKey() && v != null) {
                    bytes = timestampToBytes((Instant) v);
                }
                break;
            }
            case "boolean": {
                v = row.getBoolean(sClmName);
                break;
            }
            case "blob": {
                v = row.getByteBuffer(sClmName);
                if (targetColumn.isPartitionKey() && v != null) {
                    bytes = byteBufferToBytes((ByteBuffer) v);
                }
                break;
            }
            case "float": {
                v = row.getFloat(sClmName);
                break;
            }
            case "decimal": {
                v = row.getBigDecimal(sClmName);
                break;
            }
            case "uuid": {
                v = row.getUuid(sClmName);
                if (targetColumn.isPartitionKey() && v != null) {
                    bytes = uuidToBytes((UUID) v);
                }
                break;
            }
            default:
                v = row.getObject(sClmName);
                break;
        }
//        System.out.println("v = " + v);
//        System.out.println("bytes = " + bytes);
        return new CSObj(v, bytes);
    }

    private CSRecord getCSRecord(Row row, Table2Table t2t, Set<TokenRange> tokenRangeSet, int majorVersion) {
        List<CSValue> objectList = new ArrayList<>();
        Map<Column, Column> column2Column = new HashMap<>();
        t2t.column2Columns().forEach((c) -> column2Column.put(c.sourceColumn(), c.targetColumn()));
        Map<Integer, byte[]> mapBytes = new TreeMap<>();
        Integer recordTtl = null;
        Long recordTimestamp = null;
        if (t2t.ttlColumn() != null) {
            recordTtl = row.getInt(t2t.ttlColumn().columnName());
        }
        if (t2t.timestampColumn() != null) {
            recordTimestamp = row.getLong(t2t.timestampColumn().columnName());
        }
        for (Map.Entry<Column, Column> entry: column2Column.entrySet()) {
            Column sourceColumn = entry.getKey();
            Column targetColumn = entry.getValue();
            String sClmName = entry.getKey().columnName();
            CSObj csObj = getCSObj(row, targetColumn, sClmName);
            objectList.add(getCSValue(recordTtl, recordTimestamp, row, sourceColumn, entry.getValue(), csObj.object(), majorVersion));
            if (targetColumn.isPartitionKey() && csObj.object() != null) {
                mapBytes.put(targetColumn.columnPosition(), csObj.bytes());
            }
        }
        byte[][] bytes = new byte[mapBytes.size()][];
        mapBytes.forEach((k, v) -> bytes[k] = v);
        TokenRange tokenRange = getTokenRange(tokenRangeSet, compositeToBytes(bytes));
//        System.out.println(tokenRange);
        return new CSRecord(tokenRange, objectList, new CSValueAttribute(recordTtl, recordTimestamp));
    }

    public CSValue getCSValue(Integer recordTtl,
                              Long recordTimestamp,
                              Row row,
                              Column sourceColumn,
                              Column targetColumn,
                              Object value,
                              int majorVersion) {
        Integer ttl;
        Long timestamp;
//        System.out.println(sourceColumn.columnName() + " " + sourceColumn.udtType());
        boolean a = !((sourceColumn.udtType() != null || sourceColumn.isCollection()) &&
                !sourceColumn.isFrozen() && majorVersion < 5);
        if (recordTtl == null && !sourceColumn.isStatic() && sourceColumn.columnPosition() == -1) {
            if (a) {
                try {
                    ttl = row.get("ttl(" + sourceColumn.columnName() + ")", Integer.class);
                } catch (CodecNotFoundException e) {
                    ttl = null;
                }
            } else { ttl = null; }
        } else {
            ttl = recordTtl;
        }
        if (recordTimestamp == null && !sourceColumn.isStatic() && sourceColumn.columnPosition() == -1) {
            if (a) {
                try {
                    timestamp = row.getLong("writetime(" + sourceColumn.columnName() + ")");
                } catch (CodecNotFoundException e) {
                    timestamp = null;
                }
            } else {
                timestamp = null;
            }
        } else {
            timestamp = recordTimestamp;
        }
        return new CSValue(targetColumn, value, new CSValueAttribute(ttl, timestamp));
    }
}
