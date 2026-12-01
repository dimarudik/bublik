package dev.bublik.cli.postgresql.postgresql;

import dev.bublik.core.model.Config;
import dev.bublik.core.model.ConnectionProperty;
import dev.bublik.core.model.Storage2Storage;
import dev.bublik.core.service.StorageService;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;

import java.io.IOException;
import java.sql.*;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.CompletableFuture;

import static dev.bublik.core.util.Utils.getStackTrace;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class InfraTest {
    private static final System.Logger log = System.getLogger(InfraTest.class.getName());
    private static final Network network = Network.newNetwork();

    private static final JdbcDatabaseContainer<?> srcMaster = new PostgreSQLContainer<>("postgres:17")
            .withDatabaseName("postgres")
            .withStartupTimeout(Duration.of(10, ChronoUnit.MINUTES))
            .withUsername("test")
            .withPassword("test")
            .withNetwork(network)
            .withNetworkAliases("src-master")
            .withCommand("postgres",
                    "-c", "wal_level=replica",
                    "-c", "max_wal_senders=10",
                    "-c", "max_replication_slots=10",
                    "-c", "ssl=off")
            .withInitScript("postgresql/postgresql/sql/infraSource.sql")
            .withCopyToContainer(
                    Transferable.of(
                            "#!/bin/bash\n" +
                                    "echo 'host replication test all trust' >> \"$PGDATA/pg_hba.conf\"\n" +
                                    "echo 'host all all all trust' >> \"$PGDATA/pg_hba.conf\"\n"
                    ),
                    "/docker-entrypoint-initdb.d/00_configure_replication.sh" // 👈 Кладем в папку хуков образа
            );
    private static final PostgreSQLContainer<?> srcReplica = new PostgreSQLContainer<>("postgres:17")
            .withDatabaseName("postgres")
            .withStartupTimeout(Duration.of(10, ChronoUnit.MINUTES))
            .withUsername("test")
            .withPassword("test")
            .withNetwork(network)
            .withNetworkAliases("src-replica")
            .withCommand("bash", "-c",
                    "rm -rf /var/lib/postgresql/data/*; " +
                            "until pg_basebackup -h src-master -D /var/lib/postgresql/data -U test -vP -Fp -Xs -R; do echo 'Waiting for master...'; sleep 1; done; " +
                            "exec docker-entrypoint.sh postgres")
            .waitingFor(Wait.forLogMessage(".*database system is ready to accept read-only connections.*\\s", 1))
            .dependsOn(srcMaster);
    private static final JdbcDatabaseContainer<?> trgMaster = new PostgreSQLContainer<>("postgres:17")
            .withDatabaseName("postgres")
            .withStartupTimeout(Duration.of(10, ChronoUnit.MINUTES))
            .withUsername("test")
            .withPassword("test")
            .withNetwork(network)
            .withNetworkAliases("trg-master")
            .withCommand("postgres",
                    "-c", "wal_level=replica",
                    "-c", "max_wal_senders=10",
                    "-c", "max_replication_slots=10",
                    "-c", "ssl=off")
            .withInitScript("postgresql/postgresql/sql/infraTarget.sql")
            .withCopyToContainer(
                    Transferable.of(
                            "#!/bin/bash\n" +
                                    "echo 'host replication test all trust' >> \"$PGDATA/pg_hba.conf\"\n" +
                                    "echo 'host all all all trust' >> \"$PGDATA/pg_hba.conf\"\n"
                    ),
                    "/docker-entrypoint-initdb.d/00_configure_replication.sh" // 👈 Кладем в папку хуков образа
            );
    private static final PostgreSQLContainer<?> trgReplica = new PostgreSQLContainer<>("postgres:17")
            .withDatabaseName("postgres")
            .withStartupTimeout(Duration.of(10, ChronoUnit.MINUTES))
            .withUsername("test")
            .withPassword("test")
            .withNetwork(network)
            .withNetworkAliases("trg-replica")
            .withCommand("bash", "-c",
                    "rm -rf /var/lib/postgresql/data/*; " +
                            "until pg_basebackup -h trg-master -D /var/lib/postgresql/data -U test -vP -Fp -Xs -R; do echo 'Waiting for master...'; sleep 1; done; " +
                            "exec docker-entrypoint.sh postgres")
            .waitingFor(Wait.forLogMessage(".*database system is ready to accept read-only connections.*\\s", 1))
            .dependsOn(trgMaster);

    @BeforeAll
    static void setUp() throws Exception {
        srcMaster.start();
        srcReplica.start();
        trgMaster.start();
        trgReplica.start();
        enableSyncReplication(srcMaster);
        enableSyncReplication(trgMaster);
    }

    private static void enableSyncReplication(JdbcDatabaseContainer<?> master) throws SQLException {
        try (Connection conn = DriverManager.getConnection(master.getJdbcUrl(), master.getUsername(), master.getPassword());
             Statement stmt = conn.createStatement()) {
            stmt.execute("ALTER SYSTEM SET synchronous_standby_names = '*'");
            stmt.execute("ALTER SYSTEM SET synchronous_commit = 'on'");
            stmt.execute("SELECT pg_reload_conf()");
        }
    }

    @AfterAll
    static void clear() {
        srcMaster.stop();
        srcReplica.stop();
        trgMaster.stop();
        trgReplica.stop();
        network.close();
    }

    @Test
    void databasePromoteFailover() throws Exception {
        log.log(System.Logger.Level.INFO, "Starting test databasePromoteFailover...");
        ConnectionProperty connectionProperty = getConnectionProperty(4, "failover");
        List<Config> configs = Collections.singletonList(
                Config.builder().from("public", "s").to("public", "k8s_failover").build()
        );

        CompletableFuture<Storage2Storage> backgroundTask = CompletableFuture.supplyAsync(() -> {
            try {
                return StorageService.init(connectionProperty, configs, 10_000);
            } catch (SQLException | IOException e) {
                throw new RuntimeException(e);
            }
        });

        Thread.sleep(1_000);

        log.log(System.Logger.Level.INFO,"[💥 DB CRASH SOURCE] Stopping PostgreSQL Source Master Node immediately...");
        srcMaster.stop();
        log.log(System.Logger.Level.INFO,"[🚀 PROMOTE SOURCE] Promoting Source Replica container to become the new READ-WRITE Master...");
        Container.ExecResult srcExecResult = srcReplica.execInContainer(
                "su", "-", "postgres", "-c", "/usr/lib/postgresql/17/bin/pg_ctl promote -D /var/lib/postgresql/data"
        );
        log.log(System.Logger.Level.INFO,"[🚀 PROMOTE SOURCE] pg_ctl output: {0}", srcExecResult.getStdout().trim());

        Thread.sleep(6_000);

        log.log(System.Logger.Level.INFO,"[💥 DB CRASH TARGET] Stopping PostgreSQL Target Master Node immediately...");
        trgMaster.stop();
        log.log(System.Logger.Level.INFO,"[🚀 PROMOTE TARGET] Promoting Target Replica container to become the new READ-WRITE Master...");
        Container.ExecResult trgExecResult = trgReplica.execInContainer(
                "su", "-", "postgres", "-c", "/usr/lib/postgresql/17/bin/pg_ctl promote -D /var/lib/postgresql/data"
        );
        log.log(System.Logger.Level.INFO,"[🚀 PROMOTE TARGET] pg_ctl output: {0}", trgExecResult.getStdout().trim());

        try {
            backgroundTask.get();
            log.log(System.Logger.Level.INFO, "[TEST] Pod successfully survived Master Failover via Replica Promotion!");
        } catch (Exception e) {
            log.log(System.Logger.Level.ERROR,
                    "[⚠️ CRASH] Pod failed during failover tracking. Stacktrace: {0}", getStackTrace(e));
        }

        int sourceCount = countRows(connectionProperty.getFromProperty(), "select count(*) from public.s");
        int targetCount = countRows(connectionProperty.getToProperty(), "select count(*) from public.k8s_failover");
        log.log(System.Logger.Level.INFO,
                "Source count (New Master): {0}, Target count: {1}", sourceCount, targetCount);
        log.log(System.Logger.Level.INFO, "Finished test databasePromoteFailover...");
//        Thread.sleep(900_000);
        assertEquals(sourceCount, targetCount,
                "Фейловер с промоушеном провалился! Бублик потерял чанки или не смог продолжить запись на новый мастер.");
    }

    private ConnectionProperty getConnectionProperty(int threads, String prefix) {
        String fromHostPort = "";
        if (srcMaster.isRunning()) {
            fromHostPort = srcMaster.getHost() + ":" + srcMaster.getMappedPort(5432) + ",";
        }
        String fromReplica = srcReplica.getHost() + ":" + srcReplica.getMappedPort(5432);
        String fromUrl = "jdbc:postgresql://" + fromHostPort + fromReplica +
                "/postgres?targetServerType=primary";

        Map<String, String> fromProps = new HashMap<>();
        fromProps.put("url", fromUrl);
        fromProps.put("user", srcMaster.getUsername());
        fromProps.put("password", srcMaster.getPassword());
        fromProps.put("chunkTableName", prefix + "_chunk");

        String toHostPort = "";
        if (trgMaster.isRunning()) {
            toHostPort = trgMaster.getHost() + ":" + trgMaster.getMappedPort(5432) + ",";
        }
        String toReplica = trgReplica.getHost() + ":" + trgReplica.getMappedPort(5432);
        String toUrl = "jdbc:postgresql://" + toHostPort + toReplica +
                "/postgres?targetServerType=primary";

        Map<String, String> toProps = new HashMap<>();
        toProps.put("url", toUrl);
        toProps.put("user", trgMaster.getUsername());
        toProps.put("password", trgMaster.getPassword());
        toProps.put("outboxTableName", prefix + "_outbox");

        return new ConnectionProperty(
                threads,
                fromProps,
                toProps
        );
    }

    private int countRows(Properties properties, String sql) {
        String jdbcUrl = properties.getProperty("url");
        String username = properties.getProperty("user");
        String password = properties.getProperty("password");

        try (Connection connection = DriverManager.getConnection(jdbcUrl, username, password);
             Statement st = connection.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getInt(1);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }
}
