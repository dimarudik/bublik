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

import java.io.File;
import java.io.IOException;
import java.sql.*;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static dev.bublik.core.util.Utils.getStackTrace;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

    public static class SigTermRunner {
        public static void main(String[] args) throws Exception {
            Map<String, String> fromProps = new HashMap<>();
            fromProps.put("url", System.getProperty("fromUrl"));
            fromProps.put("user", System.getProperty("fromUser"));
            fromProps.put("password", System.getProperty("fromPassword"));
            fromProps.put("fetchSize", "1000");
            fromProps.put("chunkTableName", System.getProperty("chunkTableName"));

            Map<String, String> toProps = new HashMap<>();
            toProps.put("url", System.getProperty("toUrl"));
            toProps.put("user", System.getProperty("toUser"));
            toProps.put("password", System.getProperty("toPassword"));
            toProps.put("outboxTableName", System.getProperty("outboxTableName"));

            ConnectionProperty property = new ConnectionProperty(4, fromProps, toProps);
            List<Config> configs = Collections.singletonList(
                    Config.builder().from("public", "s").to("public", "sig_term").build()
            );

            StorageService.init(property, configs, 70_000);
            System.exit(0);
        }
    }

    @Test
    void sigTerm() throws Exception {
        log.log(System.Logger.Level.INFO, "Starting test sigTerm...");
        ConnectionProperty connectionProperty = getConnectionProperty(4, "sigterm");
        List<Config> configs = Collections.singletonList(
                Config.builder().from("public", "s").to("public", "sig_term").build()
        );

        String javaBin = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
        String classpath = System.getProperty("java.class.path");

        ProcessBuilder pb = new ProcessBuilder(
                javaBin,
                "-Xmx256m",
                "-cp", classpath,
                "-DfromUrl=" + connectionProperty.getFromProperty().getProperty("url"),
                "-DfromUser=" + connectionProperty.getFromProperty().getProperty("user"),
                "-DfromPassword=" + connectionProperty.getFromProperty().getProperty("password"),
                "-DchunkTableName=" + connectionProperty.getFromProperty().getProperty("chunkTableName"),
                "-DtoUrl=" + connectionProperty.getToProperty().getProperty("url"),
                "-DtoUser=" + connectionProperty.getToProperty().getProperty("user"),
                "-DtoPassword=" + connectionProperty.getToProperty().getProperty("password"),
                "-DoutboxTableName=" + connectionProperty.getToProperty().getProperty("outboxTableName"),
                InfraTest.class.getName() + "$SigTermRunner"
        );
        pb.inheritIO();

        Process bublikProcess = pb.start();
        try {
            // 1. Ждём, пока дочерний процесс создаст метатаблицы и перельёт хотя бы 1 чанк
            int copiedBeforeKill = 0;
            for (int i = 0; i < 60; i++) {
                copiedBeforeKill = countRows(connectionProperty.getToProperty(), "select count(*) from public.sig_term");
                if (copiedBeforeKill > 0) {
                    break;
                }
                Thread.sleep(500);
            }
            assertTrue(copiedBeforeKill > 0, "Миграция не успела стартовать до отправки SIGTERM");

            // 2. Отправляем реальный сигнал SIGTERM (kill -15) дочернему процессу
            log.log(System.Logger.Level.INFO,
                    "[SIGTERM] Sending SIGTERM to Bublik process (copied rows so far: {0})...", copiedBeforeKill);
            bublikProcess.destroy();

            // 3. Проверяем, что forceStop() и ShutdownHook быстро завершили процесс
            boolean exitedGracefully = bublikProcess.waitFor(15, TimeUnit.SECONDS);
            assertTrue(exitedGracefully, "Процесс Бублика завис и не завершился по SIGTERM за 15 секунд!");

            // 4. Ждём до 3 секунд, пока PostgreSQL уберёт разорванные backend-сессии из pg_stat_activity
            int activeSrcConnections = -1;
            int activeTrgConnections = -1;
            for (int i = 0; i < 30; i++) {
                activeSrcConnections = countRows(connectionProperty.getFromProperty(),
                        "select count(*) from pg_stat_activity where application_name = 'bublik_sigterm'");
                activeTrgConnections = countRows(connectionProperty.getToProperty(),
                        "select count(*) from pg_stat_activity where application_name = 'bublik_sigterm'");
                if (activeSrcConnections == 0 && activeTrgConnections == 0) {
                    break;
                }
                Thread.sleep(100);
            }

            log.log(System.Logger.Level.INFO, "Active DB connections after SIGTERM -> Source: {0}, Target: {1}",
                    activeSrcConnections, activeTrgConnections);
            assertEquals(0, activeSrcConnections, "На источнике остались незакрытые соединения после SIGTERM!");
            assertEquals(0, activeTrgConnections, "На приёмнике остались незакрытые соединения после SIGTERM!");

            // 5. Докатываем оставшиеся чанки (rows = 0) и проверяем консистентность данных
            log.log(System.Logger.Level.INFO, "[RESUME] Resuming interrupted migration with rows = 0...");
            StorageService.init(connectionProperty, configs, 0);

            int sourceCount = countRows(connectionProperty.getFromProperty(), "select count(*) from public.s");
            int targetCount = countRows(connectionProperty.getToProperty(), "select count(*) from public.sig_term");
            log.log(System.Logger.Level.INFO, "Source count: {0}, Target count: {1}", sourceCount, targetCount);
            log.log(System.Logger.Level.INFO, "Finished test sigTerm...");

            assertEquals(sourceCount, targetCount,
                    "После прерывания по SIGTERM и рестарта Бублик потерял или задублировал строки!");
        } finally {
            if (bublikProcess.isAlive()) {
                bublikProcess.destroyForcibly();
            }
        }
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
