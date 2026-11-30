package dev.bublik.cli.postgresql.postgresql;

import dev.bublik.cli.TestResult;
import dev.bublik.core.model.Config;
import dev.bublik.core.model.ConnectionProperty;
import dev.bublik.core.model.Storage2Storage;
import dev.bublik.core.service.StorageService;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;

import java.sql.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static dev.bublik.core.util.Utils.getStackTrace;
import static org.junit.jupiter.api.Assertions.*;

//@Disabled
public class InfraK8sTest {
    private static final System.Logger log = System.getLogger(InfraK8sTest.class.getName());
    private static final Network network = Network.newNetwork();

    private static final JdbcDatabaseContainer<?> srcMaster = new PostgreSQLContainer<>("postgres:17")
            .withDatabaseName("postgres")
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

        // Включаем синхронную репликацию, чтобы при stop() мастера в тесте фейловера
        // ни одна закоммиченная транзакция не потерялась в асинхронном WAL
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
    void k8sDatabasePromoteFailover() throws Exception {
        log.log(System.Logger.Level.INFO, "Starting test k8sDatabasePromoteFailover...");
        ConnectionProperty connectionProperty = getConnectionProperty(2, 1000, "failover");
        List<Config> configs = Collections.singletonList(
                Config.builder().from("public", "s").to("public", "k8s_failover").build()
        );

        ExecutorService service = Executors.newFixedThreadPool(4);
        List<Future<Storage2Storage>> futures = new ArrayList<>();

        for (int i = 0; i < 4; i++) {
            futures.add(service.submit(() -> {
                try {
                    return StorageService.init(connectionProperty, configs, 10_000, true);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }));
        }

        Thread.sleep(2_000);

        log.log(System.Logger.Level.INFO,"[💥 DB CRASH SOURCE] Stopping PostgreSQL Source Master Node immediately...");
        srcMaster.stop();
        log.log(System.Logger.Level.INFO,"[🚀 PROMOTE SOURCE] Promoting Source Replica container to become the new READ-WRITE Master...");
        Container.ExecResult srcExecResult = srcReplica.execInContainer(
                "su", "-", "postgres", "-c", "/usr/lib/postgresql/17/bin/pg_ctl promote -D /var/lib/postgresql/data"
        );
        log.log(System.Logger.Level.INFO,"[🚀 PROMOTE SOURCE] pg_ctl output: {0}", srcExecResult.getStdout().trim());

        Thread.sleep(7_000);

        log.log(System.Logger.Level.INFO,"[💥 DB CRASH TARGET] Stopping PostgreSQL Target Master Node immediately...");
        trgMaster.stop();
        log.log(System.Logger.Level.INFO,"[🚀 PROMOTE TARGET] Promoting Target Replica container to become the new READ-WRITE Master...");
        Container.ExecResult trgExecResult = trgReplica.execInContainer(
                "su", "-", "postgres", "-c", "/usr/lib/postgresql/17/bin/pg_ctl promote -D /var/lib/postgresql/data"
        );
        log.log(System.Logger.Level.INFO,"[🚀 PROMOTE TARGET] pg_ctl output: {0}", trgExecResult.getStdout().trim());

        Thread.sleep(1_000);

        for (Future<Storage2Storage> future : futures) {
            try {
                Storage2Storage storage2Storage = future.get();
                log.log(System.Logger.Level.INFO,"[TEST] Pod successfully survived Master Failover via Replica Promotion!");
            } catch (Exception e) {
                log.log(System.Logger.Level.ERROR,
                        "[⚠️ CRASH] Pod failed during failover tracking. Stacktrace: {0}", getStackTrace(e));
            }
        }

        service.shutdown();
        service.close();

        int sourceCount = countRows(connectionProperty.getFromProperty(), "select count(*) from public.s");
        int targetCount = countRows(connectionProperty.getToProperty(), "select count(*) from public.k8s_failover");
        log.log(System.Logger.Level.INFO,
                "Source count (New Master): {0}, Target count: {1}", sourceCount, targetCount);
        log.log(System.Logger.Level.INFO, "Finished test k8sDatabasePromoteFailover...");
        assertEquals(sourceCount, targetCount,
                "Фейловер с промоушеном провалился! Бублик потерял чанки или не смог продолжить запись на новый мастер.");
    }

    @Test
    void k8sNotNullFailure() throws Exception {
        log.log(System.Logger.Level.INFO, "Starting test k8sNotNullFailure...");
        ConnectionProperty connectionProperty = getConnectionProperty(2, 1000, "not_null");
        List<Config> configs = new ArrayList<>(Collections.singleton(
                Config.builder()
                        .from("public", "s")
                        .to("public", "k8s")
                        .build()
        ));
        ExecutorService service = Executors.newFixedThreadPool(4);
        List<Future<Boolean>> futures = new ArrayList<>();

        for (int i = 0; i < 4; i++) {
            futures.add(service.submit(() -> {
                try {
                    StorageService.init(connectionProperty, configs, 20_000, true);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
                return true;
            }));
        }
        for (Future<Boolean> future : futures) {
            try {
                boolean b = future.get();
                System.out.println("[TEST] Bublik finished its execution cycle.");
            } catch (Exception e) {
                assertTrue(getStackTrace(e).contains("violates not-null constraint"));
            }
        }

        int sourceCount = countRows(connectionProperty.getFromProperty(), "select count(*) from public.s");
        int targetCount = countRows(connectionProperty.getToProperty(), "select count(*) from public.k8s");
        TestResult result = new TestResult(sourceCount, targetCount, null);
        System.out.println("Source count: " + result.sourceCount() + ", target count: " + result.targetCount());

        amendNotNull(connectionProperty.getFromProperty(), "update public.s set name = 'name' where id1 = 100000 and id2 = -100000");
        amendNotNull(connectionProperty.getFromProperty(), "update public.s set name = 'name' where id1 = 200000 and id2 = -200000");
        amendNotNull(connectionProperty.getFromProperty(), "update public.s set name = 'name' where id1 = 300000 and id2 = -300000");
        amendNotNull(connectionProperty.getFromProperty(), "update public.s set name = 'name' where id1 = 400000 and id2 = -400000");

        for (int i = 0; i < 2; i++) {
            futures.add(service.submit(() -> {
                try {
                    StorageService.init(connectionProperty, configs, 0, true);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
                return true;
            }));
        }
        for (Future<Boolean> future : futures) {
            try {
                boolean b = future.get();
                System.out.println("[TEST] Bublik finished its execution cycle.");
            } catch (Exception e) {
                assertTrue(getStackTrace(e).contains("violates not-null constraint"));
            }
        }

        service.shutdown();
        service.close();

        sourceCount = countRows(connectionProperty.getFromProperty(), "select count(*) from public.s");
        targetCount = countRows(connectionProperty.getToProperty(), "select count(*) from public.k8s");
        result = new TestResult(sourceCount, targetCount, null);
        System.out.println("Source count: " + result.sourceCount() + ", target count: " + result.targetCount());
        log.log(System.Logger.Level.INFO, "Finished test k8sNotNullFailure...");
        assertEquals(result.sourceCount(), result.targetCount(),
                "Несмотря на падение источника, Бублик должен восстановить упавшие чанки и перелить ровно 100% данных (At-Least-Once)");
    }

    @Test
    void k8sKillPod() throws Exception {
        log.log(System.Logger.Level.INFO, "Starting test k8sKillPod...");
        ConnectionProperty connectionProperty = getConnectionProperty(2, 1000, "kill_pod");
        List<Config> configs = Collections.singletonList(
                Config.builder().from("public", "s").to("public", "k8s_killpod").build()
        );

        ExecutorService k8sCluster = Executors.newFixedThreadPool(4);
        List<Future<Storage2Storage>> futures = new ArrayList<>();

        Future<Storage2Storage> crashedPodFuture1 = k8sCluster.submit(() -> {
            try {
                return StorageService.init(connectionProperty, configs, 5_000, true);
            } catch (Exception e) {
                throw new RuntimeException("Crashed Pod-4 thread execution interrupted", e);
            }
        });
        futures.add(crashedPodFuture1);
        Thread.sleep(100);
        crashedPodFuture1.cancel(true);

        for (int i = 0; i < 2; i++) {
            final int podId = i + 1;
            futures.add(k8sCluster.submit(() -> {
                try {
                    return StorageService.init(connectionProperty, configs, 5_000, true);
                } catch (Exception e) {
                    throw new RuntimeException("Healthy Pod-" + podId + " failed", e);
                }
            }));
        }

        Future<Storage2Storage> crashedPodFuture2 = k8sCluster.submit(() -> {
            try {
                return StorageService.init(connectionProperty, configs, 5_000, true);
            } catch (Exception e) {
                throw new RuntimeException("Crashed Pod-4 thread execution interrupted", e);
            }
        });
        futures.add(crashedPodFuture2);
        Thread.sleep(100);
        crashedPodFuture2.cancel(true);

        int survivedPodsFinished = 0;
        for (Future<Storage2Storage> future : futures) {
            try {
                future.get();
                survivedPodsFinished++;
            } catch (Exception e) {
                System.out.println(getStackTrace(e));
                System.out.println("[K8S] Intercepted expected terminal state of hard-killed Pod-4.");
            }
        }

        k8sCluster.shutdown();
        k8sCluster.close();

        int sourceCount = countRows(connectionProperty.getFromProperty(), "select count(*) from public.s");
        int targetCount = countRows(connectionProperty.getToProperty(), "select count(*) from public.k8s_killpod");

        System.out.println(">>> POD CRASH FAILOVER REPORT <<<");
        System.out.println("Surviving pods that completed successfully: " + survivedPodsFinished + "/3");
        System.out.println("Source count (Master): " + sourceCount + " | Target count (Target): " + targetCount);

/*
        try (Connection conn = DriverManager.getConnection(trgMaster.getJdbcUrl(), trgMaster.getUsername(), trgMaster.getPassword());
             Statement stmt1 = conn.createStatement()) {
            stmt1.execute("truncate table public.k8s_killpod");
        } catch (SQLException e) {
            e.printStackTrace();
        }
*/

        log.log(System.Logger.Level.INFO, "Finished test k8sKillPod...");
        assertEquals(sourceCount, targetCount,
                "Фейловер пода провалился! Данные упавшего контейнера были безвозвратно потеряны.");
    }

    @Test
    void killProcess() throws Exception {
        log.log(System.Logger.Level.INFO, "Starting test killProcess...");
        ConnectionProperty connectionProperty = getConnectionProperty(3, 1000, "kill_process");
        List<Config> configs = new ArrayList<>(Collections.singleton(
                Config.builder()
                        .from("public", "s")
                        .to("public", "t")
                        .build()
        ));

        CompletableFuture<Storage2Storage> migrationTask = CompletableFuture.supplyAsync(() -> {
            try {
                return StorageService.init(connectionProperty, configs, 30_000, true);
            } catch (Exception e) {
                throw new RuntimeException("Bublik migration thread failed unexpectedly", e);
            }
        });

        Thread.sleep(500);
        if (srcMaster.isRunning()) {
            srcMaster.execInContainer("psql", "-U", srcMaster.getUsername(), "-d", srcMaster.getDatabaseName(),
                    "-c", "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '" + srcMaster.getUsername() + "' AND pid <> pg_backend_pid();");
        } else if (srcReplica.isRunning()) {
            srcReplica.execInContainer("psql", "-U", srcReplica.getUsername(), "-d", srcReplica.getDatabaseName(),
                    "-c", "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '" + srcReplica.getUsername() + "' AND pid <> pg_backend_pid();");
        }

        Thread.sleep(1_000);
        if (trgMaster.isRunning()) {
            trgMaster.execInContainer("psql", "-U", trgMaster.getUsername(), "-d", trgMaster.getDatabaseName(),
                    "-c", "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '" + trgMaster.getUsername() + "' AND pid <> pg_backend_pid();");
        } else if (trgReplica.isRunning()) {
            trgReplica.execInContainer("psql", "-U", trgReplica.getUsername(), "-d", trgReplica.getDatabaseName(),
                    "-c", "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '" + trgReplica.getUsername() + "' AND pid <> pg_backend_pid();");
        }

        try {
            Storage2Storage s2s = migrationTask.get(180, java.util.concurrent.TimeUnit.SECONDS);
            int sourceCount = countRows(connectionProperty.getFromProperty(), "select count(*) from public.s");
            int targetCount = countRows(connectionProperty.getToProperty(), "select count(*) from public.t");
            TestResult result = new TestResult(sourceCount, targetCount, null);
            System.out.println("Source count: " + result.sourceCount() + ", target count: " + result.targetCount());
            log.log(System.Logger.Level.INFO, "Finished test killProcess...");
            assertEquals(result.sourceCount(), result.targetCount(),
                    "Несмотря на падение источника, Бублик должен восстановить упавшие чанки и перелить ровно 100% данных (At-Least-Once)");
        } catch (java.util.concurrent.TimeoutException e) {
            migrationTask.cancel(true);
            throw new AssertionError("Test failed: Bublik hung or didn't finish within 60 seconds after recovery", e);
        } finally {
            migrationTask.cancel(true);
        }
    }

    private ConnectionProperty getConnectionProperty(int threads, int fetchSize, String prefix) {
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
        fromProps.put("fetchSize", String.valueOf(fetchSize));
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

    private void amendNotNull(Properties properties, String sql) {
        String jdbcUrl = properties.getProperty("url");
        String username = properties.getProperty("user");
        String password = properties.getProperty("password");

        try (Connection connection = DriverManager.getConnection(jdbcUrl, username, password);
             Statement st = connection.createStatement()) {
            st.execute(sql);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    @Disabled
    @Test
    void bigDataFailure() throws Exception {
        ConnectionProperty cp = getConnectionProperty(10, 50_000, "big_data_failure");
        List<Config> cfgs = new ArrayList<>(Collections.singleton(
                Config.builder()
                        .from("public", "big")
                        .to("public", "big")
                        .build()
        ));
        RuntimeException ex = assertThrows(RuntimeException.class, () -> {
            StorageService.init(cp, cfgs, 100);
        });
        assertTrue(ex.getMessage().contains("out of memory") || ex.getMessage().contains("Java heap space"));
    }
}
