package com.flocker.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.flower.mysql.transactions.RecordingObserver;
import com.flower.mysql.transactions.TransactionEvent;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Each pool method's transaction reported with its label, without a database: a pool whose connections are refused,
 * so every attempt fails at checkout, and is still reported, once.
 */
class MySqlFLockerEngineObserverTest {
    private Vertx vertx;
    private Pool refused;

    @BeforeEach
    void setUp() {
        vertx = Vertx.vertx();
        // Port 1 on the loopback: nothing listens there, so connecting is refused at once
        refused = MySQLBuilder.pool()
                .with(new PoolOptions().setMaxSize(1))
                .connectingTo(new MySQLConnectOptions().setHost("127.0.0.1").setPort(1))
                .using(vertx)
                .build();
    }

    @AfterEach
    void tearDown() throws Exception {
        refused.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
        vertx.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
    }

    @Test
    void eachPoolMethodReportsOneAttemptWithItsLabel() {
        RecordingObserver observer = new RecordingObserver();
        MySqlFLockerEngine engine = new MySqlFLockerEngine(refused, FLockerTables.DEFAULT, observer);
        List<Supplier<CompletableFuture<?>>> calls = List.of(
                () -> engine.getResource(1L),
                () -> engine.getResources(List.of(1L)),
                () -> engine.lockResource(1L, 2L),
                () -> engine.unlockResource(1L, 2L),
                () -> engine.unlockAll(2L),
                engine::createLock,
                () -> engine.deleteLock(2L),
                () -> engine.createResource(1L, List.of()),
                () -> engine.deleteResource(1L, 2L, 3L),
                () -> engine.deleteResource(1L, 2L),
                () -> engine.deleteUnlockedResource(1L));
        for (Supplier<CompletableFuture<?>> call : calls) {
            assertThrows(ExecutionException.class, () -> call.get().get(30, TimeUnit.SECONDS));
        }
        assertEquals(
                List.of(
                        MySqlFLockerEngine.OP_GET_RESOURCE,
                        MySqlFLockerEngine.OP_GET_RESOURCES,
                        MySqlFLockerEngine.OP_LOCK_RESOURCE,
                        MySqlFLockerEngine.OP_UNLOCK_RESOURCE,
                        MySqlFLockerEngine.OP_UNLOCK_ALL,
                        MySqlFLockerEngine.OP_CREATE_LOCK,
                        MySqlFLockerEngine.OP_DELETE_LOCK,
                        MySqlFLockerEngine.OP_CREATE_RESOURCE,
                        MySqlFLockerEngine.OP_DELETE_RESOURCE,
                        MySqlFLockerEngine.OP_DELETE_RESOURCE,
                        MySqlFLockerEngine.OP_DELETE_UNLOCKED_RESOURCE),
                observer.operations());
        for (TransactionEvent event : observer.events()) {
            assertEquals(TransactionEvent.Outcome.NOT_STARTED, event.outcome(), event.toString());
            assertEquals(TransactionEvent.ConnectionDisposition.NOT_ACQUIRED, event.connection(), event.toString());
        }
    }
}
