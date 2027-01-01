package me.artificial.autoserver.velocity;

import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.ProxyServer;
import com.velocitypowered.api.proxy.server.RegisteredServer;
import com.velocitypowered.api.proxy.server.ServerInfo;
import com.velocitypowered.api.proxy.server.ServerPing;
import com.velocitypowered.api.scheduler.ScheduledTask;
import com.velocitypowered.api.scheduler.Scheduler;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class ServerManagerTest {
    private final AutoServer plugin = mock(AutoServer.class);
    private final AutoServerLogger logger = mock(AutoServerLogger.class);
    private final Configuration configuration = mock(Configuration.class);
    private final ProxyServer proxy = mock(ProxyServer.class);
    private final Scheduler scheduler = mock(Scheduler.class);
    private final Scheduler.TaskBuilder taskBuilder = mock(Scheduler.TaskBuilder.class);
    private final ScheduledTask scheduledTask = mock(ScheduledTask.class);
    private final RegisteredServer server = mock(RegisteredServer.class);
    private final ServerInfo serverInfo = mock(ServerInfo.class);

    private ServerManager serverManager;
    private Runnable scheduledShutdown;

    @BeforeEach
    void setUp() {
        when(plugin.getLogger()).thenReturn(logger);
        when(plugin.getConfig()).thenReturn(configuration);
        when(plugin.getProxy()).thenReturn(proxy);
        when(proxy.getScheduler()).thenReturn(scheduler);
        when(server.getServerInfo()).thenReturn(serverInfo);
        when(serverInfo.getName()).thenReturn("survival");
        when(configuration.getAutoShutdownDelay(server)).thenReturn(1800L);
        when(configuration.getStopCommand(server)).thenReturn(Optional.of("stop-server"));
        when(configuration.isRemoteServer(server)).thenReturn(Optional.of(false));
        when(server.getPlayersConnected()).thenReturn(Collections.emptyList());
        when(scheduler.buildTask(eq(plugin), any(Runnable.class))).thenAnswer(invocation -> {
            scheduledShutdown = invocation.getArgument(1);
            return taskBuilder;
        });
        when(taskBuilder.delay(any(Duration.class))).thenReturn(taskBuilder);
        when(taskBuilder.schedule()).thenReturn(scheduledTask);

        serverManager = new ServerManager(plugin);
    }

    @Test
    void doesNotScheduleWhenPlayersAreConnected() {
        when(server.getPlayersConnected()).thenReturn(List.of(mock(Player.class)));

        serverManager.scheduleShutdownServer(server);

        verify(scheduler, never()).buildTask(any(), any(Runnable.class));
    }

    @Test
    void schedulesOnlyOneTaskForAQuietServer() {
        serverManager.scheduleShutdownServer(server);
        serverManager.scheduleShutdownServer(server);

        verify(scheduler, times(1)).buildTask(eq(plugin), any(Runnable.class));
        verify(taskBuilder, times(1)).schedule();
    }

    @Test
    void doesNotRescheduleWhileServerIsStopping() {
        when(server.ping()).thenReturn(CompletableFuture.completedFuture(mock(ServerPing.class)));
        serverManager.getServerStatus(server).setStatus(ServerStatus.Status.STOPPING);

        serverManager.scheduleShutdownServer(server);

        verify(scheduler, never()).buildTask(any(), any(Runnable.class));
    }

    @Test
    void scheduledTaskSkipsShutdownWhenAPlayerJoinsBeforeItRuns() {
        serverManager.scheduleShutdownServer(server);
        when(server.getPlayersConnected()).thenReturn(List.of(mock(Player.class)));

        assertDoesNotThrow(scheduledShutdown::run);

        verify(server, never()).ping();
        verify(scheduler, times(1)).buildTask(eq(plugin), any(Runnable.class));
    }

    @Test
    void scheduledTaskSkipsShutdownWhenPlayersAppearDuringTheFinalCheck() {
        serverManager.scheduleShutdownServer(server);
        when(server.getPlayersConnected()).thenReturn(Collections.emptyList(), List.of(mock(Player.class)));

        assertDoesNotThrow(scheduledShutdown::run);
        verify(server, never()).ping();
    }

    @Test
    void scheduledTaskSkipsStopCommandWhenPlayerJoinsDuringPing() {
        CompletableFuture<ServerPing> pendingPing = new CompletableFuture<>();
        ServerPing response = mock(ServerPing.class);
        when(server.ping()).thenReturn(CompletableFuture.completedFuture(response), pendingPing);
        serverManager.scheduleShutdownServer(server);

        scheduledShutdown.run();
        when(server.getPlayersConnected()).thenReturn(List.of(mock(Player.class)));
        clearInvocations(configuration);
        pendingPing.complete(response);

        verify(configuration, never()).getStopCommand(server);
        verify(logger).info("Skipping automatic shutdown of server {} because players are connected", "survival");
    }

    @Test
    void skipsSchedulingAndWarnsOnceWhenStopCommandIsMissing() {
        when(configuration.getStopCommand(server)).thenReturn(Optional.empty());

        serverManager.scheduleShutdownServer(server);
        serverManager.scheduleShutdownServer(server);
        serverManager.scheduleShutdownServer(server);

        verify(scheduler, never()).buildTask(any(), any(Runnable.class));
        verify(logger, times(1)).warn(
                "Auto-shutdown is enabled for server '{}', but no stop command is configured. Skipping automatic shutdown.",
                "survival"
        );
    }

    @Test
    void skipsSchedulingAndWarnsOnceWhenServerIsRemote() {
        when(configuration.isRemoteServer(server)).thenReturn(Optional.of(true));

        serverManager.scheduleShutdownServer(server);
        serverManager.scheduleShutdownServer(server);

        verify(scheduler, never()).buildTask(any(), any(Runnable.class));
        verify(logger, times(1)).warn(
                "Auto-shutdown is enabled for remote server '{}', but stopping remote servers is not supported. Skipping automatic shutdown.",
                "survival"
        );
    }

    @Test
    void reloadCancelsScheduledShutdownWhenAutoShutdownDisabled() {
        serverManager.scheduleShutdownServer(server);

        when(configuration.getAutoShutdownDelay(server)).thenReturn(0L);
        serverManager.reloadShutdownTasks();

        verify(scheduledTask, times(1)).cancel();

        // Even if the cancelled task runnable races and executes, it must not stop the server
        assertDoesNotThrow(scheduledShutdown::run);
        verify(server, never()).ping();
    }

    @Test
    void reloadCancelsScheduledShutdownWhenServerRemovedFromConfig() {
        serverManager.scheduleShutdownServer(server);

        when(configuration.getAutoShutdownDelay(server)).thenReturn(-1L);
        when(configuration.getStopCommand(server)).thenReturn(Optional.empty());
        serverManager.reloadShutdownTasks();

        verify(scheduledTask, times(1)).cancel();
        assertDoesNotThrow(scheduledShutdown::run);
        verify(server, never()).ping();
        verify(logger, never()).error(any(), any());
    }

    @Test
    void reloadCancelsScheduledShutdownWhenStopCommandRemoved() {
        serverManager.scheduleShutdownServer(server);

        when(configuration.getStopCommand(server)).thenReturn(Optional.empty());
        serverManager.reloadShutdownTasks();

        verify(scheduledTask, times(1)).cancel();
        verify(logger, times(1)).warn(
                "Auto-shutdown is enabled for server '{}', but no stop command is configured. Skipping automatic shutdown.",
                "survival"
        );
        assertDoesNotThrow(scheduledShutdown::run);
        verify(server, never()).ping();
    }

    @Test
    void reloadReschedulesShutdownWhenDelayChanges() {
        serverManager.scheduleShutdownServer(server);

        when(configuration.getAutoShutdownDelay(server)).thenReturn(300L);
        serverManager.reloadShutdownTasks();

        verify(scheduledTask, times(1)).cancel();
        verify(scheduler, times(2)).buildTask(eq(plugin), any(Runnable.class));
        verify(taskBuilder).delay(Duration.ofSeconds(300L));
    }

    @Test
    void reloadClearsInvalidStopWarningSoFixedConfigCanSchedule() {
        when(configuration.getStopCommand(server)).thenReturn(Optional.empty());
        serverManager.scheduleShutdownServer(server);
        verify(scheduler, never()).buildTask(any(), any(Runnable.class));

        when(configuration.getStopCommand(server)).thenReturn(Optional.of("stop-server"));
        serverManager.reloadShutdownTasks();
        serverManager.scheduleShutdownServer(server);

        verify(scheduler, times(1)).buildTask(eq(plugin), any(Runnable.class));
    }

    @Test
    void scheduledTaskSkipsStopWhenConfigDisabledBeforeExecution() {
        serverManager.scheduleShutdownServer(server);
        when(configuration.getAutoShutdownDelay(server)).thenReturn(0L);

        assertDoesNotThrow(scheduledShutdown::run);

        verify(server, never()).ping();
    }

    @Test
    void scheduledTaskAbortsStopWhenConfigDisabledDuringPing() {
        CompletableFuture<ServerPing> pendingPing = new CompletableFuture<>();
        ServerPing response = mock(ServerPing.class);
        when(server.ping()).thenReturn(CompletableFuture.completedFuture(response), pendingPing);
        serverManager.scheduleShutdownServer(server);

        scheduledShutdown.run();
        when(configuration.getAutoShutdownDelay(server)).thenReturn(0L);
        clearInvocations(configuration);
        pendingPing.complete(response);

        verify(configuration, never()).getStopCommand(server);
        assertTrue(serverManager.getServerStatus(server).is(ServerStatus.Status.RUNNING));
    }

    @Test
    void manualStopOnRemoteServerFailsCleanlyWithoutNullPointerException() {
        ServerPing response = mock(ServerPing.class);
        when(server.ping()).thenReturn(CompletableFuture.completedFuture(response));
        when(configuration.isRemoteServer(server)).thenReturn(Optional.of(true));

        CompletableFuture<String> result = serverManager.stopServer(server);
        CompletionException ex = assertThrows(CompletionException.class, result::join);
        assertInstanceOf(UnsupportedOperationException.class, ex.getCause());
        assertTrue(serverManager.getServerStatus(server).is(ServerStatus.Status.UNKNOWN));
    }

    @Test
    void automaticShutdownPausesAfterConsecutiveFailuresAndResetsOnReload() throws Exception {
        ServerPing response = mock(ServerPing.class);
        when(server.ping()).thenReturn(CompletableFuture.completedFuture(response));
        when(configuration.getStopCommand(server)).thenReturn(Optional.of("nonexistent-autoserver-stop-cmd-xyz"));
        when(configuration.getPath(server)).thenReturn(Optional.empty());
        when(configuration.getPreserveQuotes(server)).thenReturn(Optional.empty());

        for (int i = 0; i < ServerManager.MAX_AUTO_SHUTDOWN_FAILURES; i++) {
            serverManager.scheduleShutdownServer(server);
            scheduledShutdown.run();
            // Wait for the async LocalStartable.stop() attempt to finish and record the failure
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (serverManager.getServerStatus(server).isStopping() && System.nanoTime() < deadline) {
                Thread.sleep(25);
            }
            assertTrue(serverManager.getServerStatus(server).is(ServerStatus.Status.UNKNOWN));
        }

        // Next scheduling attempt must be suppressed after consecutive failures
        serverManager.scheduleShutdownServer(server);
        verify(scheduler, times(ServerManager.MAX_AUTO_SHUTDOWN_FAILURES)).buildTask(eq(plugin), any(Runnable.class));

        // Reloading config resets the failure counter so auto-shutdown works again
        serverManager.reloadShutdownTasks();
        serverManager.scheduleShutdownServer(server);
        verify(scheduler, times(ServerManager.MAX_AUTO_SHUTDOWN_FAILURES + 1)).buildTask(eq(plugin), any(Runnable.class));
    }
}
