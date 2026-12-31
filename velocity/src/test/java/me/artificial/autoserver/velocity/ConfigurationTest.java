package me.artificial.autoserver.velocity;

import com.velocitypowered.api.command.CommandSource;
import com.velocitypowered.api.event.proxy.ProxyInitializeEvent;
import com.velocitypowered.api.plugin.PluginContainer;
import com.velocitypowered.api.plugin.PluginDescription;
import com.velocitypowered.api.proxy.ProxyServer;
import com.velocitypowered.api.proxy.server.RegisteredServer;
import com.velocitypowered.api.proxy.server.ServerInfo;
import com.velocitypowered.api.scheduler.ScheduledTask;
import com.velocitypowered.api.scheduler.Scheduler;
import me.artificial.autoserver.velocity.commands.ReloadCommand;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.*;

class ConfigurationTest {

    private static final String MULTI_SERVER_CONFIG = """
            checkForUpdates = false
            maintenanceInterval = 5
            startRateLimit = 2

            [messages]
            prefix = "[<green>AutoServer<reset>] "
            starting = "<red> %serverName% <reset> 当前已离线。 服务器正在启动，稍后将自动连接。"

            # 在此处定义服务器。
            [servers]

            [servers.warwall]
            # 启动命令 - 调用 MCSManager API 启动实例
            start = "curl -s -X GET 'http://localhost:18700/api/protected_instance/open?daemonId=abc&uuid=123' -H 'X-Requested-With: XMLHttpRequest'"
            # 停止命令 - 调用 MCSManager API 停止实例
            stop = "curl -s -X GET 'http://localhost:18700/api/protected_instance/stop?daemonId=abc&uuid=123' -H 'X-Requested-With: XMLHttpRequest'"
            workingDirectory = "/srv/warwall"
            startupDelay = 10
            shutdownDelay = 5
            autoShutdownDelay = 60
            preserveQuotes = true

            [servers."smp.1"]
            start = "bash start.sh"
            stop = "bash stop.sh"
            autoShutdownDelay = 120

            [servers.blank]
            start = "   "
            stop = ""
            workingDirectory = "  "
            autoShutdownDelay = 30

            [servers.creative]
            remote = true
            port = 8080
            startupDelay = 120
            security = true
            communicationVersion = 2

            [logging]
            level = "INFO"
            """;

    private static RegisteredServer mockServer(String name) {
        RegisteredServer server = mock(RegisteredServer.class);
        ServerInfo info = mock(ServerInfo.class);
        when(server.getServerInfo()).thenReturn(info);
        when(info.getName()).thenReturn(name);
        when(server.getPlayersConnected()).thenReturn(Collections.emptyList());
        return server;
    }

    @Test
    void reloadPreservesAllPerServerFieldsAndDoesNotOverwriteFile(@TempDir Path tempDir) throws Exception {
        Path configFile = tempDir.resolve("config.toml");
        Files.writeString(configFile, MULTI_SERVER_CONFIG, StandardCharsets.UTF_8);

        Configuration configuration = new Configuration(tempDir);
        RegisteredServer warwall = mockServer("warwall");
        RegisteredServer dotted = mockServer("smp.1");
        RegisteredServer blank = mockServer("blank");
        RegisteredServer creative = mockServer("creative");

        configuration.reloadConfig();
        configuration.reloadConfig();

        assertEquals(MULTI_SERVER_CONFIG, Files.readString(configFile, StandardCharsets.UTF_8));
        assertEquals(
                Optional.of("curl -s -X GET 'http://localhost:18700/api/protected_instance/open?daemonId=abc&uuid=123' -H 'X-Requested-With: XMLHttpRequest'"),
                configuration.getStartCommand(warwall)
        );
        assertEquals(
                Optional.of("curl -s -X GET 'http://localhost:18700/api/protected_instance/stop?daemonId=abc&uuid=123' -H 'X-Requested-With: XMLHttpRequest'"),
                configuration.getStopCommand(warwall)
        );
        assertEquals(Optional.of("/srv/warwall"), configuration.getPath(warwall));
        assertEquals(10L, configuration.getStartUpDelay(warwall));
        assertEquals(5L, configuration.getShutdownDelay(warwall));
        assertEquals(60L, configuration.getAutoShutdownDelay(warwall));
        assertEquals(Optional.of(true), configuration.getPreserveQuotes(warwall));

        assertEquals(Optional.of("bash start.sh"), configuration.getStartCommand(dotted));
        assertEquals(Optional.of("bash stop.sh"), configuration.getStopCommand(dotted));
        assertEquals(120L, configuration.getAutoShutdownDelay(dotted));

        assertTrue(configuration.getStartCommand(blank).isEmpty());
        assertTrue(configuration.getStopCommand(blank).isEmpty());
        assertTrue(configuration.getPath(blank).isEmpty());

        assertEquals(Optional.of(true), configuration.isRemoteServer(creative));
        assertEquals(Optional.of(8080), configuration.getPort(creative));
        assertEquals(120L, configuration.getStartUpDelay(creative));
        assertTrue(configuration.getSecurity(creative));
        assertEquals(2, configuration.getCommunicationVersion(creative));
    }

    @Test
    void reloadHandlesUtf8BomWithoutLosingServerConfig(@TempDir Path tempDir) throws Exception {
        Path configFile = tempDir.resolve("config.toml");
        Files.writeString(configFile, "\uFEFF" + MULTI_SERVER_CONFIG, StandardCharsets.UTF_8);

        Configuration configuration = new Configuration(tempDir);
        RegisteredServer warwall = mockServer("warwall");

        configuration.reloadConfig();

        assertTrue(configuration.getStopCommand(warwall).isPresent());
        assertEquals(60L, configuration.getAutoShutdownDelay(warwall));
    }

    @Test
    void invalidTomlOnReloadPreservesPreviousConfiguration(@TempDir Path tempDir) throws Exception {
        Path configFile = tempDir.resolve("config.toml");
        Files.writeString(configFile, MULTI_SERVER_CONFIG, StandardCharsets.UTF_8);

        Configuration configuration = new Configuration(tempDir);
        RegisteredServer warwall = mockServer("warwall");
        configuration.reloadConfig();

        Files.writeString(configFile, "[servers.warwall\nbroken = [", StandardCharsets.UTF_8);

        assertThrows(RuntimeException.class, configuration::reloadConfig);
        assertTrue(configuration.getStopCommand(warwall).isPresent());
        assertEquals(60L, configuration.getAutoShutdownDelay(warwall));
    }

    @Test
    void reloadCommandCancelsPendingAutoShutdownWhenDisabledInConfig(@TempDir Path tempDir) throws Exception {
        Path configFile = tempDir.resolve("config.toml");
        Files.writeString(configFile, MULTI_SERVER_CONFIG, StandardCharsets.UTF_8);

        ProxyServer proxy = mock(ProxyServer.class);
        Logger slf4jLogger = mock(Logger.class);
        PluginContainer pluginContainer = mock(PluginContainer.class);
        PluginDescription description = mock(PluginDescription.class);
        when(pluginContainer.getDescription()).thenReturn(description);
        when(description.getVersion()).thenReturn(Optional.of("1.5.6"));

        var commandManager = mock(com.velocitypowered.api.command.CommandManager.class);
        var metaBuilder = mock(com.velocitypowered.api.command.CommandMeta.Builder.class);
        var commandMeta = mock(com.velocitypowered.api.command.CommandMeta.class);
        when(proxy.getCommandManager()).thenReturn(commandManager);
        when(commandManager.metaBuilder("autoserver")).thenReturn(metaBuilder);
        when(metaBuilder.aliases("as")).thenReturn(metaBuilder);
        when(metaBuilder.plugin(any())).thenReturn(metaBuilder);
        when(metaBuilder.build()).thenReturn(commandMeta);

        Scheduler scheduler = mock(Scheduler.class);
        Scheduler.TaskBuilder maintenanceBuilder = mock(Scheduler.TaskBuilder.class);
        Scheduler.TaskBuilder shutdownBuilder = mock(Scheduler.TaskBuilder.class);
        ScheduledTask maintenanceTask = mock(ScheduledTask.class);
        ScheduledTask shutdownTask = mock(ScheduledTask.class);
        when(proxy.getScheduler()).thenReturn(scheduler);
        when(scheduler.buildTask(any(), any(Runnable.class))).thenReturn(maintenanceBuilder, shutdownBuilder);
        when(maintenanceBuilder.repeat(anyLong(), any(TimeUnit.class))).thenReturn(maintenanceBuilder);
        when(maintenanceBuilder.schedule()).thenReturn(maintenanceTask);
        when(shutdownBuilder.delay(any(Duration.class))).thenReturn(shutdownBuilder);
        when(shutdownBuilder.schedule()).thenReturn(shutdownTask);

        AutoServer plugin = new AutoServer(proxy, slf4jLogger, tempDir, pluginContainer);
        plugin.onProxyInitialization(mock(ProxyInitializeEvent.class));

        RegisteredServer warwall = mockServer("warwall");
        plugin.getServerManager().scheduleShutdownServer(warwall);
        verify(shutdownBuilder).delay(Duration.ofSeconds(60));

        // Update config to disable autoShutdownDelay and execute /autoserver reload
        String updatedConfig = MULTI_SERVER_CONFIG.replace("autoShutdownDelay = 60", "autoShutdownDelay = 0");
        Files.writeString(configFile, updatedConfig, StandardCharsets.UTF_8);

        ReloadCommand reloadCommand = new ReloadCommand(plugin);
        CommandSource source = mock(CommandSource.class);
        reloadCommand.execute(source, new String[]{"reload"});

        verify(shutdownTask, times(1)).cancel();
        assertEquals(0L, plugin.getConfig().getAutoShutdownDelay(warwall));
        assertTrue(plugin.getConfig().getStopCommand(warwall).isPresent());
    }

    @Test
    void reloadCommandCancelsPendingAutoShutdownWhenServerTableRemovedAndUpdatesMaintenanceInterval(@TempDir Path tempDir) throws Exception {
        Path configFile = tempDir.resolve("config.toml");
        Files.writeString(configFile, MULTI_SERVER_CONFIG, StandardCharsets.UTF_8);

        ProxyServer proxy = mock(ProxyServer.class);
        Logger slf4jLogger = mock(Logger.class);
        PluginContainer pluginContainer = mock(PluginContainer.class);
        PluginDescription description = mock(PluginDescription.class);
        when(pluginContainer.getDescription()).thenReturn(description);
        when(description.getVersion()).thenReturn(Optional.of("1.5.6"));

        var commandManager = mock(com.velocitypowered.api.command.CommandManager.class);
        var metaBuilder = mock(com.velocitypowered.api.command.CommandMeta.Builder.class);
        var commandMeta = mock(com.velocitypowered.api.command.CommandMeta.class);
        when(proxy.getCommandManager()).thenReturn(commandManager);
        when(commandManager.metaBuilder("autoserver")).thenReturn(metaBuilder);
        when(metaBuilder.aliases("as")).thenReturn(metaBuilder);
        when(metaBuilder.plugin(any())).thenReturn(metaBuilder);
        when(metaBuilder.build()).thenReturn(commandMeta);

        Scheduler scheduler = mock(Scheduler.class);
        Scheduler.TaskBuilder maintenanceBuilder = mock(Scheduler.TaskBuilder.class);
        Scheduler.TaskBuilder shutdownBuilder = mock(Scheduler.TaskBuilder.class);
        Scheduler.TaskBuilder updatedMaintenanceBuilder = mock(Scheduler.TaskBuilder.class);
        ScheduledTask maintenanceTask = mock(ScheduledTask.class);
        ScheduledTask shutdownTask = mock(ScheduledTask.class);
        ScheduledTask updatedMaintenanceTask = mock(ScheduledTask.class);
        final Runnable[] capturedShutdownRunnable = new Runnable[1];
        when(proxy.getScheduler()).thenReturn(scheduler);
        when(scheduler.buildTask(any(), any(Runnable.class))).thenAnswer(invocation -> {
            int count = mockingDetails(scheduler).getInvocations().size();
            if (count == 1) {
                return maintenanceBuilder;
            }
            if (count == 2) {
                capturedShutdownRunnable[0] = invocation.getArgument(1);
                return shutdownBuilder;
            }
            return updatedMaintenanceBuilder;
        });
        when(maintenanceBuilder.repeat(anyLong(), any(TimeUnit.class))).thenReturn(maintenanceBuilder);
        when(maintenanceBuilder.schedule()).thenReturn(maintenanceTask);
        when(shutdownBuilder.delay(any(Duration.class))).thenReturn(shutdownBuilder);
        when(shutdownBuilder.schedule()).thenReturn(shutdownTask);
        when(updatedMaintenanceBuilder.repeat(anyLong(), any(TimeUnit.class))).thenReturn(updatedMaintenanceBuilder);
        when(updatedMaintenanceBuilder.schedule()).thenReturn(updatedMaintenanceTask);

        AutoServer plugin = new AutoServer(proxy, slf4jLogger, tempDir, pluginContainer);
        plugin.onProxyInitialization(mock(ProxyInitializeEvent.class));

        RegisteredServer warwall = mockServer("warwall");
        plugin.getServerManager().scheduleShutdownServer(warwall);
        assertNotNull(capturedShutdownRunnable[0]);

        // Edit config to remove [servers.warwall] and change maintenanceInterval, then run /autoserver reload
        String configWithoutWarwall = """
                checkForUpdates = false
                maintenanceInterval = 10
                startRateLimit = 2

                [servers]
                [servers.creative]
                remote = true
                port = 8080
                startupDelay = 120
                security = true

                [logging]
                level = "INFO"
                """;
        Files.writeString(configFile, configWithoutWarwall, StandardCharsets.UTF_8);

        ReloadCommand reloadCommand = new ReloadCommand(plugin);
        reloadCommand.execute(mock(CommandSource.class), new String[]{"reload"});

        verify(shutdownTask, times(1)).cancel();
        verify(maintenanceTask, times(1)).cancel();
        verify(updatedMaintenanceBuilder).repeat(10L, TimeUnit.MINUTES);
        assertTrue(plugin.getConfig().getStopCommand(warwall).isEmpty());

        // Even if the stale scheduled task fires, it must not attempt to stop or log "Command not found"
        assertDoesNotThrow(() -> capturedShutdownRunnable[0].run());
        verify(warwall, never()).ping();
        verify(slf4jLogger, never()).error(contains("Stop command not found"), any(Object[].class));
    }
}
