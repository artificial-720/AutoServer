package me.artificial.autoserver.velocity;

import com.moandjiezana.toml.Toml;
import com.velocitypowered.api.proxy.server.RegisteredServer;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

public class Configuration {
    private static final long DEFAULT_START_UP_DELAY = 60L;
    private static final long DEFAULT_SHUTDOWN_DELAY = 5L;
    private static final int DEFAULT_REMOTE_PORT = 8080;
    private static final long DEFAULT_COMMUNICATION_VERSION = 2L;
    private static final long DEFAULT_AUTO_SHUTDOWN_DELAY = -1L;

    private final Path dataDirectory;
    private volatile Toml config;

    public Configuration(Path dataDirectory) {
        this.dataDirectory = dataDirectory;
        this.config = new Toml();
    }

    /**
     * Reloads the config from disk
     */
    public void reloadConfig() throws RuntimeException {
        config = loadConfig(dataDirectory);
    }

    public Optional<String> getMessage(String messageType) {
        Toml currentConfig = this.config;
        String prefix = currentConfig.getString("messages.prefix", "");
        String message = currentConfig.getString("messages." + messageType);

        if (message == null) {
            return Optional.empty();
        }

        return Optional.of(prefix + message);
    }

    public Optional<String> getPath(RegisteredServer server) {
        Toml serverConfig = getServerConfig(server);
        String path = serverConfig != null ? serverConfig.getString("workingDirectory") : null;
        return (path == null || path.isBlank()) ? Optional.empty() : Optional.of(path);
    }

    public Optional<Boolean> getPreserveQuotes(RegisteredServer server) {
        Toml serverConfig = getServerConfig(server);
        Boolean quotes = serverConfig != null ? serverConfig.getBoolean("preserveQuotes") : null;
        return Optional.ofNullable(quotes);
    }

    public Optional<String> getStartCommand(RegisteredServer server) {
        Toml serverConfig = getServerConfig(server);
        String command = serverConfig != null ? serverConfig.getString("start") : null;
        return (command == null || command.isBlank()) ? Optional.empty() : Optional.of(command);
    }

    public Optional<String> getStopCommand(RegisteredServer server) {
        Toml serverConfig = getServerConfig(server);
        String command = serverConfig != null ? serverConfig.getString("stop") : null;
        return (command == null || command.isBlank()) ? Optional.empty() : Optional.of(command);
    }

    public Optional<Boolean> isRemoteServer(RegisteredServer server) {
        Toml serverConfig = getServerConfig(server);
        Boolean remote = serverConfig != null ? serverConfig.getBoolean("remote") : null;
        return Optional.ofNullable(remote);
    }

    public Optional<Integer> getPort(RegisteredServer server) {
        Toml serverConfig = getServerConfig(server);
        Long longPort = serverConfig != null ? serverConfig.getLong("port") : null;

        if (longPort == null) {
            return Optional.of(DEFAULT_REMOTE_PORT);
        }
        if (longPort < 0 || longPort > 65535) {
            return Optional.empty();
        }

        return Optional.of(longPort.intValue());
    }

    public boolean getSecurity(RegisteredServer server) {
        Toml serverConfig = getServerConfig(server);
        return serverConfig != null ? serverConfig.getBoolean("security", true) : true;
    }

    public long getStartUpDelay(RegisteredServer server) {
        Toml serverConfig = getServerConfig(server);
        return serverConfig != null ? serverConfig.getLong("startupDelay", DEFAULT_START_UP_DELAY) : DEFAULT_START_UP_DELAY;
    }

    public long getShutdownDelay(RegisteredServer server) {
        Toml serverConfig = getServerConfig(server);
        return serverConfig != null ? serverConfig.getLong("shutdownDelay", DEFAULT_SHUTDOWN_DELAY) : DEFAULT_SHUTDOWN_DELAY;
    }

    public long getAutoShutdownDelay(RegisteredServer server) {
        Toml serverConfig = getServerConfig(server);
        return serverConfig != null ? serverConfig.getLong("autoShutdownDelay", DEFAULT_AUTO_SHUTDOWN_DELAY) : DEFAULT_AUTO_SHUTDOWN_DELAY;
    }

    public boolean checkForUpdate() {
        return config.getBoolean("checkForUpdates", true);
    }

    public String getLogLevel() {
        return config.getString("logging.level", "INFO").toUpperCase();
    }

    public int getCommunicationVersion(RegisteredServer server) {
        Toml serverConfig = getServerConfig(server);
        long version = serverConfig != null ? serverConfig.getLong("communicationVersion", DEFAULT_COMMUNICATION_VERSION) : DEFAULT_COMMUNICATION_VERSION;
        return (int) version;
    }

    public long getMaintenanceInterval() {
        return config.getLong("maintenanceInterval", 5L);
    }

    public long StartRateLimit() {
        return config.getLong("startRateLimit", 2L);
    }

    private Toml getServerConfig(RegisteredServer server) {
        Toml currentConfig = this.config;
        Toml servers = currentConfig.getTable("servers");
        if (servers == null) {
            return null;
        }
        String serverName = server.getServerInfo().getName();
        Toml serverConfig = servers.getTable(serverName);
        if (serverConfig == null) {
            serverConfig = servers.getTable("\"" + serverName + "\"");
        }
        if (serverConfig == null) {
            serverConfig = servers.getTable("'" + serverName + "'");
        }
        return serverConfig;
    }

    private Toml loadConfig(Path path) throws RuntimeException {
        File configFile = new File(path.toFile(), "config.toml");

        try {
            if (!configFile.exists()) {
                if (!configFile.getParentFile().exists()) {
                    if (!configFile.getParentFile().mkdirs()) {
                        throw new IOException("Failed to create parent directories for config file.");
                    }
                }
                try (InputStream input = getClass().getResourceAsStream("/" + configFile.getName())) {
                    if (input != null) {
                        Files.copy(input, configFile.toPath());
                    } else if (!configFile.createNewFile()) {
                        throw new IOException("Failed to create a new config file.");
                    }
                }
            }
            String content = Files.readString(configFile.toPath(), StandardCharsets.UTF_8);
            if (content.startsWith("\uFEFF")) {
                content = content.substring(1);
            }
            return new Toml().read(new StringReader(content));
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
