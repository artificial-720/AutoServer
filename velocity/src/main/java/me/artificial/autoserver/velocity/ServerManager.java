package me.artificial.autoserver.velocity;

import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.server.RegisteredServer;
import com.velocitypowered.api.scheduler.ScheduledTask;
import com.velocitypowered.api.scheduler.Scheduler;
import me.artificial.autoserver.velocity.startable.LocalStartable;
import me.artificial.autoserver.velocity.startable.RemoteStartable;
import me.artificial.autoserver.velocity.startable.Startable;

import java.io.IOException;
import java.net.Socket;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A ServerManager class that manages the state of servers, including starting, stopping,
 * and checking the status of servers.
 */
public class ServerManager {
    static final int MAX_AUTO_SHUTDOWN_FAILURES = 3;

    private final AutoServerLogger logger;
    private final AutoServer plugin;
    private final HashSet<String> startingServers = new HashSet<>();
    private final HashMap<Player, String> queuePlayers = new HashMap<>();
    private final Map<String, ServerStatus> serverStatusCache = new ConcurrentHashMap<>();
    private final Map<String, ScheduledShutdown> shutdownScheduledTask = new ConcurrentHashMap<>();
    private final Set<String> invalidAutoShutdownWarned = ConcurrentHashMap.newKeySet();
    private final Map<String, Integer> autoShutdownFailures = new ConcurrentHashMap<>();
    private final Object shutdownTaskLock = new Object();

    private record ScheduledShutdown(RegisteredServer server, ScheduledTask task, long delaySeconds) {}

    public ServerManager(AutoServer plugin) {
        this.plugin = plugin;
        this.logger = plugin.getLogger();
    }

    /**
     * Starts a given server if it is not already running.
     *
     * @param server The server to start.
     * @return A CompletableFuture that completes with a success message if the server starts successfully,
     *         or completes exceptionally if an error occurs or the server is already running.
     */
    public CompletableFuture<String> startServer(RegisteredServer server) {
        // Check if already starting
        String serverName = server.getServerInfo().getName();
        if (startingServers.contains(serverName)) {
            logger.debug("Server {} is already starting", serverName);
            return CompletableFuture.completedFuture("Server is already starting.");
        }

        startingServers.add(serverName);
        autoShutdownFailures.remove(serverName);

        logger.debug("Attempting to start server: {}", serverName);

        // Determine start strategy
        Startable startableStrategy = getServerStrategy(server);

        // Do a long ping to check if server is actually offline before trying to start it
        return isServerOnline(server)
                .thenCompose(isOnline -> {
                    if (isOnline) {
                        // Already running
                        moveQueuedPlayersToServer(server);
                        return CompletableFuture.completedFuture("Server already running");
                    }

                    // Finally start the server using the given strategy
                    return startableStrategy.start()
                            .thenCompose(result -> waitForServerToBecomeResponsive(server)
                                    .thenApply(isResponsive -> {
                                        if (isResponsive) {
                                            // Return the result after server becomes responsive.
                                            moveQueuedPlayersToServer(server);
                                            return "Server started and is responsive.";
                                        } else {
                                            // Return an error message if the server is not responsive.
                                            throw new RuntimeException("Server started but is not responsive.");
                                        }
                                    }));
                })
                .whenComplete((result, ex) -> {
                    // clean up
                    startingServers.remove(serverName);
                    if (ex != null) {
                        logger.error("Failed to start server: {}", ex.getMessage());
                    }
                });
    }

    /**
     * Stops a given server if it is currently running.
     *
     * @param server The server to stop.
     * @return A CompletableFuture that completes with a success message if the server stops successfully,
     *         or completes exceptionally if an error occurs or the server is already stopped.
     */
    public CompletableFuture<String> stopServer(RegisteredServer server) {
        return stopServer(server, false);
    }

    private CompletableFuture<String> stopServer(RegisteredServer server, boolean automatic) {
        // Check if already stopping
        String serverName = server.getServerInfo().getName();
        AtomicBoolean aborted = new AtomicBoolean();
        if (automatic && !server.getPlayersConnected().isEmpty()) {
            logger.info("Skipping automatic shutdown of server {} because players are connected", serverName);
            return CompletableFuture.completedFuture("Server has players connected.");
        }

        if (automatic) {
            if (plugin.getConfig().getAutoShutdownDelay(server) <= 0) {
                logger.info("Skipping automatic shutdown of server {} because auto-shutdown is disabled", serverName);
                return CompletableFuture.completedFuture("Auto-shutdown is disabled.");
            }
            if (!hasValidAutoShutdownConfig(server)) {
                return CompletableFuture.completedFuture("Auto-shutdown skipped due to invalid stop configuration.");
            }
        }

        if (getServerStatus(server).isStopping()) {
            logger.debug("Server {} is already stopping", serverName);
            return CompletableFuture.completedFuture("Server is already stopping.");
        }

        getServerStatus(server).setStatus(ServerStatus.Status.STOPPING);

        logger.info("Attempting to stop server: {}", serverName);

        // Do a long ping to check if server is actually online before trying to stop it
        return isServerOnline(server)
                .thenCompose(isOnline -> {
                    if (!isOnline) {
                        return CompletableFuture.completedFuture("Server already stopped");
                    }
                    if (automatic && !server.getPlayersConnected().isEmpty()) {
                        aborted.set(true);
                        logger.info("Skipping automatic shutdown of server {} because players are connected", serverName);
                        return CompletableFuture.completedFuture("Server has players connected.");
                    }
                    if (automatic) {
                        if (plugin.getConfig().getAutoShutdownDelay(server) <= 0) {
                            aborted.set(true);
                            logger.info("Skipping automatic shutdown of server {} because auto-shutdown is disabled", serverName);
                            return CompletableFuture.completedFuture("Auto-shutdown is disabled.");
                        }
                        if (!hasValidAutoShutdownConfig(server)) {
                            aborted.set(true);
                            return CompletableFuture.completedFuture("Auto-shutdown skipped due to invalid stop configuration.");
                        }
                    }

                    Startable startableStrategy = getServerStrategy(server);

                    // Finally stop the server using the given strategy
                    return startableStrategy.stop()
                            .thenCompose(result -> {
                                long shutdownDelay = plugin.getConfig().getShutdownDelay(server);

                                // Delay a little bit before trying to ping to give server time to stop
                                try {
                                    logger.info("Sleeping for {} seconds before checking if server has stopped.", shutdownDelay);
                                    Thread.sleep(shutdownDelay * 1000);
                                } catch (InterruptedException e) {
                                    logger.warn("Stop delay sleep interrupted: {}", e.getMessage());
                                    Thread.currentThread().interrupt();
                                }


                                return isServerOnline(server).thenApply(isOnline2 -> {
                                        if (isOnline2) {
                                            throw new RuntimeException("Failed to stop server.");
                                        } else {
                                            return "Server stopped.";
                                        }
                                    });
                            });
                })
                .whenComplete((result, ex) -> {
                    // clean up
                    if (aborted.get()) {
                        getServerStatus(server).setStatus(ServerStatus.Status.RUNNING);
                    } else if (ex != null) {
                        logger.error("Failed to stop server: {}", ex.getMessage());
                        getServerStatus(server).setStatus(ServerStatus.Status.UNKNOWN);
                        if (automatic) {
                            int failures = autoShutdownFailures.merge(serverName, 1, Integer::sum);
                            if (failures >= MAX_AUTO_SHUTDOWN_FAILURES) {
                                logger.warn("Automatic shutdown for server '{}' failed {} consecutive times; pausing automatic shutdown until a player connects, the server stops, or configuration is reloaded.", serverName, failures);
                            }
                        }
                    } else {
                        autoShutdownFailures.remove(serverName);
                        getServerStatus(server).setStatus(ServerStatus.Status.STOPPED);
                    }
                });
    }

    /**
     * Checks if the specified server is online (i.e., fully operational and ready to accept connections).
     *
     * @param server The server to check.
     * @return A CompletableFuture that completes with true if the server is online, false otherwise.
     */
    public CompletableFuture<Boolean> isServerOnline(RegisteredServer server) {
        return pingServer(server, 5000);
    }

    /**
     * Performs a quick check on server responsiveness, including checking cache and optionally pinging the server.
     * The state of the server may not be guaranteed with this check.
     *
     * @param server The server to check.
     * @return A CompletableFuture that completes with true if the server is responsive, false otherwise.
     */
    public CompletableFuture<Boolean> isServerResponsive(RegisteredServer server) {
        String serverName = server.getServerInfo().getName();
        ServerStatus cachedStatus = getServerStatus(server);

        if (cachedStatus.is(ServerStatus.Status.STOPPED)) {
            logger.debug("Cache check for server '{}' is OFFLINE", serverName);
            return CompletableFuture.completedFuture(false);
        }
        if (!server.getPlayersConnected().isEmpty()) {
            logger.debug("Players detected on server '{}', assuming ONLINE", serverName);
            return CompletableFuture.completedFuture(true);
        }

        // cache not valid need to ping
        return pingServer(server, 50);
    }

    /**
     * Retrieves the current status of the specified server.
     *
     * @param server The server whose status is to be retrieved.
     * @return The current status of the server (e.g., ONLINE, OFFLINE, UNKNOWN).
     */
    public ServerStatus getServerStatus(RegisteredServer server) {
        String serverName = server.getServerInfo().getName();
        if (!serverStatusCache.containsKey(serverName)) {
            serverStatusCache.put(serverName, new ServerStatus());
            try {
                isServerOnline(server).get();
            } catch (InterruptedException | ExecutionException ignored) {
            }
        }

        return serverStatusCache.get(serverName);
    }

    /**
     * Queues a player to join a server once it's started and available.
     *
     * @param player The player to queue.
     * @param serverName The name of the server the player is waiting to join.
     */
    public void queuePlayerForServerJoin(Player player, String serverName) {
        queuePlayers.put(player, serverName);
    }

    /**
     * Schedules server for shutdown.
     *
     * @param server The server to be scheduled for shutdown.
     */
    public void scheduleShutdownServer(RegisteredServer server) {
        assert server != null;
        String serverName = server.getServerInfo().getName();
        logger.trace("scheduleShutdownServer: {}", serverName);
        long autoShutdownDelay = plugin.getConfig().getAutoShutdownDelay(server);
        if (autoShutdownDelay <= 0) {
            return;
        }

        if (autoShutdownFailures.getOrDefault(serverName, 0) >= MAX_AUTO_SHUTDOWN_FAILURES) {
            logger.trace("Skipping automatic shutdown of server {} because it exceeded the consecutive failure limit", serverName);
            return;
        }

        if (!hasValidAutoShutdownConfig(server)) {
            return;
        }

        if (!canAutoShutdown(server)) {
            logger.trace("Skipping automatic shutdown of server {} because it is not empty or is stopping", serverName);
            return;
        }

        synchronized (shutdownTaskLock) {
            if (shutdownScheduledTask.containsKey(serverName)) {
                logger.trace("Server {} is already scheduled to stop", serverName);
                return;
            }

            logger.info("Scheduling shutdown of server {} in {}", serverName, autoShutdownDelay);
            AtomicReference<ScheduledShutdown> shutdownReference = new AtomicReference<>();
            ScheduledTask scheduledTask = plugin.getProxy().getScheduler()
                    .buildTask(plugin, () -> {
                        boolean shouldRun;
                        synchronized (shutdownTaskLock) {
                            ScheduledShutdown current = shutdownReference.get();
                            shouldRun = current != null && shutdownScheduledTask.remove(serverName, current);
                        }
                        if (!shouldRun) {
                            logger.trace("Skipping cancelled or superseded automatic shutdown task for {}", serverName);
                            return;
                        }

                        if (plugin.getConfig().getAutoShutdownDelay(server) <= 0) {
                            logger.info("Skipping automatic shutdown of server {} because auto-shutdown is disabled", serverName);
                            return;
                        }

                        if (!hasValidAutoShutdownConfig(server)) {
                            return;
                        }

                        if (!canAutoShutdown(server)) {
                            logger.info("Skipping automatic shutdown of server {} because it is no longer empty", serverName);
                            return;
                        }

                        stopServer(server, true).whenComplete((result, ex) -> {
                            if (ex != null) {
                                logger.error("error: {}", ex.getMessage());
                            } else {
                                logger.info("Message: {}", result);
                            }
                        });
                    }).delay(Duration.ofSeconds(autoShutdownDelay)).schedule();
            ScheduledShutdown scheduledShutdown = new ScheduledShutdown(server, scheduledTask, autoShutdownDelay);
            shutdownReference.set(scheduledShutdown);
            shutdownScheduledTask.put(serverName, scheduledShutdown);
        }
    }

    public void cancelShutdownServer(RegisteredServer server) {
        String serverName = server.getServerInfo().getName();
        autoShutdownFailures.remove(serverName);
        ScheduledShutdown scheduledShutdown;
        synchronized (shutdownTaskLock) {
            scheduledShutdown = shutdownScheduledTask.remove(serverName);
        }
        if (scheduledShutdown != null) {
            logger.info("Cancelling auto shutdown: {}", serverName);
            scheduledShutdown.task().cancel();
        }
    }

    /**
     * Reconciles scheduled shutdown tasks and automatic-shutdown state after configuration reload.
     */
    public void reloadShutdownTasks() {
        invalidAutoShutdownWarned.clear();
        autoShutdownFailures.clear();

        List<RegisteredServer> serversToReschedule = new ArrayList<>();
        synchronized (shutdownTaskLock) {
            for (Map.Entry<String, ScheduledShutdown> entry : new ArrayList<>(shutdownScheduledTask.entrySet())) {
                String serverName = entry.getKey();
                ScheduledShutdown scheduled = entry.getValue();
                RegisteredServer server = scheduled.server();
                long newDelay = plugin.getConfig().getAutoShutdownDelay(server);

                if (newDelay <= 0) {
                    shutdownScheduledTask.remove(serverName, scheduled);
                    scheduled.task().cancel();
                    logger.info("Cancelling auto shutdown for {} because auto-shutdown is disabled after reload", serverName);
                } else if (!hasValidAutoShutdownConfig(server)) {
                    shutdownScheduledTask.remove(serverName, scheduled);
                    scheduled.task().cancel();
                    logger.info("Cancelling auto shutdown for {} because stop configuration is invalid after reload", serverName);
                } else if (newDelay != scheduled.delaySeconds()) {
                    shutdownScheduledTask.remove(serverName, scheduled);
                    scheduled.task().cancel();
                    logger.info("Rescheduling auto shutdown for {} with updated delay of {} seconds", serverName, newDelay);
                    serversToReschedule.add(server);
                }
            }
        }

        for (RegisteredServer server : serversToReschedule) {
            scheduleShutdownServer(server);
        }
    }

    public void validateServers(Collection<RegisteredServer> servers) {
        logger.trace("Validating Server status...");
        for (RegisteredServer server : servers) {
            pingServer(server, 5000).thenApply((isOnline) -> {
                if (isOnline && server.getPlayersConnected().isEmpty()) {
                    scheduleShutdownServer(server);
                }
                return null;
            });
        }
    }

    private boolean hasValidAutoShutdownConfig(RegisteredServer server) {
        String serverName = server.getServerInfo().getName();
        Optional<Boolean> remote = plugin.getConfig().isRemoteServer(server);
        if (remote.isPresent() && remote.get()) {
            if (invalidAutoShutdownWarned.add(serverName)) {
                logger.warn("Auto-shutdown is enabled for remote server '{}', but stopping remote servers is not supported. Skipping automatic shutdown.", serverName);
            }
            return false;
        }

        Optional<String> stopCommand = plugin.getConfig().getStopCommand(server);
        if (stopCommand.isEmpty() || stopCommand.get().isBlank()) {
            if (invalidAutoShutdownWarned.add(serverName)) {
                logger.warn("Auto-shutdown is enabled for server '{}', but no stop command is configured. Skipping automatic shutdown.", serverName);
            }
            return false;
        }

        invalidAutoShutdownWarned.remove(serverName);
        return true;
    }

    private boolean canAutoShutdown(RegisteredServer server) {
        if (!server.getPlayersConnected().isEmpty()) {
            return false;
        }

        ServerStatus status = serverStatusCache.get(server.getServerInfo().getName());
        return status == null || !status.isStopping();
    }

    private Startable getServerStrategy(RegisteredServer server) {
        Optional<Boolean> remote = plugin.getConfig().isRemoteServer(server);
        if (remote.isPresent() && remote.get()) {
            return new RemoteStartable(plugin, server);
        }
        return new LocalStartable(plugin, server);
    }

    private CompletableFuture<Boolean> pingServer(RegisteredServer server, int pingTimeout) {
        String serverName = server.getServerInfo().getName();
        logger.debug("Pinging server {}...", serverName);
        return server.ping().orTimeout(pingTimeout, TimeUnit.MILLISECONDS).thenApply(serverPing -> {
            logger.debug("ping success {} is {}online{}", serverName, AnsiColors.GREEN, AnsiColors.RESET);
            if (!getServerStatus(server).isStopping()) {
                // only update to running if not in a state of stopping
                getServerStatus(server).setStatus(ServerStatus.Status.RUNNING);
            }
            return true;
        }).exceptionallyCompose(e -> {
            logger.debug("ping failed for {}: {}", serverName, e.getMessage());
            // Handle large or malformed packet errors
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            String msg = cause.getMessage() != null ? cause.getMessage() : "";
            if (msg.contains("A packet did not decode successfully")) {
                logger.debug("failed to decode packet, likely online trying socket connect");
                // good chance the server is online check with a socket connect
                return CompletableFuture.supplyAsync(() -> {
                    try (Socket socket = new Socket()) {
                        socket.connect(server.getServerInfo().getAddress());
                        logger.warn("Socket connection to {} succeeded, treating as online.", serverName);
                        if (!getServerStatus(server).isStopping()) {
                            getServerStatus(server).setStatus(ServerStatus.Status.RUNNING);
                        }
                        return true;
                    } catch (IOException ioe) {
                        logger.warn("Socket connection to {} failed after ping error.", serverName);
                        if (!getServerStatus(server).isStarting()) {
                            autoShutdownFailures.remove(serverName);
                            getServerStatus(server).setStatus(ServerStatus.Status.STOPPED);
                        }
                        return false;
                    }
                });
            }

            logger.debug("ping failed {} is {}offline{}", serverName, AnsiColors.RED, AnsiColors.RESET);
            if (!getServerStatus(server).isStarting()) {
                // only update to stopped if not in a state of starting
                autoShutdownFailures.remove(serverName);
                getServerStatus(server).setStatus(ServerStatus.Status.STOPPED);
            }
            return CompletableFuture.completedFuture(false);
        });
    }

    /**
     * Continuously pings the specified server until it becomes responsive and ready.
     *
     * @param server The server to ping.
     * @return A CompletableFuture that completes with true when the server is ready, false if an error occurs or the server does not respond.
     */
    private CompletableFuture<Boolean> waitForServerToBecomeResponsive(RegisteredServer server) {
        return CompletableFuture.supplyAsync(() ->{
            int retires = 10;
            int delayBetweenRetries = 5; // seconds
            long startupDelay = plugin.getConfig().getStartUpDelay(server);

            // Delay a little bit before trying to ping to give server time to start
            try {
                logger.info("Sleeping for {} seconds before checking if server has started.", startupDelay);
                Thread.sleep(startupDelay * 1000);
            } catch (InterruptedException e) {
                logger.warn("Ping delay sleep interrupted: {}", e.getMessage());
                Thread.currentThread().interrupt();
            }

            // ping server with retires
            while (retires > 0) {
                try {
                    if (pingServer(server, 5000).get()) {
                        logger.info("Server {} is {}online{}. Moving queued players...", server.getServerInfo().getName(), AnsiColors.GREEN, AnsiColors.RESET);
                        return true;
                    } else {
                        logger.debug("Failed to ping server {}. Retrying in {} seconds.", server.getServerInfo().getName(), delayBetweenRetries);
                    }
                } catch (ExecutionException | InterruptedException e) {
                    logger.debug("Failed to ping server {}: {}. Retrying in {} seconds.", server.getServerInfo().getName(), e.getMessage(), delayBetweenRetries);
                }

                retires--;
                if (retires > 0) {
                    try {
                        Thread.sleep(delayBetweenRetries * 1000L);
                    } catch (InterruptedException e) {
                        logger.warn("Ping retry sleep interrupted: {}", e.getMessage());
                        Thread.currentThread().interrupt();
                    }
                }
            }

            return false;
        });
    }

    /**
     * Moves all players from the queue to the specified server once the server has started and is ready.
     *
     * @param server The server to which queued players will be moved.
     */
    private void moveQueuedPlayersToServer(RegisteredServer server) {
        queuePlayers.forEach((player, serverName) -> {
            if (serverName.equals(server.getServerInfo().getName())) {
                if (player.isActive()) {
                    // Notify the player
                    if (player.getCurrentServer().isPresent()) {
                        Messenger.send(player, plugin.getConfig().getMessage("notify").orElse(""), serverName);
                        // Schedule the connection request to run after 5 seconds
                        plugin.getProxy().getScheduler().buildTask(plugin, () -> {
                            plugin.internalTransfer(player);
                            player.createConnectionRequest(server).connect().whenComplete((result, throwable) -> {
                                if (throwable != null) {
                                    Messenger.send(player, plugin.getConfig().getMessage("failed").orElse(""), serverName);
                                    logger.error("Failed to connect player to server {}", throwable.getMessage());
                                } else {
                                    logger.info("Player {} successfully moved to server {}", player.getUsername(), serverName);
                                }
                                queuePlayers.remove(player);
                            });
                        }).delay(5, TimeUnit.SECONDS).schedule();
                    } else {
                        // Not connected to a server so want to connect fast
                        player.createConnectionRequest(server).connect().whenComplete((result, throwable) -> {
                            if (throwable != null) {
                                Messenger.send(player, plugin.getConfig().getMessage("failed").orElse(""), serverName);
                                logger.error("Failed to connect player to server {}", throwable.getMessage());
                            } else {
                                logger.info("Player {} successfully moved to server {}", player.getUsername(), serverName);
                            }
                            queuePlayers.remove(player);
                        });
                    }

                }
            }
        });
    }
}
