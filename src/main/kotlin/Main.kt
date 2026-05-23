package ru.nikita22007.spdmp.relay

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.doubleOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import java.io.BufferedWriter
import java.io.File
import java.io.InputStream
import java.io.OutputStream
import java.io.OutputStreamWriter
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArraySet
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.concurrent.thread
import kotlin.system.exitProcess

private const val RELAY_PROTOCOL_VERSION = 2
private const val DEFAULT_PORT = 25566
private const val DEFAULT_CONFIG_PATH = "relay-config.json"
private const val CONNECT_TIMEOUT_MS = 15_000L
private const val SERVER_PING_INTERVAL_MS = 5_000L
private const val SERVER_TIMEOUT_MS = 20_000L
private const val BUFFER_SIZE = 16 * 1024

private val json = Json {
    ignoreUnknownKeys = true
    encodeDefaults = false
}

fun main(args: Array<String>) {
    RelayServer(RelayConfig.from(args)).start()
}

private data class RelayConfig(
    val host: String,
    val port: Int,
) {
    companion object {
        fun from(args: Array<String>): RelayConfig {
            var configPath = DEFAULT_CONFIG_PATH
            var hostOverride: String? = null
            var portOverride: Int? = null

            var index = 0
            while (index < args.size) {
                when (args[index]) {
                    "--config" -> configPath = args.getOrNull(++index) ?: usage("Missing --config value")
                    "--host" -> hostOverride = args.getOrNull(++index) ?: usage("Missing --host value")
                    "--port" -> portOverride = args.getOrNull(++index)?.toIntOrNull()
                        ?: usage("Missing numeric --port value")
                    "--help", "-h" -> usage()
                    else -> usage("Unknown argument: ${args[index]}")
                }
                index += 1
            }

            val config = loadOrCreate(configPath)
            return config.copy(
                host = hostOverride ?: config.host,
                port = portOverride ?: config.port,
            )
        }

        private fun loadOrCreate(path: String): RelayConfig {
            val file = File(path)
            if (!file.exists()) {
                val config = RelayConfig("0.0.0.0", DEFAULT_PORT)
                file.writeText(
                    json.encodeToString(
                        JsonObject.serializer(),
                        jsonObject(
                            "host" to config.host,
                            "port" to config.port,
                        ),
                    ) + "\n",
                    Charsets.UTF_8,
                )
                return config
            }
            val root = json.parseToJsonElement(file.readText(Charsets.UTF_8)).jsonObject
            return RelayConfig(
                host = root.string("host") ?: "0.0.0.0",
                port = root.long("port")?.toInt() ?: DEFAULT_PORT,
            )
        }

        private fun usage(error: String? = null): Nothing {
            if (error != null) {
                System.err.println(error)
            }
            System.err.println("Usage: relay [--config relay-config.json] [--host 0.0.0.0] [--port 25566]")
            exitProcess(if (error == null) 0 else 2)
        }
    }
}

private class RelayServer(
    private val config: RelayConfig,
) {
    private val servers = ConcurrentHashMap<Long, RegisteredServer>()
    private val pendingConnections = ConcurrentHashMap<String, PendingConnection>()
    private val watchers = CopyOnWriteArraySet<ClientWriter>()
    private val nextServerId = AtomicLong(1)
    private val running = AtomicInteger(1)
    private val stats = RelayStats()
    private var listener: ServerSocket? = null

    fun start() {
        ServerSocket(config.port, 128, InetAddress.getByName(config.host)).use { serverSocket ->
            listener = serverSocket
            Runtime.getRuntime().addShutdownHook(Thread { stop() })
            log("SPDMP relay v$RELAY_PROTOCOL_VERSION listening on ${config.host}:${config.port}")

            while (running.get() == 1) {
                val socket = try {
                    serverSocket.accept()
                } catch (e: SocketException) {
                    if (running.get() == 1) {
                        log("listener socket failed: ${e.message}")
                    }
                    break
                }

                stats.totalSockets.incrementAndGet()
                thread(name = "relay-socket-${stats.totalSockets.get()}", isDaemon = true) {
                    handleSocket(socket)
                }
            }
        }
    }

    fun stop() {
        if (!running.compareAndSet(1, 0)) {
            return
        }
        listener?.closeQuietly()
        servers.values.forEach { it.close() }
        pendingConnections.values.forEach { it.close("relay_stopped") }
        watchers.forEach { it.closeQuietly() }
    }

    private fun handleSocket(socket: Socket) {
        socket.tcpNoDelay = true
        val input = socket.getInputStream()
        val writer = ClientWriter(socket.getOutputStream())

        try {
            val line = input.readUtf8Line()
            if (line == null) {
                socket.closeQuietly()
                return
            }

            val message = json.parseToJsonElement(line).jsonObject
            when (message.string("action")) {
                "update_server", "name" -> handleUpdateServer(socket, input, writer, message)
                "remove_server" -> handleRemoveServer(socket, writer, message)
                "list_servers" -> handleListServers(socket, writer)
                "watch_servers" -> handleWatchServers(socket, input, writer)
                "connect_server" -> handleConnectServer(socket, input, writer, message)
                "accept_client" -> handleAcceptClient(socket, input, writer, message)
                "get_stats" -> handleStats(socket, writer)
                else -> {
                    writer.write(error("unknown_action", "Unknown action"))
                    socket.closeQuietly()
                }
            }
        } catch (e: Exception) {
            writer.write(error("bad_request", e.message ?: "Bad request"))
            socket.closeQuietly()
        }
    }

    private fun handleUpdateServer(
        socket: Socket,
        input: InputStream,
        writer: ClientWriter,
        firstMessage: JsonObject,
    ) {
        val id = firstMessage.long("server_id") ?: nextServerId.getAndIncrement()
        val server = RegisteredServer(
            id = id,
            socket = socket,
            writer = writer,
            remoteAddress = socket.remoteSocketAddress.toString(),
            connectedAt = now(),
        )

        servers.put(id, server)?.close()
        applyServerUpdate(server, firstMessage)
        startServerHeartbeat(server)

        writer.write(
            jsonObject(
                "action" to "server_registered",
                "server_id" to id,
                "name" to server.name,
                "server_info" to server.info,
                "relay_protocol_version" to RELAY_PROTOCOL_VERSION,
            ),
        )
        broadcastServerUpdated(server)
        log("server registered id=$id name=${server.name}")

        try {
            while (running.get() == 1) {
                val line = input.readUtf8Line() ?: break
                val message = json.parseToJsonElement(line).jsonObject
                server.lastSeenAt = now()
                when (message.string("action")) {
                    "update_server", "name" -> {
                        applyServerUpdate(server, message)
                        writer.write(
                            jsonObject(
                                "action" to "server_updated",
                                "server_id" to id,
                                "name" to server.name,
                                "server_info" to server.info,
                            ),
                        )
                        broadcastServerUpdated(server)
                    }
                    "pong" -> {
                        writer.write(jsonObject("action" to "pong_ack", "server_id" to id))
                    }
                    "remove_server" -> {
                        writer.write(jsonObject("action" to "server_removed", "server_id" to id))
                        break
                    }
                    "get_stats" -> writer.write(statsPayload())
                    else -> writer.write(error("unknown_action", "Unknown server action"))
                }
            }
        } finally {
            removeServer(server, "control_closed")
        }
    }

    private fun startServerHeartbeat(server: RegisteredServer) {
        thread(name = "relay-heartbeat-${server.id}", isDaemon = true) {
            while (running.get() == 1 && servers[server.id] === server) {
                Thread.sleep(SERVER_PING_INTERVAL_MS)
                if (servers[server.id] !== server) {
                    return@thread
                }
                val idleMs = now() - server.lastSeenAt
                if (idleMs > SERVER_TIMEOUT_MS) {
                    removeServer(server, "heartbeat_timeout_${idleMs}ms")
                    return@thread
                }
                val sent = server.writer.write(
                    jsonObject(
                        "action" to "ping",
                        "server_id" to server.id,
                    ),
                )
                if (!sent) {
                    removeServer(server, "heartbeat_write_failed")
                    return@thread
                }
            }
        }
    }

    private fun applyServerUpdate(server: RegisteredServer, message: JsonObject) {
        val info = message["server_info"]?.jsonObjectOrNull() ?: JsonObject(emptyMap())
        val requestedName = message.string("name") ?: info.string("name") ?: server.requestedName ?: server.name
        server.requestedName = sanitizeName(requestedName, server.id)
        server.name = uniqueServerName(server.requestedName, server.id)
        server.serverVersion = message.string("server_version") ?: info.string("server_version") ?: server.serverVersion
        server.serverVersionCode = message.long("server_version_code")
            ?: info.long("server_version_code")
            ?: server.serverVersionCode
        server.serverProtocolVersion = message.long("server_protocol_version")
            ?: info.long("server_protocol_version")
            ?: server.serverProtocolVersion
        server.info = normalizedServerInfo(server, info)
        server.updatedAt = now()
        server.lastSeenAt = server.updatedAt
    }

    private fun sanitizeName(name: String?, serverId: Long): String {
        val sanitized = name?.trim()
        return if (sanitized.isNullOrEmpty()) "Server $serverId" else sanitized
    }

    private fun uniqueServerName(requestedName: String, serverId: Long): String {
        val usedNames = servers.values
            .filter { it.id != serverId }
            .map { it.name }
            .toHashSet()
        if (!usedNames.contains(requestedName)) {
            return requestedName
        }

        var suffix = 1
        while (true) {
            val candidate = "${requestedName}_$suffix"
            if (!usedNames.contains(candidate)) {
                return candidate
            }
            suffix += 1
        }
    }

    private fun normalizedServerInfo(server: RegisteredServer, info: JsonObject): JsonObject = buildJsonObject {
        info.forEach { (key, value) -> put(key, value) }
        put("name", server.name)
        server.serverVersion?.let { put("server_version", it) }
        server.serverVersionCode?.let { put("server_version_code", it) }
        server.serverProtocolVersion?.let { put("server_protocol_version", it) }
    }

    private fun handleRemoveServer(socket: Socket, writer: ClientWriter, message: JsonObject) {
        val id = message.long("server_id")
        if (id == null) {
            writer.write(error("missing_server_id", "server_id is required"))
        } else {
            val removed = servers.remove(id)
            removed?.let { removeServer(it, "remove_requested", alreadyRemoved = true) }
            writer.write(jsonObject("action" to "server_removed", "server_id" to id, "removed" to (removed != null)))
        }
        socket.closeQuietly()
    }

    private fun handleListServers(socket: Socket, writer: ClientWriter) {
        writer.write(serverListPayload())
        socket.closeQuietly()
    }

    private fun handleWatchServers(socket: Socket, input: InputStream, writer: ClientWriter) {
        watchers.add(writer)
        writer.write(serverListPayload())
        try {
            while (input.readUtf8Line() != null) {
                // Reserved for future watcher commands.
            }
        } finally {
            watchers.remove(writer)
            socket.closeQuietly()
        }
    }

    private fun handleConnectServer(
        clientSocket: Socket,
        clientInput: InputStream,
        writer: ClientWriter,
        message: JsonObject,
    ) {
        val serverId = message.long("server_id") ?: message.long("server")
        val server = serverId?.let { servers[it] }
        if (server == null) {
            writer.write(error("server_not_found", "Server not found"))
            clientSocket.closeQuietly()
            return
        }

        val connectId = UUID.randomUUID().toString()
        pendingConnections[connectId] = PendingConnection(connectId, server.id, clientSocket, clientInput, stats)

        if (!server.writer.write(
                jsonObject(
                    "action" to "client_requested",
                    "server_id" to server.id,
                    "connect_id" to connectId,
                    "remote_address" to clientSocket.remoteSocketAddress.toString(),
                ),
            )
        ) {
            pendingConnections.remove(connectId)?.close("server_control_closed")
            removeServer(server, "server_control_closed")
            return
        }

        stats.totalConnectRequests.incrementAndGet()
        thread(name = "relay-timeout-$connectId", isDaemon = true) {
            Thread.sleep(CONNECT_TIMEOUT_MS)
            pendingConnections.remove(connectId)?.close("accept_timeout")
        }
    }

    private fun handleAcceptClient(
        serverSocket: Socket,
        serverInput: InputStream,
        writer: ClientWriter,
        message: JsonObject,
    ) {
        val connectId = message.string("connect_id")
        val serverId = message.long("server_id")
        if (connectId == null || serverId == null) {
            writer.write(error("missing_connect_fields", "server_id and connect_id are required"))
            serverSocket.closeQuietly()
            return
        }

        val pending = pendingConnections.remove(connectId)
        if (pending == null || pending.serverId != serverId) {
            writer.write(error("connect_not_found", "Pending connection not found"))
            serverSocket.closeQuietly()
            return
        }

        stats.activeGameConnections.incrementAndGet()
        stats.totalAcceptedConnections.incrementAndGet()
        log("relay started server=$serverId connect=$connectId")
        pipeSockets(connectId, pending.clientSocket, pending.clientInput, serverSocket, serverInput)
    }

    private fun handleStats(socket: Socket, writer: ClientWriter) {
        writer.write(statsPayload())
        socket.closeQuietly()
    }

    private fun pipeSockets(
        connectId: String,
        clientSocket: Socket,
        clientInput: InputStream,
        serverSocket: Socket,
        serverInput: InputStream,
    ) {
        val done = AtomicInteger(0)

        fun closeBoth() {
            if (done.compareAndSet(0, 1)) {
                clientSocket.closeQuietly()
                serverSocket.closeQuietly()
                stats.activeGameConnections.decrementAndGet()
                log("relay closed connect=$connectId")
            }
        }

        thread(name = "relay-$connectId-client-to-server", isDaemon = true) {
            copy(clientInput, serverSocket.getOutputStream(), stats.bytesClientToServer)
            closeBoth()
        }
        thread(name = "relay-$connectId-server-to-client", isDaemon = true) {
            copy(serverInput, clientSocket.getOutputStream(), stats.bytesServerToClient)
            closeBoth()
        }
    }

    private fun serverListPayload(): JsonObject = jsonObject(
        "action" to "servers",
        "relay_protocol_version" to RELAY_PROTOCOL_VERSION,
        "servers" to JsonArray(servers.values.sortedBy { it.id }.map { it.toJson() }),
    )

    private fun statsPayload(): JsonObject = jsonObject(
        "action" to "stats",
        "relay_protocol_version" to RELAY_PROTOCOL_VERSION,
        "stats" to stats.toJson(servers.size, pendingConnections.size, watchers.size),
    )

    private fun broadcastServerUpdated(server: RegisteredServer) {
        broadcast(jsonObject("action" to "server_updated", "server" to server.toJson()))
    }

    private fun broadcastServerRemoved(serverId: Long) {
        broadcast(jsonObject("action" to "server_removed", "server_id" to serverId))
    }

    private fun removeServer(server: RegisteredServer, reason: String, alreadyRemoved: Boolean = false) {
        val removed = alreadyRemoved || servers.remove(server.id, server)
        if (!removed) {
            return
        }
        server.close()
        broadcastServerRemoved(server.id)
        log("server removed id=${server.id} name=${server.name} reason=$reason")
    }

    private fun broadcast(payload: JsonObject) {
        watchers.removeIf { !it.write(payload) }
    }
}

private class RegisteredServer(
    val id: Long,
    private val socket: Socket,
    val writer: ClientWriter,
    val remoteAddress: String,
    val connectedAt: Long,
) {
    @Volatile var requestedName: String = "Server $id"
    @Volatile var name: String = "Server $id"
    @Volatile var serverVersion: String? = null
    @Volatile var serverVersionCode: Long? = null
    @Volatile var serverProtocolVersion: Long? = null
    @Volatile var info: JsonObject = jsonObject("name" to name)
    @Volatile var updatedAt: Long = connectedAt
    @Volatile var lastSeenAt: Long = connectedAt

    fun toJson(): JsonObject = buildJsonObject {
        put("id", id)
        put("name", name)
        put("server_info", info)
        put("updated_at", updatedAt)
        put("last_seen_at", lastSeenAt)
        put("connected_at", connectedAt)
        put("relay_protocol_version", RELAY_PROTOCOL_VERSION)
        serverVersion?.let { put("server_version", it) }
        serverVersionCode?.let { put("server_version_code", it) }
        serverProtocolVersion?.let { put("server_protocol_version", it) }
    }

    fun close() {
        writer.closeQuietly()
        socket.closeQuietly()
    }
}

private class PendingConnection(
    val connectId: String,
    val serverId: Long,
    val clientSocket: Socket,
    val clientInput: InputStream,
    private val stats: RelayStats,
) {
    fun close(reason: String) {
        stats.failedConnections.incrementAndGet()
        ClientWriter(clientSocket.getOutputStream()).write(error(reason, reason))
        clientSocket.closeQuietly()
    }
}

private class RelayStats {
    val startedAt: Long = now()
    val totalSockets = AtomicLong(0)
    val totalConnectRequests = AtomicLong(0)
    val totalAcceptedConnections = AtomicLong(0)
    val failedConnections = AtomicLong(0)
    val activeGameConnections = AtomicInteger(0)
    val bytesClientToServer = AtomicLong(0)
    val bytesServerToClient = AtomicLong(0)

    fun toJson(serverCount: Int, pendingConnectionCount: Int, watcherCount: Int): JsonObject = jsonObject(
        "started_at" to startedAt,
        "servers" to serverCount,
        "watchers" to watcherCount,
        "pending_connections" to pendingConnectionCount,
        "active_game_connections" to activeGameConnections.get(),
        "total_sockets" to totalSockets.get(),
        "total_connect_requests" to totalConnectRequests.get(),
        "total_accepted_connections" to totalAcceptedConnections.get(),
        "failed_connections" to failedConnections.get(),
        "bytes_client_to_server" to bytesClientToServer.get(),
        "bytes_server_to_client" to bytesServerToClient.get(),
    )
}

private class ClientWriter(output: OutputStream) {
    private val writer = BufferedWriter(OutputStreamWriter(output, Charsets.UTF_8))

    @Synchronized
    fun write(payload: JsonObject): Boolean {
        return try {
            writer.write(json.encodeToString(JsonObject.serializer(), payload))
            writer.newLine()
            writer.flush()
            true
        } catch (_: Exception) {
            false
        }
    }

    fun closeQuietly() {
        try {
            writer.close()
        } catch (_: Exception) {
        }
    }
}

private fun InputStream.readUtf8Line(): String? {
    val bytes = ArrayList<Byte>(256)
    while (true) {
        val value = read()
        if (value < 0) {
            return if (bytes.isEmpty()) null else bytes.toByteArray().toString(Charsets.UTF_8)
        }
        if (value == '\n'.code) {
            if (bytes.isNotEmpty() && bytes.last() == '\r'.code.toByte()) {
                bytes.removeAt(bytes.lastIndex)
            }
            return bytes.toByteArray().toString(Charsets.UTF_8)
        }
        bytes.add(value.toByte())
    }
}

private fun copy(input: InputStream, output: OutputStream, counter: AtomicLong) {
    val buffer = ByteArray(BUFFER_SIZE)
    try {
        while (true) {
            val count = input.read(buffer)
            if (count <= 0) {
                return
            }
            output.write(buffer, 0, count)
            output.flush()
            counter.addAndGet(count.toLong())
        }
    } catch (_: Exception) {
    }
}

private fun jsonObject(vararg fields: Pair<String, Any?>): JsonObject = buildJsonObject {
    fields.forEach { (key, value) -> put(key, value.toJsonElement()) }
}

private fun Any?.toJsonElement(): JsonElement = when (this) {
    null -> JsonNull
    is JsonElement -> this
    is String -> JsonPrimitive(this)
    is Number -> JsonPrimitive(this)
    is Boolean -> JsonPrimitive(this)
    is Iterable<*> -> JsonArray(map { it.toJsonElement() })
    else -> JsonPrimitive(toString())
}

private fun JsonElement.jsonObjectOrNull(): JsonObject? = this as? JsonObject

private fun JsonObject.string(key: String): String? = this[key]?.jsonPrimitive?.contentOrNull

private fun JsonObject.long(key: String): Long? {
    val primitive = this[key]?.jsonPrimitive ?: return null
    return primitive.longOrNull
        ?: primitive.contentOrNull?.toLongOrNull()
        ?: primitive.doubleOrNull?.toLong()
        ?: primitive.booleanOrNull?.let { if (it) 1L else 0L }
}

private fun Socket.closeQuietly() {
    try {
        close()
    } catch (_: Exception) {
    }
}

private fun ServerSocket.closeQuietly() {
    try {
        close()
    } catch (_: Exception) {
    }
}

private fun error(code: String, message: String): JsonObject = jsonObject(
    "action" to "error",
    "code" to code,
    "message" to message,
)

private fun now(): Long = Instant.now().toEpochMilli()

private fun log(message: String) {
    println("[${Instant.now()}] $message")
}
