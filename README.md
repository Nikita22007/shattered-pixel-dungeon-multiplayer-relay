# Shattered Pixel Dungeon Multiplayer Relay

Kotlin/JVM relay for SPDMP protocol v2.

The relay uses one public TCP port. Control messages are newline-delimited JSON.
Game traffic is not multiplexed: every player connection gets its own client TCP
connection and its own server TCP connection, and the relay pipes bytes between
them after the initial JSON preamble.

## Run

```powershell
.\gradlew.bat run --args="--config relay-config.json"
```

If the config file does not exist, the relay creates it with:

```json
{"host":"0.0.0.0","port":25566}
```

## Server Control

Register or update a server:

```json
{"action":"update_server","server_info":{"name":"Dungeon","players":1,"max_players":4},"server_version":"3.3.6","server_version_code":891,"server_protocol_version":2}
```

The relay replies:

```json
{"action":"server_registered","server_id":1,"name":"Dungeon","relay_protocol_version":2}
```

If another server already uses the same name, the relay appends a numeric suffix
such as `_1` and returns the effective name in registration/update responses and
server lists.

The relay periodically sends a heartbeat packet:

```json
{"action":"ping","server_id":1}
```

The server must answer on the same control socket:

```json
{"action":"pong","server_id":1}
```

Servers that stop sending updates/pongs are removed from the list.

When a client wants to join, the relay sends the server control socket:

```json
{"action":"client_requested","server_id":1,"connect_id":"...","remote_address":"..."}
```

The game server then opens a new TCP connection to the same relay port and sends:

```json
{"action":"accept_client","server_id":1,"connect_id":"..."}
```

After that line, both sides switch to raw game traffic.

## Client Discovery

Request the current server list:

```json
{"action":"list_servers"}
```

The relay returns:

```json
{"action":"servers","relay_protocol_version":2,"servers":[{"id":1,"name":"Dungeon","server_info":{"name":"Dungeon","players":1,"max_players":4},"server_version":"3.3.6","server_version_code":891,"server_protocol_version":2}]}
```

Watch live updates:

```json
{"action":"watch_servers"}
```

The relay can push:

```json
{"action":"server_updated","server":{...}}
{"action":"server_removed","server_id":1}
{"action":"error","code":"...","message":"..."}
```

## Client Connect

The new client opens a TCP connection to the relay and sends:

```json
{"action":"connect_server","server_id":1}
```

After this line, the socket becomes the raw game socket. Old relay actions are
not part of v2.

## Stats

```json
{"action":"get_stats"}
```

Returns active/pending connection counters, total sockets, accepted connections,
failed connections, and relayed byte counters.
