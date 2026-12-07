# MQTTWebSocketClient

An iOS 18+ MQTT client for WebSocket endpoints. It waits for the initial MQTT
connection acknowledgement, restores subscriptions after reconnecting, and
signals readiness after all requested subscriptions are acknowledged.

```ruby
source 'https://github.com/ZMsQRT/mqtt-websocket-client-ios.git'
source 'https://cdn.cocoapods.org/'

pod 'MQTTWebSocketClient', '0.1.0'
```

```swift
import MQTTWebSocketClient

let client = MQTTWebSocketClient(logger: { print($0) })
client.setMessageHandler { topic, message in print(topic, message) }
client.setConnectionHandler { print("Subscriptions are ready") }
if await client.connect(clientID: "client-id", server: "wss://mqtt.example.com/mqtt", port: 443) {
    client.subscribe(["presence", "status"])
}
```

Keep the client alive for the session and call `disconnect()` on teardown.
The message, readiness, and logger callbacks run on the client's serial queue.
