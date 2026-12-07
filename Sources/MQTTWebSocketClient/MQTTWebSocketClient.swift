import Foundation
@preconcurrency import CocoaMQTT

/// 对外封装 CocoaMQTT 的 WebSocket 连接、订阅及断线恢复。
///
/// 本类发起的 SDK 操作、SDK 交给本类的回调和连接状态都由同一个串行队列管理；
/// SDK 自身仍可能使用内部队列。`@unchecked Sendable` 依赖这些队列约束，
/// 新增状态或 SDK 操作时也必须遵循相同约束。
public final class MQTTWebSocketClient: @unchecked Sendable {
    private let queue = DispatchQueue(label: "com.mqttwebsocketclient.queue")
    private let queueKey = DispatchSpecificKey<UInt8>()
    private var client: CocoaMQTT?
    private var pending: ConnectionAttempt?
    /// 当前客户端需要的订阅；clean session 自动重连后据此重新订阅。
    private var topics: Set<String> = []
    /// 当前连接已收到成功 SUBACK 的订阅；连接断开时清空，不沿用旧连接的确认。
    private var confirmedTopics: Set<String> = []
    /// 每次 SUBSCRIBE 的标识，供超时任务判断自己是否仍属于当前尝试。
    private var subscriptionAttempts: [String: UUID] = [:]
    /// 当前连接所有已登记 topic 确认成功后，只通知一次订阅就绪。
    private var notifiedReady = false
    private var handler: (@Sendable (String, String) -> Void)?
    private var connectionHandler: (@Sendable () -> Void)?
    /// 更新标识即可使旧的重连超时任务失效，无需同步取消已入队的闭包。
    private var reconnectWatchdog = UUID()
    /// SDK 已安排自动重连，等待期间仍视为连接中，避免心跳重复创建客户端。
    private var reconnectScheduled = false
    private let reconnectHandshakeTimeout: TimeInterval
    private let subscriptionRetryDelay: TimeInterval

    private let logger: (@Sendable (String) -> Void)?

    public init(
        reconnectHandshakeTimeout: TimeInterval = 30,
        subscriptionRetryDelay: TimeInterval = 5,
        logger: (@Sendable (String) -> Void)? = nil
    ) {
        self.reconnectHandshakeTimeout = reconnectHandshakeTimeout
        self.subscriptionRetryDelay = subscriptionRetryDelay
        self.logger = logger
        queue.setSpecific(key: queueKey, value: 1)
    }

    /// 回调可能同步调用客户端 API；已在队列内时直接执行，避免 sync 重入死锁。
    private func onQueue<T>(_ body: () -> T) -> T {
        if DispatchQueue.getSpecific(key: queueKey) != nil { return body() }
        return queue.sync(execute: body)
    }

    /// MQTT 连接状态；连接成功并不代表全部订阅已收到服务端确认。
    public var isConnected: Bool { onQueue { client?.connState == .connected } }
    public var isConnecting: Bool { onQueue { pending != nil || reconnectScheduled || client?.connState == .connecting } }

    /// 接受带路径的 ws:// 或 wss:// URL。
    /// 无 scheme 时默认 ws；使用传入的端口覆盖 URL 中的端口，空路径默认 /mqtt。
    public static func endpoint(server: String, port: Int) -> URL? {
        guard (1...65535).contains(port),
              var components = URLComponents(string: server.contains("://") ? server : "ws://\(server)"),
              let scheme = components.scheme?.lowercased(), ["ws", "wss"].contains(scheme),
              let host = components.host, !host.isEmpty else { return nil }
        components.port = port
        if components.path.isEmpty { components.path = "/mqtt" }
        return components.url
    }

    /// 建立新客户端并等待首次 MQTT CONNACK；返回 true 只表示连接已被接受。
    /// 参数无效、握手失败、超时或调用任务取消时返回 false；订阅由调用方另行登记。
    /// 发起新连接会关闭旧客户端并清除旧 topic，但保留已注册的消息和连接处理器。
    public func connect(clientID: String, server: String, port: Int) async -> Bool {
        guard !clientID.isEmpty, !Task.isCancelled,
              let endpoint = Self.endpoint(server: server, port: port), let host = endpoint.host else { return false }
        let attempt = ConnectionAttempt()
        return await withTaskCancellationHandler {
            await withCheckedContinuation { continuation in
                attempt.install(continuation)
                queue.async { [self] in
                    guard !attempt.isFinished else { return }
                    disconnectLocked(clearHandler: false)
                    pending = attempt
                    let socket = CocoaMQTTWebSocket(uri: endpoint.absoluteString)
                    socket.shouldConnectWithURIOnly = true
                    socket.headers = ["Sec-WebSocket-Protocol": "mqtt"]
                    let mqtt = CocoaMQTT(clientID: clientID, host: host, port: UInt16(port), socket: socket)
                    mqtt.delegateQueue = queue
                    mqtt.keepAlive = 30
                    // clean session 不保留断线期间的会话订阅；恢复后需要重新 SUBSCRIBE，
                    // 上层也要通过连接就绪通知重新拉取断线期间可能变化的数据。
                    mqtt.cleanSession = true
                    mqtt.autoReconnect = true
                    mqtt.autoReconnectTimeInterval = 2
                    mqtt.maxAutoReconnectTimeInterval = 60
                    mqtt.didConnectAck = { [weak self] mqtt, ack in
                        // 旧客户端在替换后仍可能回调，不能修改当前连接的状态。
                        guard let self, self.client === mqtt else { return }
                        guard ack == .accept else { self.disconnectLocked(clearHandler: false); return }
                        if let pending = self.pending, !pending.finish(true) {
                            // 取消已胜出，不能让迟到的成功回调留下活跃连接。
                            self.disconnectLocked(clearHandler: false)
                            return
                        }
                        self.pending = nil
                        self.reconnectScheduled = false
                        self.reconnectWatchdog = UUID()
                        self.confirmedTopics.removeAll()
                        self.subscriptionAttempts.removeAll()
                        self.notifiedReady = false
                        // cleanSession 重连后恢复订阅。
                        for topic in self.topics { self.subscribeLocked(topic, using: mqtt) }
                    }
                    // 收到 SUBACK 才能确认订阅；单独重试被拒绝的 topic。
                    mqtt.didSubscribeTopics = { [weak self] mqtt, success, failed in
                        guard let self, self.client === mqtt else { return }
                        for case let topic as String in success.allKeys where self.topics.contains(topic) {
                            self.subscriptionAttempts.removeValue(forKey: topic)
                            self.confirmedTopics.insert(topic)
                        }
                        for topic in failed where self.topics.contains(topic) {
                            self.subscriptionAttempts.removeValue(forKey: topic)
                            self.confirmedTopics.remove(topic)
                            self.logger?("subscription rejected topic=\(topic); retrying")
                            self.queue.asyncAfter(deadline: .now() + self.subscriptionRetryDelay) { [weak self, weak mqtt] in
                                guard let self, let mqtt, self.client === mqtt,
                                      self.topics.contains(topic), mqtt.connState == .connected else { return }
                                self.subscribeLocked(topic, using: mqtt)
                            }
                        }
                        // 全部已登记 topic 确认后，才通知上层可以执行断线数据恢复。
                        if !self.notifiedReady, !self.topics.isEmpty, self.confirmedTopics.isSuperset(of: self.topics) {
                            self.notifiedReady = true
                            self.connectionHandler?()
                        }
                    }
                    // 只转发当前客户端能解码为字符串的消息；处理器在本队列执行。
                    mqtt.didReceiveMessage = { [weak self] mqtt, message, _ in
                        guard let self, self.client === mqtt, let value = message.string else { return }
                        self.handler?(message.topic, value)
                    }
                    mqtt.didDisconnect = { [weak self] mqtt, _ in
                        guard let self, self.client === mqtt else { return }
                        // 旧连接的 SUBACK 计时器不应中断下一次自动重连。
                        self.subscriptionAttempts.removeAll()
                        self.confirmedTopics.removeAll()
                        self.notifiedReady = false
                        // 首次握手失败由调用方重试；已连接过的客户端由 SDK 自动重连。
                        if self.pending != nil { self.disconnectLocked(clearHandler: false) }
                    }
                    mqtt.didScheduleReconnect = { [weak self] mqtt, _, interval in
                        guard let self, self.client === mqtt else { return }
                        self.reconnectScheduled = true
                        let watchdog = UUID()
                        self.reconnectWatchdog = watchdog
                        // SDK 的自动重连使用无超时 connect；限制调度等待和 MQTT 握手时间。
                        self.queue.asyncAfter(deadline: .now() + Double(interval) + self.reconnectHandshakeTimeout) { [weak self, weak mqtt] in
                            guard let self, let mqtt, self.client === mqtt,
                                  self.reconnectWatchdog == watchdog, mqtt.connState != .connected else { return }
                            self.logger?("reconnect handshake timed out")
                            self.disconnectLocked(clearHandler: false)
                        }
                    }
                    client = mqtt
                    // SDK 的 15 秒超时负责底层连接；额外的 30 秒上限覆盖等待 MQTT CONNACK。
                    guard mqtt.connect(timeout: 15) else { disconnectLocked(clearHandler: false); return }
                    queue.asyncAfter(deadline: .now() + 30) { [weak self] in
                        guard let self, self.pending === attempt else { return }
                        self.disconnectLocked(clearHandler: false)
                    }
                }
            }
        } onCancel: {
            // 先通过线程安全的 attempt 竞争完成权，再到串行队列清理；
            // 若成功回调已先完成，则取消不再反向关闭已完成的连接。
            guard attempt.finish(false) else { return }
            self.queue.async { [weak self] in
                guard let self, self.pending === attempt else { return }
                self.disconnectLocked(clearHandler: false)
            }
        }
    }

    /// 登记需要的 topic；已连接时立即发送，当前客户端自动重连成功后会重新发送。
    /// 新的 connect 会清空旧登记，因此开始新连接后需要重新登记订阅。
    public func subscribe(_ topic: String) { subscribe([topic]) }

    /// 在同一次队列操作中登记整批 topic，使就绪检查能够看到完整集合。
    public func subscribe(_ newTopics: [String]) {
        onQueue {
            for topic in newTopics where !topic.isEmpty {
                guard topics.insert(topic).inserted else { continue }
                if let client, client.connState == .connected { subscribeLocked(topic, using: client) }
            }
        }
    }

    /// 只能在 MQTT 串行队列调用。每次请求使用独立标识，避免旧超时任务误判新请求。
    private func subscribeLocked(_ topic: String, using mqtt: CocoaMQTT) {
        let attempt = UUID()
        subscriptionAttempts[topic] = attempt
        mqtt.subscribe(topic, qos: .qos2)
        // SUBACK 丢失时不能一直声称订阅已就绪，关闭后交由调用方重新建立连接。
        queue.asyncAfter(deadline: .now() + 30) { [weak self, weak mqtt] in
            guard let self, let mqtt, self.client === mqtt,
                  self.subscriptionAttempts[topic] == attempt else { return }
            self.logger?("subscription timed out topic=\(topic)")
            self.disconnectLocked(clearHandler: false)
        }
    }

    /// 主动断开并清理所有订阅和处理器；下一次使用前需重新注册。
    public func disconnect() { onQueue { disconnectLocked(clearHandler: true) } }

    public func setMessageHandler(_ handler: @escaping @Sendable (String, String) -> Void) {
        onQueue { self.handler = handler }
    }

    public func setConnectionHandler(_ handler: @escaping @Sendable () -> Void) {
        onQueue { self.connectionHandler = handler }
    }

    /// 只能在 MQTT 串行队列调用。内部失败清理可保留处理器，供上层下一轮重试使用。
    /// 先清空 client 引用，使旧 SDK 对象稍后产生的回调无法影响新连接。
    private func disconnectLocked(clearHandler: Bool) {
        let old = client
        client = nil
        old?.autoReconnect = false
        old?.disconnect()
        pending?.finish(false)
        pending = nil
        reconnectScheduled = false
        reconnectWatchdog = UUID()
        topics.removeAll()
        confirmedTopics.removeAll()
        subscriptionAttempts.removeAll()
        notifiedReady = false
        if clearHandler { handler = nil; connectionHandler = nil }
    }

    /// 单次首次连接的完成闸门。取消可能早于 continuation 安装，也可能与 SDK 回调并发。
    /// 所有结果状态由锁保护；只有第一个结果生效，continuation 在解锁后恢复，避免重入死锁。
    private final class ConnectionAttempt: @unchecked Sendable {
        private let lock = NSLock()
        private var continuation: CheckedContinuation<Bool, Never>?
        private var result: Bool?
        var isFinished: Bool { lock.withLock { result != nil } }
        /// 如果结果已经产生，直接恢复；否则保存等待者供之后的 finish 使用。
        func install(_ continuation: CheckedContinuation<Bool, Never>) {
            let existing: Bool? = lock.withLock { () -> Bool? in
                if let result { return result }
                self.continuation = continuation
                return nil
            }
            if let existing { continuation.resume(returning: existing) }
        }
        /// 返回本次是否取得完成权，供取消和迟到的成功回调判断是否需要清理。
        @discardableResult
        func finish(_ value: Bool) -> Bool {
            let (accepted, callback) = lock.withLock { () -> (Bool, CheckedContinuation<Bool, Never>?) in
                guard result == nil else { return (false, nil) }
                result = value
                let callback = continuation
                continuation = nil
                return (true, callback)
            }
            callback?.resume(returning: value)
            return accepted
        }
    }
}
