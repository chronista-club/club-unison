import Foundation

/// `unison::sync` (Origin ↔ Slave の自動同期) の Swift 側の定数。
///
/// 仕様: `spec/05-sync/SPEC.md` ／ 設計: `design/sync.md` ／ wire: `proto/sync.proto`。
/// Swift は **Slave (手元の写し) だけ** を持つ。 正本 (Origin) と中継は Rust 側にある。
public enum UnisonSync {
    /// 入る人が開く道 (`Join` / `Set`)。 Rust `unison::sync::CONTROL_CHANNEL`。
    public static let controlChannel = "unison.sync"
    /// 配り手が開く道 (`Update`)。 Rust `unison::sync::FEED_CHANNEL`。
    public static let feedChannel = "unison.sync.feed"
    public static let joinMethod = "Join"
    public static let setMethod = "Set"
    public static let updateMethod = "Update"
    /// 入った後、 配り手の側から feed が開かれるまで待つ既定の時間 (= Rust `FEED_PATIENCE`)。
    public static let feedPatience: Duration = .seconds(5)
    /// 1 つの Slave から同時に出せる `Set` の数 (= Rust `MAX_SETS_IN_FLIGHT`)。
    /// 配り手の受信 queue (256) を溢れさせないため、 超えた分は手元で待たせる。
    public static let maxSetsInFlight = 128
}

/// 同期の失敗 (= Rust `unison::sync::SyncError`)。
public enum SyncError: Error, Sendable, Equatable {
    /// 配り手が止まった、 または上流から外れた。
    case closed
    /// 上流が断った。 中身は理由 (`"not_joined"` / `"stopped"` / `"bad_request"` / ...)。
    case refused(String)
    /// 上流に届かなかった (request の失敗 / 期限 / 読めない応答)。
    case unreachable(String)
}

/// 要素 1 つの状態。 値はエンコード済みの byte 列 (protobuf / JSON / 任意のバイナリ)。
public struct SlotState: Sendable, Equatable {
    /// 世代番号。 Origin が確定するたびに 1 つ進む。 最初の確定が 1。
    public var rev: UInt64
    public var payload: Data

    public init(rev: UInt64, payload: Data) {
        self.rev = rev
        self.payload = payload
    }

    /// payload を JSON として decode する。
    public func decodeJSON<T: Decodable>(_ type: T.Type = T.self, decoder: JSONDecoder = JSONDecoder()) throws -> T {
        try decoder.decode(type, from: payload)
    }
}

/// 要素 1 つの変動。 Origin が振った rev とエンコード済み payload をそのまま運ぶ。
public struct SlotUpdate: Sendable, Equatable {
    /// 何代めの Origin の変動か。
    public var life: UInt64
    public var slot: String
    public var rev: UInt64
    public var payload: Data

    public init(life: UInt64, slot: String, rev: UInt64, payload: Data) {
        self.life = life
        self.slot = slot
        self.rev = rev
        self.payload = payload
    }

    /// payload を JSON として decode する。
    public func decodeJSON<T: Decodable>(_ type: T.Type = T.self, decoder: JSONDecoder = JSONDecoder()) throws -> T {
        try decoder.decode(type, from: payload)
    }
}

/// ある時点の状態を丸ごと。
public struct Snapshot: Sendable, Equatable {
    /// 何代めの Origin の状態か。
    public var life: UInt64
    public var slots: [String: SlotState]

    public init(life: UInt64, slots: [String: SlotState]) {
        self.life = life
        self.slots = slots
    }

    /// `SnapshotProto` (= `unison::sync` 標準の `Join` 応答の中身) から作る。
    public init(proto: Sync_SnapshotProto) {
        var slots: [String: SlotState] = [:]
        for entry in proto.slots {
            slots[entry.slot] = SlotState(rev: entry.rev, payload: entry.payload)
        }
        self.init(life: proto.life, slots: slots)
    }

    /// `SnapshotProto` の byte 列から作る。
    public init(protoData: Data) throws {
        do {
            self.init(proto: try Sync_SnapshotProto(serializedBytes: protoData))
        } catch {
            throw UnisonError.codec("SnapshotProto decode 失敗: \(error)")
        }
    }

    /// JSON `{"life": u64, "slots": {"<名前>": {"rev": u64, "value": <JSON>}}}` から作る
    /// (= Rust `Snapshot` の serde 形)。 ほかの key は無視するので、 club-field の
    /// `FieldSnapshot` (名札付き) からもそのまま取り出せる。 各 `value` は JSON の
    /// byte 列として payload に入る。
    public init(jsonData: Data) throws {
        struct Head: Decodable {
            struct Entry: Decodable { let rev: UInt64 }
            let life: UInt64
            let slots: [String: Entry]
        }
        do {
            let head = try JSONDecoder().decode(Head.self, from: jsonData)
            let object = try SyncJSON.object(jsonData)
            let values = object["slots"] as? [String: Any] ?? [:]
            var slots: [String: SlotState] = [:]
            for (name, entry) in head.slots {
                let value = (values[name] as? [String: Any])?["value"]
                slots[name] = SlotState(rev: entry.rev, payload: try SyncJSON.bytes(value))
            }
            self.init(life: head.life, slots: slots)
        } catch {
            throw UnisonError.codec("Snapshot JSON decode 失敗: \(error)")
        }
    }

    func proto() throws -> Sync_SnapshotProto {
        var proto = Sync_SnapshotProto()
        proto.life = life
        proto.slots = slots.keys.sorted().map { name in
            var entry = Sync_SlotEntryProto()
            entry.slot = name
            entry.rev = slots[name]!.rev
            entry.payload = slots[name]!.payload
            return entry
        }
        return proto
    }
}

/// 要素の集まり (= Rust `unison::sync::Slots`)。 I/O も同期の道具も持たない値型。
///
/// 合流の決まり: **同じ代 (life) で、 手元より新しい rev だけを受け入れる**。
/// 受け入れるたびに、 この Slots での通し番号 (`seq`、 rev とは別物) が 1 つ進む。
public struct Slots: Sendable {
    public private(set) var life: UInt64
    /// この Slots での通し番号 (`changesSince(_:)` に渡す)。
    public private(set) var seq: UInt64 = 0
    private var entries: [String: (state: SlotState, seq: UInt64)] = [:]

    /// まだ何も置かれていない状態。
    public init(life: UInt64) {
        self.life = life
    }

    /// 丸ごとの状態から作る (= Slave の始まり)。
    public init(snapshot: Snapshot) {
        self.init(life: snapshot.life)
        for name in snapshot.slots.keys.sorted() {
            put(name, snapshot.slots[name]!)
        }
    }

    public func get(_ slot: String) -> SlotState? {
        entries[slot]?.state
    }

    public func snapshot() -> Snapshot {
        Snapshot(life: life, slots: entries.mapValues(\.state))
    }

    /// 合流する: 同じ代で、 手元より新しい rev だけを受け入れる。 受け入れたら true。
    /// 古い rev、 同じ rev、 rev 0、 別の代の変動は何も変えない。
    @discardableResult
    public mutating func merge(_ update: SlotUpdate) -> Bool {
        guard update.life == life, update.rev > 0 else { return false }
        if let current = entries[update.slot], current.state.rev >= update.rev {
            return false
        }
        put(update.slot, SlotState(rev: update.rev, payload: update.payload))
        return true
    }

    /// 通し番号 `since` より後に変わった要素の今の値を、 変わった順に返す (途中の rev は
    /// 畳まれている)。 併せて今の通し番号を返す (= 次に渡す `since`)。
    public func changesSince(_ since: UInt64) -> ([SlotUpdate], UInt64) {
        let changed = entries
            .filter { $0.value.seq > since }
            .sorted { $0.value.seq < $1.value.seq }
            .map { SlotUpdate(life: life, slot: $0.key, rev: $0.value.state.rev, payload: $0.value.state.payload) }
        return (changed, seq)
    }

    private mutating func put(_ name: String, _ state: SlotState) {
        seq += 1
        entries[name] = (state, seq)
    }
}
