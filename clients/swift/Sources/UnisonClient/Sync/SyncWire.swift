import Foundation
import SwiftProtobuf

/// `unison::sync` の payload の encode / decode。
///
/// 送るのは常に protobuf (`SetRequestProto` / `JoinRequestProto`)。 受けるのは
/// protobuf と JSON の両方で、 見分け方は `SyncJSON.decode` (= Rust `decode_payload`)。
/// `unison::sync::SyncServer` は request と同じ codec で応え、 club-field は
/// `Join` / `Set` に JSON で応える。 feed の `Update` も同じ規則で両方を読む (= Rust `pump`)。
enum SyncWire {
    static func encodeJoinRequest() throws -> Data {
        try Sync_JoinRequestProto().serializedData()
    }

    static func encodeSetRequest(slot: String, payload: Data) throws -> Data {
        var request = Sync_SetRequestProto()
        request.slot = slot
        request.payload = payload
        return try request.serializedData()
    }

    /// 応答の中身。 断りも「読めた」うちに入る (= もう一方の形式で読み直さない)。
    private enum Reply<Value> {
        case accepted(Value)
        case refused(String)

        func get() throws -> Value {
            switch self {
            case let .accepted(value): return value
            case let .refused(reason): throw SyncError.refused(reason)
            }
        }
    }

    /// `Join` の応答。 断られたら `SyncError.refused`、 読めなければ `UnisonError.codec`。
    static func decodeJoinReply(_ data: Data) throws -> Snapshot {
        let reply: Reply<Snapshot>
        do {
            reply = try SyncJSON.decode(
                data,
                json: { data in
                    if let error = try SyncJSON.refusal(data) { return .refused(error) }
                    return .accepted(try Snapshot(jsonData: data))
                },
                proto: { data in
                    let reply = try Sync_JoinReplyProto(serializedBytes: data)
                    guard reply.error.isEmpty else { return .refused(reply.error) }
                    // snapshot が無い応答は空の状態 (= Rust `unwrap_or_default`)。
                    return .accepted(Snapshot(proto: reply.snapshot))
                }
            )
        } catch {
            throw UnisonError.codec("JoinReply decode 失敗: \(error)")
        }
        return try reply.get()
    }

    /// `Set` の応答。 断られたら `SyncError.refused`、 読めなければ `SyncError.unreachable`。
    static func decodeSetReply(_ data: Data) throws -> SlotUpdate {
        let reply: Reply<SlotUpdate>
        do {
            reply = try SyncJSON.decode(
                data,
                json: { data in
                    if let error = try SyncJSON.refusal(data) { return .refused(error) }
                    return .accepted(try SyncJSON.update(data))
                },
                proto: { data in
                    let reply = try Sync_SetReplyProto(serializedBytes: data)
                    guard reply.error.isEmpty else { return .refused(reply.error) }
                    guard reply.hasUpdate else {
                        throw UnisonError.codec("SetReplyProto に SlotUpdate が無い")
                    }
                    return .accepted(SlotUpdate(proto: reply.update))
                }
            )
        } catch {
            throw SyncError.unreachable("SetReply decode 失敗: \(error)")
        }
        return try reply.get()
    }

    /// feed の `Update` event。 読めなければ nil (= Rust と同じく捨てる)。
    static func decodeUpdate(_ data: Data) -> SlotUpdate? {
        try? SyncJSON.decode(
            data,
            json: SyncJSON.update,
            proto: { data in
                // field 1 は varint なので、 `0x0A` (field 1 の LEN) 始まりは変動ではない。
                // SwiftProtobuf は型の合わない field を読み飛ばすため、 ここで弾く
                // (= Rust の buffa は decode error にする)。
                guard data.first != 0x0A else {
                    throw UnisonError.codec("SlotUpdateProto の field 1 の型が違う")
                }
                return SlotUpdate(proto: try Sync_SlotUpdateProto(serializedBytes: data))
            }
        )
    }
}

extension SlotUpdate {
    init(proto: Sync_SlotUpdateProto) {
        self.init(life: proto.life, slot: proto.slot, rev: proto.rev, payload: proto.payload)
    }
}

/// Rust の serde 形 (`{"life","slot","rev","value"}` / `{"error"}`) の JSON を読む。
///
/// `value` は任意の JSON。 payload にはその JSON を byte 列にして入れる (= Rust
/// `json_value_to_payload`)。 key の並べ替えと `/` を escape しない点は serde_json に
/// 揃えるが、 byte 一致はしない (例: 浮動小数 `0.1` は `0.10000000000000001` になる)。
/// 値として decode すれば同じものになる。
enum SyncJSON {
    /// JSON と protobuf のどちらでも届く payload を読む (= Rust `decode_payload`)。
    ///
    /// 先頭の空白を読み飛ばすだけでは判別できない。 field 1 (length-delimited) の tag
    /// `0x0A` は `"\n"` と同じ byte で、 続く長さや中身が `{` になりうる。 先頭 byte で決める:
    ///
    /// - `{`: JSON。 protobuf では field 15 の group 開始 (proto3 に無い) なので紛れない
    /// - `"\n"` 以外の空白 + `{`: JSON。 `sync.proto` にこの tag で始まる message は無い。 protobuf は
    ///   試さない (長さしだいで「知らない field だけの protobuf」として読めてしまう)
    /// - `"\n"` + `{` (間の空白は可): protobuf を先に試し、 読めなければ JSON
    /// - それ以外: protobuf
    static func decode<T>(
        _ data: Data, json: (Data) throws -> T, proto: (Data) throws -> T
    ) throws -> T {
        let whitespace: Set<UInt8> = [0x20, 0x09, 0x0A, 0x0C, 0x0D]
        guard data.first(where: { !whitespace.contains($0) }) == UInt8(ascii: "{") else {
            return try proto(data)
        }
        if data.first == 0x0A, let value = try? proto(data) { return value }
        return try json(data)
    }

    /// 先頭 byte が `{` か (= 空白を付けない標準の encoder が書いた JSON object)。
    static func isObject(_ data: Data) -> Bool {
        data.first == UInt8(ascii: "{")
    }

    static func object(_ data: Data) throws -> [String: Any] {
        guard let object = try JSONSerialization.jsonObject(with: data) as? [String: Any] else {
            throw UnisonError.codec("JSON object を期待")
        }
        return object
    }

    /// `value` を JSON の byte 列へ。 無い (`nil`) ときは `null` (= serde の欠落 field)。
    static func bytes(_ value: Any?) throws -> Data {
        try JSONSerialization.data(
            withJSONObject: value ?? NSNull(),
            options: [.fragmentsAllowed, .sortedKeys, .withoutEscapingSlashes]
        )
    }

    /// `{"error": "<理由>"}` なら理由。 確定した変動 (= `error` が無い) なら nil。
    static func refusal(_ data: Data) throws -> String? {
        guard let error = try object(data)["error"] as? String, !error.isEmpty else { return nil }
        return error
    }

    static func update(_ data: Data) throws -> SlotUpdate {
        struct Head: Decodable {
            let life: UInt64
            let slot: String
            let rev: UInt64
        }
        let head = try JSONDecoder().decode(Head.self, from: data)
        let payload = try bytes(try object(data)["value"])
        return SlotUpdate(life: head.life, slot: head.slot, rev: head.rev, payload: payload)
    }
}
