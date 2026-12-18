import Foundation
import SwiftProtobuf

/// `unison::sync` の payload の encode / decode。
///
/// 送るのは常に protobuf (`SetRequestProto` / `JoinRequestProto`)。 受けるのは
/// protobuf と JSON の両方: Rust の配り手は、 先頭の空白でない byte が `{` の payload を
/// JSON とみなす (`is_json_object_payload`)。 `unison::sync::SyncServer` は request と
/// 同じ codec で応え、 club-field は `Join` / `Set` に JSON で応える。 feed の `Update` も
/// 同じ規則で両方を読む (= Rust `pump`)。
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

    /// `Join` の応答。 断られたら `SyncError.refused`、 読めなければ `UnisonError.codec`。
    static func decodeJoinReply(_ data: Data) throws -> Snapshot {
        if SyncJSON.isObject(data) {
            if let error = try SyncJSON.refusal(data) { throw SyncError.refused(error) }
            return try Snapshot(jsonData: data)
        }
        let reply: Sync_JoinReplyProto
        do {
            reply = try Sync_JoinReplyProto(serializedBytes: data)
        } catch {
            throw UnisonError.codec("JoinReplyProto decode 失敗: \(error)")
        }
        guard reply.error.isEmpty else { throw SyncError.refused(reply.error) }
        // snapshot が無い応答は空の状態 (= Rust `unwrap_or_default`)。
        return Snapshot(proto: reply.snapshot)
    }

    /// `Set` の応答。 断られたら `SyncError.refused`、 読めなければ `SyncError.unreachable`。
    static func decodeSetReply(_ data: Data) throws -> SlotUpdate {
        if SyncJSON.isObject(data) {
            let refusal: String?
            do {
                refusal = try SyncJSON.refusal(data)
            } catch {
                throw SyncError.unreachable("SetReply JSON decode 失敗: \(error)")
            }
            if let refusal { throw SyncError.refused(refusal) }
            guard let update = SyncJSON.update(data) else {
                throw SyncError.unreachable("SetReply JSON decode 失敗")
            }
            return update
        }
        let reply: Sync_SetReplyProto
        do {
            reply = try Sync_SetReplyProto(serializedBytes: data)
        } catch {
            throw SyncError.unreachable("SetReplyProto decode 失敗: \(error)")
        }
        guard reply.error.isEmpty else { throw SyncError.refused(reply.error) }
        guard reply.hasUpdate else {
            throw SyncError.unreachable("SetReplyProto に SlotUpdate が無い")
        }
        return SlotUpdate(proto: reply.update)
    }

    /// feed の `Update` event。 読めなければ nil (= Rust と同じく捨てる)。
    static func decodeUpdate(_ data: Data) -> SlotUpdate? {
        if SyncJSON.isObject(data) {
            return SyncJSON.update(data)
        }
        guard let proto = try? Sync_SlotUpdateProto(serializedBytes: data) else { return nil }
        return SlotUpdate(proto: proto)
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
    /// 先頭の空白でない byte が `{` か (= Rust `is_json_object_payload`)。
    static func isObject(_ data: Data) -> Bool {
        let whitespace: Set<UInt8> = [0x20, 0x09, 0x0A, 0x0C, 0x0D]
        return data.first { !whitespace.contains($0) } == UInt8(ascii: "{")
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

    static func update(_ data: Data) -> SlotUpdate? {
        struct Head: Decodable {
            let life: UInt64
            let slot: String
            let rev: UInt64
        }
        guard let head = try? JSONDecoder().decode(Head.self, from: data),
              let object = try? object(data),
              let payload = try? bytes(object["value"])
        else { return nil }
        return SlotUpdate(life: head.life, slot: head.slot, rev: head.rev, payload: payload)
    }
}
