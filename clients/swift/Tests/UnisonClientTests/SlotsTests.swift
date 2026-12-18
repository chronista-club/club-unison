import Foundation
import Testing
@testable import UnisonClient

// Slots — I/O を持たない状態 (= Rust `unison::sync::Slots`)。
// 合流の決まり: 同じ代 (life) で、 手元より新しい rev だけを受け入れる。

private func up(_ slot: String, rev: UInt64, life: UInt64 = 1, _ text: String = "v") -> SlotUpdate {
    SlotUpdate(life: life, slot: slot, rev: rev, payload: Data(text.utf8))
}

struct SlotsTests {
    @Test func newSlotsIsEmpty() {
        let slots = Slots(life: 4)
        #expect(slots.life == 4)
        #expect(slots.seq == 0)
        #expect(slots.get("a") == nil)
        #expect(slots.snapshot() == Snapshot(life: 4, slots: [:]))
    }

    @Test func mergeAcceptsNewerRevOfSameLife() {
        var slots = Slots(life: 1)
        let first = slots.merge(up("a", rev: 1, "one"))
        #expect(first)
        #expect(slots.get("a") == SlotState(rev: 1, payload: Data("one".utf8)))
        // 飛んだ rev も受け入れる (= 途中の rev は畳まれて届く)。
        let skipped = slots.merge(up("a", rev: 3, "three"))
        #expect(skipped)
        #expect(slots.get("a")?.rev == 3)
        #expect(slots.seq == 2)
    }

    @Test(arguments: [
        ("別の代 (古い)", up("a", rev: 9, life: 0)),
        ("別の代 (新しい)", up("a", rev: 9, life: 2)),
        ("rev 0", up("a", rev: 0)),
        ("同じ rev", up("a", rev: 2, "dup")),
        ("古い rev", up("a", rev: 1, "old")),
    ])
    func mergeRejects(_ label: String, _ update: SlotUpdate) {
        var slots = Slots(snapshot: Snapshot(life: 1, slots: ["a": SlotState(rev: 2, payload: Data("cur".utf8))]))
        let before = slots.seq
        let accepted = slots.merge(update)
        #expect(!accepted, "\(label) を受け入れた")
        #expect(slots.get("a") == SlotState(rev: 2, payload: Data("cur".utf8)))
        #expect(slots.seq == before)
    }

    @Test func fromSnapshotKeepsStateAndRoundTrips() {
        let snapshot = Snapshot(life: 3, slots: [
            "a": SlotState(rev: 1, payload: Data([1])),
            "b": SlotState(rev: 7, payload: Data([2])),
        ])
        let slots = Slots(snapshot: snapshot)
        #expect(slots.life == 3)
        #expect(slots.seq == 2)
        #expect(slots.snapshot() == snapshot)
    }

    /// changesSince: since より後に変わった要素の今の値を、 変わった順に返す。
    /// 同じ要素が何度変わっても 1 つに畳み、 最後に変わった位置に並ぶ。
    @Test func changesSinceFoldsAndOrders() {
        var slots = Slots(life: 1)
        _ = slots.merge(up("a", rev: 1, "a1"))   // seq 1
        _ = slots.merge(up("b", rev: 1, "b1"))   // seq 2
        _ = slots.merge(up("a", rev: 2, "a2"))   // seq 3
        _ = slots.merge(up("c", rev: 1, "c1"))   // seq 4

        let (all, seq) = slots.changesSince(0)
        #expect(seq == 4)
        #expect(all.map(\.slot) == ["b", "a", "c"])
        #expect(all.map(\.rev) == [1, 2, 1])
        #expect(all[1].payload == Data("a2".utf8))
        #expect(all.allSatisfy { $0.life == 1 })

        #expect(slots.changesSince(2).0.map(\.slot) == ["a", "c"])
        #expect(slots.changesSince(3).0.map(\.slot) == ["c"])
        #expect(slots.changesSince(4).0.isEmpty)
        // 手元より先の通し番号でも空 (= 壊れない)。
        #expect(slots.changesSince(99).0.isEmpty)
    }

    /// 捨てた変動は通し番号を進めない。
    @Test func rejectedMergeDoesNotMoveSeq() {
        var slots = Slots(life: 1)
        _ = slots.merge(up("a", rev: 2))
        _ = slots.merge(up("a", rev: 1))
        _ = slots.merge(up("a", rev: 5, life: 9))
        #expect(slots.seq == 1)
        #expect(slots.changesSince(1).0.isEmpty)
    }

    @Test func slotStateDecodesJSON() throws {
        struct Pos: Decodable, Equatable { let x: Int }
        let state = SlotState(rev: 1, payload: Data(#"{"x":3}"#.utf8))
        #expect(try state.decodeJSON(Pos.self) == Pos(x: 3))
        let update = SlotUpdate(life: 1, slot: "p", rev: 1, payload: Data(#"{"x":4}"#.utf8))
        #expect(try update.decodeJSON(Pos.self) == Pos(x: 4))
    }
}
