import InstantRustEngine
import Testing

struct DeviceRowsTests {
  @Test func aReadByIDsSaysWhatEachQuestionLeavesOut() throws {
    let rows = try DeviceRows(decoding: fixture("device.idr"))
    let entities = [
      DeviceRows.Entity(
        id: lineID(1),
        facts: [
          DeviceRows.Fact(attribute: "lines/final", value: .bool(true), timeMs: 5),
          DeviceRows.Fact(attribute: "lines/text", value: .string("one"), timeMs: 4),
        ]
      ),
      DeviceRows.Entity(
        id: lineID(2),
        facts: [DeviceRows.Fact(attribute: "lines/text", value: .string("文字 🙂"), timeMs: 6)]
      ),
    ]
    let leftOut: [Set<Int>?] = [[1], nil, []]
    #expect(rows == DeviceRows(entities: entities, gone: [lineID(3)], leftOut: leftOut))
  }

  @Test func everyCutOfDeviceRowsIsRefused() throws {
    let whole = try fixture("device.idr")
    for cut in 0..<whole.count {
      #expect(throws: EngineFormatError.self, "cut to \(cut) of \(whole.count) bytes") {
        try DeviceRows(decoding: whole.prefix(cut))
      }
    }
  }
}
