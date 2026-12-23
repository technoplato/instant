import Foundation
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

  /// What the store leaves out for a question hangs on both: whose answer to look at, and which links no answer has a
  /// word of.
  @Test func aScopeNamesItsQuestionAndTheLinksItOnlyFiltersBy() throws {
    var scope = DeviceScope(
      namespace: "lines",
      follow: [
        DeviceScope.Follow(attribute: "lines/take", reverse: false, forFilter: true),
        DeviceScope.Follow(attribute: "words/line", reverse: true),
      ]
    )
    var expected: [String: Any] = [
      "ns": "lines",
      "follow": [
        ["attr": "lines/take", "reverse": false, "follow": [Any](), "filter": true] as [String: Any],
        ["attr": "words/line", "reverse": true, "follow": [Any]()],
      ],
    ]
    #expect(try object(scope) == expected as NSDictionary)
    #expect(scope.follow[0].whole.forFilter, "a link without its page is still only filtered by")

    scope.asked = DeviceQuestion(key: "9f")
    expected["asked"] = ["key": "9f"]
    #expect(try object(scope) == expected as NSDictionary)

    let newestFirst = DevicePage.Order(attribute: "lines/at", descending: true, one: true)
    var ordered = scope
    ordered.asked?.order = newestFirst
    expected["asked"] = ["key": "9f", "order": ["attr": "lines/at", "desc": true, "one": true] as [String: Any]]
    #expect(try object(ordered) == expected as NSDictionary)
    #expect(ordered != scope, "the same rows read for two questions are two scopes")
  }

  private func object(_ scope: DeviceScope) throws -> NSDictionary? {
    try JSONSerialization.jsonObject(with: Data(scope.json.utf8)) as? NSDictionary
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
