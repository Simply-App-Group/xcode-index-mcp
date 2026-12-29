import XCTest
@testable import IndexStoreMCPService

/// P2 and P3: which index store a process opens, and that it opens only one, once.
/// Uses a DerivedData folder of its own and a mock in place of IndexStoreDB.
final class StoreSelectionTests: XCTestCase {
    private var root: URL!
    private var provider: RealSymbolProvider!
    /// Store and database paths, in the order in which they were opened
    private var opened: [(store: String, database: String)] = []
    private var openError: Error?

    override func setUpWithError() throws {
        root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString, isDirectory: true)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        provider = RealSymbolProvider(
            database: IndexDatabase(directory: root.appendingPathComponent("index", isDirectory: true)),
            derivedDataURL: root.appendingPathComponent("DerivedData", isDirectory: true),
            openIndex: { [unowned self] storePath, databasePath, projectName in
                self.opened.append((storePath, databasePath))
                try FileManager.default.createDirectory(atPath: databasePath, withIntermediateDirectories: true)
                if let error = self.openError { throw error }
                return MockIndexReader(projectName: projectName)
            }
        )
    }

    override func tearDownWithError() throws {
        try FileManager.default.removeItem(at: root)
    }

    func testAnswerNamesTheOpenStore() throws {
        let store = try makeStore("App-1")
        let status = provider.isAvailable(projectName: "App")
        XCTAssertTrue(status.available)
        XCTAssertEqual(status.storePath.map(canonical), canonical(store))
        XCTAssertEqual(provider.isAvailable(projectName: "App").storePath, status.storePath)
        XCTAssertEqual(opened.count, 1)
    }

    func testKnownStoreIsOpenedWhateverTheNameFinds() throws {
        _ = try makeStore("App-1")
        let known = try makeStore("Renamed-2")
        let status = provider.isAvailable(projectName: "App", storePath: known)
        XCTAssertTrue(status.available)
        XCTAssertEqual(status.storePath, known)
        XCTAssertEqual(opened.map(\.store), [known])
    }

    func testMissingKnownStoreIsAnErrorAndNotReplaced() throws {
        _ = try makeStore("App-1")
        let status = provider.isAvailable(projectName: "App", storePath: "/nonexistent/App-0")
        XCTAssertFalse(status.available)
        XCTAssertEqual(status.error, "Index store no longer exists: /nonexistent/App-0")
        XCTAssertEqual(opened.count, 0)
    }

    func testSecondNameOfTheOpenStoreKeepsTheReader() throws {
        _ = try makeStore("App-1")
        let first = provider.isAvailable(projectName: "App")
        let second = provider.isAvailable(projectName: "App-1")
        XCTAssertTrue(second.available)
        XCTAssertNil(second.needsNewProcess)
        XCTAssertEqual(second.storePath, first.storePath)
        XCTAssertEqual(opened.count, 1)
    }

    func testAnotherStoreNeedsANewProcessAndLeavesTheOpenOneAlone() throws {
        _ = try makeStore("App-1")
        _ = try makeStore("Other-2")
        let first = provider.isAvailable(projectName: "App")
        let other = provider.isAvailable(projectName: "Other")
        XCTAssertFalse(other.available)
        XCTAssertEqual(other.needsNewProcess, true)
        XCTAssertNil(other.error)
        XCTAssertEqual(opened.count, 1)
        XCTAssertTrue(FileManager.default.fileExists(atPath: opened[0].database))
        XCTAssertEqual(provider.isAvailable(projectName: "App").storePath, first.storePath)
    }

    func testFailedOpenIsNotRepeatedInTheSameProcess() throws {
        _ = try makeStore("App-1")
        openError = CocoaError(.fileReadCorruptFile)
        XCTAssertNotNil(provider.isAvailable(projectName: "App").error)
        openError = nil
        XCTAssertEqual(provider.isAvailable(projectName: "App").needsNewProcess, true)
        XCTAssertEqual(opened.count, 1)
    }

    func testStorePathTravelsOnTheWireOnlyWhenThereIsOne() throws {
        let mock = MockSymbolProvider()
        mock.isAvailableResult = ServiceStatus(available: true, storePath: "/store")
        let server = TCPServer(socketPath: "/nonexistent", symbolProvider: mock)
        let params = ["projectName": "App", "storePath": "/store"]
        let answer = server.handleRequest(MCPRequest(id: "1", method: "is_available", params: params))
        XCTAssertEqual(mock.requestedStorePath, "/store")
        XCTAssertTrue(String(decoding: try JSONEncoder().encode(answer), as: UTF8.self).contains("storePath"))

        mock.isAvailableResult = ServiceStatus(available: true)
        let plain = server.handleRequest(MCPRequest(id: "2", method: "is_available", params: ["projectName": "App"]))
        XCTAssertNil(mock.requestedStorePath)
        let value = try JSONSerialization.jsonObject(with: JSONEncoder().encode(plain)) as? [String: Any]
        let result = value?["result"] as? [String: Any]
        XCTAssertEqual(result?["value"] as? [String: Bool], ["available": true])
    }

    // MARK: - Helpers

    private func makeStore(_ folder: String) throws -> String {
        let store = root.appendingPathComponent("DerivedData/\(folder)/Index.noindex/DataStore").path
        try FileManager.default.createDirectory(atPath: "\(store)/v5/units", withIntermediateDirectories: true)
        return store
    }

    /// The temporary directory is reached through the link /var.
    private func canonical(_ path: String) -> String {
        URL(fileURLWithPath: path).resolvingSymlinksInPath().path
    }
}
