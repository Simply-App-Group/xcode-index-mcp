import XCTest
@testable import IndexStoreMCPService

/// O4 and O5: one database at a time, used again after its process was killed, but only for the same units.
final class IndexDatabaseTests: XCTestCase {
    private var root: URL!
    private var database: IndexDatabase!

    override func setUpWithError() throws {
        root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString, isDirectory: true)
        database = IndexDatabase(directory: root.appendingPathComponent("index", isDirectory: true))
    }

    override func tearDownWithError() throws {
        try FileManager.default.removeItem(at: root)
    }

    func testDatabaseOfAKilledProcessIsMovedToWhereTheLibraryLooksForIt() throws {
        let store = try makeStore("A")
        let path = try database.prepare(storePath: store)
        try write("kept", to: "\(path)/v13/p4711-abc/data.mdb")
        // Killed after creating its directory and before moving the database there: empty, does not count.
        try FileManager.default.createDirectory(atPath: "\(path)/v13/p4712-def", withIntermediateDirectories: true)

        XCTAssertEqual(try database.prepare(storePath: store), path)
        XCTAssertEqual(try String(contentsOfFile: "\(path)/v13/saved/data.mdb", encoding: .utf8), "kept")
        // A database that was closed in order, or was already moved, stays where it is.
        XCTAssertEqual(try database.prepare(storePath: store), path)
        XCTAssertEqual(try String(contentsOfFile: "\(path)/v13/saved/data.mdb", encoding: .utf8), "kept")
    }

    func testAmbiguousDatabasesAreDropped() throws {
        let store = try makeStore("A")
        let path = try database.prepare(storePath: store)
        try write("one", to: "\(path)/v13/p4711-abc/data.mdb")
        try write("two", to: "\(path)/v13/saved/data.mdb")
        XCTAssertEqual(try database.prepare(storePath: store), path)
        XCTAssertFalse(FileManager.default.fileExists(atPath: path))
    }

    func testDatabaseIsNotUsedAgainAfterTheUnitsChanged() throws {
        let store = try makeStore("A")
        var paths = [try database.prepare(storePath: store)]
        let unit = "\(store)/v5/units/unit"
        for change in [{ try self.write("1", to: unit) },
                       { try self.write("2", to: unit) },  // written to a new file that replaces the old one
                       { try FileManager.default.removeItem(atPath: unit) }] {
            try write("old", to: "\(paths.last!)/v13/p4711-abc/data.mdb")
            usleep(2_000)
            try change()
            paths.append(try database.prepare(storePath: store))
            XCTAssertEqual(databases(), [])
        }
        XCTAssertEqual(Set(paths).count, 4)
    }

    func testDatabaseOfAnotherStoreIsRemoved() throws {
        let first = try database.prepare(storePath: makeStore("A"))
        try write("A", to: "\(first)/v13/p4711-abc/data.mdb")
        let second = try database.prepare(storePath: makeStore("B"))
        XCTAssertNotEqual(first, second)
        XCTAssertEqual(databases(), [])
    }

    func testStoreWithoutUnitsHasNoFingerprint() throws {
        XCTAssertNil(IndexDatabase.fingerprint(ofStore: root.path))
        XCTAssertNoThrow(try database.prepare(storePath: root.path))
    }

    // MARK: - Helpers

    private func makeStore(_ name: String) throws -> String {
        let store = root.appendingPathComponent(name).path
        try FileManager.default.createDirectory(atPath: "\(store)/v5/units", withIntermediateDirectories: true)
        return store
    }

    private func write(_ text: String, to path: String) throws {
        let url = URL(fileURLWithPath: path)
        try FileManager.default.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data(text.utf8).write(to: url, options: .atomic)
    }

    private func databases() -> [String] {
        (try? FileManager.default.contentsOfDirectory(atPath: database.directory.path)) ?? ["unreadable"]
    }
}
