import XCTest
@testable import IndexStoreMCPService

/// Runs the real accept loop on a socket of its own and talks to it over real connections.
final class TCPServerSocketTests: XCTestCase {

    // MARK: - F1: one line is one request

    func testRequestLongerThanOneReadIsAnswered() throws {
        let path = startServer()
        for size in [1_100, 200_000] {
            let client = try TestClient(path: path)
            try client.send(request(id: "long-\(size)", padding: size))
            try assertAnswer(client.readLine(), id: "long-\(size)")
        }
    }

    func testRequestSplitOverSeveralWritesIsAnsweredOnce() throws {
        let client = try TestClient(path: startServer())
        let bytes = Array(request(id: "split"))
        try client.send(Data(bytes[..<10]))
        usleep(100_000)
        try client.send(Data(bytes[10..<30]))
        usleep(100_000)
        try client.send(Data(bytes[30...]))
        try assertAnswer(client.readLine(), id: "split")

        // The next answer belongs to the next request: nothing extra was sent for the fragments.
        try client.send(request(id: "next"))
        try assertAnswer(client.readLine(), id: "next")
    }

    func testSeveralRequestsInOneWriteAreAnsweredInOrder() throws {
        let client = try TestClient(path: startServer())
        try client.send(request(id: "a") + request(id: "b") + request(id: "c"))
        for id in ["a", "b", "c"] {
            try assertAnswer(client.readLine(), id: id)
        }
    }

    func testSmallRequestAnswerIsUnchangedOnTheWire() throws {
        let client = try TestClient(path: startServer())
        try client.send(Data(#"{"id": "7", "method": "is_available", "params": {"projectName": "P"}}"#.utf8) + newline)
        let line = try client.readLine()
        let expected = MCPResponse(id: "7", result: .status(ServiceStatus(available: true)), error: nil)
        // Compared as objects: JSONEncoder does not promise a key order.
        let expectedObject = try JSONSerialization.jsonObject(with: JSONEncoder().encode(expected)) as? NSDictionary
        XCTAssertEqual(try JSONSerialization.jsonObject(with: line) as? NSDictionary, expectedObject)
        XCTAssertEqual(line.count, try JSONEncoder().encode(expected).count)
    }

    // MARK: - F2: size limit

    func testRequestOfExactlyTheLimitIsAnswered() throws {
        let client = try TestClient(path: startServer())
        let overhead = request(id: "max", padding: 0).count - 1
        let line = request(id: "max", padding: TCPServer.maxRequestBytes - overhead)
        XCTAssertEqual(line.count - 1, TCPServer.maxRequestBytes)
        try client.send(line)
        try assertAnswer(client.readLine(), id: "max")
    }

    func testLineOverTheLimitGetsOneErrorAnswerEvenWithoutNewline() throws {
        let client = try TestClient(path: startServer())
        try client.send(Data(repeating: UInt8(ascii: "x"), count: TCPServer.maxRequestBytes + 1))
        try assertError(client.readLine(), id: "", contains: "too large")

        // The rest of the oversized line is skipped, then the connection works as before.
        try client.send(Data(repeating: UInt8(ascii: "x"), count: 300_000) + newline + request(id: "after"))
        try assertAnswer(client.readLine(), id: "after")
    }

    // MARK: - F3: undecodable lines

    func testUndecodableLineGetsErrorAnswerAndConnectionStaysUsable() throws {
        let client = try TestClient(path: startServer())
        try client.send(Data("this is not json\n".utf8))
        try assertError(client.readLine(), id: "", contains: "Invalid request")

        try client.send(Data(#"{"id": "typed", "method": "is_available", "params": {"projectName": 1}}"#.utf8) + newline)
        try assertError(client.readLine(), id: "typed", contains: "Invalid request")

        try client.send(request(id: "valid"))
        try assertAnswer(client.readLine(), id: "valid")
    }

    // MARK: - F4: complete answers

    func testLargeAnswerReadSlowlyIsComplete() throws {
        let occurrences = 40_000
        let client = try TestClient(path: startServer(occurrences: occurrences), receiveBuffer: 16 * 1024)
        try client.send(patternRequest(id: "big"))
        let line = try client.readLine(pauseEvery: 512 * 1024)
        XCTAssertGreaterThan(line.count, 4_000_000)
        let response = try JSONDecoder().decode(MCPResponse.self, from: line)
        XCTAssertEqual(response.id, "big")
        guard case .patternSearch(let result) = response.result else { return XCTFail("Expected patternSearch") }
        XCTAssertEqual(result.occurrences.count, occurrences)

        try client.send(request(id: "after-big"))
        try assertAnswer(client.readLine(), id: "after-big")
    }

    func testWriteFullyContinuesAfterShortWritesAndEINTR() {
        let data = Data((0..<1_000).map { UInt8($0 % 251) })
        var written = Data()
        var calls = 0
        let complete = TCPServer.writeFully(data) { pointer, count in
            calls += 1
            if calls % 3 == 0 {
                errno = EINTR
                return -1
            }
            let accepted = min(count, 7)
            written.append(pointer.assumingMemoryBound(to: UInt8.self), count: accepted)
            return accepted
        }
        XCTAssertTrue(complete)
        XCTAssertTrue(written == data, "written bytes differ from the data")
    }

    func testWriteFullyStopsAtTheFirstRealError() {
        var calls = 0
        let complete = TCPServer.writeFully(Data(count: 100)) { _, _ in
            calls += 1
            if calls == 1 { return 10 }
            errno = EPIPE
            return -1
        }
        XCTAssertFalse(complete)
        XCTAssertEqual(calls, 2)
    }

    // MARK: - F5: disconnecting clients

    func testClientClosingDuringLargeAnswerLeavesOtherConnectionsWorking() throws {
        let path = startServer(occurrences: 40_000)
        let bystander = try TestClient(path: path)
        try bystander.send(request(id: "before"))
        try assertAnswer(bystander.readLine(), id: "before")

        for _ in 0..<3 {
            let leaving = try TestClient(path: path, receiveBuffer: 16 * 1024)
            try leaving.send(patternRequest(id: "abandoned"))
            // The first byte proves that the service is inside the write of the answer.
            try leaving.readSome()
            leaving.disconnect()
        }
        usleep(300_000)

        try bystander.send(request(id: "bystander"))
        try assertAnswer(bystander.readLine(), id: "bystander")
        let newcomer = try TestClient(path: path)
        try newcomer.send(request(id: "newcomer"))
        try assertAnswer(newcomer.readLine(), id: "newcomer")
    }

    // MARK: - O1, O3: one service per address, and no service that does not listen

    func testServerThatCannotListenReturns() throws {
        let taken = startServer()
        let client = try TestClient(path: taken)
        for path in [taken, "/nonexistent/service.sock", "/tmp/" + String(repeating: "p", count: 200)] {
            let returned = expectation(description: path)
            Thread.detachNewThread {
                TCPServer(socketPath: path, symbolProvider: MockSymbolProvider()).runServer()
                returned.fulfill()
            }
            wait(for: [returned], timeout: 5)
        }
        // The service that already listens there is not affected, for old and new connections.
        for client in [client, try TestClient(path: taken)] {
            try client.send(request(id: "first"))
            try assertAnswer(client.readLine(), id: "first")
        }
    }

    func testSocketAddressTakesPathsUpToTheSystemLimit() {
        XCTAssertNotNil(sockaddr_un(path: String(repeating: "p", count: 103)))
        XCTAssertNil(sockaddr_un(path: String(repeating: "p", count: 104)))
    }

    // MARK: - Helpers

    private let newline = Data([0x0A])

    private func startServer(occurrences: Int = 0) -> String {
        let provider = MockSymbolProvider()
        provider.findCanonicalOccurrencesResult = PatternSearchResults(
            occurrences: (0..<occurrences).map {
                CodableOccurrence(usr: "s:\($0)", name: "symbol\($0)", location: "/project/Sources/File\($0).swift:1", role: "definition")
            },
            pattern: "p",
            searchOptions: []
        )
        let path = freePath()
        let server = TCPServer(socketPath: path, symbolProvider: provider)
        Thread.detachNewThread { server.runServer() }
        return path
    }

    private func freePath() -> String {
        let path = NSTemporaryDirectory() + "isdb-\(UUID().uuidString.prefix(8)).sock"
        addTeardownBlock { unlink(path) }
        return path
    }

    /// A request line; `padding` characters of project name bring it to the wanted size.
    private func request(id: String, padding: Int = 1) -> Data {
        let name = String(repeating: "p", count: padding)
        return Data(#"{"id": "\#(id)", "method": "is_available", "params": {"projectName": "\#(name)"}}"#.utf8) + newline
    }

    private func patternRequest(id: String) -> Data {
        Data(#"{"id": "\#(id)", "method": "search_pattern", "params": {"pattern": "p"}}"#.utf8) + newline
    }

    private func assertAnswer(_ line: Data, id: String, file: StaticString = #filePath, at row: UInt = #line) throws {
        let response = try JSONDecoder().decode(MCPResponse.self, from: line)
        XCTAssertEqual(response.id, id, file: file, line: row)
        XCTAssertNil(response.error, file: file, line: row)
    }

    private func assertError(
        _ line: Data, id: String, contains text: String, file: StaticString = #filePath, at row: UInt = #line
    ) throws {
        let response = try JSONDecoder().decode(MCPResponse.self, from: line)
        XCTAssertEqual(response.id, id, file: file, line: row)
        XCTAssertTrue(response.error?.contains(text) == true, "error: \(response.error ?? "nil")", file: file, line: row)
    }
}

/// Blocking line client. Every wait is bounded, so a missing answer fails the test instead of hanging it.
private final class TestClient {
    enum Failure: Error {
        case socket(Int32)
        case noAnswer(received: Int, errno: Int32)
        case closedByServer(received: Int)
    }

    private var descriptor: Int32 = -1
    private var buffered = Data()

    init(path: String, receiveBuffer: Int32? = nil) throws {
        guard var address = sockaddr_un(path: path) else { throw Failure.socket(ENAMETOOLONG) }
        // The accept loop starts on another thread; retry until it listens.
        for _ in 0..<100 {
            descriptor = socket(AF_UNIX, SOCK_STREAM, 0)
            set(SO_NOSIGPIPE, Int32(1))
            set(SO_RCVTIMEO, timeval(tv_sec: 5, tv_usec: 0))
            set(SO_SNDTIMEO, timeval(tv_sec: 5, tv_usec: 0))
            if let receiveBuffer = receiveBuffer { set(SO_RCVBUF, receiveBuffer) }
            let result = withUnsafePointer(to: &address) {
                $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                    connect(descriptor, $0, socklen_t(MemoryLayout<sockaddr_un>.size))
                }
            }
            if result == 0 { return }
            disconnect()
            usleep(20_000)
        }
        throw Failure.socket(errno)
    }

    deinit { disconnect() }

    func disconnect() {
        guard descriptor >= 0 else { return }
        close(descriptor)
        descriptor = -1
    }

    func send(_ data: Data) throws {
        var offset = 0
        while offset < data.count {
            let count = data.withUnsafeBytes { write(descriptor, $0.baseAddress! + offset, data.count - offset) }
            guard count > 0 else { throw Failure.socket(errno) }
            offset += count
        }
    }

    /// Next answer line without its newline.
    func readLine(pauseEvery pause: Int? = nil) throws -> Data {
        var searched = 0
        var sincePause = 0
        while true {
            if let end = buffered[(buffered.startIndex + searched)...].firstIndex(of: 0x0A) {
                let line = Data(buffered[..<end])
                buffered = Data(buffered[(end + 1)...])
                return line
            }
            searched = buffered.count
            sincePause += try readSome()
            if let pause = pause, sincePause >= pause {
                usleep(20_000)
                sincePause = 0
            }
        }
    }

    @discardableResult
    func readSome() throws -> Int {
        var chunk = [UInt8](repeating: 0, count: 64 * 1024)
        let count = read(descriptor, &chunk, chunk.count)
        if count == 0 { throw Failure.closedByServer(received: buffered.count) }
        guard count > 0 else { throw Failure.noAnswer(received: buffered.count, errno: errno) }
        buffered.append(contentsOf: chunk[..<count])
        return count
    }

    private func set<Value>(_ option: Int32, _ value: Value) {
        _ = withUnsafeBytes(of: value) {
            setsockopt(descriptor, SOL_SOCKET, option, $0.baseAddress, socklen_t($0.count))
        }
    }
}
