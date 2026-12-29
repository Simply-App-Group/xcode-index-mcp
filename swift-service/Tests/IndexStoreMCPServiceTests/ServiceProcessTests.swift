import XCTest
@testable import IndexStoreMCPService

/// Starts the built executable, without loading an index.
final class ServiceProcessTests: XCTestCase {

    // MARK: - O2: the service ends with its server

    func testServiceRunsUntilItsInputEnds() throws {
        let socketPath = NSTemporaryDirectory() + "isdb-\(UUID().uuidString.prefix(8)).sock"
        addTeardownBlock { unlink(socketPath) }
        let link = Pipe()
        let (service, exited) = try start([socketPath, "/nonexistent"], input: link)
        for _ in 0..<250 where !FileManager.default.fileExists(atPath: socketPath) {
            usleep(20_000)
        }
        XCTAssertTrue(FileManager.default.fileExists(atPath: socketPath))
        XCTAssertTrue(service.isRunning)

        try link.fileHandleForWriting.close()
        wait(for: [exited], timeout: 3)
        XCTAssertEqual(service.terminationReason, .exit)
        XCTAssertEqual(service.terminationStatus, 0)
    }

    func testEndOfInputIsNoticedOnlyWhenItHappens() throws {
        let link = Pipe()
        let ended = expectation(description: "input ended")
        let early = expectation(description: "nothing before the end")
        early.isInverted = true
        onEndOfInput(of: link.fileHandleForReading.fileDescriptor) {
            early.fulfill()
            ended.fulfill()
        }
        try link.fileHandleForWriting.write(contentsOf: Data("x".utf8))
        wait(for: [early], timeout: 0.2)
        try link.fileHandleForWriting.close()
        wait(for: [ended], timeout: 3)
    }

    func testInputThatEndedEarlierIsNoticed() throws {
        let link = Pipe()
        try link.fileHandleForWriting.close()
        let ended = expectation(description: "input ended")
        onEndOfInput(of: link.fileHandleForReading.fileDescriptor) { ended.fulfill() }
        wait(for: [ended], timeout: 3)
    }

    // MARK: - O3: a service that cannot listen exits

    func testServiceThatCannotListenFails() throws {
        let (service, exited) = try start(["/nonexistent/service.sock", "/nonexistent"], input: Pipe())
        wait(for: [exited], timeout: 5)
        XCTAssertEqual(service.terminationStatus, EXIT_FAILURE)
    }

    func testServiceWithoutAnAddressFails() throws {
        let (service, exited) = try start([], input: Pipe())
        wait(for: [exited], timeout: 5)
        XCTAssertEqual(service.terminationStatus, EX_USAGE)
    }

    // MARK: - Helpers

    private func start(_ arguments: [String], input: Pipe) throws -> (Process, XCTestExpectation) {
        let service = Process()
        // The executable is built next to the test bundle.
        service.executableURL = Bundle(for: Self.self).bundleURL.deletingLastPathComponent()
            .appendingPathComponent("IndexStoreMCPService")
        service.arguments = arguments
        service.standardInput = input
        service.standardOutput = FileHandle.nullDevice
        service.standardError = FileHandle.nullDevice
        let exited = expectation(description: "exited")
        service.terminationHandler = { _ in exited.fulfill() }
        try service.run()
        addTeardownBlock {
            if service.isRunning { kill(service.processIdentifier, SIGKILL) }
        }
        return (service, exited)
    }
}
