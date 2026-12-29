import Foundation
import IndexStoreDB

// MARK: - Request framing

/// Cuts the byte stream of one connection into request lines, however the bytes are split across reads.
struct LineFramer {
    enum Frame {
        /// A complete line without its newline.
        case line(Data)
        /// Reported once, as soon as a line exceeds the limit; the rest of that line is skipped.
        case tooLong
    }

    static let newline = UInt8(ascii: "\n")

    private let limit: Int
    private var pending = Data()
    private var isSkipping = false

    init(limit: Int) {
        self.limit = limit
    }

    /// Takes the next bytes and returns the frames they complete, in arrival order.
    mutating func append(_ bytes: ArraySlice<UInt8>) -> [Frame] {
        var frames: [Frame] = []
        var rest = bytes
        while let end = rest.firstIndex(of: Self.newline) {
            collect(rest[..<end], into: &frames)
            if !isSkipping {
                frames.append(.line(pending))
            }
            pending = Data()
            isSkipping = false
            rest = rest[(end + 1)...]
        }
        collect(rest, into: &frames)
        return frames
    }

    private mutating func collect(_ part: ArraySlice<UInt8>, into frames: inout [Frame]) {
        guard !isSkipping else { return }
        if pending.count + part.count > limit {
            pending = Data()
            isSkipping = true
            frames.append(.tooLong)
        } else {
            pending.append(contentsOf: part)
        }
    }
}

/// The part of a request that is enough to address an error answer.
private struct RequestID: Decodable {
    let id: String
}

// MARK: - Server written in Swift that listens for MCP requests and responds with MCP responses

class TCPServer {
    /// Longest accepted request line, without its newline. Real requests hold a path (at most 1024 bytes
    /// on macOS), a USR or a search pattern, so 1 MiB is far above any of them and still bounds the
    /// memory that one connection can take.
    static let maxRequestBytes = 1 << 20

    private let symbolProvider: SymbolProvider
    private let port: UInt16
    
    init(port: UInt16, symbolProvider: SymbolProvider = RealSymbolProvider()) {
        self.port = port
        self.symbolProvider = symbolProvider
    }
    
    func start() {
        let queue = DispatchQueue(label: "com.indexstore.mcp")
        
        queue.async {
            self.runServer()
        }
        
        // Keep main thread running
        dispatchMain()
    }
    
    /// Accept loop; never returns once listening. Internal so that tests can run it off the main thread.
    func runServer() {
        guard let serverSocket = createServerSocket() else {
            print("Failed to create server socket")
            return
        }
        
        print("Server listening on port \(port)")
        
        while true {
            guard let clientSocket = accept(serverSocket) else {
                continue
            }
            
            // Handle client in a separate queue
            DispatchQueue.global().async {
                self.handleClient(clientSocket)
            }
        }
    }
    
    private func createServerSocket() -> Int32? {
        let sock = socket(AF_INET, SOCK_STREAM, 0)
        guard sock >= 0 else {
            print("Failed to create socket")
            return nil
        }
        
        var value: Int32 = 1
        setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &value, socklen_t(MemoryLayout<Int32>.size))
        
        var addr = sockaddr_in()
        addr.sin_family = sa_family_t(AF_INET)
        addr.sin_port = port.bigEndian
        addr.sin_addr.s_addr = INADDR_LOOPBACK.bigEndian
        
        let addrSize = socklen_t(MemoryLayout<sockaddr_in>.size)
        let bindResult = withUnsafePointer(to: addr) { ptr in
            ptr.withMemoryRebound(to: sockaddr.self, capacity: 1) { ptr in
                Darwin.bind(sock, ptr, addrSize)
            }
        }
        
        guard bindResult == 0 else {
            print("Failed to bind socket. Bind result: \(bindResult)")
            close(sock)
            return nil
        }
        
        guard listen(sock, 5) == 0 else {
            print("Failed to listen on socket")
            close(sock)
            return nil
        }
        
        return sock
    }
    
    private func accept(_ serverSocket: Int32) -> Int32? {
        var addr = sockaddr_in()
        var addrSize = socklen_t(MemoryLayout<sockaddr_in>.size)
        
        let clientSocket = withUnsafeMutablePointer(to: &addr) { ptr in
            ptr.withMemoryRebound(to: sockaddr.self, capacity: 1) { ptr in
                Darwin.accept(serverSocket, ptr, &addrSize)
            }
        }
        
        guard clientSocket >= 0 else {
            print("Failed to accept client connection")
            return nil
        }
        
        return clientSocket
    }
    
    private func handleClient(_ clientSocket: Int32) {
        defer { close(clientSocket) }

        // Writing to a client that has gone away must fail with EPIPE. The default, SIGPIPE, ends the
        // process and with it the loaded index. The call fails if the client is already gone.
        var noSigPipe: Int32 = 1
        guard setsockopt(
            clientSocket, SOL_SOCKET, SO_NOSIGPIPE, &noSigPipe, socklen_t(MemoryLayout<Int32>.size)
        ) == 0 else {
            print("Client disconnected")
            return
        }

        var buffer = [UInt8](repeating: 0, count: 64 * 1024)
        var framer = LineFramer(limit: Self.maxRequestBytes)

        while true {
            let bytesRead = read(clientSocket, &buffer, buffer.count)

            if bytesRead < 0 && errno == EINTR {
                continue
            }
            if bytesRead <= 0 {
                print("Client disconnected")
                return
            }

            print("Bytes read: \(bytesRead)")
            for frame in framer.append(buffer[..<bytesRead]) {
                guard send(answer(to: frame), to: clientSocket) else {
                    return
                }
            }
        }
    }

    /// Every frame gets exactly one answer, so a client never waits for a request that was not understood.
    private func answer(to frame: LineFramer.Frame) -> MCPResponse {
        switch frame {
        case .line(let data):
            print("Received raw data: \(String(data: data, encoding: .utf8) ?? "Invalid data")")
            if let request = try? JSONDecoder().decode(MCPRequest.self, from: data) {
                return handleRequest(request)
            }
            print("Failed to decode request")
            let id = (try? JSONDecoder().decode(RequestID.self, from: data))?.id
            return rejection(id: id, "Invalid request")
        case .tooLong:
            print("Request exceeds \(Self.maxRequestBytes) bytes")
            return rejection(id: nil, "Request too large, limit is \(Self.maxRequestBytes) bytes")
        }
    }

    /// Error answer for a request that could not be read; `id` is empty if the request's own is unknown.
    private func rejection(id: String?, _ message: String) -> MCPResponse {
        return MCPResponse(
            id: id ?? "",
            result: .status(ServiceStatus(available: false, error: message)),
            error: message
        )
    }

    /// Sends one answer line. After false the line may be incomplete and the connection has to be closed.
    private func send(_ response: MCPResponse, to clientSocket: Int32) -> Bool {
        guard var line = try? JSONEncoder().encode(response) else {
            print("Failed to encode response")
            return false
        }
        let size = line.count
        // Add newline for message framing
        line.append(LineFramer.newline)
        guard Self.writeFully(line, using: { write(clientSocket, $0, $1) }) else {
            print("Failed to send response")
            return false
        }
        print("=== Response Sent === size: \(size)")
        return true
    }

    /// Writes all of `data`, continuing after short writes and `EINTR`.
    /// `write` has the contract of the system call: bytes taken, or -1 with `errno` set.
    /// Returns false on any other failure; part of the data may be out by then, so the caller has to
    /// close the connection.
    static func writeFully(_ data: Data, using write: (UnsafeRawPointer, Int) -> Int) -> Bool {
        data.withUnsafeBytes { bytes in
            var offset = 0
            while offset < bytes.count {
                let written = write(bytes.baseAddress! + offset, bytes.count - offset)
                if written > 0 {
                    offset += written
                } else if written == 0 || errno != EINTR {
                    return false
                }
            }
            return true
        }
    }

    func handleRequest(_ request: MCPRequest) -> MCPResponse {
        print("Received request: \(request)")
        switch request.method {
        case "is_available":
            guard let projectName = request.params["projectName"] else {
                return MCPResponse(
                    id: request.id,
                    result: .status(ServiceStatus(available: false, error: "Missing projectName parameter")),
                    error: "Missing projectName parameter"
                )
            }
            let status = symbolProvider.isAvailable(projectName: projectName)
            return MCPResponse(id: request.id, result: .status(status), error: status.error)
            
        case "symbol_occurrences":
            guard let filePath = request.params["filePath"],
                  let lineNumberStr = request.params["lineNumber"],
                  let lineNumber = Int(lineNumberStr) else {
                return MCPResponse(
                    id: request.id,
                    result: .symbols(SymbolOccurrences(symbols: [], location: "")),
                    error: "Missing or invalid parameters"
                )
            }
            let result = symbolProvider.symbolOccurrences(filePath: filePath, lineNumber: lineNumber)
            if let error = result.error {
                return MCPResponse(
                    id: request.id,
                    result: .symbols(result),
                    error: error
                )
            }
            return MCPResponse(id: request.id, result: .symbols(result), error: nil)
            
        case "get_occurrences":
            guard let usr = request.params["usr"],
                  let rolesStr = request.params["roles"] else {
                return MCPResponse(
                    id: request.id,
                    result: .occurrences(OccurrenceResults(occurrences: [], usr: "", roles: [])),
                    error: "Missing parameters"
                )
            }
            let roles = rolesStr.components(separatedBy: ",")
            let result = symbolProvider.getOccurrences(usr: usr, roles: roles)
            return MCPResponse(id: request.id, result: .occurrences(result), error: nil)
            
        case "search_pattern":
            guard let pattern = request.params["pattern"] else {
                return MCPResponse(
                    id: request.id,
                    result: .patternSearch(PatternSearchResults(occurrences: [], pattern: "", searchOptions: [])),
                    error: "Missing pattern parameter"
                )
            }
            let optionsStr = request.params["options"] ?? ""
            let options = optionsStr.isEmpty ? [] : optionsStr.components(separatedBy: ",")
            let result = symbolProvider.findCanonicalOccurrences(pattern: pattern, options: options)
            return MCPResponse(id: request.id, result: .patternSearch(result), error: nil)
            
        default:
            return MCPResponse(
                id: request.id,
                result: .status(ServiceStatus(available: false, error: "Unknown method")),
                error: "Unknown method"
            )
        }
    }
}